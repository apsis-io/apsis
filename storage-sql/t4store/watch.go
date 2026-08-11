package t4store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"github.com/t4db/t4"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"
	"k8s.io/klog/v2"
)

// progressNotifyInterval is how often a ProgressNotify watch is told the current revision
// while idle. etcd makes this a server flag (kube-apiserver runs it at 5s); t4 has no
// server-side equivalent, so the backend generates them.
const progressNotifyInterval = 5 * time.Second

// Watch streams events off t4's native watch (revision-ordered, with prev-values so we can
// compute predicate visibility transitions).
//
// Whether current state replays first is NOT simply "was an RV given" — it's etcd3's
// areInitialEventsRequired: an explicit SendInitialEvents decides it outright (at ANY
// resource version, including a stale one), and only when SendInitialEvents is unset does the
// legacy rev-0 rule apply. The closing bookmark is narrower still: SendInitialEvents AND
// AllowWatchBookmarks. Getting either wrong is invisible in the sqlstore parity set and
// caught immediately by RunWatchSemantics' 18-way matrix.
func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	keyPrefix, err := storage.PrepareKey(s.prefix, key, opts.Recursive)
	if err != nil {
		return nil, err
	}

	wctx, cancel := context.WithCancel(ctx)
	w := &watcher{
		store:          s,
		prefix:         keyPrefix,
		recursive:      opts.Recursive,
		pred:           opts.Predicate,
		progressNotify: opts.ProgressNotify,
		progressReq:    make(chan struct{}, 1),
		ctx:            wctx,
		cancel:         cancel,
		resultCh:       make(chan watch.Event, 100),
	}

	ws, err := storecore.DecideWatchStart(s.versioner, opts)
	if err != nil {
		cancel()
		return nil, err
	}
	w.sendInitial = ws.SendInitial
	w.sendBookmark = ws.SendBookmark
	if rErr := s.reader.ResolveWatchStart(ctx, &ws); rErr != nil {
		// A too-large or compacted resource version is reported by etcd3 as an Error EVENT on
		// an otherwise-successful watch, not a failed Watch call — client-go's Reflector
		// relists off either, but match etcd3 so callers that only inspect the stream behave
		// identically.
		w.initialErr = rErr
		go w.run()
		utilflowcontrol.WatchInitialized(ctx)
		return w, nil
	}
	w.initialRev = ws.Since
	w.since = ws.Since
	startRev := int64(ws.Since)

	// storage.Interface's "watch from RV" means events STRICTLY AFTER RV (the RV a caller
	// holds is one it has already seen), while t4's startRev is the first revision it will
	// deliver — hence the +1. It also keeps the "from now" case working right after a
	// compact-to-latest: t4 rejects a startRev at or below its compaction target, and
	// current == target is exactly where a just-compacted store sits. w.since still gates
	// redundantly, so a future change to either convention degrades to a dropped duplicate
	// rather than a spurious event.
	ch, err := s.node.Watch(wctx, keyPrefix, startRev+1, t4.WithPrevKV())
	if err != nil {
		cancel()
		return nil, err
	}
	w.ch = ch
	go w.run()
	// Tell priority-and-fairness the watch is established, so it stops holding a seat for
	// this request's initialization phase. A backend that never signals leaves a long-running
	// watch counted as an in-flight request forever — P&F's own filter blocks on this.
	utilflowcontrol.WatchInitialized(ctx)
	return w, nil
}

type watcher struct {
	store     *Store
	prefix    string
	recursive bool
	pred      storage.SelectionPredicate

	sendInitial  bool
	sendBookmark bool
	initialErr   error
	initialRev   uint64
	since        uint64

	progressNotify bool
	progressReq    chan struct{}
	// claimedRev is the highest revision this watcher has told the client it is current at
	// via a progress bookmark. An event arriving at or below it means we made a promise we
	// could not keep — see deliver.
	claimedRev uint64
	// deliveredRev is the highest revision actually handed to the client. It is the ONLY
	// revision a progress bookmark may claim; see sendProgress.
	deliveredRev uint64

	ch       <-chan t4.Event
	ctx      context.Context
	cancel   context.CancelFunc
	resultCh chan watch.Event
}

func (w *watcher) run() {
	defer close(w.resultCh)
	if w.progressNotify {
		w.store.addProgressWatcher(w)
		defer w.store.removeProgressWatcher(w)
	}

	if w.initialErr != nil {
		w.sendError(w.initialErr)
		return
	}
	if w.sendInitial {
		if !w.sendInitialState() {
			return
		}
	}

	var progressTick <-chan time.Time
	if w.progressNotify {
		t := time.NewTicker(progressNotifyInterval)
		defer t.Stop()
		progressTick = t.C
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case <-progressTick:
			if !w.sendProgress() {
				return
			}
		case <-w.progressReq:
			if !w.sendProgress() {
				return
			}
		case e, ok := <-w.ch:
			if !ok {
				return // t4 closed the stream (ctx cancelled)
			}
			if !w.underPrefix(eventKey(e)) {
				continue
			}
			if stop := w.deliver(e); stop {
				return
			}
		}
	}
}

// sendProgress emits a progress-notify bookmark: an empty object of the watched type
// carrying only the store's current revision. It's how a watcher learns "nothing you care
// about has happened, but the store has moved on to here" — which is what lets the watch
// cache serve a consistent read without a fresh list, and what stops an idle watch's RV from
// going stale enough to force a relist. The object must be otherwise zero-valued: clients
// treat any other field as real content.
func (w *watcher) sendProgress() bool {
	// Deliver everything already queued for us BEFORE claiming a revision. t4 dispatches to
	// watchers through a pipeline, so the store's current revision can be ahead of what has
	// reached this channel; draining first removes the part of that gap we can see, and is
	// the difference between "we are current" and "we are current as far as we have looked".
	for {
		select {
		case e, ok := <-w.ch:
			if !ok {
				return false // t4 closed the stream
			}
			if !w.underPrefix(eventKey(e)) {
				continue
			}
			if stop := w.deliver(e); stop {
				return false
			}
			continue
		default:
		}
		break
	}

	// CLAIM ONLY WHAT WE HAVE DELIVERED. The store's current revision is not a claim we can
	// make: t4 dispatches through a pipeline (apply -> dispatcher -> per-subscription queue ->
	// this channel), so a revision can exist before its event has reached us, and a write can
	// land between the drain above and this line. Claiming it anyway is a promise that the
	// client has events it does not have — the failure that cost pgstore a day, where the
	// watch cache served hours-old objects under a current resourceVersion and no client could
	// tell. Measured, not assumed: an earlier draft of this function claimed
	// CurrentRevision() after draining, and TestProgressNeverOutrunsDeliveryUnderLoad caught
	// it inside a second ("event 20 arrived AFTER a progress bookmark claiming revision 20").
	//
	// The floor is the watch's own start revision, which the client already holds by
	// definition; above that, only revisions we have actually sent.
	//
	// COST, stated rather than hidden: for a prefix with no traffic, this bookmark stops
	// advancing, so the Cacher cannot confirm freshness at the store's current revision and a
	// consistent LIST falls back to reading storage. That is slower and correct. The way to
	// get both is a store-wide position — one subscription that observes every prefix, so
	// "nothing happened for you up to R" becomes provable — which is what pgstore uses and is
	// the obvious follow-up here.
	rev := w.deliveredRev
	if w.since > rev {
		rev = w.since
	}
	if cur := uint64(w.store.node.CurrentRevision()); rev > cur {
		rev = cur
	}
	if rev == 0 {
		return true // nothing honest to claim yet
	}
	obj := w.store.newFunc()
	if err := w.store.versioner.UpdateObject(obj, rev); err != nil {
		w.sendError(err)
		return false
	}
	if rev > w.claimedRev {
		w.claimedRev = rev
	}
	return w.send(watch.Event{Type: watch.Bookmark, Object: obj})
}

func eventKey(e t4.Event) string {
	if e.KV != nil {
		return e.KV.Key
	}
	if e.PrevKV != nil {
		return e.PrevKV.Key
	}
	return ""
}

func (w *watcher) underPrefix(key string) bool {
	if w.recursive {
		return strings.HasPrefix(key, w.prefix)
	}
	return key == w.prefix
}

// sendInitialState replays state as ADDED events, then (for a watch-list request) the
// initial-events bookmark. The list is PINNED to the watch's start revision, not read at
// HEAD: that's what makes replay-then-stream exactly-once. A write landing between the
// CurrentRevision() call and this list would otherwise appear twice — once as an ADDED from
// the list, once as its own create event off the stream. sqlstore/pgstore need a snapshot
// transaction to get this; here it's one ReadOption, because the store is MVCC.
func (w *watcher) sendInitialState() bool {
	kvs, err := w.store.node.List(w.prefix, t4.WithRevision(int64(w.initialRev)))
	if err != nil {
		w.sendError(err)
		return false
	}
	for _, kv := range kvs {
		if !w.underPrefix(kv.Key) {
			continue
		}
		obj := w.store.newFunc()
		if err := w.store.decode(w.ctx, kv.Key, kv.Value, uint64(kv.Revision), obj); err != nil {
			w.sendError(err)
			return false
		}
		if ok, err := w.pred.Matches(obj); err != nil {
			w.sendError(err)
			return false
		} else if ok {
			if !w.send(watch.Event{Type: watch.Added, Object: obj}) {
				return false
			}
		}
	}
	if !w.sendBookmark {
		return true
	}
	bookmark := w.store.newFunc()
	if err := w.store.versioner.UpdateObject(bookmark, w.initialRev); err != nil {
		w.sendError(err)
		return false
	}
	if err := storage.AnnotateInitialEventsEndBookmark(bookmark); err != nil {
		w.sendError(err)
		return false
	}
	return w.send(watch.Event{Type: watch.Bookmark, Object: bookmark})
}

// deliver classifies one t4 event and sends it. Returns true to stop the watcher.
func (w *watcher) deliver(e t4.Event) (stop bool) {
	rev := uint64(0)
	if e.KV != nil {
		rev = uint64(e.KV.Revision)
	} else if e.PrevKV != nil {
		rev = uint64(e.PrevKV.Revision)
	}
	// A PROGRESS BOOKMARK IS A PROMISE: "you have everything up to this revision". If an
	// event now arrives at or below one we already sent, the promise was false — the client
	// has been told it is current at a revision whose events it had not received, and if it
	// resumes a watch from that bookmark it will never see this event at all.
	//
	// pgstore had the same lie behind a much longer window and it cost a day: the watch cache
	// believed it was current, served LISTs of stale objects stamped with a current
	// resourceVersion, and no client could detect it. Here the window is short — in-process
	// dispatch, and sendProgress drains before claiming — but short is not zero, and the
	// failure is silent by nature.
	//
	// So make it loud and self-correcting instead. An Error event terminates the watch and
	// the client relists, which costs one resync and cannot leave anything quietly wrong.
	if rev > 0 && rev <= w.claimedRev {
		klog.Errorf("t4store: event at revision %d arrived AFTER a progress bookmark claiming "+
			"revision %d — the watch cache was told it was current at a revision it had not "+
			"received. Failing this watch so the client relists rather than staying silently "+
			"stale; if this repeats, progress notifications are outrunning delivery.",
			rev, w.claimedRev)
		w.sendError(fmt.Errorf("t4store: progress notification outran event delivery (event %d <= claimed %d)", rev, w.claimedRev))
		return true
	}
	if rev <= w.since {
		return false // t4 replays the boundary revision inclusively; skip <= watch RV
	}
	// Every path below either delivers this revision or decides it is not visible to this
	// watcher; either way we have PROCESSED it, which is what a progress bookmark may claim.
	if rev > w.deliveredRev {
		w.deliveredRev = rev
	}

	if e.Type == t4.EventDelete {
		if e.PrevKV == nil {
			return false
		}
		prevObj := w.store.newFunc()
		if err := w.store.decodeDeleted(w.ctx, e.PrevKV.Key, e.PrevKV.Value, rev, prevObj); err != nil {
			w.sendError(err)
			return true
		}
		if ok, err := w.pred.Matches(prevObj); err != nil {
			w.sendError(err)
			return true
		} else if ok {
			return !w.send(watch.Event{Type: watch.Deleted, Object: prevObj})
		}
		return false
	}

	// PUT
	newObj := w.store.newFunc()
	if err := w.store.decode(w.ctx, e.KV.Key, e.KV.Value, rev, newObj); err != nil {
		w.sendError(err)
		return true
	}
	newMatches, err := w.pred.Matches(newObj)
	if err != nil {
		w.sendError(err)
		return true
	}
	isCreate := e.PrevKV == nil || e.KV.CreateRevision == e.KV.Revision
	if isCreate {
		if newMatches {
			return !w.send(watch.Event{Type: watch.Added, Object: newObj})
		}
		return false
	}
	// update: prior visibility decides ADDED vs MODIFIED vs visibility-losing DELETED
	prevObj := w.store.newFunc()
	if err := w.store.decode(w.ctx, e.PrevKV.Key, e.PrevKV.Value, uint64(e.PrevKV.Revision), prevObj); err != nil {
		w.sendError(err)
		return true
	}
	prevMatches, err := w.pred.Matches(prevObj)
	if err != nil {
		w.sendError(err)
		return true
	}
	switch {
	case !prevMatches && newMatches:
		return !w.send(watch.Event{Type: watch.Added, Object: newObj})
	case prevMatches && newMatches:
		return !w.send(watch.Event{Type: watch.Modified, Object: newObj})
	case prevMatches && !newMatches:
		if err := w.store.versioner.UpdateObject(prevObj, rev); err != nil {
			w.sendError(err)
			return true
		}
		return !w.send(watch.Event{Type: watch.Deleted, Object: prevObj})
	default:
		return false
	}
}

func (w *watcher) send(ev watch.Event) (ok bool) {
	select {
	case w.resultCh <- ev:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// sendError puts err on the stream as an Error event. An error that already carries an API
// status (410 ResourceExpired, say) keeps it — flattening everything to 500 InternalError
// would hide exactly the reason a Reflector needs in order to relist instead of give up.
func (w *watcher) sendError(err error) {
	status := apierrors.NewInternalError(err).ErrStatus
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) {
		status = apiStatus.Status()
	}
	select {
	case w.resultCh <- watch.Event{Type: watch.Error, Object: &status}:
	case <-w.ctx.Done():
	}
}

func (w *watcher) Stop()                          { w.cancel() }
func (w *watcher) ResultChan() <-chan watch.Event { return w.resultCh }

// decodeDeleted is decode for the value a DELETE event carries: an unreadable one is a
// corrupt object being removed, which the watch stream reports as such.
func (s *Store) decodeDeleted(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	return storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		DecodeDeletedEvent(ctx, key, data, rev, out)
}

// decode is used by the watcher; mirrors the reader's decode, transformer included. The key
// authenticates the value, so it must be the row's own key.
func (s *Store) decode(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	_, err := storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		Decode(ctx, key, data, rev, out)
	return err
}
