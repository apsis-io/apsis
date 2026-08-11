package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"
)

// fallbackPollInterval is a safety-net re-check of the events table,
// independent of globalCommitNotifier (see sqlite.go): every write wakes
// watchers immediately via SQLite's commit hook, so this only guards against
// a watcher somehow missing a broadcast (e.g. a write landing in the tiny
// window between a watcher reading "no data" and it starting to wait on the
// current notifier generation).
const fallbackPollInterval = 2 * time.Second

// watcher implements watch.Interface by polling the events table for rows
// with revision > since that fall under prefix and match pred.
type watcher struct {
	store     *Store
	prefix    string
	recursive bool
	pred      storage.SelectionPredicate
	since     uint64

	// sendInitial and initialRev/sendBookmark carry what run() needs to
	// replay the live set as synthetic ADDED events (and, for
	// SendInitialEvents callers, the closing bookmark) as its first action —
	// deferred to the goroutine rather than done inline in Watch() so a
	// collection larger than resultCh's buffer can't deadlock Watch() itself
	// waiting on a consumer that can't exist yet (see Watch's comment).
	sendInitial  bool
	initialRev   uint64
	sendBookmark bool

	ctx      context.Context
	cancel   context.CancelFunc
	resultCh chan watch.Event
}

func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	keyPrefix, err := storage.PrepareKey(s.prefix, key, opts.Recursive)
	if err != nil {
		return nil, err
	}

	wctx, cancel := context.WithCancel(ctx)
	w := &watcher{
		store:     s,
		prefix:    keyPrefix,
		recursive: opts.Recursive,
		pred:      opts.Predicate,
		ctx:       wctx,
		cancel:    cancel,
		resultCh:  make(chan watch.Event, 100),
	}
	s.watchers.Store(w, struct{}{})

	// A caller can legitimately hand us an already-canceled context (e.g.
	// one derived from a request that finished); that's not a Watch()
	// error, just an immediately-closed watcher — skip any DB work and let
	// run()'s <-w.ctx.Done() case close resultCh right away.
	if ctx.Err() != nil {
		go w.run()
		return w, nil
	}

	// Whether the live set replays first, and whether that replay ends with the
	// InitialEventsEnd bookmark modern client-go reflectors wait for, is decided by the
	// shared storecore rule (etcd3's areInitialEventsRequired) — NOT by "was an RV given".
	// Actually *sending* the replay (sendInitialState) happens in run(), not here: run()
	// only starts after Watch() has already returned the watcher to its caller, which is
	// the only way the caller can be draining resultCh concurrently — done inline here,
	// sendInitialState's channel sends would deadlock Watch() itself the moment a
	// collection exceeds resultCh's buffer (100), since nothing can consume that channel
	// before the caller even has the watcher.
	ws, err := storecore.DecideWatchStart(s.versioner, opts)
	if err != nil {
		cancel()
		return nil, err
	}
	if err := s.reader.ResolveWatchStart(ctx, &ws); err != nil {
		cancel()
		return nil, err
	}
	w.sendInitial = ws.SendInitial
	w.sendBookmark = ws.SendBookmark
	w.initialRev = ws.Since
	w.since = ws.Since

	go w.run()
	// Tell priority-and-fairness the watch is established. Without this, P&F keeps holding a
	// seat for this request's initialization phase for the whole life of the watch.
	utilflowcontrol.WatchInitialized(ctx)
	return w, nil
}

// sendInitialState replays the live set as synthetic ADDED events, and pins w.since to the
// revision that replay was actually taken at.
//
// The revision and the object rows are read in ONE read transaction — SQLite in WAL mode
// gives a deferred transaction a stable snapshot — because "which revision does this replay
// correspond to" has to be answered by the same snapshot that produced the rows. Reading the
// revision separately (before, in Watch) leaves a window in which a write lands in the replay
// AND is then re-delivered by the live stream as its own event: the client sees the same
// change twice, the second time as a MODIFIED whose "old" state it never had.
func (w *watcher) sendInitialState(ctx context.Context) error {
	buffered, snapshotRev, err := w.readInitialState(ctx)
	if err != nil {
		return err
	}
	// The snapshot is what the replay represents, so the live stream resumes after it.
	w.initialRev = snapshotRev
	w.since = snapshotRev

	for _, r := range buffered {
		obj := w.store.newFunc()
		if err := w.store.decode(ctx, r.key, r.val, r.modRev, obj); err != nil {
			return err
		}
		if ok, err := w.pred.Matches(obj); err != nil {
			return err
		} else if ok {
			select {
			case w.resultCh <- watch.Event{Type: watch.Added, Object: obj}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

type initialRow struct {
	key    string
	val    []byte
	modRev uint64
}

// readInitialState reads the replay set and the revision it corresponds to, and RELEASES the
// connection before returning — everything after this point can block on a consumer.
//
// Both halves matter and they pull in opposite directions. The revision and the rows have to
// come from ONE read transaction, or the replay is not a snapshot: a write landing between
// them is both included in the replay and re-delivered by the live stream, reaching the client
// twice. But that transaction must NOT still be open while events are pushed into resultCh,
// because a client that stops reading would then pin a read-pool connection for as long as it
// sulks — a slow watcher becoming a connection leak. So: transaction, buffer, close, and only
// then send.
func (w *watcher) readInitialState(ctx context.Context) ([]initialRow, uint64, error) {
	tx, err := w.store.readDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback() }() // read-only: nothing to commit

	var snapshotRev uint64
	if err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&snapshotRev); err != nil {
		return nil, 0, err
	}

	where, args := keyRangeSQL(w.prefix, w.recursive)
	rows, err := tx.QueryContext(ctx,
		`SELECT key, value, mod_revision FROM objects WHERE `+where+` ORDER BY key`, args...)
	if err != nil {
		return nil, 0, err
	}
	var buffered []initialRow
	for rows.Next() {
		var r initialRow
		if err := rows.Scan(&r.key, &r.val, &r.modRev); err != nil {
			rows.Close()
			return nil, 0, err
		}
		buffered = append(buffered, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	return buffered, snapshotRev, nil
}

func (w *watcher) run() {
	defer close(w.resultCh)
	defer w.store.watchers.Delete(w)

	// Deferred from Watch() (see its comment): only safe to do now that the
	// caller already has this watcher back and can be draining resultCh
	// concurrently with these sends.
	if w.sendInitial {
		if err := w.sendInitialState(w.ctx); err != nil {
			if w.ctx.Err() != nil {
				return
			}
			w.sendError(err)
			return
		}
		if w.sendBookmark {
			bookmark := w.store.newFunc()
			if err := w.store.versioner.UpdateObject(bookmark, w.initialRev); err != nil {
				w.sendError(err)
				return
			}
			if err := storage.AnnotateInitialEventsEndBookmark(bookmark); err != nil {
				w.sendError(err)
				return
			}
			select {
			case w.resultCh <- watch.Event{Type: watch.Bookmark, Object: bookmark}:
			case <-w.ctx.Done():
				return
			}
		}
	}

	fallback := time.NewTicker(fallbackPollInterval)
	defer fallback.Stop()
	for {
		// Capture the current notifier generation *before* polling: a write
		// committed during or right after poll() still closes this exact
		// channel, so the select below can't miss it. Waiting on a freshly
		// re-fetched channel instead would leave a window where a commit
		// between poll() and wait() is silently dropped until the fallback
		// ticker eventually papers over it.
		notify := globalCommitNotifier.wait()

		if err := w.poll(); err != nil {
			if w.ctx.Err() != nil {
				// Context canceled/expired mid-query: normal shutdown,
				// not a backend failure worth reporting to the client.
				return
			}
			w.sendError(err)
			return
		}

		select {
		case <-w.ctx.Done():
			return
		case <-notify:
		case <-fallback.C:
		}
	}
}

type rawEvent struct {
	rev         uint64
	key, evType string
	val         []byte
}

func (w *watcher) poll() error {
	where, args := keyRangeSQL(w.prefix, w.recursive)
	args = append([]any{w.since}, args...)
	rows, err := w.store.readDB.QueryContext(w.ctx,
		`SELECT revision, key, event_type, value FROM events WHERE revision > ? AND `+where+` ORDER BY revision`, args...)
	if err != nil {
		return err
	}
	// Buffer everything before classifying: classify issues its own nested
	// query (previousObject), and holding this cursor open while requesting
	// a second connection for that nested query would tie up two of the
	// read pool's connections per watcher for no reason (or deadlock
	// outright if enough concurrent watchers exhausted the pool this way).
	var events []rawEvent
	for rows.Next() {
		var e rawEvent
		if err := rows.Scan(&e.rev, &e.key, &e.evType, &e.val); err != nil {
			rows.Close()
			return err
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, e := range events {
		w.since = e.rev

		eventType, obj, deliver, err := w.classify(e.key, e.evType, e.val, e.rev)
		if err != nil {
			return err
		}
		if !deliver {
			continue
		}

		select {
		case w.resultCh <- watch.Event{Type: eventType, Object: obj}:
		case <-w.ctx.Done():
			return nil
		}
	}
	return nil
}

// classify turns one events row into a watch.Event, accounting for
// predicate visibility transitions: whether the object matched pred
// *before* this event matters just as much as whether it matches now.
// A CREATE the client never saw yet must look like ADDED; an UPDATE that
// makes a previously-invisible object visible must too; one that makes a
// visible object stop matching must look like DELETED (carrying the object
// as it looked right before, per storage.Interface's Watch contract); and a
// transition that never crosses the predicate boundary at all (still
// doesn't match, or still does and content genuinely changed) is either
// dropped or reported as MODIFIED. deliver is false when nothing should be
// sent to this watcher.
func (w *watcher) classify(key, evType string, value []byte, rev uint64) (eventType watch.EventType, obj runtime.Object, deliver bool, err error) {
	if evType == eventDelete {
		// The DELETE event is self-contained: it carries the pre-delete object
		// value (see applyDelete in store.go), so the deleted object decodes
		// straight from it — no need to chase the key's earlier history, which
		// compaction may have reclaimed. A nil value is only the unreachable
		// delete-if-absent edge (applyWriteReadFirst): there's no object, so
		// nothing to deliver.
		if value == nil {
			return "", nil, false, nil
		}
		prevObj := w.store.newFunc()
		if err := w.store.decodeDeleted(w.ctx, key, value, rev, prevObj); err != nil {
			return "", nil, false, err
		}
		matches, err := w.pred.Matches(prevObj)
		if err != nil {
			return "", nil, false, err
		}
		return watch.Deleted, prevObj, matches, nil
	}

	newObj := w.store.newFunc()
	if err := w.store.decode(w.ctx, key, value, rev, newObj); err != nil {
		return "", nil, false, err
	}
	newMatches, err := w.pred.Matches(newObj)
	if err != nil {
		return "", nil, false, err
	}

	if evType == eventCreate {
		return watch.Added, newObj, newMatches, nil
	}

	// eventUpdate: whether the object matched pred *before* this event decides
	// ADDED vs MODIFIED vs a visibility-losing DELETED. That needs the
	// immediately-preceding event for this key — which compaction may have
	// reclaimed (or the earlier age-only compaction destroyed outright, for an
	// object idle past the retention window). If it's gone, we can't know the
	// prior visibility, so we degrade to "newly visible": deliver the current
	// state as ADDED if it matches now, else drop. The watch cache reconciles
	// an ADDED for a key it already holds as an update, so this heals a stale
	// cache entry instead of wedging the whole watcher on one missing row — the
	// failure mode that froze a live cluster's cache (previousObject returned
	// sql.ErrNoRows, the watcher errored, and the Cacher reflector re-watched
	// the same doomed revision forever).
	prevObj, err := w.previousObject(key, rev)
	if err != nil {
		return "", nil, false, err
	}
	if prevObj == nil {
		return watch.Added, newObj, newMatches, nil
	}
	prevMatches, err := w.pred.Matches(prevObj)
	if err != nil {
		return "", nil, false, err
	}
	switch {
	case !prevMatches && newMatches:
		return watch.Added, newObj, true, nil
	case prevMatches && newMatches:
		return watch.Modified, newObj, true, nil
	case prevMatches && !newMatches:
		if err := w.store.versioner.UpdateObject(prevObj, rev); err != nil {
			return "", nil, false, err
		}
		return watch.Deleted, prevObj, true, nil
	default: // never matched, before or after: this watcher was never told about it
		return "", nil, false, nil
	}
}

// previousObject decodes key's value as of the event immediately preceding
// beforeRevision, or returns (nil, nil) if no such event survives — the
// predecessor was compacted away (see classify's eventUpdate handling for why
// that's a graceful degrade rather than an error).
func (w *watcher) previousObject(key string, beforeRevision uint64) (runtime.Object, error) {
	var val []byte
	var rev uint64
	err := w.store.readDB.QueryRowContext(w.ctx,
		`SELECT revision, value FROM events WHERE key = ? AND revision < ? ORDER BY revision DESC LIMIT 1`,
		key, beforeRevision,
	).Scan(&rev, &val)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	obj := w.store.newFunc()
	if err := w.store.decode(w.ctx, key, val, rev, obj); err != nil {
		return nil, err
	}
	return obj, nil
}

// sendError puts err on the stream as an Error event. An error that already carries an API
// status (a 410 ResourceExpired, or a corrupt deleted object) keeps it: flattening everything
// to a 500 InternalError hides exactly the reason a client needs — whether to relist, or that
// data at rest is unreadable.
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

func (w *watcher) Stop() {
	w.cancel()
}

func (w *watcher) ResultChan() <-chan watch.Event {
	return w.resultCh
}
