package pgstore

import (
	"context"
	"errors"
	"fmt"
	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"strings"

	"github.com/jackc/pgx/v5"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"
)

// keyRangeWhere builds a key-range WHERE clause with placeholders starting at
// $base (so callers with leading params can offset it).
func keyRangeWhere(prefix string, recursive bool, base int) (where string, args []any) {
	if !recursive {
		return fmt.Sprintf("key = $%d", base), []any{prefix}
	}
	if end := prefixRangeEnd(prefix); end != "" {
		return fmt.Sprintf("key >= $%d AND key < $%d", base, base+1), []any{prefix, end}
	}
	return fmt.Sprintf("key >= $%d", base), []any{prefix}
}

// watcher implements watch.Interface (P1): it registers with the DB's shared
// logical-decoding reader (logrepl.go) for the live stream, and catches up on the
// gap between its start revision and the live stream from the events table.
type watcher struct {
	store     *Store
	prefix    string
	recursive bool
	pred      storage.SelectionPredicate
	since     uint64

	sendInitial  bool
	initialRev   uint64
	sendBookmark bool

	reader *logicalReader // shared logical-decoding reader (P1)
	sub    *liveSub       // this watcher's subscription to its fan-out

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

	if ctx.Err() != nil {
		go w.run()
		return w, nil
	}

	// Whether the live set replays first, and whether that replay closes with the
	// InitialEventsEnd bookmark, follows the shared storecore rule (etcd3's
	// areInitialEventsRequired) — NOT "was an RV given". sendInitialState overwrites
	// initialRev/since with the revision its snapshot was actually taken at.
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

func (w *watcher) run() {
	defer close(w.resultCh)
	defer w.store.watchers.Delete(w)
	defer func() {
		if w.reader != nil && w.sub != nil {
			w.reader.unsubscribe(w.sub)
		}
	}()

	if w.sendInitial {
		if err := w.sendInitialState(w.ctx); err != nil {
			if w.ctx.Err() != nil {
				return
			}
			w.sendError(err)
			return
		}
		if w.sendBookmark && !w.emitBookmark(w.initialRev) {
			return
		}
	}

	// Register with the shared reader BEFORE capturing the bridge revision, so no
	// event committing after the bridge is missed by the live stream.
	reader, err := w.store.db.ensureLogicalReader(w.ctx)
	if err != nil {
		if w.ctx.Err() == nil {
			w.sendError(err)
		}
		return
	}
	w.reader = reader
	w.sub = reader.subscribe()

	// And do not capture the bridge until the stream is ACTUALLY attached. Subscribing only
	// buys membership of the fan-out; it says nothing about whether PostgreSQL has begun
	// streaming, and until it has, "everything above the bridge arrives live" is false. A
	// reader is created on the first Watch and its connection can take a moment, or be
	// mid-reconnect when a later Watch finds it memoized — and an event committed in that
	// window belongs to neither mechanism: too late for the catch-up below, too early for the
	// stream. Seen live: an endpointslice written 13s after an apiserver start, 55s before
	// the stream attached, missing from every watch cache 27 hours later.
	if err := reader.waitStreaming(w.ctx, logreplConnectTimeout); err != nil {
		if w.ctx.Err() == nil {
			w.sendError(err)
		}
		return
	}

	bridgeRev, err := w.store.currentRevision(w.ctx)
	if err != nil {
		if w.ctx.Err() == nil {
			w.sendError(err)
		}
		return
	}

	// Catch up on the gap (since, bridgeRev] from the events table, then dedup the
	// live stream against the bridge.
	stopped, err := w.catchUp(bridgeRev)
	if err != nil {
		if w.ctx.Err() != nil {
			return
		}
		w.sendError(err)
		return
	}
	if stopped {
		return
	}
	if bridgeRev > w.since {
		w.since = bridgeRev
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case e := <-w.sub.ch:
			if w.sub.overflow.Load() {
				w.sendError(errWatchOverflow)
				return
			}
			if e.rev <= w.since {
				continue // covered by catch-up / already delivered
			}
			w.since = e.rev
			if !w.underPrefix(e.key) {
				continue
			}
			if stop := w.deliver(e.key, e.evType, e.value, e.rev); stop {
				return
			}
		}
	}
}

func (w *watcher) underPrefix(key string) bool {
	if w.recursive {
		return strings.HasPrefix(key, w.prefix)
	}
	return key == w.prefix
}

// catchUp delivers events in (since, bridgeRev] under the prefix from the events
// table — the bounded historical query that bridges the watcher's start revision
// to the live stream.
// It returns stop=true when the catch-up itself terminated the watcher (a decode/transform
// failure sends an Error event, which is terminal): the caller must NOT fall through to the
// live loop, or the stream stays open after an error that already ended it — a client reading
// until close would hang, and one that keeps reading would see events after the error.
func (w *watcher) catchUp(bridgeRev uint64) (stop bool, err error) {
	if bridgeRev <= w.since {
		return false, nil
	}
	where, args := keyRangeWhere(w.prefix, w.recursive, 3) // $1=since, $2=bridge
	args = append([]any{w.since, bridgeRev}, args...)
	// The catch-up is an immutable events-log range pinned to bridgeRev — a standby
	// caught up past bridgeRev serves it consistently (P5 replica-served watches, §2d/§2e).
	// This is the per-watcher read that scales with watcher count, so offloading it off
	// the primary is the real watch-read-scaling win.
	rows, qErr := w.store.db.readerFor(w.ctx, bridgeRev).Query(w.ctx,
		`SELECT revision, key, event_type, value FROM events WHERE revision > $1 AND revision <= $2 AND `+where+` ORDER BY revision`, args...)
	if qErr != nil {
		return false, qErr
	}
	type rawEvent struct {
		rev         uint64
		key, evType string
		val         []byte
	}
	var events []rawEvent
	for rows.Next() {
		var e rawEvent
		if err := rows.Scan(&e.rev, &e.key, &e.evType, &e.val); err != nil {
			rows.Close()
			return false, err
		}
		events = append(events, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	for _, e := range events {
		w.since = e.rev
		if w.deliver(e.key, e.evType, e.val, e.rev) {
			return true, nil
		}
	}
	return false, nil
}

// deliver classifies one event and sends it (if it should be delivered). Returns
// true if the watcher should stop (context canceled or a fatal classify error
// already reported).
func (w *watcher) deliver(key, evType string, value []byte, rev uint64) (stop bool) {
	eventType, obj, ok, err := w.classify(key, evType, value, rev)
	if err != nil {
		w.sendError(err)
		return true
	}
	if !ok {
		return false
	}
	select {
	case w.resultCh <- watch.Event{Type: eventType, Object: obj}:
		return false
	case <-w.ctx.Done():
		return true
	}
}

func (w *watcher) emitBookmark(rev uint64) (ok bool) {
	bookmark := w.store.newFunc()
	if err := w.store.versioner.UpdateObject(bookmark, rev); err != nil {
		w.sendError(err)
		return false
	}
	if err := storage.AnnotateInitialEventsEndBookmark(bookmark); err != nil {
		w.sendError(err)
		return false
	}
	select {
	case w.resultCh <- watch.Event{Type: watch.Bookmark, Object: bookmark}:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// sendInitialState replays the live set as synthetic ADDED events, and pins w.since to the
// revision that replay was actually taken at.
//
// The revision and the object rows come from ONE repeatable-read transaction, because "which
// revision does this replay correspond to" has to be answered by the same snapshot that
// produced the rows. Reading the revision separately leaves a window in which a write is
// included in the replay AND then re-delivered by the live stream as its own event — the
// client sees the same change twice, the second time as a MODIFIED whose prior state it
// never had. (The catch-up bridge in run() cannot paper over this: it replays events after
// `since`, so an unpinned snapshot ahead of `since` guarantees the overlap rather than
// avoiding it.)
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
// pool connection before returning — everything after this point can block on a consumer.
//
// The revision and the rows must come from ONE repeatable-read transaction or the replay is
// not a snapshot (a write landing between them is both replayed and re-delivered live). But
// that transaction must not still be open while events are pushed into resultCh: a client that
// stops reading would pin a pool connection for as long as it sulks, turning a slow watcher
// into a connection leak. Transaction, buffer, close, and only then send.
func (w *watcher) readInitialState(ctx context.Context) ([]initialRow, uint64, error) {
	tx, err := w.store.db.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // read-only: nothing to commit

	var snapshotRev uint64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&snapshotRev); err != nil {
		return nil, 0, err
	}

	where, args := keyRangeWhere(w.prefix, w.recursive, 1)
	rows, err := tx.Query(ctx,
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
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return buffered, snapshotRev, nil
}

func (w *watcher) classify(key, evType string, value []byte, rev uint64) (eventType watch.EventType, obj runtime.Object, deliver bool, err error) {
	if evType == labelDelete {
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

	if evType == labelCreate {
		return watch.Added, newObj, newMatches, nil
	}

	// labelUpdate: prior visibility decides ADDED vs MODIFIED vs visibility-losing
	// DELETED. If the predecessor was compacted away (dropped partition), degrade
	// to "newly visible" (ADDED if it matches now) rather than error.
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
	default:
		return "", nil, false, nil
	}
}

func (w *watcher) previousObject(key string, beforeRevision uint64) (runtime.Object, error) {
	var val []byte
	var rev uint64
	// An immutable events-log read strictly before beforeRevision — a standby caught up
	// past it serves it consistently (P5 replica-served watches).
	err := w.store.db.readerFor(w.ctx, beforeRevision).QueryRow(w.ctx,
		`SELECT revision, value FROM events WHERE key = $1 AND revision < $2 ORDER BY revision DESC LIMIT 1`,
		key, beforeRevision,
	).Scan(&rev, &val)
	if errors.Is(err, pgx.ErrNoRows) {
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

func (w *watcher) Stop() { w.cancel() }

func (w *watcher) ResultChan() <-chan watch.Event { return w.resultCh }
