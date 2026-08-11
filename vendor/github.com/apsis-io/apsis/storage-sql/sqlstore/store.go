package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/puzpuzpuz/xsync/v3"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
)

// eventPut/eventDelete are the caller-facing intent passed to write:
// "upsert" or "remove". What actually lands in the events table's
// event_type column is finer-grained (see eventCreate/eventUpdate below),
// so the watcher can tell creates from updates without a second lookup.
const (
	eventPut    = "PUT"
	eventDelete = "DELETE"

	eventCreate = "CREATE"
	eventUpdate = "UPDATE"
)

// Store implements storage.Interface against a SQLite database using the
// objects/events schema described in schema.go. See doc.go for the design
// this follows and its known limitations.
type Store struct {
	db            *sql.DB       // write pool: exactly one connection, see DB in sqlite.go
	readDB        *sql.DB       // read pool: several connections, doesn't queue behind db
	writeBatcher  *writeBatcher // coalesces concurrent write() calls; see writebatch.go
	codec         runtime.Codec
	versioner     storage.Versioner
	newFunc       func() runtime.Object
	newListFunc   func() runtime.Object
	prefix        string
	groupResource schema.GroupResource
	transformer   *storecore.SwappableTransformer

	// watchers backs RequestWatchProgress: every currently active watcher
	// registers itself here, so a progress request (see watch.go) can push
	// a bookmark to each one carrying the store's current revision,
	// independent of whether anything relevant to that watcher actually
	// changed. Concurrent-map rather than a mutex + plain map since this is
	// written on every Watch()/watcher-exit and read on every progress
	// request, from arbitrarily many goroutines at once.
	watchers *xsync.MapOf[*watcher, struct{}]

	// reader/writer are the shared read + write halves (Get/GetList and
	// Create/Delete/GuaranteedUpdate) — storecore.Reader/Writer over this Store as their
	// Read/WriteDriver (see reader.go). P4 §6.
	reader *storecore.Reader
	writer *storecore.Writer
}

// New returns a Store backed by db, which must already have the schema
// applied (see Setup). prefix scopes every key this Store will be asked
// about, mirroring how etcd3.New is given a resource-specific prefix like
// "/registry/pods".

// StoreOption configures a Store at construction.
type StoreOption func(*Store)

// WithTransformer sets the at-rest value transformer — kube-apiserver builds one per
// resource from --encryption-provider-config, and without it every value (Secrets included)
// is stored exactly as the codec produced it. Omit for identity.
func WithTransformer(t value.Transformer) StoreOption {
	return func(s *Store) { s.transformer.Set(t) }
}

func New(db *DB, codec runtime.Codec, newFunc, newListFunc func() runtime.Object, prefix string, groupResource schema.GroupResource, opts ...StoreOption) *Store {
	s := &Store{
		db:            db.write,
		readDB:        db.read,
		writeBatcher:  db.batcher,
		codec:         codec,
		versioner:     storage.APIObjectVersioner{},
		newFunc:       newFunc,
		newListFunc:   newListFunc,
		prefix:        prefix,
		groupResource: groupResource,
		watchers:      xsync.NewMapOf[*watcher, struct{}](),
		transformer:   storecore.NewSwappableTransformer(nil),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.reader = &storecore.Reader{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: groupResource, Driver: s, Transformer: s.transformer}
	s.writer = &storecore.Writer{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: groupResource, Driver: s, Transformer: s.transformer}
	return s
}
func (s *Store) Versioner() storage.Versioner { return s.versioner }

// SetTransformer swaps the at-rest value transformer, returning a function that restores the
// previous one. Safe against concurrent reads and writes — this is the hook an
// encryption-provider-config reload uses.
func (s *Store) SetTransformer(t value.Transformer) (restore func()) {
	return s.transformer.Set(t)
}

// row is a snapshot of one objects-table row.
type row struct {
	value     []byte
	createRev uint64
	modRev    uint64
	version   uint64
}

// queryer is satisfied by both *sql.DB and *sql.Tx, so read helpers can run
// either standalone or as part of a write transaction.
type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// selectObjectQuery is shared between readRow (ad hoc, one-off reads) and
// writeStmts (prepared once per batch transaction, see writebatch.go) so the
// two never drift apart.
const selectObjectQuery = `SELECT value, create_revision, mod_revision, version FROM objects WHERE key = ?`

func readRow(ctx context.Context, q queryer, key string) (*row, error) {
	var r row
	err := q.QueryRowContext(ctx, selectObjectQuery, key).Scan(&r.value, &r.createRev, &r.modRev, &r.version)
	return scanRowResult(r, err)
}

// scanRowResult centralizes readRow's "not found is nil, not an error"
// convention for both the ad hoc queryer path and the prepared-statement
// path (readRowStmt, writebatch.go), which scan into the same row shape but
// can't share the QueryRowContext call itself — *sql.Stmt's QueryRowContext
// takes only args, no query string, so it doesn't satisfy queryer.
func scanRowResult(r row, err error) (*row, error) {
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return &r, nil
}

// readEventAt reconstructs key's value as of atRevision from the events
// log: the most recent event for key at or before atRevision. Returns nil
// if the key didn't exist yet (no such event) or had been deleted by then.
func readEventAt(ctx context.Context, q queryer, key string, atRevision uint64) (*row, error) {
	var evType string
	var val []byte
	var rev uint64
	err := q.QueryRowContext(ctx,
		`SELECT revision, event_type, value FROM events WHERE key = ? AND revision <= ? ORDER BY revision DESC LIMIT 1`,
		key, atRevision,
	).Scan(&rev, &evType, &val)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	}
	if evType == eventDelete {
		return nil, nil
	}
	return &row{value: val, modRev: rev}, nil
}

// getListExactAt answers a single-key list pinned to ResourceVersionMatchExact
// from the events log; see the comment at its call site in GetList.

// write performs a compare-and-swap write of value at key: it applies only
// if the key's current mod_revision equals expectRev, or, when expectRev is
// 0, only if the key does not currently exist. On success it returns the
// new global revision (the events row's autoincrement id). On a CAS failure
// it returns *errRevisionConflict carrying whatever is actually there now.
//
// The actual work happens in applyWrite, run as part of some writeBatcher
// transaction alongside whatever other writes (across every resource type
// sharing this DB — see writeBatcher) happen to be concurrently pending;
// see writebatch.go for why and how. This just enqueues and waits.
func (s *Store) Write(ctx context.Context, key string, value []byte, expectRev uint64, eventType string, ttl *uint64) (uint64, error) {
	req := &writeRequest{
		ctx: ctx, key: key, value: value, expectRev: expectRev, eventType: eventType, ttl: ttl,
		priority: isPriorityWrite(key),
		resultCh: make(chan writeResult, 1),
	}
	s.writeBatcher.submit(req)
	select {
	case res := <-req.resultCh:
		return res.rev, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// isPriorityWrite reports whether a write is a latency-critical control-plane
// write that must not queue behind bulk churn on the single write connection:
//   - leases (coordination.k8s.io Lease — leader-election for the
//     controller-manager and scheduler, apiserver identity, kubelet node
//     heartbeats) and the apiserver endpoint masterleases: a missed lease
//     renewal under load drops the controller-manager's leadership.
//   - serviceaccounts: the controller-manager provisions a default
//     ServiceAccount into every new namespace, and pod admission (and
//     conformance BeforeEach) blocks until it exists; under parallel load that
//     provisioning write otherwise queues behind bulk churn and times out
//     ("wait for service account default … timed out"), independent of any lease
//     loss. It's low-volume, so the fast lane costs almost nothing.
//
// These jump the write queue (see writeRequest.priority). Matching by key
// segment is deliberately coarse; a rare false positive just grants some other
// write a fast lane, which is harmless.
func isPriorityWrite(key string) bool {
	return strings.Contains(key, "/leases/") ||
		strings.Contains(key, "/masterleases/") ||
		strings.Contains(key, "/serviceaccounts/")
}

// applyWrite is write's actual CAS-check-and-insert logic, operating on an
// already-open transaction's prepared statements rather than a raw *sql.Tx
// — see writeStmts and writeBatcher.run (writebatch.go).
//
// It's optimistic rather than read-then-write: for a create or update it
// attempts the CAS-conditioned objects write directly (an INSERT ...
// ON CONFLICT DO NOTHING for a create, or an UPDATE ... WHERE mod_revision = ?
// for an update) instead of a preliminary SELECT to check first (deletes take
// their own path, applyDelete). In the
// common case — no conflict, which is the overwhelming majority of real
// writes — this saves one statement per write entirely. The events row is
// still inserted first (needed to get the new revision via autoincrement
// before it can be written into objects), so a conflicting attempt has
// already provisionally consumed a revision by the time RowsAffected
// reveals the objects write didn't apply; that events row is then deleted
// again before this transaction ever commits (see deleteEvent below), so
// no external observer — a watcher, or currentRevision — ever sees a
// phantom event for a write that didn't actually happen. The burned
// revision number is never reused (events.revision is AUTOINCREMENT), just
// permanently skipped — a real, harmless gap, same as real etcd's own
// revision sequence has after any failed/compacted transaction; nothing in
// this codebase or the K8s API contract assumes revisions are dense.
// Only on that conflict path does this fall back to a SELECT, to build an
// accurate errRevisionConflict.current for the caller's retry loop.
func applyWrite(ctx context.Context, stmts *writeStmts, key string, value []byte, expectRev uint64, eventType string, ttl *uint64) (newRev uint64, err error) {
	if expectRev == 0 && eventType == eventDelete {
		// "Delete, but only if the key does NOT exist" can't be expressed
		// as a WHERE mod_revision = ? match (no real row ever has
		// mod_revision 0) the way create/update/delete-against-an-existing-
		// key can. Unreachable via any of this package's own callers today
		// — Delete always supplies a nonzero expectRev from a prior
		// confirmed read — but write() is a general-purpose primitive, so
		// this stays correct via the older, simpler read-first approach
		// rather than assuming it can't happen.
		return applyWriteReadFirst(ctx, stmts, key)
	}
	if eventType == eventDelete {
		return applyDelete(ctx, stmts, key, expectRev)
	}

	// The events table records CREATE/UPDATE rather than just PUT, so the
	// watcher (watch.go) can map straight to Added/Modified without a second
	// lookup. expectRev == 0 unambiguously means create here — every delete
	// was already routed away above.
	storedType := eventCreate
	if expectRev != 0 {
		storedType = eventUpdate
	}
	res, err := stmts.insertEvent.ExecContext(ctx, key, storedType, value)
	if err != nil {
		return 0, err
	}
	rev64, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	rev := uint64(rev64)

	var objRes sql.Result
	if expectRev == 0 {
		objRes, err = stmts.insertObjectIfAbsent.ExecContext(ctx, key, value, rev, rev, leaseExpiresAt(ttl))
	} else {
		specified, expiresAt := leaseUpdateParams(ttl)
		objRes, err = stmts.updateObjectIfMatch.ExecContext(ctx, value, rev, specified, expiresAt, key, expectRev)
	}
	if err != nil {
		return 0, err
	}
	if affected, err := objRes.RowsAffected(); err != nil {
		return 0, err
	} else if affected == 1 {
		return rev, nil
	}

	// Conflict: the events row this attempt provisionally consumed never
	// actually applied to any object — undo it before this transaction can
	// commit, then read the real current state to report accurately.
	if _, err := stmts.deleteEvent.ExecContext(ctx, rev); err != nil {
		return 0, err
	}
	cur, err := readRowStmt(ctx, stmts.selectObject, key)
	if err != nil {
		return 0, err
	}
	return 0, &storecore.Conflict{Current: rowToCore(cur)}
}

// applyDelete is applyWrite's delete path (expectRev != 0). Unlike the
// create/update path it removes the object row FIRST — via a
// DELETE ... RETURNING value that both checks the CAS (no matching row ->
// sql.ErrNoRows -> conflict) and hands back the value being removed — and only
// then logs a DELETE event carrying that value. That makes the tombstone
// self-contained: a watcher (watch.go classify) decodes the deleted object
// straight from the event, without chasing the key's earlier events-log
// history, which compaction (maintenance.go) is free to have reclaimed. It
// also means a delete, unlike the optimistic create/update path, never
// provisionally inserts an events row it might have to undo — the event is
// only ever written once the CAS has already succeeded.
func applyDelete(ctx context.Context, stmts *writeStmts, key string, expectRev uint64) (newRev uint64, err error) {
	var prevVal []byte
	err = stmts.deleteObjectIfMatch.QueryRowContext(ctx, key, expectRev).Scan(&prevVal)
	if errors.Is(err, sql.ErrNoRows) {
		cur, err := readRowStmt(ctx, stmts.selectObject, key)
		if err != nil {
			return 0, err
		}
		return 0, &storecore.Conflict{Current: rowToCore(cur)}
	}
	if err != nil {
		return 0, err
	}
	res, err := stmts.insertEvent.ExecContext(ctx, key, eventDelete, prevVal)
	if err != nil {
		return 0, err
	}
	rev64, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	return uint64(rev64), nil
}

// applyWriteReadFirst is applyWrite's fallback for the one CAS shape an
// optimistic conditioned write can't express — a delete expected to apply
// only if the key does NOT already exist (see applyWrite's comment) — so,
// unlike applyWrite, it only ever handles a delete.
func applyWriteReadFirst(ctx context.Context, stmts *writeStmts, key string) (newRev uint64, err error) {
	cur, err := readRowStmt(ctx, stmts.selectObject, key)
	if err != nil {
		return 0, err
	}
	if cur != nil {
		return 0, &storecore.Conflict{Current: rowToCore(cur)}
	}

	res, err := stmts.insertEvent.ExecContext(ctx, key, eventDelete, nil)
	if err != nil {
		return 0, err
	}
	rev64, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	rev := uint64(rev64)

	// cur == nil already confirms nothing exists at key, so this trivially
	// affects zero rows -- present only so the operation still reads back
	// consistently through the same code shape as a real delete.
	if _, err := stmts.deleteObjectUnconditional.ExecContext(ctx, key); err != nil {
		return 0, err
	}

	return rev, nil
}

// leaseExpiresAt computes the lease_expires_at value for a brand new
// object (the INSERT path — there's no existing lease to preserve, so
// unlike leaseUpdateParams there's nothing conditional here): nil (no
// expiry) if ttl is unset or explicitly 0, otherwise now+ttl. See
// maintenance.go's sweepExpiredObjects for what actually enforces this.
func leaseExpiresAt(ttl *uint64) any { return storecore.LeaseExpiresAt(ttl) }

// leaseUpdateParams computes the two bound parameters
// writeStmts.updateObjectIfMatch's CASE expression needs to decide whether
// to touch lease_expires_at at all: specified=0 means ttl is nil — this
// write didn't say anything about a lease (GuaranteedUpdate's tryUpdate
// returning a nil ttl, the common case for most updates) — so the SQL
// leaves whatever's already on the row alone, matching real etcd's own "no
// lease change" semantics for a write that doesn't specify one. specified=1
// means ttl was given explicitly (even if *ttl == 0, which clears any
// existing expiry) and expiresAt is what to set it to.
func leaseUpdateParams(ttl *uint64) (specified int, expiresAt any) {
	if ttl == nil {
		return 0, nil
	}
	return 1, leaseExpiresAt(ttl)
}

func (s *Store) currentRevision(ctx context.Context) (uint64, error) {
	var rev uint64
	err := s.readDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rev)
	return rev, err
}

// validateMinimumResourceVersion mirrors etcd3's own helper of the same
// name: minimumResourceVersion is a "not older than" constraint, so it's an
// error if it names a revision newer than anything this store has produced
// yet — the request is asking for data from the future.
func (s *Store) validateMinimumResourceVersion(ctx context.Context, minimumResourceVersion string) error {
	return s.reader.ValidateMinimumResourceVersion(ctx, minimumResourceVersion)
}

// decode reverses the at-rest transformer and the codec. The key authenticates the value,
// so it has to be the row's own key, not the watch prefix.
func (s *Store) decode(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	_, err := storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		Decode(ctx, key, data, rev, out)
	return err
}

// decodeDeleted is decode for the value a DELETE event carries: an unreadable one is a
// corrupt object being removed, which the watch stream reports as such.
func (s *Store) decodeDeleted(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	return storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		DecodeDeletedEvent(ctx, key, data, rev, out)
}

// currentState reads the live row for key and decodes it. If the key
// doesn't exist, it returns storage.NewKeyNotFoundError unless
// ignoreNotFound is set, in which case it returns a zero-value object with
// rev 0 (matching storage.Interface's documented Get/GuaranteedUpdate
// behavior). newObj constructs the object to decode into — callers with a
// concrete destination/out object (Delete, GuaranteedUpdate) should build
// one by reflection off it (see newObjectLike), matching etcd3's own
// getState/getCurrentState, rather than assume s.newFunc: some internal
// kube-apiserver callers (service IP/port allocators, endpoint-lease
// reconcilers) construct storage.Interface with newFunc/newListFunc left
// nil, since they only ever call Create/Delete/GuaranteedUpdate — never
// GetList/Watch, the only methods that actually need s.newFunc.

// initialState picks the starting point for a conditional operation's
// retry loop: the caller-supplied cached object if there is one (a
// suggestion only — the loop still verifies it against storage), or a
// fresh read otherwise.

// newObjectLike returns a constructor for fresh objects of the same
// concrete type as example, via reflection — exactly what etcd3's own
// getState/getCurrentState do (reflect.New(v.Type()) after
// conversion.EnforcePtr), rather than relying on a possibly-nil newFunc.

// newListItem returns a fresh, zero-value pointer to listItems' element
// type (e.g. *v1.Pod for a []v1.Pod items slice) via reflection — the
// GetList analog of newObjectLike, mirroring etcd3's own getNewItemFunc.
// Needed for the same reason: some internal kube-apiserver callers (the
// endpoint-lease reconciler's ListLeases) construct storage.Interface with
// newFunc/newListFunc left nil, since GetList — unlike Watch — always has a
// concretely-typed listObj to reflect off instead.

func (s *Store) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	return s.writer.Create(ctx, key, obj, out, ttl)
}
func (s *Store) Delete(
	ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, cachedExistingObject runtime.Object, opts storage.DeleteOptions,
) error {
	return s.writer.Delete(ctx, key, out, preconditions, validateDeletion, cachedExistingObject, opts)
}
func (s *Store) GuaranteedUpdate(
	ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object,
) error {
	return s.writer.GuaranteedUpdate(ctx, key, destination, ignoreNotFound, preconditions, tryUpdate, cachedExistingObject)
}
func (s *Store) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	return s.reader.Get(ctx, key, opts, out)
}

// prefixRangeEnd returns the smallest key that is not prefixed by prefix,
// the same range-end convention etcd's own client uses for prefix scans. It
// returns "" for the (practically unreachable, since keys are printable
// paths) case where prefix is empty or all 0xff bytes, meaning "no upper
// bound".
func prefixRangeEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return ""
}

// keyRangeSQL builds the WHERE clause and arguments selecting exactly the
// keys GetList/Stats need: a single exact key, or every key under a prefix.
func keyRangeSQL(prefix string, recursive bool) (whereClause string, args []any) {
	if !recursive {
		return "key = ?", []any{prefix}
	}
	if end := prefixRangeEnd(prefix); end != "" {
		return "key >= ? AND key < ?", []any{prefix, end}
	}
	return "key >= ?", []any{prefix}
}

// pagedKeyRangeSQL is keyRangeSQL's counterpart for a range scan that may
// resume partway through keyPrefix's range (GetList's continuation token,
// or its own internal chunk-growth loop — see GetList). The lower bound
// moves as paging advances (keyPrefix itself, or a later startKey), but the
// upper bound must always be derived from the ORIGINAL keyPrefix, never
// re-derived via prefixRangeEnd(startKey): a continuation startKey already
// carries a trailing "\x00" marking "resume strictly after here", and
// prefixRangeEnd of THAT would treat the marker itself as the prefix to
// match, producing a range that matches nothing — silently returning zero
// rows for every page after the first.
func pagedKeyRangeSQL(keyPrefix, startKey string, recursive bool) (whereClause string, args []any) {
	if !recursive {
		return "key = ?", []any{startKey}
	}
	if end := prefixRangeEnd(keyPrefix); end != "" {
		return "key >= ? AND key < ?", []any{startKey, end}
	}
	return "key >= ?", []any{startKey}
}

func (s *Store) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	return s.reader.GetList(ctx, key, opts, listObj)
}
func (s *Store) Stats(ctx context.Context) (storage.Stats, error) {
	where, args := keyRangeSQL(s.prefix, true)
	var count int64
	var avgSize sql.NullFloat64
	err := s.readDB.QueryRowContext(ctx,
		`SELECT COUNT(*), AVG(LENGTH(value)) FROM objects WHERE `+where, args...,
	).Scan(&count, &avgSize)
	if err != nil {
		return storage.Stats{}, err
	}
	return storage.Stats{ObjectCount: count, EstimatedAverageObjectSizeBytes: int64(avgSize.Float64)}, nil
}

func (s *Store) ReadinessCheck() error {
	return s.db.Ping()
}

// RequestWatchProgress pushes a Bookmark event carrying the store's current
// revision to every active, bookmark-capable watcher on this Store. This is
// what closes a real gap: sqlstore's revision counter is global across every
// resource type (matching real etcd's MVCC design), so a frequently-written
// resource (Pods, Leases, Events, ...) can push the store's current revision
// well ahead of what a rarely-written resource's own watchers have actually
// observed. The generic apiserver's Cacher relies on exactly this call
// (wired to storage.RequestWatchProgress) to bridge that gap when a
// watch-list request (SendInitialEvents) needs its cache to be at least as
// fresh as "now": without it, if the rarely-written resource stays quiet,
// the wait for its watch cache to reach a revision it can only learn about
// through a bookmark has nothing to make it terminate, and can block
// indefinitely (observed: kube-controller-manager's cluster-wide Secrets
// watch-list hanging forever on an otherwise idle sqlstore backend).
func (s *Store) RequestWatchProgress(ctx context.Context) error {
	rev, err := s.currentRevision(ctx)
	if err != nil {
		return err
	}
	s.watchers.Range(func(w *watcher, _ struct{}) bool {
		if !w.pred.AllowWatchBookmarks {
			return true
		}
		bookmark := s.newFunc()
		if err := s.versioner.UpdateObject(bookmark, rev); err != nil {
			return true // best-effort: one watcher's failure shouldn't skip the rest
		}
		select {
		case w.resultCh <- watch.Event{Type: watch.Bookmark, Object: bookmark}:
		default: // watcher's buffer is full; drop rather than block every other watcher
		}
		return true
	})
	return nil
}

func (s *Store) GetCurrentResourceVersion(ctx context.Context) (uint64, error) {
	return s.currentRevision(ctx)
}

// EnableResourceSizeEstimation is an optional metrics hook in etcd3; not
// implemented here yet.
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error { return nil }

// compactRevisionKey is the meta-table key under which compactEvents
// (maintenance.go) records the compaction watermark.
const compactRevisionKey = "compact_revision"

// readCompactRevision returns the stored compaction watermark: the highest
// revision that has been compacted away. An absent row (nothing ever
// compacted) reads as 0. It's stored explicitly rather than derived from the
// events table because, once compaction keeps a per-key reconstruction base
// (see compactEvents), the oldest surviving revision is some arbitrarily old
// idle key's base row, not the compaction boundary — MIN(revision) would
// wildly understate what's actually been compacted.
func readCompactRevision(ctx context.Context, q queryer) (uint64, error) {
	var v uint64
	err := q.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, compactRevisionKey).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

// writeCompactRevision persists the compaction watermark. Only compactEvents
// calls it, on the single write connection.
func writeCompactRevision(ctx context.Context, exec *sql.DB, v uint64) error {
	_, err := exec.ExecContext(ctx,
		`INSERT INTO meta (key, value) VALUES (?, ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`, compactRevisionKey, v)
	return err
}

// CompactRevision returns the newest revision that's been compacted away —
// the stored watermark (see maintenance.go's compactEvents), or 0 if nothing
// has ever been compacted. This is not just informational: the generic
// Cacher's own compactor polls it to trim its in-memory watch-cache history
// to match what this store can actually still serve.
func (s *Store) CompactRevision() int64 {
	c, err := readCompactRevision(context.Background(), s.readDB)
	if err != nil {
		return 0
	}
	return int64(c)
}

// checkNotCompacted returns an error satisfying apierrors.IsResourceExpired
// if requestedRev refers to a revision no longer available (at or below the
// compaction watermark — see maintenance.go's compactEvents) — the same error
// type real etcd3's own interpretWatchError/interpretListError return for
// etcdrpc.ErrCompacted, which is what lets client-go's Reflector recognize it
// and automatically relist instead of surfacing a hard failure to its caller.
// requestedRev == 0 (meaning "current", not a specific historical point)
// always passes.
func (s *Store) checkNotCompacted(ctx context.Context, requestedRev uint64) error {
	return s.reader.CheckNotCompacted(ctx, requestedRev)
}

// inconsistentContinueError mirrors the etcd3 store's handleCompactedErrorForPaging:
// when a paged list's continue-token revision has been compacted away, return a
// 410 ResourceExpired carrying an INCONSISTENT continue token (rv=-1, meaning
// "resume from the latest revision" — deliberately distinct from a bad rv=0
// token) in the error's ListMeta.Continue. The client resumes from current
// accepting inconsistency, or relists; ValidateListOptions maps that rv=-1 back
// to withRev==0 on the follow-up, which GetList already serves from current.
