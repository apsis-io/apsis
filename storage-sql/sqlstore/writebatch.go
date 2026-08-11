package sqlstore

import (
	"context"
	"database/sql"
	"sync"
)

// writeRequest is one caller's compare-and-swap write, queued for a
// writeBatcher to apply as part of some transaction alongside whatever
// other requests happen to be pending at the same time. ctx is the
// ORIGINAL caller's context, not the batch's — see writeBatcher.run.
type writeRequest struct {
	ctx       context.Context
	key       string
	value     []byte // nil for a delete
	expectRev uint64
	eventType string
	// ttl is nil if this write doesn't specify a lease at all (preserve
	// whatever's already there — see leaseUpdateParams in store.go),
	// non-nil to set it (0 clears any existing expiry). Unused for deletes.
	ttl *uint64
	// priority routes this request to the batcher's high-priority lane so a
	// latency-critical heartbeat write (a lease renewal — see isPriorityWrite
	// in store.go) drains ahead of bulk churn instead of queuing behind it.
	// This is what keeps leader-election lease renewals from missing their
	// deadline under a concurrent write burst (e.g. -p>=2 conformance load).
	priority bool
	resultCh chan writeResult // buffered, size 1

	// rev/err stage this request's own outcome during run, before delivery
	// on resultCh — only ever touched by the single goroutine executing
	// run for the batch this request is part of, never read cross-goroutine
	// except via resultCh itself, so this needs no synchronization of its
	// own.
	rev uint64
	err error
}

type writeResult struct {
	rev uint64
	err error
}

// maxWriteBatch caps how many requests one transaction applies before the
// leader hands control back to submit's caller for a fresh snapshot —
// bounds both transaction size and how long any single request can be
// stuck behind an unbounded pile-up under extreme load.
const maxWriteBatch = 256

// writeBatcher coalesces concurrent Store.write calls (across every
// resource type sharing this DB, since they all share the same single
// SQLite writer connection — see DB in sqlite.go) into fewer commits.
// SQLite allows exactly one writer at a time regardless of connection
// count, so under concurrent write load every write() call was previously
// queuing behind its own independent BeginTx/Commit cycle, each paying its
// own fsync; this groups whatever's concurrently pending into one
// transaction per commit instead. See doc.go and this package's tests for
// the incident (goroutines observed queued on BeginTx during a concurrent
// namespace-delete burst) that motivated this.
//
// There is deliberately no persistent background goroutine: whichever
// caller's request lands first in a not-yet-processing batch becomes a
// self-appointed "leader" that drives that batch's transaction to
// completion itself (see submit) — this needs no lifecycle management, so
// DB.Close() has nothing extra to do here.
type writeBatcher struct {
	write *sql.DB

	// observer, if set (WithObserver), receives an EventWrite per successfully
	// committed request — the store's per-write awareness hook. Called on the
	// batch's own goroutine, so it must be cheap (see Observer).
	observer Observer

	mu sync.Mutex
	// Two lanes, drained high-first by takeBatch: pendingHi holds
	// latency-critical heartbeat writes (lease renewals) so they never wait
	// behind a backlog of bulk churn in pending. Within a lane, order is FIFO.
	pendingHi    []*writeRequest
	pending      []*writeRequest
	leaderActive bool
}

// submit enqueues req. If a leader is already driving a batch, req just
// waits on its own resultCh for that (or a later) batch to reach it —
// submit returns immediately. Otherwise the calling goroutine becomes
// leader and does not return until every batch formed from pending
// requests (including any that arrive while it's working) has been
// resolved, i.e. until it observes pending truly empty.
func (b *writeBatcher) submit(req *writeRequest) {
	b.mu.Lock()
	if req.priority {
		b.pendingHi = append(b.pendingHi, req)
	} else {
		b.pending = append(b.pending, req)
	}
	if b.leaderActive {
		b.mu.Unlock()
		return
	}
	b.leaderActive = true
	b.mu.Unlock()

	for {
		batch := b.takeBatch()
		if batch == nil {
			return
		}
		b.run(batch)
	}
}

// takeBatch pops the next batch to run — the high-priority lane first, so a
// lease heartbeat never waits behind a backlog of bulk writes: at most one
// already-running batch (<= maxWriteBatch) can ever be ahead of it. Because the
// leader re-checks the lanes after every batch, a priority request that arrives
// mid-drain is served before any remaining bulk request. Clears leaderActive
// and returns nil once both lanes are empty (the leader's signal to stop).
func (b *writeBatcher) takeBatch() []*writeRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	lane := &b.pendingHi
	if len(*lane) == 0 {
		lane = &b.pending
	}
	n := len(*lane)
	if n == 0 {
		b.leaderActive = false
		return nil
	}
	if n > maxWriteBatch {
		n = maxWriteBatch
	}
	batch := (*lane)[:n]
	*lane = (*lane)[n:]
	return batch
}

// backlog reports how many write requests are queued across both lanes. The
// maintenance loop uses it to defer compaction/TTL-sweep/vacuum while writes are
// piling up (see maybeMaintain), so bulk maintenance — which runs on the same
// single write connection — never stalls the write path during a burst.
func (b *writeBatcher) backlog() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pendingHi) + len(b.pending)
}

// run applies batch as one transaction. Each request's own outcome
// (success, a CAS conflict, or a genuine error) is entirely its own —
// SQLite, unlike Postgres, doesn't require rolling back a transaction
// after an ordinary single-statement error, so one request failing never
// aborts or affects any other request sharing this transaction. Each
// request's own SQL work runs under its own caller-supplied context
// (req.ctx), not one shared across the batch — only actually beginning the
// transaction is unavoidably a shared/whole-batch operation, since that's
// not any single request's responsibility to own. The one genuinely
// whole-batch failure mode is Commit itself: a transaction either commits
// or it doesn't, so a commit failure supersedes every request's
// individually staged outcome, even ones whose own applyWrite call
// reported success.
func (b *writeBatcher) run(batch []*writeRequest) {
	tx, err := b.write.BeginTx(context.Background(), nil)
	if err != nil {
		deliverToAll(batch, err)
		return
	}

	stmts, err := prepareWriteStmts(context.Background(), tx)
	if err != nil {
		tx.Rollback()
		deliverToAll(batch, err)
		return
	}
	defer stmts.close()

	for _, req := range batch {
		req.rev, req.err = applyWrite(req.ctx, stmts, req.key, req.value, req.expectRev, req.eventType, req.ttl)
	}

	if err := tx.Commit(); err != nil {
		tx.Rollback()
		deliverToAll(batch, err)
		return
	}

	for _, req := range batch {
		if b.observer != nil && req.err == nil {
			b.observer(Event{Kind: EventWrite, Rev: req.rev, Key: req.key, Type: writeEventType(req)})
		}
		req.resultCh <- writeResult{rev: req.rev, err: req.err}
	}
}

// writeEventType maps a request to the CREATE/UPDATE/DELETE label surfaced in an
// EventWrite (mirrors applyWrite's own stored-type derivation).
func writeEventType(req *writeRequest) string {
	switch {
	case req.eventType == eventDelete:
		return eventDelete
	case req.expectRev == 0:
		return eventCreate
	default:
		return eventUpdate
	}
}

func deliverToAll(batch []*writeRequest, err error) {
	for _, req := range batch {
		req.resultCh <- writeResult{err: err}
	}
}

// writeStmts holds every statement applyWrite needs, prepared once per
// batch transaction and reused for every request in it instead of each
// call re-sending the same SQL text to be re-parsed/re-planned. Go's
// database/sql does not cache statements across separate Exec/QueryRow
// calls that happen to share query text, so for a large batch this is a
// real, measurable saving — with no change in behavior, since it's the
// exact same SQL, just prepared once.
type writeStmts struct {
	selectObject *sql.Stmt
	insertEvent  *sql.Stmt
	deleteEvent  *sql.Stmt // undoes insertEvent's row on a CAS conflict — see applyWrite

	// insertObjectIfAbsent/updateObjectIfMatch/deleteObjectIfMatch are the
	// CAS-conditioned writes applyWrite attempts optimistically (no
	// preliminary read) — each reports 0 rows affected on a conflict
	// instead of erroring, so a conflict is indistinguishable in shape
	// from success until RowsAffected is checked.
	insertObjectIfAbsent *sql.Stmt
	updateObjectIfMatch  *sql.Stmt
	// deleteObjectIfMatch uses RETURNING to hand back the pre-delete value in
	// the same statement that performs the CAS-conditioned delete — applyWrite
	// logs that value into the DELETE event so the tombstone is self-contained
	// (a watcher can deliver the Deleted event from it alone, without the key's
	// prior events-log history, which compaction may have removed).
	deleteObjectIfMatch *sql.Stmt

	// deleteObjectUnconditional backs applyWriteReadFirst's one edge case
	// only (see its comment) — everywhere else, the *IfMatch/*IfAbsent
	// statements above already encode the needed condition.
	deleteObjectUnconditional *sql.Stmt
}

func prepareWriteStmts(ctx context.Context, tx *sql.Tx) (*writeStmts, error) {
	w := &writeStmts{}
	var err error
	if w.selectObject, err = tx.PrepareContext(ctx, selectObjectQuery); err != nil {
		return nil, err
	}
	// created_at is set explicitly here (not left to the column's DEFAULT 0)
	// so compaction's time-window (maintenance.go) actually sees a real age
	// for every event; without it every row would look infinitely old and the
	// retention window would collapse to zero.
	if w.insertEvent, err = tx.PrepareContext(ctx, `INSERT INTO events (key, event_type, value, created_at) VALUES (?, ?, ?, unixepoch('now'))`); err != nil {
		return nil, err
	}
	if w.deleteEvent, err = tx.PrepareContext(ctx, `DELETE FROM events WHERE revision = ?`); err != nil {
		return nil, err
	}
	if w.insertObjectIfAbsent, err = tx.PrepareContext(ctx, `
		INSERT INTO objects (key, value, create_revision, mod_revision, version, lease_expires_at)
		VALUES (?, ?, ?, ?, 1, ?)
		ON CONFLICT(key) DO NOTHING
	`); err != nil {
		return nil, err
	}
	// lease_expires_at's CASE lets a caller that doesn't specify a lease at
	// all (leaseUpdateParams' specified=0 — GuaranteedUpdate's tryUpdate
	// returning a nil ttl, the common case for most updates) leave whatever
	// existing expiry is on the row untouched, rather than needing a
	// preliminary read to know what to preserve — see leaseUpdateParams.
	if w.updateObjectIfMatch, err = tx.PrepareContext(ctx, `
		UPDATE objects
		SET value = ?, mod_revision = ?, version = version + 1,
		    lease_expires_at = CASE WHEN ? = 1 THEN ? ELSE lease_expires_at END
		WHERE key = ? AND mod_revision = ?
	`); err != nil {
		return nil, err
	}
	if w.deleteObjectIfMatch, err = tx.PrepareContext(ctx, `DELETE FROM objects WHERE key = ? AND mod_revision = ? RETURNING value`); err != nil {
		return nil, err
	}
	if w.deleteObjectUnconditional, err = tx.PrepareContext(ctx, `DELETE FROM objects WHERE key = ?`); err != nil {
		return nil, err
	}
	return w, nil
}

// close releases every statement. Not strictly required — a Tx-scoped
// *sql.Stmt is automatically invalidated when its transaction commits or
// rolls back — but explicit is clearer than relying on that, and Close is
// always safe to call even after the transaction has already ended.
func (s *writeStmts) close() {
	s.selectObject.Close()
	s.insertEvent.Close()
	s.deleteEvent.Close()
	s.insertObjectIfAbsent.Close()
	s.updateObjectIfMatch.Close()
	s.deleteObjectIfMatch.Close()
	s.deleteObjectUnconditional.Close()
}

// readRowStmt is readRow's counterpart for a prepared SELECT (see
// writeStmts) — *sql.Stmt's QueryRowContext takes only args, no query
// string, so it can't satisfy the queryer interface readRow uses.
func readRowStmt(ctx context.Context, stmt *sql.Stmt, key string) (*row, error) {
	var r row
	err := stmt.QueryRowContext(ctx, key).Scan(&r.value, &r.createRev, &r.modRev, &r.version)
	return scanRowResult(r, err)
}
