package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"time"
)

// incrementalVacuumPages caps how many freelist pages one maintenance tick
// returns to the OS via PRAGMA incremental_vacuum, bounding how long that holds
// the single write connection. A var, not a const, so tests can shrink it.
var incrementalVacuumPages = 10000

// compactionBatchSize caps how many events rows one compaction round
// deletes before yielding the write connection and re-checking whether
// more remain — a first run against a database that's never been compacted
// before needs to reclaim potentially millions of rows without holding
// sqlstore's single write connection (and so every write in the system)
// for one uninterrupted multi-million-row DELETE.
// A var, not a const, so tests can shrink it temporarily to exercise
// multi-round chunking without needing thousands of real rows.
var compactionBatchSize = 5000

// startMaintenance starts the background loop backing WithCompactionInterval
// (sqlite.go) — see that function's doc comment for what it does and why.
// Runs until Close signals maintenanceStop.
func (d *DB) startMaintenance(interval time.Duration) {
	d.maintenanceStop = make(chan struct{})
	d.maintenanceDone = make(chan struct{})
	go d.maintenanceLoop(interval)
}

// maintenanceBacklogSkip is the queued-write count above which a maintenance
// tick is deferred: compaction, TTL sweep, and incremental_vacuum all run on the
// single write connection, so doing them during a write burst is exactly what
// stalls latency-critical lease heartbeats and costs the CP its leases. A var so
// tests can force the threshold.
var maintenanceBacklogSkip = 16

// maintenanceMaxConsecutiveSkips caps how many ticks in a row maybeMaintain may
// defer, so sustained write load can't starve maintenance forever — after this
// many skips it runs regardless of backlog.
const maintenanceMaxConsecutiveSkips = 12

func (d *DB) maintenanceLoop(interval time.Duration) {
	defer close(d.maintenanceDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	skips := 0
	for {
		select {
		case <-d.maintenanceStop:
			return
		case <-ticker.C:
			if d.maybeMaintain(context.Background(), interval, skips) {
				skips = 0
			} else {
				skips++
			}
		}
	}
}

// maybeMaintain runs one maintenance pass — compaction, TTL sweep, incremental
// vacuum — unless the write path is currently backlogged and it hasn't already
// deferred maintenanceMaxConsecutiveSkips ticks in a row. Deferring keeps this
// bulk work off the single write connection during a write burst so it doesn't
// stall lease heartbeats; the skip cap keeps sustained load from starving it.
// Returns whether it ran.
func (d *DB) maybeMaintain(ctx context.Context, interval time.Duration, consecutiveSkips int) (ran bool) {
	if consecutiveSkips < maintenanceMaxConsecutiveSkips && d.batcher.backlog() > maintenanceBacklogSkip {
		return false
	}
	d.compactEvents(ctx, interval)
	d.sweepExpiredObjects(ctx)
	d.incrementalVacuum(ctx)
	return true
}

// compactEvents advances the compaction watermark and physically reclaims the
// events rows it makes unavailable — the two halves of "compaction" done in
// the etcd/kine style rather than a naive delete-by-age.
//
// First it advances the watermark (store.go's compact_revision) to the highest
// revision old enough to compact — clamped strictly below the current MAX so
// an idle store stays watchable from its own current revision, and never moved
// backwards. Everything at or below the watermark becomes ResourceExpired to
// reads/watches (checkNotCompacted), which is what makes a lagging watcher
// RELIST cleanly rather than error on a row that's about to vanish. The
// watermark is persisted BEFORE any physical delete: a reader must never find
// a revision's rows gone while the watermark still claims it's available (the
// reverse — watermark ahead of deletion — is harmless, just a few extra
// relists for rows not yet reclaimed).
//
// Then it deletes, in chunks, every event at or below the watermark that is
// NOT some key's latest surviving state: a superseded event (a newer event for
// the same key exists at or below the watermark) or a DELETE tombstone (its
// key is gone, or was recreated by a later event that doesn't need this one).
// It deliberately KEEPS, for each key, its single latest non-tombstone event
// as a reconstruction base, so watch's previousObject (watch.go) and exact
// reads (readEventAt) still resolve a key that's been idle since before the
// window — the bug this whole change fixes was age-only compaction deleting
// exactly those base rows. The global MAX(revision) is always kept too, so
// currentRevision() never regresses (storage.APIObjectVersioner treats a
// regressed/zero revision as illegal — see Setup's genesis-row comment).
//
// Chunked rather than one DELETE, both to bound how long any single round
// holds the write connection and to make a large first-run backlog tractable.
// Runs directly against d.write, not through writeBatcher — this is bulk
// maintenance, not a per-key CAS write, and queuing behind writeBatcher's
// batches via Go's single-connection pool (like ReadinessCheck's Ping already
// does) is sufficient.
//
// Best-effort: any error just ends this tick early, to be retried (naturally
// resumable — the watermark is monotonic and the delete predicate is
// idempotent) on the next one. It's a background loop with no caller to return
// an error to, so failures are surfaced as an EventError to the observer (if
// one is registered, see WithObserver) and otherwise silently retried; a
// completed round emits an EventCompact with the rows reaped and new watermark.
func (d *DB) compactEvents(ctx context.Context, retentionWindow time.Duration) {
	boundary := time.Now().Add(-retentionWindow).Unix()

	var oldMax, maxRev uint64
	if err := d.write.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events WHERE created_at < ?`, boundary).Scan(&oldMax); err != nil {
		return
	}
	if oldMax == 0 {
		return // nothing old enough to compact yet
	}
	if err := d.write.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&maxRev); err != nil {
		return
	}
	storedC, err := readCompactRevision(ctx, d.write)
	if err != nil {
		return
	}
	newC, advance := storecore.NextCompactionWatermark(oldMax, maxRev, storedC)
	if !advance {
		return // nothing new to compact
	}
	if err := writeCompactRevision(ctx, d.write, newC); err != nil {
		d.emit(Event{Kind: EventError, Op: "compact", Err: err})
		return
	}

	var reaped int64
	for {
		res, err := d.write.ExecContext(ctx,
			`DELETE FROM events WHERE revision IN (`+storecore.CompactableEventsSQL("?", "?")+`)`,
			newC, newC, compactionBatchSize)
		if err != nil {
			d.emit(Event{Kind: EventError, Op: "compact", Err: err})
			return
		}
		n, err := res.RowsAffected()
		if err != nil {
			d.emit(Event{Kind: EventError, Op: "compact", Err: err})
			return
		}
		reaped += n
		if n == 0 {
			break
		}
	}
	d.emit(Event{Kind: EventCompact, Count: int(reaped), Watermark: newC})
}

// sweepExpiredObjects finds every object whose lease has expired and
// deletes each one through the same writeBatcher/applyWrite path a real
// client-initiated delete uses — see WithCompactionInterval's doc comment
// for why that matters (CAS-conditioned on each object's own current
// revision, so one that was concurrently renewed between the scan below
// and its delete attempt is never force-deleted, just skipped — correctly
// picked back up on a later tick if it's still actually expired then; goes
// through the real events log, so a live watcher genuinely sees a Deleted
// event, matching real etcd's active lease expiry rather than a
// lazily-filtered read).
func (d *DB) sweepExpiredObjects(ctx context.Context) {
	now := time.Now().Unix()
	rows, err := d.read.QueryContext(ctx,
		`SELECT key, mod_revision FROM objects WHERE lease_expires_at IS NOT NULL AND lease_expires_at < ?`, now)
	if err != nil {
		d.emit(Event{Kind: EventError, Op: "ttl-sweep", Err: err})
		return
	}
	type expiredObject struct {
		key string
		rev uint64
	}
	var candidates []expiredObject
	for rows.Next() {
		var e expiredObject
		if err := rows.Scan(&e.key, &e.rev); err != nil {
			rows.Close()
			return
		}
		candidates = append(candidates, e)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return
	}
	rows.Close()

	var expired int
	for _, c := range candidates {
		req := &writeRequest{
			ctx: ctx, key: c.key, expectRev: c.rev, eventType: eventDelete,
			resultCh: make(chan writeResult, 1),
		}
		d.batcher.submit(req)
		if res := <-req.resultCh; res.err == nil {
			expired++ // a conflict just means it was renewed/deleted meanwhile — expected, not counted
		}
	}
	if expired > 0 {
		d.emit(Event{Kind: EventTTLExpire, Count: expired})
	}
}

// ensureAutoVacuum makes sure the database is in auto_vacuum=incremental mode so
// the maintenance loop's incrementalVacuum can hand freed pages back to the OS.
// A brand-new DB is born incremental — Open sets it on the write DSN before
// Setup creates the schema — so in the common case this is a no-op costing one
// cheap PRAGMA read. A database created before auto_vacuum was set (a legacy
// none-mode file) can only change mode via a full VACUUM rebuild; this does that
// once, here at Open, which is the only safe place: the sole write connection is
// held, the read pool and Litestream replication aren't running yet, and nothing
// is served until Open returns. That makes auto_vacuum on-by-default for every
// database, new or legacy, with no manual conversion step. Reports whether it
// actually converted, so Open can log the one-time migration.
func ensureAutoVacuum(ctx context.Context, write *sql.DB) (converted bool, err error) {
	var mode int
	if err = write.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		return false, err
	}
	if mode == 2 { // 0=none, 1=full, 2=incremental — already on
		return false, nil
	}
	// Switch the mode, then VACUUM to rebuild the file in it. Both must run on
	// the same connection; the write pool is capped at one so sequential calls
	// already reuse it, but take an explicit Conn to keep that guarantee local.
	conn, err := write.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if _, err = conn.ExecContext(ctx, `PRAGMA auto_vacuum=incremental`); err != nil {
		return false, err
	}
	if _, err = conn.ExecContext(ctx, `VACUUM`); err != nil {
		return false, err
	}
	return true, nil
}

// incrementalVacuum returns up to incrementalVacuumPages freelist pages to the
// OS, shrinking the on-disk (or, for a RAM primary, in-RAM) file. This is what
// actually reclaims the space compaction/TTL frees: deleting rows only moves
// their pages to the freelist, and with SQLite's default auto_vacuum=none they
// stay there forever and the file grows unbounded. Open guarantees the DB is in
// auto_vacuum=incremental mode (new DBs via the write DSN, legacy none-mode files
// via ensureAutoVacuum's one-time conversion), so this pragma can always hand
// pages back.
//
// Bounded per tick so it never holds the write connection for a huge one-shot
// truncation, and — unlike a full VACUUM — it's WAL/Litestream-safe (it doesn't
// rewrite the whole database). Best-effort, same as the rest of the loop.
func (d *DB) incrementalVacuum(ctx context.Context) {
	var before, after int64
	if err := d.write.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&before); err != nil {
		return
	}
	if before == 0 {
		return
	}
	// The page count is an internal bound (incrementalVacuumPages), never
	// caller input, so interpolating it into the pragma is safe.
	if _, err := d.write.ExecContext(ctx, fmt.Sprintf(`PRAGMA incremental_vacuum(%d)`, incrementalVacuumPages)); err != nil {
		d.emit(Event{Kind: EventError, Op: "vacuum", Err: err})
		return
	}
	if err := d.write.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&after); err != nil {
		return
	}
	if reclaimed := before - after; reclaimed > 0 {
		d.emit(Event{Kind: EventVacuum, Count: int(reclaimed)})
	}
}
