package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"github.com/jackc/pgx/v5"
	"k8s.io/klog/v2"
)

// StartMaintenance runs a background loop that, every interval, compacts old
// events history and sweeps TTL-expired objects (the P0 scope's compaction +
// lease-sweep — design §8). interval is both the tick cadence and compaction's
// retention window (mirroring etcd's --etcd-compaction-interval). Close stops it.
//
// Compaction reclaims selectively (keeping each key's reconstruction base) and then drops
// whatever partitions that emptied — see reclaimCompactedEvents for why it can't just drop
// by revision range.
func (d *DB) StartMaintenance(interval time.Duration) {
	d.maintenanceStop = make(chan struct{})
	d.maintenanceDone = make(chan struct{})
	go d.maintenanceLoop(interval)
}

func (d *DB) maintenanceLoop(interval time.Duration) {
	defer close(d.maintenanceDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-d.maintenanceStop:
			return
		case <-ticker.C:
			ctx := context.Background()
			_ = ensureUpcomingPartitions(ctx, d.pool) // stay ahead of the write frontier
			d.compactEvents(ctx, interval)
			// Before the sweep, so a repaired lease is retired on this same tick rather
			// than waiting for the next one.
			d.repairLegacyEventLeases(ctx)
			d.sweepExpiredObjects(ctx)
		}
	}
}

func writeCompactRevision(ctx context.Context, q queryer, rev uint64) error {
	_, err := q.Exec(ctx,
		`INSERT INTO meta (key, value) VALUES ($1, $2)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, compactRevisionKey, rev)
	return err
}

// compactEvents advances the compaction watermark (meta.compact_revision) to the
// highest revision older than the retention window — clamped strictly below the
// current MAX so an idle store stays watchable from "now" — persists it (BEFORE
// any physical reclaim, so a reader never finds rows gone while the watermark
// still claims them available), then drops whole events partitions that are
// entirely at/below it (dropCompactedPartitions). Best-effort: any error ends the
// tick, retried next (watermark monotonic, drops idempotent).
func (d *DB) compactEvents(ctx context.Context, retentionWindow time.Duration) {
	boundary := time.Now().Add(-retentionWindow).Unix()

	var oldMax, maxRev uint64
	if err := d.pool.QueryRow(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events WHERE created_at < $1`, boundary).Scan(&oldMax); err != nil {
		return
	}
	if oldMax == 0 {
		return // nothing old enough yet
	}
	if err := d.pool.QueryRow(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&maxRev); err != nil {
		return
	}
	storedC, err := readCompactRevision(ctx, d.pool)
	if err != nil {
		return
	}
	newC, advance := storecore.NextCompactionWatermark(oldMax, maxRev, storedC)
	if !advance {
		return
	}
	if err := writeCompactRevision(ctx, d.pool, newC); err != nil {
		return
	}

	d.reclaimCompactedEvents(ctx, newC)
}

// compactionBatchSize bounds one reclaim round, so a large first-run backlog doesn't hold a
// single statement (and its locks) open for the whole thing.
const compactionBatchSize = 5000

// SweepIntervalFor returns how often the lease sweep should run for a given TTL.
//
// THE POINT IS THAT LATENESS IS RELATIVE. An object with a 1h lease that dies 10 minutes
// late is 17% late and nobody notices; the same 10 minutes against a 1-minute lease is
// absurd, and against a 30-day lease it is pointless precision paid for on every tick. So
// the budget widens with the TTL rather than staying a fixed fraction of it:
//
//	TTL      sweep        lateness
//	1h       10m          ~17%
//	24h      1h           ~4%
//	7d       1d           ~14%
//	30d      7d           ~23%
//
// This is POLICY, not a derivation — the table is the specification and the buckets exist
// so the behaviour is legible and testable rather than emergent from an arithmetic that
// happens to fit. Clamped at both ends: never busier than once a minute (the sweep takes
// locks and writes tombstones), never lazier than weekly (an unbounded lease horizon should
// still get checked occasionally).
func SweepIntervalFor(ttl time.Duration) time.Duration {
	switch {
	case ttl <= 0:
		return time.Hour // no TTL in play: the due-check makes these ticks nearly free
	case ttl <= time.Hour:
		return max(ttl/6, time.Minute)
	case ttl <= 24*time.Hour:
		return time.Hour
	case ttl <= 7*24*time.Hour:
		return 24 * time.Hour
	default:
		return 7 * 24 * time.Hour
	}
}

// reclaimCompactedEvents removes the history at or below the watermark that nothing can
// still need, then drops any partition that this emptied.
//
// It no longer drops partitions purely because their revision range is compacted, which is
// what the earlier DROP-PARTITION-only compaction did. That was O(1) and cheap, but it took
// out every row in the range including each key's latest surviving event — the base that
// answers "what did this key look like at revision R" for a key idle since before the
// window. Losing those bases is what made a revision-pinned read quietly return an
// incomplete answer for exactly the keys that had just been updated, and left watch unable
// to tell an update from a create. Selective reclaim first, drop second: a partition whose
// rows are all superseded still empties out and still gets dropped for free; one holding a
// live base stays, and shrinks to roughly one row per still-idle key.
func (d *DB) reclaimCompactedEvents(ctx context.Context, watermark uint64) {
	for {
		tag, err := d.pool.Exec(ctx,
			`DELETE FROM events WHERE revision IN (`+storecore.CompactableEventsSQL("$1", "$2")+`)`,
			watermark, compactionBatchSize)
		if err != nil {
			return // best-effort: retried next tick (watermark monotonic, predicate idempotent)
		}
		if tag.RowsAffected() == 0 {
			break
		}
	}
	d.dropEmptyCompactedPartitions(ctx, watermark)
}

// dropEmptyCompactedPartitions drops every events partition that is both entirely at or
// below the watermark AND now empty — the O(1) reclaim of design §7.2, kept for the case it
// genuinely applies to (a partition of pure churn, every row superseded). A partition still
// holding a reconstruction base is left alone; emptiness, not revision range, is the test.
// The partition holding the watermark is never dropped: its still-uncompacted events, and
// the global MAX, live there. Best-effort.
func (d *DB) dropEmptyCompactedPartitions(ctx context.Context, watermark uint64) {
	rows, err := d.pool.Query(ctx, `
		SELECT c.relname FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.relname = 'events'`)
	if err != nil {
		return
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return
		}
		names = append(names, name)
	}
	rows.Close()
	if rows.Err() != nil {
		return
	}
	for _, name := range names {
		var n uint64
		if _, err := fmt.Sscanf(name, "events_p%d", &n); err != nil {
			continue
		}
		// Partition n spans [n*size, (n+1)*size); droppable iff its whole range is
		// <= watermark, i.e. its exclusive upper bound <= watermark+1.
		if (n+1)*partitionSize > watermark+1 {
			continue
		}
		var occupied bool
		if err := d.pool.QueryRow(ctx,
			fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM events_p%d)`, n)).Scan(&occupied); err != nil {
			continue
		}
		if !occupied {
			_, _ = d.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS events_p%d`, n))
		}
	}
}

// sweepExpiredObjects deletes every object whose lease has expired, through the
// events log (CAS-conditioned on each object's own mod_revision) so a concurrently
// renewed object is skipped rather than force-deleted, and a live watcher genuinely
// sees a Deleted event — matching etcd's active lease expiry. Ported from
// sqlstore.sweepExpiredObjects. Best-effort.
func (d *DB) sweepExpiredObjects(ctx context.Context) {
	now := time.Now().Unix()

	// DUE-CHECK FIRST, so the reaper paces itself off the TTLs actually in use instead of
	// off the tick. The longer the leases, the more ticks this returns on — a 24h event-ttl
	// means ~24h of ticks where the only cost is one index probe, and no configuration has
	// to be kept in sync with the TTL to make that true.
	//
	// It is an index probe rather than a scan only because of objects_lease_expiry_idx
	// (schema.go): the same partial predicate, so MIN is an index-min. Without it this was a
	// full Seq Scan — MEASURED at 30,228 rows filtered and 3,591 buffers to find 3 expiring
	// rows, on every tick.
	var due *int64
	if err := d.pool.QueryRow(ctx,
		`SELECT MIN(lease_expires_at) FROM objects WHERE lease_expires_at IS NOT NULL`).Scan(&due); err != nil {
		return
	}
	if due == nil || *due >= now {
		return // nothing carries a lease, or nothing has come due yet
	}

	rows, err := d.pool.Query(ctx,
		`SELECT key, mod_revision FROM objects WHERE lease_expires_at IS NOT NULL AND lease_expires_at < $1`, now)
	if err != nil {
		return
	}
	type expired struct {
		key string
		rev uint64
	}
	var candidates []expired
	for rows.Next() {
		var e expired
		if err := rows.Scan(&e.key, &e.rev); err != nil {
			rows.Close()
			return
		}
		candidates = append(candidates, e)
	}
	rows.Close()
	if rows.Err() != nil {
		return
	}
	for _, c := range candidates {
		_ = d.deleteThroughEvents(ctx, c.key, c.rev) // conflict = renewed/gone: skip
	}
}

// deleteThroughEvents removes key via the events log (insert a DELETE tombstone
// carrying the prior value, then delete the object row) iff its mod_revision
// still equals expectRev — the maintenance-path analogue of Store.write's delete
// branch, serialized through writeMu like every other write. A CAS mismatch is a
// no-op (nil), not an error (the object was renewed or already gone).
func (d *DB) deleteThroughEvents(ctx context.Context, key string, expectRev uint64) error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	cur, err := readRow(ctx, tx, key)
	if err != nil {
		return err
	}
	if cur == nil || cur.modRev != expectRev {
		return nil // renewed or gone
	}
	var rev uint64
	if err := tx.QueryRow(ctx,
		`INSERT INTO events (key, event_type, value, created_at)
		 VALUES ($1, 'DELETE', $2, EXTRACT(EPOCH FROM now())::bigint) RETURNING revision`,
		key, cur.value,
	).Scan(&rev); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM objects WHERE key = $1`, key); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// legacyEventLeaseKey records the high-water create_revision of the leaked Event objects
// this repair is allowed to touch, so it can never reach an Event written after the fix.
const legacyEventLeaseKey = "legacy_event_lease_max_rev"

// legacyEventLeaseBatch bounds one repair round. Each repaired row becomes a sweep
// deletion, and each deletion is a Deleted event every watcher sees — so this is a
// watch-traffic budget, not a SQL one, and it is deliberately far smaller than
// compactionBatchSize.
const legacyEventLeaseBatch = 200

// repairLegacyEventLeases gives a deadline to Event objects that were written without one,
// so the ordinary sweep can retire them.
//
// THE DEFECT: expiry is driven by lease_expires_at, and sweepExpiredObjects selects
// `WHERE lease_expires_at IS NOT NULL`. A NULL lease is not "expired long ago", it is "no
// deadline exists" — so an object written before the TTL was being persisted is IMMORTAL BY
// CONSTRUCTION, and no amount of sweeping can ever reach it. MEASURED on engix99:
// *** 29,579 of 29,580 Kubernetes Event objects had lease_expires_at IS NULL ***, create
// revisions 3,689 to 2,147,151, still being served by the Events API fifty days on. Every
// Event written since carries a correct lease and is retired on time.
//
// WHY BACKFILL A DEADLINE RATHER THAN DELETE THE ROWS: deleting in SQL makes rows vanish
// underneath live watchers, which is precisely the silent-divergence failure the watch
// layer exists to prevent. Setting a deadline routes them through deleteThroughEvents like
// any other expiry — CAS-conditioned on mod_revision, emitting a real Deleted event — so
// this reuses the tested path instead of adding a second, untested way to remove an object.
//
// WHY A HIGH-WATER MARK: "NULL lease" is a legitimate state — it is what a caller asking
// for no expiry gets. Pinning the repair to the revisions that existed when it FIRST RAN
// means that if anyone ever runs the apiserver with --event-ttl=0 on purpose, their Events
// are out of reach of this code forever. The repair can only ever shrink a fixed,
// already-existing population, and becomes a permanent no-op once it has.
func (d *DB) repairLegacyEventLeases(ctx context.Context) {
	var hw uint64
	err := d.pool.QueryRow(ctx, `SELECT value FROM meta WHERE key = $1`, legacyEventLeaseKey).Scan(&hw)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// First run: fix the population NOW, before any further writes can join it.
		if err := d.pool.QueryRow(ctx,
			`SELECT COALESCE(MAX(create_revision), 0) FROM objects
			  WHERE key LIKE '/events/%' AND lease_expires_at IS NULL`).Scan(&hw); err != nil {
			return
		}
		if _, err := d.pool.Exec(ctx,
			`INSERT INTO meta (key, value) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING`,
			legacyEventLeaseKey, hw); err != nil {
			return
		}
		if hw > 0 {
			klog.Warningf("pgstore: %d legacy Event object(s) were stored without a lease and "+
				"cannot expire; giving them a deadline up to revision %d so the sweep can retire "+
				"them (they will be deleted through the events log, %d per round)",
				d.countLegacyEventLeases(ctx, hw), hw, legacyEventLeaseBatch)
		}
	case err != nil:
		return
	}
	if hw == 0 {
		return // nothing to do, ever
	}

	tag, err := d.pool.Exec(ctx,
		`UPDATE objects SET lease_expires_at = $1
		  WHERE key IN (SELECT key FROM objects
		                 WHERE key LIKE '/events/%' AND lease_expires_at IS NULL
		                   AND create_revision <= $2
		                 LIMIT $3)`,
		time.Now().Unix(), hw, legacyEventLeaseBatch)
	if err != nil {
		return
	}
	if tag.RowsAffected() == 0 {
		// Done: park the watermark at 0 so this is a single meta read from here on.
		if _, err := d.pool.Exec(ctx,
			`UPDATE meta SET value = 0 WHERE key = $1`, legacyEventLeaseKey); err == nil {
			klog.Infof("pgstore: legacy Event lease repair complete; no unexpirable Event objects remain")
		}
	}
}

// countLegacyEventLeases is for the one-time log line above: reporting "29,579 objects" is
// what makes the warning actionable, and a count nobody reads is worth one query once.
func (d *DB) countLegacyEventLeases(ctx context.Context, hw uint64) int64 {
	var n int64
	_ = d.pool.QueryRow(ctx,
		`SELECT count(*) FROM objects
		  WHERE key LIKE '/events/%' AND lease_expires_at IS NULL AND create_revision <= $1`,
		hw).Scan(&n)
	return n
}
