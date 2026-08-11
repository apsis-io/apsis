package pgstore

import (
	"context"
	"fmt"
	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"time"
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
