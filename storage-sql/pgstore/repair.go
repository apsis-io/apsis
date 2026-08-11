package pgstore

import (
	"context"
	"fmt"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
)

// RepairReport summarises what RepairMissingBases rebuilt.
type RepairReport struct {
	Orphans    int // objects found with no surviving event at all
	Rebuilt    int // base rows written back
	Partitions int // events partitions re-created to hold them
	// Watermark is the compaction watermark at the time of the repair, and BelowWatermark
	// counts how many rebuilt bases sit at or below it. Those are the ones a pre-fix
	// compactor will destroy again — see the warning in RepairMissingBases' doc.
	Watermark      uint64
	BelowWatermark int
}

// RepairMissingBases rebuilds the per-key reconstruction base for every object whose event
// history is gone.
//
// It exists because of a real defect in an earlier pgstore: compaction reclaimed history by
// dropping whole events partitions whose revision range sat below the watermark, which took
// each key's latest surviving event with it. A key written once and then left alone across a
// partition boundary therefore ended up with NO event rows at all, while its object row
// stayed perfectly intact. Nothing about the cluster looks broken — reads, writes and watches
// from current all work — so the damage is silent and accumulates.
//
// What it costs, and why this is worth repairing rather than ignoring: the object's value at
// any past revision can no longer be reconstructed. A revision-pinned list (which is every
// paged list, since a continue token carries the revision its first page was read at) has no
// row to serve for that key and simply LEAVES IT OUT — a short list, with no error.
//
// The repair is exact, not a guess: objects carries the key, the current value, the revision
// it was last modified at, and its version, which is precisely the row compaction should have
// kept. Each base is reinserted at its own mod_revision, so revision numbering stays truthful
// — the reconstructed history says the object last changed when it actually did. Partitions
// that were dropped are re-created as needed to hold them.
//
// THE RESULT IS NOT DURABLE UNDER A PRE-FIX BUILD. The rebuilt bases necessarily sit below
// the compaction watermark — that is what made them reclaimable in the first place — so an
// apiserver still running the old drop-partition (or age-only) compaction will destroy them
// again within one compaction interval. Observed on a live cluster: 30138 bases rebuilt,
// gone again eight minutes later. Repair only sticks if the apiserver doing the compacting
// either has selective reclaim, or has compaction disabled for the duration
// (--storage-sqlite-compaction-interval=0, which turns the maintenance loop off on both
// backends). The report says how many bases are exposed to this so a caller can warn.
//
// Safe to re-run: it only ever touches keys that currently have zero events.
//
// OFFLINE-ish: it takes no locks beyond the inserts themselves and does not disturb live
// objects, but run it during a quiet period — a key written concurrently stops being an
// orphan, and will simply be skipped on the next pass.
func RepairMissingBases(ctx context.Context, db *DB) (RepairReport, error) {
	var rep RepairReport

	rows, err := db.pool.Query(ctx, storecore.MissingBasesSQL)
	if err != nil {
		return rep, fmt.Errorf("find objects with no surviving event: %w", err)
	}
	type orphan struct {
		key     string
		value   []byte
		modRev  uint64
		version uint64
	}
	var orphans []orphan
	for rows.Next() {
		var o orphan
		if err := rows.Scan(&o.key, &o.value, &o.modRev, &o.version); err != nil {
			rows.Close()
			return rep, fmt.Errorf("scan orphan: %w", err)
		}
		orphans = append(orphans, o)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return rep, fmt.Errorf("iterate orphans: %w", err)
	}
	rep.Orphans = len(orphans)
	if rep.Orphans == 0 {
		return rep, nil
	}
	if wm, err := readCompactRevision(ctx, db.pool); err == nil {
		rep.Watermark = wm
		for _, o := range orphans {
			if o.modRev <= wm {
				rep.BelowWatermark++
			}
		}
	}

	// The base rows land at their original revisions, which may fall in partitions that
	// compaction dropped outright.
	made := map[uint64]bool{}
	for _, o := range orphans {
		n := o.modRev / partitionSize
		if made[n] {
			continue
		}
		if err := createPartition(ctx, db.pool, n); err != nil {
			return rep, fmt.Errorf("re-create events partition %d: %w", n, err)
		}
		made[n] = true
		rep.Partitions++
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return rep, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	for _, o := range orphans {
		// event_type mirrors what the original write would have been: a key still on its
		// first version was a CREATE, anything else an UPDATE. created_at 0 marks it as
		// arbitrarily old, which is correct — it is history, and it is what compaction will
		// keep anyway (nothing newer for this key sits at or below the watermark).
		evType := labelUpdate
		if o.version <= 1 {
			evType = labelCreate
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (revision, key, event_type, value, created_at)
			OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, 0)
			ON CONFLICT (revision) DO NOTHING`,
			o.modRev, o.key, evType, o.value); err != nil {
			return rep, fmt.Errorf("rebuild base for %q at revision %d: %w", o.key, o.modRev, err)
		}
		rep.Rebuilt++
	}
	if err := tx.Commit(ctx); err != nil {
		return rep, err
	}
	return rep, nil
}

// CountMissingBases reports how many objects have lost their event history, without changing
// anything — the read-only form of the check RepairMissingBases acts on.
func CountMissingBases(ctx context.Context, db *DB) (int, error) {
	var n int
	err := db.pool.QueryRow(ctx, storecore.CountMissingBasesSQL).Scan(&n)
	return n, err
}
