package sqlstore

import (
	"context"
	"fmt"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
)

// RepairReport summarises what RepairMissingBases rebuilt.
type RepairReport struct {
	Orphans int // objects found with no surviving event at all
	Rebuilt int // base rows written back
	// Watermark is the compaction watermark at the time of the repair, and BelowWatermark
	// counts how many rebuilt bases sit at or below it — the ones a pre-fix compactor will
	// destroy again. See the warning in RepairMissingBases' doc.
	Watermark      uint64
	BelowWatermark int
}

// RepairMissingBases rebuilds the per-key reconstruction base for every object whose event
// history is gone — the sqlstore counterpart of the pgstore repair, for the same class of
// damage from a different cause.
//
// Here it was an age-only compaction: events older than the retention window were deleted
// outright, which took each key's latest surviving event with it. A key written once and then
// left alone for longer than the window lost its entire history while its object row stayed
// intact. 32f4dae0 fixed the compaction to keep those bases, but a store compacted by an
// earlier build still carries the damage — the fix stops it spreading, it cannot undo it.
//
// The cost is the same as in pgstore: the object's value at a past revision cannot be
// reconstructed, so a revision-pinned list (every paged list, since a continue token carries
// the revision its first page was read at) leaves the key out with no error.
//
// The repair is exact: objects has the key, the current value, the revision it was last
// modified at and its version — the row compaction should have kept. Each base goes back at
// its own mod_revision, so the rebuilt history says the object last changed when it did.
// THE RESULT IS NOT DURABLE UNDER A PRE-FIX BUILD. The rebuilt bases necessarily sit below
// the compaction watermark — that is what made them reclaimable — so an apiserver still
// running a pre-fix compactor will destroy them again within one compaction interval
// (observed on a live cluster: 30138 rebuilt, gone eight minutes later). Repair only sticks
// if the apiserver doing the compacting has the fixed compaction, or has compaction disabled
// for the duration (--storage-sqlite-compaction-interval=0 turns the maintenance loop off).
//
// Idempotent, and only ever touches keys that currently have zero events.
func (d *DB) RepairMissingBases(ctx context.Context) (RepairReport, error) {
	var rep RepairReport

	rows, err := d.read.QueryContext(ctx, storecore.MissingBasesSQL)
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
	if wm, err := readCompactRevision(ctx, d.read); err == nil {
		rep.Watermark = wm
		for _, o := range orphans {
			if o.modRev <= wm {
				rep.BelowWatermark++
			}
		}
	}

	tx, err := d.write.BeginTx(ctx, nil)
	if err != nil {
		return rep, err
	}
	defer tx.Rollback() //nolint:errcheck

	for _, o := range orphans {
		// A key still on its first version was a CREATE, anything else an UPDATE. created_at 0
		// marks it arbitrarily old, which is what it is — and compaction keeps it regardless,
		// since nothing newer for this key sits at or below the watermark.
		evType := eventUpdate
		if o.version <= 1 {
			evType = eventCreate
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (revision, key, event_type, value, created_at)
			VALUES (?, ?, ?, ?, 0)
			ON CONFLICT(revision) DO NOTHING`,
			o.modRev, o.key, evType, o.value); err != nil {
			return rep, fmt.Errorf("rebuild base for %q at revision %d: %w", o.key, o.modRev, err)
		}
		rep.Rebuilt++
	}
	if err := tx.Commit(); err != nil {
		return rep, err
	}
	return rep, nil
}

// CountMissingBases reports how many objects have lost their event history, changing nothing.
func (d *DB) CountMissingBases(ctx context.Context) (int, error) {
	var n int
	err := d.read.QueryRowContext(ctx, storecore.CountMissingBasesSQL).Scan(&n)
	return n, err
}
