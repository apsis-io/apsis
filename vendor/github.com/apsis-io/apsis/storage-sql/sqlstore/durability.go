package sqlstore

import (
	"context"
	"time"
)

// DurableRevision returns the highest revision known to be durably replicated
// to the on-disk replica (WithReplica). Revisions above it exist in the RAM
// primary but are not yet on the durable replica — the data-at-risk window that
// a hard crash (before the next sync) would lose. Returns 0 when no replica is
// configured, or when nothing has been confirmed durable yet.
//
// It is deliberately conservative: it only advances the frontier to a revision
// the replica has provably caught up to, so it never reports a revision as
// durable before it actually is — it may briefly lag the true frontier, never
// lead it.
func (d *DB) DurableRevision() uint64 {
	return d.durableRev.Load()
}

// startDurabilityTracker polls the embedded replica's sync status and advances
// durableRev whenever the replica has fully caught up, emitting an
// EventReplicaSync whenever the frontier (or the at-risk window) changes.
func (d *DB) startDurabilityTracker(interval time.Duration) {
	if interval <= 0 {
		interval = time.Second // matches Litestream's default sync cadence
	}
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond // floor: don't spin
	}
	d.durabilityStop = make(chan struct{})
	d.durabilityDone = make(chan struct{})
	go d.durabilityLoop(interval)
}

func (d *DB) durabilityLoop(interval time.Duration) {
	defer close(d.durabilityDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-d.durabilityStop:
			return
		case <-ticker.C:
			d.trackDurability(context.Background())
		}
	}
}

// syncDurable forces the replica to fully catch up, then advances the
// durability frontier immediately (rather than waiting for the next tracker
// tick). It makes the otherwise-async frontier deterministically observable —
// used by tests, and a building block for a future synchronous-durability write
// path (ack only once replicated). No-op without a replica.
func (d *DB) syncDurable(ctx context.Context) error {
	if d.repl == nil {
		return nil
	}
	if _, err := d.repl.store.SyncDB(ctx, d.repl.path, true); err != nil {
		return err
	}
	d.trackDurability(ctx)
	return nil
}

func (d *DB) trackDurability(ctx context.Context) {
	// Read the current revision, then force Litestream to STAGE the WAL, then
	// ask whether the replica is in sync — all three steps are load-bearing,
	// in that order. inSync compares the replica against Litestream's staged
	// (L0) position, not the live WAL: without the stage step in between,
	// commits from the last monitor interval are invisible to BOTH sides of
	// that comparison, so inSync answers true while cur (a live SQL read)
	// includes writes the replica does not have — and the frontier would
	// overstate durability, exactly what it must never do (caught by
	// TestReplicaRestoreAfterHardKill: a SIGKILL after such a promotion
	// restored fewer revisions than DurableRevision had promised). With the
	// stage forced after cur is read, the staged position provably covers
	// every commit up to cur, so inSync ⇒ the replica holds cur.
	var cur uint64
	if err := d.read.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&cur); err != nil {
		return
	}
	if err := d.repl.stage(ctx); err != nil {
		return // can't verify coverage of cur — conservatively don't advance
	}
	prev := d.durableRev.Load()
	if d.repl.inSync(ctx) {
		if cur > prev {
			d.durableRev.Store(cur)
			d.emit(Event{Kind: EventReplicaSync, DurableRev: cur, CurrentRev: cur, AtRisk: 0})
		}
		return
	}
	// Still catching up: surface the at-risk window without advancing the
	// frontier (only emit when there's actually a gap to report).
	if cur > prev {
		d.emit(Event{Kind: EventReplicaSync, DurableRev: prev, CurrentRev: cur, AtRisk: cur - prev})
	}
}
