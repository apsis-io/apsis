package pgstore

import (
	"context"
	"time"
)

// Replica read-scaling (P3, design §2e). Standbys lag the primary, so serving a read
// pinned to revision N from a standby at applied-rev < N would return data older than
// the caller asked for — violating the apiserver's consistency contract. The gate is
// exact and cheap: the revision IS a table row, so "the standby has revision N" ==
// "the standby's highest replayed events.revision is ≥ N". A read whose required floor
// revision is satisfied by a caught-up standby is served there; everything else (and
// all consistent/latest reads, floor 0) stays on the primary. Only floor-pinned reads
// route here — Get (NotOlderThan), the exact-at events read, and continue-token list
// pages — because pgstore's object list is not a strict MVCC snapshot, so a plain
// consistent list can't be split across nodes.

// replicaAppliedRev returns the standby's highest replayed events revision — its
// applied revision — cached for replicaRevTTL. The value is monotonic (a standby only
// advances), so a cached value is always ≤ the true current one: a stale read only
// routes a replica-eligible query to the primary (safe), never serves stale data. On a
// query error it returns the last-known value without advancing.
func (d *DB) replicaAppliedRev(ctx context.Context) uint64 {
	d.replicaRevMu.Lock()
	defer d.replicaRevMu.Unlock()
	if !d.replicaRevAt.IsZero() && time.Since(d.replicaRevAt) < replicaRevTTL {
		return d.replicaRev
	}
	var rev uint64
	if err := d.replica.QueryRow(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rev); err != nil {
		return d.replicaRev // keep last-known; don't advance on error
	}
	d.replicaRev = rev
	d.replicaRevAt = time.Now()
	return rev
}

// readerFor picks the pool for a read that needs data at least as new as requiredRev.
// requiredRev == 0 means "consistent / latest" and always uses the primary (a standby
// can't prove it's current without a primary round-trip). Otherwise, with replica reads
// enabled and a standby already applied through requiredRev, the standby serves it
// (read-scaling); if no standby has caught up yet, the primary does.
func (d *DB) readerFor(ctx context.Context, requiredRev uint64) queryer {
	if d.replica == nil || requiredRev == 0 {
		return d.pool
	}
	if d.replicaAppliedRev(ctx) >= requiredRev {
		return d.replica
	}
	return d.pool
}
