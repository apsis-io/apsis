package t4store

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/t4db/t4"
)

// burnKey absorbs the writes that advance t4's revision counter during a migration. It sorts
// before every "/"-prefixed resource key and is never listed or watched under one, so it is
// invisible to every operation the apiserver performs — the same trick the genesis row uses.
const burnKey = "\x00t4store-migration-revision-burn"

// defaultBurnConcurrency is how many writers advance the revision counter in parallel.
//
// It is not a tuning nicety, it is the difference between a maintenance window and an outage.
// Every t4 write fsyncs the WAL before it is acknowledged (~1.5ms on btrfs), so a SEQUENTIAL
// burn runs at ~185 revisions/sec on real disk — a cluster with 3.2M revisions of history
// would take about five hours before a single object had been copied. t4's commit loop
// batches concurrent writers into one fsync, so parallelism converts that latency into
// throughput: 16 writers ~4.4k/s, 64 writers ~16.7k/s, taking the same burn to ~3 minutes.
//
// (Measure on the disk you will migrate on. The same burn on tmpfs runs at 83k/s sequentially
// because there is no fsync to wait for, which makes any tmpfs timing useless for planning.)
const defaultBurnConcurrency = 64

// MigrateReport summarises what a migration did, for the operator who has to decide whether
// the result looks right before pointing an apiserver at it.
type MigrateReport struct {
	SourceRevision  uint64 // the source's newest revision
	Objects         int    // live objects copied
	FinalRevision   uint64 // the target's revision once the copy finished
	RevisionsBurned uint64 // writes spent advancing the counter to SourceRevision
	Duration        time.Duration
}

// MigrateOptions tunes MigrateFromSQL.
type MigrateOptions struct {
	// Progress, if set, is called periodically during the revision burn (which is the long
	// part on a store with a lot of history) so a CLI can show it is not hung.
	Progress func(done, total uint64)
	// BurnConcurrency is how many parallel writers advance the revision counter; 0 uses
	// defaultBurnConcurrency. 1 forces the sequential path, which is fsync-bound and slow.
	BurnConcurrency int
	// Force allows migrating into a target that is not empty. Off by default: importing on
	// top of existing data mixes two stores' key spaces and revision lines.
	Force bool
	// SkipCompact leaves the burn history in place instead of compacting it away. Off by
	// default; see MigrateFromSQL for why compacting matters to CLIENTS, not just to disk.
	SkipCompact bool
}

// MigrateFromSQL copies a sqlstore (SQLite) or pgstore (Postgres) database into a freshly
// opened t4 node. Both sources are read through database/sql with identical SQL — the two
// backends share a schema — so the caller picks the driver and this stays driver-agnostic.
//
// OFFLINE: nothing may write to either side during the copy. Stop the apiserver, migrate,
// restart it with --storage-t4-datadir.
//
// What transfers, and what deliberately does not:
//
//   - Live objects, with their values byte-for-byte (same apiserver codec both sides) and
//     their TTL deadlines (the SQL backends' lease_expires_at is the same unix timestamp
//     t4store keeps in t4's native per-KV lease field).
//
//   - NOT the event history, and NOT per-object resource versions. t4 assigns revisions
//     itself; its API has no write-at-revision and no way to seed the counter, so an imported
//     object cannot keep the number it had. Every object therefore comes out with a NEW
//     resource version.
//
// The one thing that absolutely must hold is that revisions never go BACKWARDS: a client
// holding a resource version from the old store must not find the new store sitting below it,
// which is not a "clients relist" situation but a cluster that reports objects regressing in
// time. So before copying anything, the counter is advanced past the source's newest revision
// by writing to a sentinel key — measured at ~83k revisions/sec, i.e. seconds to minutes
// depending on how much history the source accumulated, not on how many objects it holds.
// Every imported object then lands strictly above every resource version any client can be
// holding.
//
// The burn is then compacted away, and that is for the clients' sake more than the disk's:
// it puts the compaction watermark above the entire old revision line, so a watch resuming
// from ANY pre-migration version is answered with an explicit 410 ResourceExpired and
// relists — precisely how a client survives an etcd compaction. Left uncompacted, that same
// watch attaches successfully to a range containing nothing but sentinel writes and sits
// there silently, looking healthy while never delivering anything.
func MigrateFromSQL(ctx context.Context, src *sql.DB, node *t4.Node, opts MigrateOptions) (MigrateReport, error) {
	start := time.Now()
	var rep MigrateReport

	if err := src.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rep.SourceRevision); err != nil {
		return rep, fmt.Errorf("read source max revision: %w", err)
	}
	if rep.SourceRevision == 0 {
		return rep, fmt.Errorf("source has no events — not a sqlstore/pgstore database, or it is empty")
	}

	if cur := uint64(node.CurrentRevision()); cur != 0 && !opts.Force {
		return rep, fmt.Errorf("target t4 node is not empty (revision %d); refusing to migrate into it without Force", cur)
	}

	// Advance one revision PAST the source's newest, not merely up to it. The extra
	// revision is what the compaction below is set to: it makes the whole of the old
	// revision line — including a client sitting exactly at the old head — expired, so
	// every client relists on the same rule instead of the one at the boundary silently
	// getting different treatment. It also means the first imported object's own creation
	// event survives that compaction, since it lands above the watermark rather than on it.
	target := rep.SourceRevision + 1
	burned, err := burnTo(ctx, node, target, opts)
	rep.RevisionsBurned = burned
	if err != nil {
		return rep, err
	}

	rows, err := src.QueryContext(ctx,
		`SELECT key, value, lease_expires_at FROM objects ORDER BY key`)
	if err != nil {
		return rep, fmt.Errorf("read source objects: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var value []byte
		var leaseExpiresAt sql.NullInt64
		if err := rows.Scan(&key, &value, &leaseExpiresAt); err != nil {
			return rep, fmt.Errorf("scan source object: %w", err)
		}
		var lease int64
		if leaseExpiresAt.Valid {
			lease = leaseExpiresAt.Int64
		}
		if _, err := node.Create(ctx, key, value, lease); err != nil {
			return rep, fmt.Errorf("import %q: %w", key, err)
		}
		rep.Objects++
	}
	if err := rows.Err(); err != nil {
		return rep, fmt.Errorf("iterate source objects: %w", err)
	}

	if !opts.SkipCompact {
		if err := node.Compact(ctx, int64(target)); err != nil {
			return rep, fmt.Errorf("compact migration burn history: %w", err)
		}
	}

	rep.FinalRevision = uint64(node.CurrentRevision())
	rep.Duration = time.Since(start)
	return rep, nil
}

// burnTo advances the node's revision counter to at least target, in parallel. Each writer
// owns a distinct sentinel key so they don't serialise on one key's version chain; all of
// them sort before every "/"-prefixed resource key and are invisible to every list and watch
// the apiserver performs.
//
// Overshooting by up to one revision per writer is fine and expected — the requirement is
// only that no imported object lands at or below a revision a client may already hold.
func burnTo(ctx context.Context, node *t4.Node, target uint64, opts MigrateOptions) (uint64, error) {
	workers := opts.BurnConcurrency
	if workers == 0 {
		workers = defaultBurnConcurrency
	}
	if workers < 1 {
		workers = 1
	}

	var burned atomic.Uint64
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			key := fmt.Sprintf("%s-%d", burnKey, w)
			for {
				cur := uint64(node.CurrentRevision())
				if cur >= target {
					return
				}
				if ctx.Err() != nil {
					return
				}
				if _, err := node.Put(ctx, key, nil, 0); err != nil {
					if ctx.Err() != nil {
						return // another worker already failed; this is the cancellation
					}
					errs <- fmt.Errorf("advancing revision counter (at %d of %d): %w", cur, target, err)
					cancel()
					return
				}
				n := burned.Add(1)
				if opts.Progress != nil && n%100_000 == 0 {
					opts.Progress(cur, target)
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return burned.Load(), err
	}
	return burned.Load(), nil
}
