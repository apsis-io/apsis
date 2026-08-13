// Package pgstore is a Postgres-backed implementation of
// k8s.io/apiserver/pkg/storage.Interface — the HA counterpart to the single-node
// SQLite sibling, sqlstore. See storage-sql/docs/postgres-ha-design.md.
//
// P0 (this stage): the dialect port — the storage.Interface surface against a
// single Postgres, no HA yet, run against the upstream conformance suite. Watch
// (logical decoding), Patroni HA, and replica read-scaling are later phases.
//
// It uses native pgx (pgxpool) — the binary wire protocol, and the same driver
// P1's logical-decoding watch (pglogrepl) needs.
package pgstore

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/klog/v2"
)

// DB wraps a pgx connection pool for pgstore. Postgres allows concurrent writers,
// but the storage model is deliberately single-writer: revision monotonicity for
// Watch requires writes to COMMIT in revision order, and the HA design (§0:
// Patroni is single-writer) carries sqlstore's single-writer model over unchanged.
// So every write transaction is serialized through writeMu (the analogue of
// sqlstore's single write connection); reads use the pool freely.
type DB struct {
	pool    *pgxpool.Pool
	dsn     string // kept for the logical-replication connection (watch, P1)
	writeMu sync.Mutex

	// maintenance loop lifecycle (StartMaintenance / Close); nil if not started.
	maintenanceStop chan struct{}
	maintenanceDone chan struct{}

	// logical-decoding watch reader (P1), started lazily on the first Watch.
	logreplMu sync.Mutex
	logrepl   *logicalReader
	// slotPreexisted is true when the logical slot already existed when the reader
	// started — i.e. it's managed externally (Patroni's permanent failover slot), so
	// Close must not drop it. Only a slot pgstore created itself is dropped.
	slotPreexisted bool

	// replica read-scaling (P3, design §2e): an optional pool that prefers standbys.
	// A read pinned to a floor revision N is served from a standby that has already
	// applied through N (revision-gated), else the primary. nil = primary-only reads.
	replica      *pgxpool.Pool
	replicaRevMu sync.Mutex
	replicaRev   uint64    // last-observed standby applied revision (monotonic → stale-low is safe)
	replicaRevAt time.Time // when replicaRev was sampled; refreshed past replicaRevTTL
}

// replicaRevTTL bounds how stale the cached standby applied-revision may be before a
// read re-samples it. A stale-LOW value only routes a replica-eligible read to the
// primary (never serves data older than requested), so a short TTL trades a little
// scaling for far fewer applied-rev round-trips.
const replicaRevTTL = 200 * time.Millisecond

// Option configures Open.
type Option func(*openConfig)

type openConfig struct {
	replicaReads bool
}

// WithReplicaReads enables revision-gated replica read-scaling (P3, design §2e): Open
// builds a second pool that prefers standbys, and reads pinned to a floor revision are
// served from a standby caught up past that revision. Off by default (v1 primary-only).
// The dsn must be a multi-host cluster DSN for this to reach standbys; with no standby
// available the replica pool falls back to the primary (a harmless no-op).
func WithReplicaReads() Option { return func(c *openConfig) { c.replicaReads = true } }

// openConnectTimeout bounds how long Open waits for Postgres to become reachable
// when the caller's context carries no deadline. It's sized for the cold-boot race:
// when the apiserver and Postgres run as sibling static pods, the apiserver can start
// before Postgres is accepting connections, so Open rides that out in-process (the
// apiserver waits instead of crash-looping via container restart). It's still bounded
// so a genuinely-misconfigured or truly-down database fails loudly rather than hanging
// startup forever.
const openConnectTimeout = 2 * time.Minute

// Open connects to the Postgres database at dsn (a pgx/libpq connection string or
// URL, e.g. "postgres://user:pass@host:5432/db?sslmode=disable") and applies the
// schema. The caller owns the returned DB's lifecycle via Close.
//
// Open waits (bounded) for Postgres to accept connections before giving up — see
// pingWithRetry — so cold-boot pod-start ordering doesn't require external
// sequencing.
func Open(ctx context.Context, dsn string, opts ...Option) (*DB, error) {
	var cfg openConfig
	for _, o := range opts {
		o(&cfg)
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pingWithRetry(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	if err := Setup(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}

	db := &DB{pool: pool, dsn: dsn}

	if cfg.replicaReads {
		replica, err := openReplicaPool(ctx, dsn)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("open replica pool: %w", err)
		}
		db.replica = replica
	}
	return db, nil
}

// openReplicaPool builds a pool that prefers standbys, from the same DSN but with
// target_session_attrs overridden to prefer-standby (so a read lands on a standby when
// one is available, and falls back to the primary otherwise — never failing a read).
func openReplicaPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	rcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	rcfg.ConnConfig.ValidateConnect = pgconn.ValidateConnectTargetSessionAttrsPreferStandby
	return pgxpool.NewWithConfig(ctx, rcfg)
}

// pingWithRetry blocks until pool.Ping succeeds, the caller's context is cancelled,
// or the wait bound elapses (the caller's own deadline if it set one, else
// openConnectTimeout). This turns the cold-boot "apiserver started before Postgres"
// race into a short in-process wait rather than a container crash-loop. The first
// failure and each subsequent still-waiting tick are logged so the wait is visible in
// the apiserver log.
func pingWithRetry(ctx context.Context, pool *pgxpool.Pool) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, openConnectTimeout)
		defer cancel()
	}
	const retryInterval = time.Second
	var lastErr error
	for attempt := 0; ; attempt++ {
		if lastErr = pool.Ping(ctx); lastErr == nil {
			if attempt > 0 {
				klog.Infof("pgstore: Postgres became reachable after %d attempt(s)", attempt+1)
			}
			return nil
		}
		if attempt == 0 {
			klog.Warningf("pgstore: Postgres not reachable yet, waiting: %v", lastErr)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("postgres not reachable: %w (last ping error: %v)", ctx.Err(), lastErr)
		case <-time.After(retryInterval):
		}
	}
}

// Close stops the maintenance loop (if running) and closes the connection pool.
// Ping reports whether the datastore can actually be reached. It backs the apiserver's
// storage readiness probe: without it /readyz can only say "this process is alive", which
// on 2026-08-13 returned 200 for four minutes while PostgreSQL refused every query with
// 57P03 during a shutdown that could not complete.
func (d *DB) Ping(ctx context.Context) error {
	return d.pool.Ping(ctx)
}

func (d *DB) Close() error {
	if d.maintenanceStop != nil {
		close(d.maintenanceStop)
		<-d.maintenanceDone
		d.maintenanceStop = nil
	}
	d.logreplMu.Lock()
	if d.logrepl != nil {
		d.logrepl.close() // stops the goroutine + closes the replication conn (releases the slot)
		d.logrepl = nil
		ctx := context.Background()
		// Drop the slot + publication so they don't linger holding WAL — but ONLY the
		// slot we created ourselves. If the slot pre-existed (Patroni's permanent
		// failover slot in HA), leave it: it's Patroni's to manage, and dropping it
		// would fight the failover-safe-watch mechanism. The slot only becomes inactive
		// once the backend notices the closed walsender, so retry a few times.
		// Best-effort — a crash (no Close) leaves our slot too, bounded by the server's
		// max_slot_wal_keep_size (design §2d).
		if !d.slotPreexisted {
			for i := 0; i < 5; i++ {
				if _, err := d.pool.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, logreplSlot); err == nil {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		// The publication is always pgstore's own (Patroni doesn't manage publications).
		_, _ = d.pool.Exec(ctx, fmt.Sprintf(`DROP PUBLICATION IF EXISTS %s`, logreplPublication))
	}
	d.logreplMu.Unlock()
	if d.replica != nil {
		d.replica.Close()
	}
	d.pool.Close()
	return nil
}
