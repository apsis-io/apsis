package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// commitNotifier lets watchers wake up immediately on a write instead of
// waiting out a poll interval, via modernc.org/sqlite's RegisterCommitHook.
// It's a single process-wide broadcaster rather than one per *sql.DB, since
// sqlite.RegisterConnectionHook is itself a package-level (driver-wide) hook
// with no clean way to scope it to a specific Store. That's fine: a watcher
// that wakes for a different Store's commit just re-runs its own scoped
// query, finds nothing new, and goes back to waiting — harmless, just a
// wasted no-op check.
type commitNotifier struct {
	mu sync.Mutex
	ch chan struct{}
}

func newCommitNotifier() *commitNotifier {
	return &commitNotifier{ch: make(chan struct{})}
}

// wait returns the current generation's channel; it closes (waking every
// watcher blocked on it) the next time broadcast is called.
func (n *commitNotifier) wait() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ch
}

func (n *commitNotifier) broadcast() {
	n.mu.Lock()
	defer n.mu.Unlock()
	close(n.ch)
	n.ch = make(chan struct{})
}

var globalCommitNotifier = newCommitNotifier()

// dsnParams are the per-connection SQLite settings Open applies, expressed
// driver-agnostically; the active driver's sqliteDSN (driver_modernc.go /
// driver_cgo.go) renders them into its own DSN syntax. busy_timeout and
// temp_store are always applied by sqliteDSN; these are the conditional ones.
type dsnParams struct {
	cacheSize   int    // PRAGMA cache_size; 0 leaves the driver default (not emitted)
	synchronous string // PRAGMA synchronous; "" leaves the default
	journalWAL  bool   // PRAGMA journal_mode=WAL (not for :memory:)
	autoVacuum  bool   // PRAGMA auto_vacuum=incremental (write/creator pool only)
	txImmediate bool   // BEGIN IMMEDIATE via the driver's _txlock (write pool only)
}

// DB wraps two connection pools onto the same SQLite database: write is a
// single-connection pool (see below for why), and read is a separate,
// higher-limit pool for Get/GetList. SQLite's WAL mode explicitly supports
// concurrent readers alongside a single writer, and splitting the two pools
// is what actually lets a Store use that: sharing one connection between
// reads and writes means a read queues up behind whatever's currently using
// that connection even when nothing about the read itself conflicts with it.
// This was observed for real: a burst of concurrent GuaranteedUpdate calls
// (Kubernetes' Event count/dedup update path generates exactly this kind of
// burst) serialized through the single connection, and a plain GetList
// (e.g. "kubectl get events") queued up behind them long enough to blow
// past the apiserver's request timeout. Splitting the pools doesn't weaken
// the CAS guarantee at all — write is untouched, still exactly one
// connection — it just stops reads from waiting on writers unnecessarily.
//
// For an ephemeral :memory: database, read and write point at the SAME
// *sql.DB: a second connection to ":memory:" is a separate, empty database
// unless using SQLite's shared-cache mode, and there's no real contention
// to relieve in a test anyway.
type DB struct {
	write   *sql.DB
	read    *sql.DB
	batcher *writeBatcher

	// maintenanceStop/maintenanceDone are nil unless WithCompactionInterval
	// was set — the one background goroutine this package runs persistently
	// (unlike writeBatcher, which deliberately has none — see its own
	// comment), so it's the one thing Close needs to shut down cleanly
	// before closing the pools out from under it. See maintenance.go.
	maintenanceStop chan struct{}
	maintenanceDone chan struct{}

	// observer/logger are the optional observability hooks (WithObserver /
	// WithLogger): observer receives structured domain Events (events.go);
	// logger is handed to the embedded Litestream replica so its own logs join
	// the same structured stream. Both nil by default — sqlstore stays silent
	// unless asked, matching its long-standing no-dependency posture.
	observer Observer
	logger   *slog.Logger

	// repl and the durability tracker exist only when WithReplica is set: repl
	// is the embedded Litestream replica (replicate.go); durableRev is the
	// highest revision known durably replicated (see DurableRevision), advanced
	// by the tracker goroutine that Close shuts down via durabilityStop.
	repl           *replicator
	durableRev     atomic.Uint64
	durabilityStop chan struct{}
	durabilityDone chan struct{}
}

// Close stops the background loops (maintenance, durability tracker), flushes
// and stops the embedded replica (if any) — so a graceful shutdown loses
// nothing — and closes both of DB's connection pools.
// Ping reports whether the datastore can actually be reached — the READ pool, since that is
// what a serving apiserver depends on and what a lost file or a corrupt page breaks first.
// It backs the storage readiness probe; without one, /readyz can only say "this process is
// alive", which is what let a four-minute datastore outage report 200 throughout on
// 2026-08-13 (that was pgstore, but the seam was missing for both).
func (d *DB) Ping(ctx context.Context) error {
	return d.read.PingContext(ctx)
}

func (d *DB) Close() error {
	if d.maintenanceStop != nil {
		close(d.maintenanceStop)
		<-d.maintenanceDone
	}
	if d.durabilityStop != nil {
		close(d.durabilityStop)
		<-d.durabilityDone
	}
	// Close our own SQLite pools BEFORE stopping the embedded replica: closing
	// Litestream while these connections are still open deadlocks on SQLite's
	// per-process locks (per Litestream's go-library guide). Litestream keeps
	// its own separate connection, so it can still do its final graceful sync
	// after ours are gone. See replicator.close.
	err := d.write.Close()
	if d.read != d.write {
		if rerr := d.read.Close(); err == nil {
			err = rerr
		}
	}
	if d.repl != nil {
		if rerr := d.repl.close(context.Background()); err == nil {
			err = rerr
		}
	}
	return err
}

// openConfig holds Open's optional settings; see Option.
type openConfig struct {
	synchronous         string
	cacheSize           int
	compactionInterval  time.Duration
	logger              *slog.Logger
	observer            Observer
	replicaURL          string
	replicaSyncInterval time.Duration
}

// defaultCacheSize is PRAGMA cache_size's default: -64000 = 64 MiB per
// connection (negative = KiB, positive = pages). Chosen for read latency (hot
// objects/events b-tree pages resident for GET/LIST); override per node with
// WithCacheSize where memory is tight (the cache is per-connection, so the read
// pool multiplies it — see Open). See storage-sql/docs on the memory budget.
const defaultCacheSize = -64000

// Option configures Open. See WithSynchronous.
type Option func(*openConfig)

// WithSynchronous sets PRAGMA synchronous on the write connection (e.g.
// "NORMAL", "FULL", "OFF" — see https://www.sqlite.org/pragma.html#pragma_synchronous).
// Leaving this unset keeps SQLite's own default (FULL), which fsyncs on
// every commit and never loses a committed write, even to an OS crash or
// power loss. "NORMAL" is meaningfully cheaper per commit (WAL mode only
// fsyncs at checkpoints, not every commit) at a real but narrow cost: an OS
// crash or power loss — not an ordinary process crash, which NORMAL still
// protects against — could lose the most recent commit(s). Group-commit
// batching (writebatch.go) already reduces commit frequency under
// concurrent load without this trade-off; this exists as an explicit,
// separate opt-in for anyone who wants the further reduction and accepts
// the risk, not a default.
func WithSynchronous(mode string) Option {
	return func(c *openConfig) { c.synchronous = mode }
}

// WithCacheSize overrides PRAGMA cache_size (defaultCacheSize = -64000 = 64 MiB
// per connection; negative = KiB, positive = number of pages). The cache is
// PER CONNECTION, so the read pool (SetMaxOpenConns, see Open) multiplies the
// resident ceiling — e.g. -64000 across 1 write + 4 read conns can charge up to
// ~320 MiB to the process's memory cgroup, on top of a tmpfs primary's own
// residency. Dial it DOWN on memory-constrained nodes (e.g. WithCacheSize(-16000)
// = 16 MiB/conn, ~80 MiB ceiling) to stay under a tight apiserver memcg limit
// and avoid OOM; dial it up where RAM is plentiful and read latency matters.
func WithCacheSize(kib int) Option {
	return func(c *openConfig) { c.cacheSize = kib }
}

// WithCompactionInterval enables the background maintenance loop (see
// maintenance.go) that both compacts old events-table history and expires
// TTL'd objects (e.g. corev1 Events, via --event-ttl) — unset (the
// library-level default), neither ever happens and both tables grow
// unboundedly forever, which is what this option exists to fix. interval is
// both the tick cadence and, for compaction, the de facto retention window
// (mirrors how real etcd's own --etcd-compaction-interval cadence doubles
// as its retention window) — 5 minutes is a reasonable default for a real
// deployment, matching etcd's own default exactly.
func WithCompactionInterval(interval time.Duration) Option {
	return func(c *openConfig) { c.compactionInterval = interval }
}

// WithObserver registers an Observer to receive sqlstore's structured domain
// Events (writes, compaction, TTL expiry, restore, replica-sync — see
// events.go), the way to be aware of what the store is doing at runtime. Unset,
// no events are emitted. The Observer is called synchronously on the emitting
// goroutine, so it must be cheap and non-blocking. See SlogObserver for a
// ready-made logging adapter.
func WithObserver(o Observer) Option {
	return func(c *openConfig) { c.observer = o }
}

// WithLogger sets the slog.Logger used for internal logging and, importantly,
// handed to the embedded Litestream replica (WithReplica) so its own logs join
// the same structured stream instead of Litestream's global default. Unset,
// Litestream logs to the global slog default and sqlstore itself stays silent
// (use WithObserver for sqlstore's own events).
func WithLogger(l *slog.Logger) Option {
	return func(c *openConfig) { c.logger = l }
}

// WithReplica enables an embedded Litestream replica that continuously ships
// this (file-backed) store's WAL to a durable replica at url (only file://<dir>
// is supported today), and — on startup, before opening the DB — restores the
// primary from that replica if it's missing or fails an integrity check (a
// corrupt primary is moved aside for forensics, never silently discarded; see
// restoreIfMissing). This is what lets the primary DB
// live on tmpfs (RAM) for write speed while remaining crash-restorable: on a
// reboot the RAM primary is gone, and Open transparently restores it from the
// disk replica. Litestream runs in-process (no sidecar). syncInterval bounds
// the crash loss window — how far the durable replica may lag the RAM primary
// (writes newer than the last sync are lost on a hard crash); <=0 uses
// Litestream's 1s default. Ignored for an ephemeral (:memory:) store. See
// DurableRevision for observing the durability frontier.
func WithReplica(url string, syncInterval time.Duration) Option {
	return func(c *openConfig) {
		c.replicaURL = url
		c.replicaSyncInterval = syncInterval
	}
}

// Open opens a SQLite database at path (use ":memory:" for an ephemeral
// store) and applies the schema. _txlock=immediate on the write pool makes
// every write transaction grab SQLite's write lock up front rather than on
// first write, which is what gives our compare-and-swap writes (see write
// in store.go) the same "exactly one writer resolves this key's CAS at a
// time" guarantee Raft gives etcd, just scoped to a single process instead
// of a cluster.
func Open(ctx context.Context, path string, opts ...Option) (*DB, error) {
	cfg := openConfig{cacheSize: defaultCacheSize}
	for _, opt := range opts {
		opt(&cfg)
	}

	registerSQLiteDriver()
	target := path
	ephemeral := target == ":memory:"
	if !ephemeral {
		target = "file:" + url.PathEscape(path)
	}
	// Per-connection SQLite settings shared by both pools (the active driver's
	// sqliteDSN renders them — see driver_modernc.go / driver_cgo.go). A
	// per-connection page cache (cfg.cacheSize; default -64000 = 64 MiB, negative =
	// KiB) keeps the objects/events b-tree pages GET and LIST walk resident, and
	// temp_store=MEMORY (applied by sqliteDSN) keeps GetList's ORDER BY sorts off
	// disk — both target read latency. The cache is per-connection, so the read
	// pool (SetMaxOpenConns below) multiplies the ceiling; configurable via
	// WithCacheSize precisely so memory-constrained nodes stay under a tight
	// apiserver memcg limit. WAL (not for :memory:) lets litestream / the sqlite3
	// CLI / our own read pool read while the single writer holds its lock.
	base := dsnParams{cacheSize: cfg.cacheSize, synchronous: cfg.synchronous, journalWAL: !ephemeral}

	// The embedded litestream replica is only correct on the modernc build:
	// litestream uses the modernc driver internally, so under the cgo (C SQLite)
	// build litestream's WAL view can lag this app's committed writes and the
	// durability frontier would over-report (promise more durable than the replica
	// holds — a silent data-loss risk). Fail fast rather than silently risk data.
	if cfg.replicaURL != "" && !ephemeral && !driverSupportsReplica {
		return nil, errors.New("sqlstore: WithReplica (embedded litestream) is not supported on the cgo build " +
			"(-tags cgosqlite): litestream uses the modernc driver and mixing SQLite implementations breaks the " +
			"durability frontier; build without -tags cgosqlite for replica durability")
	}

	// Restore-on-boot: with a replica configured, if the primary DB file is
	// gone (a tmpfs primary wiped by reboot) or corrupt (quick_check fails)
	// reconstruct it from the durable replica before opening it. Must run
	// before any connection touches the file — the first use would otherwise
	// create an empty DB, or start replicating corrupt pages toward the good
	// replica. See WithReplica and restoreIfMissing.
	var restored bool
	if cfg.replicaURL != "" && !ephemeral {
		var rerr error
		if restored, rerr = restoreIfMissing(ctx, path, cfg.replicaURL, cfg.logger); rerr != nil {
			return nil, rerr
		}
	}

	// auto_vacuum=incremental is set ONLY on the write connection (which creates
	// the DB): so freed pages (compaction reaping events, TTL sweeps, delete
	// churn) can be returned to the OS by the maintenance loop's periodic
	// incremental_vacuum, rather than sitting on the freelist forever under
	// SQLite's default auto_vacuum=none and growing the file unbounded (observed
	// live: 98% free-page bloat, a 1.6GB file for ~30MB of data — and for a RAM
	// primary that bloat is in RAM). It must NOT go on the read pool's DSN:
	// PRAGMA auto_vacuum on a read connection's open would take a lock and, if a
	// writer is mid-transaction, block behind it — making reads queue behind
	// writes, defeating the whole point of the split pools. It only takes effect
	// on a brand-new DB (auto_vacuum can't change on a populated one without a
	// full VACUUM; a legacy none-mode DB is converted once by ensureAutoVacuum
	// just after Setup below, so auto_vacuum is on by default for every DB), and
	// unlike a full VACUUM, incremental_vacuum is WAL/Litestream-compatible.
	writeParams := base
	writeParams.autoVacuum = true // creator pool only — see the comment above
	writeParams.txImmediate = true
	write, err := sql.Open(sqliteDriverName, sqliteDSN(target, writeParams))
	if err != nil {
		return nil, err
	}
	// SQLite allows only one writer at a time regardless of connection
	// count; capping the pool avoids connections queuing behind SQLITE_BUSY
	// under concurrent writers instead of behind busy_timeout as intended.
	write.SetMaxOpenConns(1)

	if err := Setup(ctx, write); err != nil {
		write.Close()
		return nil, err
	}
	// A brand-new DB is already auto_vacuum=incremental (write DSN above); a
	// legacy none-mode file is converted once here — the only safe window to
	// VACUUM (sole connection, before the read pool and Litestream start).
	if converted, verr := ensureAutoVacuum(ctx, write); verr != nil {
		write.Close()
		return nil, verr
	} else if converted && cfg.logger != nil {
		cfg.logger.Info("sqlstore: converted database to auto_vacuum=incremental (one-time)")
	}
	batcher := &writeBatcher{write: write}

	read := write
	if !ephemeral {
		read, err = sql.Open(sqliteDriverName, sqliteDSN(target, base))
		if err != nil {
			write.Close()
			return nil, err
		}
		// Several concurrent readers are fine under WAL; this just needs to
		// be more than 1 so reads stop competing with the write pool's own
		// single connection. Not tied to any particular expected
		// concurrency level.
		read.SetMaxOpenConns(4)
	}

	db := &DB{write: write, read: read, batcher: batcher, observer: cfg.observer, logger: cfg.logger}
	batcher.observer = cfg.observer

	if restored {
		var rev uint64
		_ = db.read.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rev)
		db.durableRev.Store(rev) // everything restored from the replica is durable by definition
		db.emit(Event{Kind: EventRestore, Rev: rev, DurableRev: rev, CurrentRev: rev})
	}

	if cfg.replicaURL != "" && !ephemeral {
		repl, rerr := startReplication(ctx, path, cfg.replicaURL, cfg.replicaSyncInterval, cfg.logger)
		if rerr != nil {
			db.Close()
			return nil, rerr
		}
		db.repl = repl
		db.startDurabilityTracker(cfg.replicaSyncInterval)
	}
	if cfg.compactionInterval > 0 {
		db.startMaintenance(cfg.compactionInterval)
	}
	return db, nil
}
