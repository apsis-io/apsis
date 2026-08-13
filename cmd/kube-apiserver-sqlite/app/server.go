// Package app holds kube-apiserver-sqlite's real logic, split out from
// cmd/kube-apiserver-sqlite/main.go (which is now a thin wrapper) so it can
// also be reused as one of apoapsis's bundled components
// (cmd/apoapsis/main.go) without duplicating it.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"k8s.io/apimachinery/pkg/runtime"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/flagz"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/feature"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/cli/globalflag"
	basecompatibility "k8s.io/component-base/compatibility"
	"k8s.io/component-base/featuregate"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/term"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"

	apiserverapp "k8s.io/kubernetes/cmd/kube-apiserver/app"
	"k8s.io/kubernetes/cmd/kube-apiserver/app/options"

	"github.com/apsis-io/apsis/storage-sql/sqlstore"
	"github.com/go-logr/logr"
)

// sqliteFile and bindAddresses are deliberately package-level vars, not
// fields threaded through options.ServerRunOptions: adding fields there
// would mean forking that struct too, defeating the point of reusing
// app/options verbatim.
var sqliteFile string

// sqliteSynchronous, when set, is passed to sqlstore.Open as
// sqlstore.WithSynchronous — see that function's doc comment for the
// durability trade-off. Empty (the default) keeps SQLite's own default
// (FULL), the safe choice; this is an explicit opt-in, never assumed.
// sqlitePgDSN, when set, switches storage from sqlstore (SQLite) to pgstore
// (Postgres): the apiserver opens a pgstore.DB against this connection string and
// registers the same factory.CreateSQLite hook with it. Everything else — the
// storagebackend patch, the RequestWatchProgress mark, compaction interval — is
// shared. The Postgres server must have wal_level=logical for the watch path.
var sqlitePgDSN string

// sqlitePgReplicaReads enables pgstore revision-gated replica read-scaling (P3): reads
// pinned to a resourceVersion a standby has already applied are served off standbys.
// Only meaningful with a multi-host --storage-pg-dsn (an HA cluster). Off by default.
var sqlitePgReplicaReads bool

// sqliteT4DataDir, when set, switches storage from sqlstore (SQLite) to t4store: the
// apiserver opens an embedded t4 node at this directory and registers the same
// factory.CreateSQLite hook with it. t4 is an MVCC store, so the reads the SQL backends
// reconstruct from their events log (state at a past revision, snapshot-consistent paging)
// are native operations here. Overrides --storage-sqlite-file.
var sqliteT4DataDir string

// sqliteT4Archive is where t4 archives WAL segments and checkpoints (path or s3:// URL). It is what makes t4
// reclaim its WAL at all (segments are deleted only once archived), so leaving it empty means
// unbounded local growth; on a separate volume it also survives loss of the data disk.
var sqliteT4Archive string

// sqliteT4ArchiveSync makes every write wait for its WAL segment to reach the archive. Only
// worth it when the data directory itself is not durable.
var sqliteT4ArchiveSync bool

var sqliteSynchronous string

// sqliteCacheSize is passed to sqlstore.Open as sqlstore.WithCacheSize: the
// SQLite PRAGMA cache_size for every connection (default -64000 = 64 MiB,
// negative = KiB, positive = pages). Per-connection, so the read pool multiplies
// the resident ceiling; dial it down on a node with a tight apiserver memory
// limit to avoid OOM. See sqlstore.WithCacheSize.
var sqliteCacheSize = -64000

// validSQLiteSynchronousModes are SQLite's own accepted PRAGMA synchronous
// values (see https://www.sqlite.org/pragma.html#pragma_synchronous) --
// checked up front so a typo fails fast at startup with a clear error
// instead of SQLite silently ignoring an unrecognized pragma value.
var validSQLiteSynchronousModes = map[string]bool{
	"OFF": true, "NORMAL": true, "FULL": true, "EXTRA": true,
}

// sqliteCompactionInterval, when > 0, is passed to sqlstore.Open as
// sqlstore.WithCompactionInterval — see that function's doc comment. 5m
// (matching --etcd-compaction-interval's own default exactly) rather than
// 0/off: unlike --storage-sqlite-synchronous, there's no durability
// trade-off here, just fixing unbounded growth that was previously a real
// bug (an existing deployment's events table and stale Event objects both
// growing forever), so this defaults to actually-on rather than requiring
// deliberate opt-in.
var sqliteCompactionInterval = 5 * time.Minute

// sqliteReplica, when set, is passed to sqlstore.Open as sqlstore.WithReplica:
// an embedded Litestream replica continuously ships the DB's WAL to a durable
// replica (file://<dir>) and restores the DB from it on boot if it's missing.
// This is what makes it safe to point --storage-sqlite-file at a tmpfs (RAM)
// path for write speed — a reboot's wiped RAM DB is transparently restored from
// the disk replica on the next start. Empty (default): no replica.
var sqliteReplica string

// sqliteReplicaSyncInterval bounds the crash loss window for --storage-sqlite-replica:
// how far the durable replica may lag the (RAM) primary. Writes newer than the
// last sync are lost on a hard crash / power loss (the durability frontier is
// observable via the store's DurableRevision). 0 uses Litestream's 1s default.
var sqliteReplicaSyncInterval time.Duration

// bindAddresses lets this binary serve HTTPS on a specific subset of
// interfaces. Upstream's --bind-address (SecureServingOptions, see
// staging/src/k8s.io/apiserver/pkg/server/options/serving.go) only ever
// takes one IP, or a wildcard for "every interface" — there's no "these N
// interfaces, not all of them". When set, runWithSQLite builds the listeners
// itself and hands them to SecureServingOptions.Listener, which ApplyTo
// already supports as an alternative to dialing BindAddress/BindPort itself
// — so this needs no changes to staging/apiserver at all.
var bindAddresses []net.IP

// NewSQLiteAPIServerCommand mirrors app.NewAPIServerCommand (server.go)
// almost line for line; the only change is RunE calling runWithSQLite
// instead of app.Run, and one extra flag.
func NewSQLiteAPIServerCommand() *cobra.Command {
	s := options.NewServerRunOptions()
	ctx := genericapiserver.SetupSignalContext()
	featureGate := s.GenericServerRunOptions.ComponentGlobalsRegistry.FeatureGateFor(basecompatibility.DefaultKubeComponent)

	cmd := &cobra.Command{
		Use:          "kube-apiserver-sqlite",
		Long:         "kube-apiserver, but storing objects in SQLite via sqlstore instead of etcd.",
		SilenceUsage: true,
		PersistentPreRunE: func(*cobra.Command, []string) error {
			return s.GenericServerRunOptions.ComponentGlobalsRegistry.Set()
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()
			fs := cmd.Flags()
			if err := logsapi.ValidateAndApply(s.Logs, featureGate); err != nil {
				return err
			}
			cliflag.PrintFlags(fs)

			completedOptions, err := s.Complete(ctx)
			if err != nil {
				return err
			}
			if errs := completedOptions.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}
			featureGate.(featuregate.MutableFeatureGate).AddMetrics()
			s.GenericServerRunOptions.ComponentGlobalsRegistry.AddMetrics()
			return runWithSQLite(ctx, completedOptions)
		},
		Args: func(cmd *cobra.Command, args []string) error {
			for _, arg := range args {
				if len(arg) > 0 {
					return fmt.Errorf("%q does not take any arguments, got %q", cmd.CommandPath(), args)
				}
			}
			return nil
		},
	}
	cmd.SetContext(ctx)

	fs := cmd.Flags()
	namedFlagSets := s.Flags()
	s.Flagz = flagz.NamedFlagSetsReader{FlagSets: namedFlagSets}
	verflag.AddFlags(namedFlagSets.FlagSet("global"))
	globalflag.AddGlobalFlags(namedFlagSets.FlagSet("global"), cmd.Name(), logs.SkipLoggingConfigurationFlags())
	namedFlagSets.FlagSet("generic").StringVar(&sqliteFile, "storage-sqlite-file", "kube-apiserver.db",
		`Path to the SQLite database file backing storage (use ":memory:" for an ephemeral store). `+
			`--etcd-servers is still required to pass validation but is never actually dialed; this replaces it.`)
	namedFlagSets.FlagSet("generic").StringVar(&sqliteSynchronous, "storage-sqlite-synchronous", "",
		"PRAGMA synchronous mode for the SQLite write connection: OFF, NORMAL, FULL, or EXTRA "+
			"(https://www.sqlite.org/pragma.html#pragma_synchronous). Empty (default) keeps SQLite's own "+
			"default (FULL) -- every commit is fsynced, nothing committed is ever lost, even to an OS crash "+
			"or power loss. NORMAL is meaningfully cheaper per commit (in WAL mode, only fsyncs at "+
			"checkpoints) at a real but narrow cost: an OS crash or power loss (not an ordinary process "+
			"crash, which NORMAL still protects against) could lose the most recent commit(s). Only change "+
			"this if you've weighed that trade-off.")
	namedFlagSets.FlagSet("generic").StringVar(&sqlitePgDSN, "storage-pg-dsn", "",
		"If set, store objects in Postgres via pgstore instead of SQLite: a pgx/libpq connection "+
			"string or URL (e.g. \"postgres://user:pass@host:5432/kube?sslmode=disable\", or a multi-host "+
			"\"host=n1,n2,n3 ... target_session_attrs=read-write\" for a Patroni cluster). The server must have "+
			"wal_level=logical for the watch path. Overrides --storage-sqlite-file. --etcd-servers is still "+
			"required to pass validation but never dialed.")
	namedFlagSets.FlagSet("generic").BoolVar(&sqlitePgReplicaReads, "storage-pg-replica-reads", sqlitePgReplicaReads,
		"With a multi-host --storage-pg-dsn (a Patroni HA cluster), serve reads pinned to a "+
			"resourceVersion a standby has already applied off standbys (revision-gated read-scaling); "+
			"consistent/latest reads stay on the primary. Off by default (primary-only reads).")
	namedFlagSets.FlagSet("generic").StringVar(&sqliteT4DataDir, "storage-t4-datadir", "",
		"If set, store objects in an embedded t4 node rooted at this directory, via t4store, "+
			"instead of SQLite -- t4's native KV API, not its etcd endpoint, so nothing is serialized "+
			"over a loopback connection. Overrides --storage-sqlite-file. --etcd-servers is still "+
			"required to pass validation but never dialed. Requires a binary built with -tags t4.")
	namedFlagSets.FlagSet("generic").StringVar(&sqliteT4Archive, "storage-t4-archive", "",
		"Where t4 archives WAL segments and checkpoints: a filesystem path, or an S3 location "+
			"(s3://bucket/prefix?endpoint=http://minio:9000&region=us-east-1). STRONGLY RECOMMENDED "+
			"with --storage-t4-datadir: t4 reclaims a WAL segment only after archiving it, so with "+
			"no archive the WAL grows without bound (~8,400 segments/day on an idle cluster). Put "+
			"it somewhere that is not the data directory's disk and it survives losing that disk.")
	namedFlagSets.FlagSet("generic").BoolVar(&sqliteT4ArchiveSync, "storage-t4-archive-sync", false,
		"Block each write until its WAL segment has reached --storage-t4-archive. Only needed "+
			"when the data directory is NOT durable (emptyDir, ramdisk); with a real volume the "+
			"local WAL fsync already covers acknowledged writes and this just doubles write latency.")
	namedFlagSets.FlagSet("generic").IntVar(&sqliteCacheSize, "storage-sqlite-cache-size", sqliteCacheSize,
		"SQLite PRAGMA cache_size applied to every connection: default -64000 = 64 MiB (negative = KiB, "+
			"positive = number of pages). This cache is PER CONNECTION, so the read pool multiplies the "+
			"resident ceiling (~5x the value); dial it DOWN (e.g. -16000 = 16 MiB) on a node with a tight "+
			"apiserver memory limit to avoid OOM, or UP where RAM is plentiful and read latency matters.")
	namedFlagSets.FlagSet("generic").DurationVar(&sqliteCompactionInterval, "storage-sqlite-compaction-interval", sqliteCompactionInterval,
		"How often to compact old events-table history and sweep TTL-expired objects (e.g. corev1 "+
			"Events, per --event-ttl). Also the de facto retention window for compacted history "+
			"(mirrors how --etcd-compaction-interval's own cadence works upstream) -- 0 disables both, "+
			"letting the database grow unboundedly forever.")
	namedFlagSets.FlagSet("generic").StringVar(&sqliteReplica, "storage-sqlite-replica", "",
		"If set (file://<dir>), run an embedded Litestream replica: continuously ship the WAL to a "+
			"durable replica at this location and, on boot, restore the DB from it if missing. This makes "+
			"it safe to point --storage-sqlite-file at a tmpfs (RAM) path for write speed -- a reboot's "+
			"wiped RAM DB is transparently restored from the disk replica on the next start. Empty "+
			"(default) disables replication.")
	namedFlagSets.FlagSet("generic").DurationVar(&sqliteReplicaSyncInterval, "storage-sqlite-replica-sync-interval", 0,
		"With --storage-sqlite-replica, how far the durable replica may lag the (RAM) primary: writes "+
			"newer than the last sync are lost on a hard crash / power loss. 0 uses Litestream's 1s "+
			"default. Smaller shrinks the loss window at a small replication-overhead cost.")
	namedFlagSets.FlagSet("secure serving").IPSliceVar(&bindAddresses, "bind-addresses", nil,
		"Comma-separated list of specific IP addresses to serve HTTPS on, e.g. because only some of "+
			"this host's interfaces should reach the apiserver. Overrides --bind-address (which can only "+
			"express one address or, via 0.0.0.0/::, all of them) — every address still shares the same "+
			"--secure-port.")
	for _, f := range namedFlagSets.FlagSets {
		fs.AddFlagSet(f)
	}

	cols, _, _ := term.TerminalSize(cmd.OutOrStdout())
	cliflag.SetUsageAndHelpFunc(cmd, namedFlagSets, cols)

	return cmd
}

// runWithSQLite mirrors app.Run (server.go) with one insertion, made before
// app.NewConfig rather than after: register sqlstore as the CreateSQLite
// hook in storagebackend/factory (a patch specifically added there — see
// staging/src/k8s.io/apiserver/pkg/storage/storagebackend/{config,factory/factory}.go
// — for this purpose), then mark opts.Etcd.StorageConfig.SQLiteDB. Every
// storagebackend.Config app.NewConfig derives from that root config downstream
// — for core resources, CRDs, the aggregator, and the handful of internal
// allocators/reconcilers (endpoint leases, service IP/port allocators) that
// build storage.Interface directly from a StorageFactory rather than
// through a generic.RESTOptionsGetter — inherits SQLiteDB via ordinary
// struct copying, so this one assignment reaches every storage construction
// call site in the app uniformly instead of needing each one found and
// patched individually.
// storageProbeTimeout bounds the readiness probe's datastore round-trip. It must be well
// under the kubelet's probe period so a wedged datastore reports unready rather than
// hanging the probe — a probe that never answers is a third way to say "yes".
const storageProbeTimeout = 2 * time.Second

func runWithSQLite(ctx context.Context, opts options.CompletedOptions) error {
	var openOpts []sqlstore.Option
	if sqliteSynchronous != "" {
		if !validSQLiteSynchronousModes[sqliteSynchronous] {
			return fmt.Errorf("--storage-sqlite-synchronous=%q is not a recognized PRAGMA synchronous value (want one of OFF, NORMAL, FULL, EXTRA)", sqliteSynchronous)
		}
		klog.InfoS("kube-apiserver-sqlite: overriding SQLite synchronous mode", "mode", sqliteSynchronous)
		openOpts = append(openOpts, sqlstore.WithSynchronous(sqliteSynchronous))
	}
	openOpts = append(openOpts, sqlstore.WithCacheSize(sqliteCacheSize))
	if sqliteCacheSize != -64000 {
		klog.InfoS("kube-apiserver-sqlite: overriding SQLite cache_size", "cacheSize", sqliteCacheSize)
	}
	if sqliteCompactionInterval > 0 {
		klog.InfoS("kube-apiserver-sqlite: enabling background compaction/TTL sweep", "interval", sqliteCompactionInterval)
		openOpts = append(openOpts, sqlstore.WithCompactionInterval(sqliteCompactionInterval))
	}
	if sqliteReplica != "" {
		// Route sqlstore's own domain events and the embedded Litestream's logs
		// through klog (as slog) so replication/compaction/TTL/restore activity
		// shows up in the apiserver's normal log stream; per-write events land
		// at Debug (see sqlstore.SlogObserver).
		logger := slog.New(logr.ToSlogHandler(klog.Background().WithName("sqlstore")))
		klog.InfoS("kube-apiserver-sqlite: enabling embedded litestream replica", "replica", sqliteReplica, "syncInterval", sqliteReplicaSyncInterval)
		openOpts = append(openOpts,
			sqlstore.WithReplica(sqliteReplica, sqliteReplicaSyncInterval),
			sqlstore.WithLogger(logger),
			sqlstore.WithObserver(sqlstore.SlogObserver(logger)),
		)
	}

	// Bind the secure listeners before touching the database: on a restart the
	// predecessor process may still be draining, and CreateListener absorbs
	// that by retrying EADDRINUSE (bounded — see bindRetryTimeout in
	// staging/.../server/options/serving.go). Binding first makes a successful
	// bind double as proof the predecessor is (nearly) gone, so we never hold
	// the DB open — and in particular never run a second embedded Litestream
	// against the same replica dir — concurrently with a live predecessor for
	// the whole retry window.
	if len(bindAddresses) > 0 {
		listeners := make([]net.Listener, 0, len(bindAddresses))
		for i, ip := range bindAddresses {
			addr := net.JoinHostPort(ip.String(), strconv.Itoa(opts.SecureServing.BindPort))
			ln, port, err := genericoptions.CreateListener(opts.SecureServing.BindNetwork, addr, net.ListenConfig{})
			if err != nil {
				for _, l := range listeners {
					l.Close()
				}
				return fmt.Errorf("binding secure port on %s: %w", ip, err)
			}
			if i == 0 {
				// Lock in whatever port the first listener actually bound
				// (relevant if --secure-port=0 requested an OS-chosen port)
				// so every other interface binds that same port instead of
				// each getting its own independent ephemeral one.
				opts.SecureServing.BindPort = port
			}
			listeners = append(listeners, ln)
		}
		opts.SecureServing.Listener = newMultiListener(listeners)
	}

	// Postgres (pgstore) path: pgConfigureBackend is build-tagged — it opens
	// pgstore and registers the CreateSQLite hook only in a binary built with
	// `-tags pg` (the "pg image"); the default build (the lean "sqlite image")
	// carries no pgx/pgstore and errors here if --storage-pg-dsn is set. Same
	// storagebackend hook + SQLiteDB marker; returns early, SQLite path unchanged.
	if sqlitePgDSN != "" {
		klog.InfoS("kube-apiserver-sqlite: storing objects via pgstore (Postgres), not etcd")
		feature.DefaultFeatureSupportChecker.MarkSupported(storage.RequestWatchProgress)
		marker, err := pgConfigureBackend(context.Background(), sqlitePgDSN, sqliteCompactionInterval, sqlitePgReplicaReads)
		if err != nil {
			return err
		}
		return runWithBackend(ctx, opts, marker)
	}

	// t4 (t4store) path: same shape as the Postgres path above — build-tagged so the default
	// image carries no t4 dependency, same CreateSQLite hook, same SQLiteDB marker.
	if sqliteT4DataDir != "" {
		feature.DefaultFeatureSupportChecker.MarkSupported(storage.RequestWatchProgress)
		marker, closeFn, err := t4ConfigureBackend(context.Background(), sqliteT4DataDir,
			sqliteT4Archive, sqliteT4ArchiveSync, sqliteCompactionInterval)
		if err != nil {
			return err
		}
		if closeFn != nil {
			defer closeFn()
		}
		return runWithBackend(ctx, opts, marker)
	}

	// Announced here, not at the top of this function: the Postgres and t4 branches above
	// return without ever reaching SQLite, and logging the SQLite backend before them told an
	// operator reading the log that objects were going somewhere they were not.
	klog.InfoS("kube-apiserver-sqlite: storing objects via sqlstore, not etcd", "file", sqliteFile)

	db, err := sqlstore.Open(context.Background(), sqliteFile, openOpts...)
	if err != nil {
		return fmt.Errorf("opening sqlite storage at %q: %w", sqliteFile, err)
	}
	// The etcd healthz/readyz probe EtcdOptions normally registers always failed here
	// (there is no real etcd behind --etcd-servers; it is a dummy value only needed to
	// pass Validate()), which blocked anything waiting on a fully-green /healthz —
	// kube-controller-manager does exactly that at startup. We used to skip the probe
	// ENTIRELY, which fixed the false red and created a worse silence: /healthz and
	// /readyz then had no way to notice the datastore was gone at all, and on 2026-08-13
	// both returned 200 for four minutes while the backing database could not serve a
	// single query. Now the probe is REPLACED rather than removed — see
	// factory.CreateSQLiteHealthCheck below, registered before app.NewConfig so
	// EtcdOptions.ApplyTo picks it up. It still appears as "etcd"/"etcd-readiness" in
	// /readyz?verbose: those names are hardcoded upstream and renaming them is a bigger
	// patch than this is worth.
	// Without this, pkg/storage/cacher.Cacher.Watch rejects every
	// SendInitialEvents+NotOlderThan watch-list request outright (the
	// modern client-go informer pattern) with "the required storage
	// feature RequestWatchProgress is disabled", because
	// DefaultFeatureSupportChecker only ever gets marked supported via
	// etcd-specific version probing (see storage/feature/feature_support_checker.go
	// — a patch specifically added there for this purpose) that our sqlstore
	// backend never goes through. sqlstore's own RequestWatchProgress is
	// already a trivially-successful no-op (store.go), so this just tells
	// the shared checker what's already true instead of leaving it at its
	// etcd-only default of "unknown, assume unsupported" — which, left
	// unset, starves any client relying on that watch shape (observed
	// blocking kube-controller-manager's pod informer entirely).
	feature.DefaultFeatureSupportChecker.MarkSupported(storage.RequestWatchProgress)
	// Registered here rather than in sqlstore itself: factory.CreateSQLite
	// only exists in this repo's locally-patched staging/ copy of
	// k8s.io/apiserver (see storagebackend/{config,factory/factory}.go),
	// not the published module storage-sql's own go.mod resolves against
	// when built standalone. Keeping this in main — which only ever builds
	// as part of the root k8s.io/kubernetes module, where the local replace
	// directive makes that patch visible — keeps sqlstore itself building
	// against the published apiserver unmodified.
	factory.CreateSQLite = func(
		c storagebackend.ConfigForResource,
		newFunc, newListFunc func() runtime.Object,
		resourcePrefix string,
	) (storage.Interface, factory.DestroyFunc, error) {
		s := sqlstore.New(db, c.Codec, newFunc, newListFunc, resourcePrefix, c.GroupResource)
		return s, func() {}, nil
	}
	factory.CreateSQLiteHealthCheck = func(
		_ storagebackend.Config, _ <-chan struct{},
	) (func() error, error) {
		return func() error {
			ctx, cancel := context.WithTimeout(context.Background(), storageProbeTimeout)
			defer cancel()
			return db.Ping(ctx)
		}, nil
	}
	opts.Etcd.StorageConfig.SQLiteDB = db

	config, err := apiserverapp.NewConfig(opts)
	if err != nil {
		return err
	}

	completed, err := config.Complete()
	if err != nil {
		return err
	}
	server, err := apiserverapp.CreateServerChain(completed)
	if err != nil {
		return err
	}
	prepared, err := server.PrepareRun()
	if err != nil {
		return err
	}
	return prepared.Run(ctx)
}

// runWithBackend finishes startup for a non-SQLite backend: attach the backend marker the
// storagebackend patch reads, then build and run the standard server chain. Shared by the
// Postgres and t4 paths so neither carries its own copy of the chain boilerplate.
func runWithBackend(ctx context.Context, opts options.CompletedOptions, marker any) error {
	opts.Etcd.StorageConfig.SQLiteDB = marker

	config, err := apiserverapp.NewConfig(opts)
	if err != nil {
		return err
	}
	completed, err := config.Complete()
	if err != nil {
		return err
	}
	server, err := apiserverapp.CreateServerChain(completed)
	if err != nil {
		return err
	}
	prepared, err := server.PrepareRun()
	if err != nil {
		return err
	}
	return prepared.Run(ctx)
}
