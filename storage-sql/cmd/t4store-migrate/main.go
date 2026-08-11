// Command t4store-migrate copies a running-cluster's SQLite (sqlstore) or Postgres (pgstore)
// storage into a fresh embedded t4 node, so an apiserver can be restarted against
// --storage-t4-datadir without its clients seeing resource versions go backwards.
//
// OFFLINE. Stop the apiserver first; nothing may write to either side during the copy.
//
//	t4store-migrate --sqlite-file /var/lib/kube/kas.db --t4-datadir /var/lib/kube/t4
//	t4store-migrate --pg-dsn "postgres://…/kube" --t4-datadir /var/lib/kube/t4
//
// See t4store.MigrateFromSQL for what transfers and what deliberately does not — in short,
// live objects and their TTLs do; event history and per-object resource versions do not.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"

	"github.com/apsis-io/apsis/storage-sql/t4store"
	"github.com/t4db/t4"

	// Source drivers. Both backends share a schema, so one database/sql code path reads
	// either; only the driver differs.
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

func main() {
	sqliteFile := flag.String("sqlite-file", "", "path to the source sqlstore SQLite database")
	pgDSN := flag.String("pg-dsn", "", "connection string for the source pgstore Postgres database")
	dataDir := flag.String("t4-datadir", "", "directory for the target t4 node (created if absent)")
	archive := flag.String("t4-archive", "",
		"where the migrated node archives WAL segments: a path, or s3://bucket/prefix?endpoint=… "+
			"STRONGLY RECOMMENDED. t4 reclaims a WAL segment only after archiving it, and the "+
			"revision burn below pushes millions of revisions through the WAL — with no archive, "+
			"none of that is ever reclaimed and the migrated store then grows without bound in "+
			"normal service too.")
	force := flag.Bool("force", false, "migrate even if the target t4 node already holds data")
	skipCompact := flag.Bool("skip-compact", false,
		"leave the revision-burn history in place; NOT recommended — compacting it is what makes a "+
			"watch from a pre-migration resource version fail loudly (410, relist) instead of "+
			"attaching successfully and silently delivering nothing")
	flag.Parse()

	if (*sqliteFile == "") == (*pgDSN == "") {
		fail("exactly one of --sqlite-file or --pg-dsn is required")
	}
	if *dataDir == "" {
		fail("--t4-datadir is required")
	}

	driver, dsn := "sqlite", *sqliteFile
	if *pgDSN != "" {
		driver, dsn = "pgx", *pgDSN
	}
	src, err := sql.Open(driver, dsn)
	if err != nil {
		fail("opening source: %v", err)
	}
	defer src.Close()
	ctx := context.Background()
	if err := src.PingContext(ctx); err != nil {
		fail("connecting to source: %v", err)
	}

	cfg := t4.Config{DataDir: *dataDir}
	if *archive == "" {
		fmt.Fprintf(os.Stderr, "t4store-migrate: WARNING no --t4-archive; the burn's WAL segments "+
			"will never be reclaimed and the migrated store will grow without bound in service\n")
	} else {
		store, aErr := t4store.OpenArchive(ctx, *archive)
		if aErr != nil {
			fail("opening archive %q: %v", *archive, aErr)
		}
		cfg.ObjectStore = store
		// Async: the local WAL fsync already makes each write durable, and a migration writes
		// millions of them — waiting on the archive for every one would dominate the window.
		async := false
		cfg.WALSyncUpload = &async
	}
	node, err := t4.Open(cfg)
	if err != nil {
		fail("opening target t4 node at %q: %v", *dataDir, err)
	}
	defer node.Close()

	rep, err := t4store.MigrateFromSQL(ctx, src, node, t4store.MigrateOptions{
		Force:       *force,
		SkipCompact: *skipCompact,
		Progress: func(done, total uint64) {
			fmt.Fprintf(os.Stderr, "advancing revision counter: %d/%d\n", done, total)
		},
	})
	if err != nil {
		fail("%v", err)
	}

	fmt.Printf("migrated %d objects from %s to %s in %s\n", rep.Objects, driver, *dataDir, rep.Duration.Round(1e6))
	fmt.Printf("  source revision %d -> target revision %d (%d revisions burned to clear it)\n",
		rep.SourceRevision, rep.FinalRevision, rep.RevisionsBurned)
	fmt.Printf("  every migrated object now has a NEW resource version, above anything a client can hold;\n")
	fmt.Printf("  watches resuming from a pre-migration version will get 410 ResourceExpired and relist.\n")
	if *archive == "" {
		fmt.Printf("restart the apiserver with --storage-t4-datadir=%s\n", *dataDir)
		fmt.Printf("  and set --storage-t4-archive, or its WAL will never be reclaimed\n")
	} else {
		fmt.Printf("restart the apiserver with --storage-t4-datadir=%s --storage-t4-archive=%s\n",
			*dataDir, *archive)
	}
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "t4store-migrate: "+format+"\n", args...)
	os.Exit(1)
}
