// Command t4store-rollback copies an embedded t4 node's live objects back into a sqlstore
// (SQLite) database — the reverse of t4store-migrate, and the reason a t4 deployment is not a
// one-way door.
//
// OFFLINE. Stop the apiserver first; nothing may write to either side during the copy.
//
//	t4store-rollback --t4-datadir /var/lib/kube/t4 --sqlite-file /var/lib/kube/kas.db
//
// The target must be an existing, set-up sqlstore database with no objects in it — run the
// apiserver once against a fresh --storage-sqlite-file to create one, or point at the
// pre-migration file after moving it aside.
//
// Rolling back to Postgres is NOT supported yet and fails with an explanation rather than
// half-copying; see t4store.MigrateToSQL.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"

	"github.com/apsis-io/apsis/storage-sql/t4store"
	"github.com/t4db/t4"

	_ "modernc.org/sqlite"
)

func main() {
	dataDir := flag.String("t4-datadir", "", "directory of the source t4 node")
	sqliteFile := flag.String("sqlite-file", "", "path to the target sqlstore SQLite database")
	archive := flag.String("t4-archive", "",
		"the source node's archive, if it has one: a path, or s3://bucket/prefix?endpoint=… "+
			"Only needed when the local data directory is incomplete and the node must restore "+
			"from its archive to be read.")
	force := flag.Bool("force", false, "roll back even if the target database already holds objects")
	skipCompact := flag.Bool("skip-compact", false,
		"leave the target's compaction watermark alone; NOT recommended — the watermark is what "+
			"makes a watch from a pre-rollback resource version fail loudly (410, relist) instead "+
			"of attaching successfully and silently delivering nothing")
	flag.Parse()

	if *dataDir == "" || *sqliteFile == "" {
		fail("both --t4-datadir and --sqlite-file are required")
	}

	ctx := context.Background()
	cfg := t4.Config{DataDir: *dataDir}
	if *archive != "" {
		store, err := t4store.OpenArchive(ctx, *archive)
		if err != nil {
			fail("opening archive %q: %v", *archive, err)
		}
		cfg.ObjectStore = store
	}
	node, err := t4.Open(cfg)
	if err != nil {
		fail("opening source t4 node at %q: %v", *dataDir, err)
	}
	defer node.Close()

	dst, err := sql.Open("sqlite", *sqliteFile)
	if err != nil {
		fail("opening target: %v", err)
	}
	defer dst.Close()
	if err := dst.PingContext(ctx); err != nil {
		fail("connecting to target: %v", err)
	}

	rep, err := t4store.MigrateToSQL(ctx, node, dst, t4store.MigrateToSQLOptions{
		Dialect:     "sqlite",
		Force:       *force,
		SkipCompact: *skipCompact,
		Progress: func(done int) {
			if done%5000 == 0 {
				fmt.Fprintf(os.Stderr, "copied %d objects\n", done)
			}
		},
	})
	if err != nil {
		fail("%v", err)
	}

	fmt.Printf("rolled back %d objects from %s to %s in %s\n",
		rep.Objects, *dataDir, *sqliteFile, rep.Duration.Round(1e6))
	fmt.Printf("  source revision %d -> target revision %d\n", rep.SourceRevision, rep.FinalRevision)
	fmt.Printf("  every object now has a NEW resource version, above anything a client held on t4;\n")
	fmt.Printf("  watches resuming from a pre-rollback version will get 410 ResourceExpired and relist.\n")
	fmt.Printf("restart the apiserver with --storage-sqlite-file=%s (and no --storage-t4-datadir)\n", *sqliteFile)
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "t4store-rollback: "+format+"\n", args...)
	os.Exit(1)
}
