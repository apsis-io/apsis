// Command storage-repair-bases rebuilds the per-key event history that an earlier compaction
// destroyed, in either backend.
//
// Both were damaged by the same class of bug from different directions: sqlstore compacted by
// AGE and pgstore by whole PARTITION, and each took with it the one row it most needed to
// keep — every key's latest surviving event. Both are fixed (32f4dae0 and 130dc018), but a
// store compacted by an earlier build still carries the damage; a fix stops it spreading, it
// cannot undo it.
//
// Symptom: an object row is intact and reads fine, but its key has no surviving event, so its
// value at a past revision cannot be reconstructed — and a revision-pinned list (which is
// every paged list, since a continue token carries the revision its first page was read at)
// silently leaves it out. No error. Just a short list.
//
//	storage-repair-bases --sqlite-file /dev/shm/kas-sqlite/kas.db --dry-run
//	storage-repair-bases --pg-dsn "postgres://…/kube"
//
// --dry-run only counts. The repair is idempotent and only ever touches keys that currently
// have zero events, but run it in a quiet window.
//
// ORDERING MATTERS, and getting it wrong makes this tool silently pointless. The rebuilt
// bases sit below the compaction watermark by definition, so an apiserver still running a
// pre-fix compactor will destroy them again within one compaction interval — measured on a
// live cluster at eight minutes. Repair under a build whose compaction keeps per-key bases,
// or stop the old one from compacting first:
//
//  1. keep the old image, add --storage-sqlite-compaction-interval=0, restart
//  2. run this tool
//  3. swap to the fixed image with the normal interval
//
// Doing it the other way round — swap first, repair after — leaves a window in which paged
// lists silently omit every unrepaired key, because the fixed image is also the one that
// reconstructs state at a pinned revision.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/apsis-io/apsis/storage-sql/pgstore"
	"github.com/apsis-io/apsis/storage-sql/sqlstore"
)

func main() {
	sqliteFile := flag.String("sqlite-file", "", "path to the sqlstore SQLite database to repair")
	pgDSN := flag.String("pg-dsn", "", "connection string for the pgstore database to repair")
	dryRun := flag.Bool("dry-run", false, "report how many objects have lost their history, and write nothing")
	flag.Parse()

	if (*sqliteFile == "") == (*pgDSN == "") {
		fail("exactly one of --sqlite-file or --pg-dsn is required")
	}
	ctx := context.Background()

	var (
		count  func() (int, error)
		repair func() (orphans, rebuilt, partitions int, watermark uint64, belowWatermark int, err error)
	)
	switch {
	case *sqliteFile != "":
		db, err := sqlstore.Open(ctx, *sqliteFile)
		if err != nil {
			fail("opening %s: %v", *sqliteFile, err)
		}
		defer db.Close()
		count = func() (int, error) { return db.CountMissingBases(ctx) }
		repair = func() (int, int, int, uint64, int, error) {
			r, err := db.RepairMissingBases(ctx)
			return r.Orphans, r.Rebuilt, 0, r.Watermark, r.BelowWatermark, err
		}
	default:
		db, err := pgstore.Open(ctx, *pgDSN)
		if err != nil {
			fail("opening the Postgres source: %v", err)
		}
		defer db.Close()
		count = func() (int, error) { return pgstore.CountMissingBases(ctx, db) }
		repair = func() (int, int, int, uint64, int, error) {
			r, err := pgstore.RepairMissingBases(ctx, db)
			return r.Orphans, r.Rebuilt, r.Partitions, r.Watermark, r.BelowWatermark, err
		}
	}

	if *dryRun {
		n, err := count()
		if err != nil {
			fail("%v", err)
		}
		fmt.Printf("%d objects have no surviving event and cannot be reconstructed at a past revision\n", n)
		if n > 0 {
			fmt.Println("re-run without --dry-run to rebuild their bases from the objects table")
		}
		return
	}

	orphans, rebuilt, partitions, watermark, below, err := repair()
	if err != nil {
		fail("%v", err)
	}
	if orphans == 0 {
		fmt.Println("nothing to repair — every object already has a surviving event")
		return
	}
	if partitions > 0 {
		fmt.Printf("rebuilt %d of %d missing bases (%d events partitions re-created)\n", rebuilt, orphans, partitions)
	} else {
		fmt.Printf("rebuilt %d of %d missing bases\n", rebuilt, orphans)
	}
	if below > 0 {
		fmt.Printf(`
WARNING: %d of the %d rebuilt bases sit at or below the compaction watermark (%d).
That is normal — it is why they were reclaimable — but it means an apiserver still running a
PRE-FIX compactor will delete them again at its next compaction interval, and this repair will
have achieved nothing. Verify with the dry-run in a few minutes: if the count has gone back up,
the compactor that is running is not the fixed one.
`, below, rebuilt, watermark)
	}
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "storage-repair-bases: "+format+"\n", args...)
	os.Exit(1)
}
