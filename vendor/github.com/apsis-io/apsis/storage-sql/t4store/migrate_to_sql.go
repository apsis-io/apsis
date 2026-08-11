package t4store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/t4db/t4"
)

// MigrateToSQLOptions controls the rollback direction: t4 back to a sqlstore/pgstore database.
type MigrateToSQLOptions struct {
	// Dialect is "sqlite" or "postgres". It decides only how the revision counter is moved;
	// everything else is one shared schema.
	Dialect string
	// Force migrates into a target that already holds objects. Off by default because the
	// copy does not merge — it would interleave two revision lines into one.
	Force bool
	// SkipCompact leaves the target's compaction watermark alone. Not recommended: the
	// watermark is what makes a watch from a pre-rollback resource version fail loudly with
	// a 410 instead of attaching successfully and delivering nothing.
	SkipCompact bool
	// Batch is how many objects to copy per transaction (default 500).
	Batch int
	// Progress, if set, is called with the number of objects copied so far.
	Progress func(done int)
}

// MigrateToSQL copies a t4 node's live objects into a sqlstore/pgstore database — the
// rollback direction, and the reason it exists: without it, deploying t4store is a one-way
// door, and "roll back" means restoring a pre-migration backup and losing everything written
// since.
//
// OFFLINE. Stop the apiserver first; nothing may write to either side during the copy.
//
// What transfers: every live object and its lease. What does not: event history and each
// object's old resource version. That asymmetry is deliberate and is the same one the forward
// migration makes — see below.
//
// THE REVISION RULE, which is the whole difficulty of a migration in either direction. A
// client holding resource version N must never be handed a lower one afterwards, or its
// watches and its optimistic concurrency both break. So the target's revision counter is moved
// ABOVE the source's before anything is written, and every imported object is created afresh
// above that line.
//
// This direction is far cheaper than the forward one. Advancing a SQL sequence is a single
// statement; advancing t4's counter meant physically writing a revision at a time, which is
// why MigrateFromSQL has a parallel burn loop and a progress callback for it. Rolling back
// costs one setval.
func MigrateToSQL(ctx context.Context, node *t4.Node, dst *sql.DB, opts MigrateToSQLOptions) (MigrateReport, error) {
	start := time.Now()
	var rep MigrateReport

	rep.SourceRevision = uint64(node.CurrentRevision())
	if rep.SourceRevision == 0 {
		return rep, fmt.Errorf("source t4 node is empty (revision 0) — nothing to roll back")
	}

	var existing int64
	if err := dst.QueryRowContext(ctx, `SELECT COUNT(*) FROM objects`).Scan(&existing); err != nil {
		return rep, fmt.Errorf("inspect target (is the schema set up?): %w", err)
	}
	if existing > 0 && !opts.Force {
		return rep, fmt.Errorf("target database already holds %d objects; refusing to migrate into it without Force", existing)
	}

	// Move the target's counter past everything a client can be holding. One revision PAST,
	// not merely up to: the watermark below is set to the source's head, so a client sitting
	// exactly at that head expires on the same rule as everyone behind it rather than being
	// the one case treated differently.
	target := rep.SourceRevision + 1
	if err := advanceSQLRevision(ctx, dst, opts.Dialect, target); err != nil {
		return rep, err
	}

	batch := opts.Batch
	if batch <= 0 {
		batch = 500
	}

	const pageSize = 1000
	fromKey := ""
	for {
		kvs, err := node.List("", t4.WithFromKey(fromKey), t4.WithLimit(pageSize))
		if err != nil {
			return rep, fmt.Errorf("read source objects from %q: %w", fromKey, err)
		}
		if len(kvs) == 0 {
			break
		}
		copied, err := copyBatchToSQL(ctx, dst, kvs)
		if err != nil {
			return rep, err
		}
		rep.Objects += copied
		if opts.Progress != nil {
			opts.Progress(rep.Objects)
		}
		fromKey = kvs[len(kvs)-1].Key + "\x00" // exclusive resume, same convention as ScanObjects
		if len(kvs) < pageSize {
			break
		}
	}

	if !opts.SkipCompact {
		// Everything at or below the source's head is gone from the target by construction —
		// it holds no history from before the migration. Recording that as the watermark is
		// what turns a resumed watch from an old revision into a 410 and a relist, instead of
		// a successful attach that then delivers nothing.
		if _, err := dst.ExecContext(ctx,
			`INSERT INTO meta (key, value) VALUES ('compact_revision', ?)
			 ON CONFLICT (key) DO UPDATE SET value = excluded.value`,
			int64(rep.SourceRevision)); err != nil {
			return rep, fmt.Errorf("record compaction watermark: %w", err)
		}
	}

	if err := dst.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rep.FinalRevision); err != nil {
		return rep, fmt.Errorf("read target head revision: %w", err)
	}
	if rep.FinalRevision <= rep.SourceRevision && rep.Objects > 0 {
		// A counter that did not actually move is the one failure that looks like success and
		// hands clients revisions they have already seen.
		return rep, fmt.Errorf("target head revision %d did not clear the source's %d — the "+
			"revision counter was not advanced, and every imported object would reuse a "+
			"revision some client already holds", rep.FinalRevision, rep.SourceRevision)
	}
	rep.Duration = time.Since(start)
	return rep, nil
}

// advanceSQLRevision moves the events table's revision counter to at least target, so the
// next inserted row lands above it. The two dialects share a schema but not a sequence.
func advanceSQLRevision(ctx context.Context, dst *sql.DB, dialect string, target uint64) error {
	switch dialect {
	case "postgres", "pgx":
		// NOT SUPPORTED YET, and failing here beats half-working. pgstore partitions events BY
		// REVISION RANGE, and ensureUpcomingPartitions derives the partitions to create from
		// the table's existing MAX(revision). Jumping the sequence to t4's head — millions of
		// revisions above an empty table — lands the first insert in a partition nobody has
		// created, so the copy dies partway with "no partition of relation events found".
		//
		// The fix is to pre-create partitions covering the target range, which is a few lines
		// but must live in pgstore: it needs partitionSize, and t4store cannot import pgstore
		// because pgstore's own tests import t4store (an import cycle in the test binary).
		// So the reverse migration for Postgres belongs in pgstore, sharing this copy loop via
		// storecore rather than duplicating it.
		return fmt.Errorf("rolling back to Postgres is not implemented yet: pgstore partitions " +
			"events by revision range and the target range must be pre-created before the " +
			"revision counter jumps to t4's head. Rolling back to SQLite works")
	case "sqlite", "":
		// AUTOINCREMENT's high-water mark lives in sqlite_sequence, whose "name" column carries
		// no UNIQUE constraint — so this is update-then-insert rather than an upsert. The row
		// exists once anything has been inserted, which Setup's genesis event normally
		// guarantees; the insert covers a target that has somehow never been written to.
		res, err := dst.ExecContext(ctx,
			`UPDATE sqlite_sequence SET seq = ? WHERE name = 'events'`, int64(target))
		if err != nil {
			return fmt.Errorf("advance SQLite revision counter: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("advance SQLite revision counter: %w", err)
		}
		if n == 0 {
			if _, err := dst.ExecContext(ctx,
				`INSERT INTO sqlite_sequence (name, seq) VALUES ('events', ?)`, int64(target)); err != nil {
				return fmt.Errorf("seed SQLite revision counter: %w", err)
			}
		}
	default:
		return fmt.Errorf("unknown dialect %q (want \"sqlite\" or \"postgres\")", dialect)
	}
	return nil
}

// copyBatchToSQL writes one page of objects in a single transaction: a CREATE event per
// object (which allocates its new revision) and the live row that points at it.
//
// The event is not bookkeeping. An object whose key has no surviving event reads fine but
// cannot be reconstructed at any past revision, so a revision-pinned list silently omits it —
// the "missing bases" damage class both backends have a repair tool for. Writing the base here
// is what stops a rollback creating it.
func copyBatchToSQL(ctx context.Context, dst *sql.DB, kvs []*t4.KeyValue) (int, error) {
	copied := 0
	tx, err := dst.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()

	for _, kv := range kvs {
		// Only real API keys. t4store's own bookkeeping — the genesis marker and the burn
		// sentinels the forward migration writes — lives on keys deliberately sorted BEFORE
		// every "/"-prefixed resource key, precisely so the apiserver never sees them. They
		// must not be carried into the SQL store either: objects.value is NOT NULL, and a
		// sentinel is not an object.
		if len(kv.Key) == 0 || kv.Key[0] != '/' || kv.Value == nil {
			continue
		}
		var rev int64
		if err := tx.QueryRowContext(ctx,
			`INSERT INTO events (key, event_type, value) VALUES (?, 'CREATE', ?) RETURNING revision`,
			kv.Key, kv.Value).Scan(&rev); err != nil {
			return copied, fmt.Errorf("write base event for %q: %w", kv.Key, err)
		}
		version := kv.Version
		if version <= 0 {
			version = 1
		}
		var lease any
		if kv.Lease != 0 {
			lease = kv.Lease
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO objects (key, value, create_revision, mod_revision, version, lease_expires_at)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			kv.Key, kv.Value, rev, rev, version, lease); err != nil {
			return copied, fmt.Errorf("write object %q: %w", kv.Key, err)
		}
		copied++
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return copied, nil
}
