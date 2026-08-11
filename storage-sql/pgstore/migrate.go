package pgstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// migrateBatchSize is how many rows one pipelined insert batch carries.
var migrateBatchSize = 1000

// MigrateFromSQLite copies a sqlstore (SQLite) database into a freshly-opened
// pgstore (Postgres) database, preserving every object, event, and — crucially —
// REVISION, so clients' resourceVersions stay valid across the switch (watches
// and lists see no revision discontinuity). It works because the two backends are
// the same logical database: identical objects/events/meta schema, byte-identical
// encoded values (same apiserver codec), same monotonic revision numbering.
//
//   - src is a *sql.DB over the SQLite file; the CALLER registers the sqlite
//     driver (e.g. by importing sqlstore / modernc) — pgstore stays pgx-only.
//   - dst must be a fresh pgstore.DB (Open just ran; no writes since). Its
//     auto-seeded genesis row is discarded and replaced by the source's rows.
//
// OFFLINE: no writes to either side during the copy (stop the apiserver, migrate,
// restart with --storage-pg-dsn). A live zero-downtime migration is a follow-up.
func MigrateFromSQLite(ctx context.Context, src *sql.DB, dst *DB) error {
	var maxRev uint64
	if err := src.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&maxRev); err != nil {
		return fmt.Errorf("read source max revision: %w", err)
	}
	if maxRev == 0 {
		return fmt.Errorf("source has no events — not a sqlstore database, or it's empty")
	}

	// Ensure the events partitions cover the whole [1, maxRev] range before any
	// insert routes a row to a not-yet-existing partition.
	for n := uint64(0); n <= maxRev/partitionSize; n++ {
		if err := createPartition(ctx, dst.pool, n); err != nil {
			return fmt.Errorf("create events partition %d: %w", n, err)
		}
	}

	dst.writeMu.Lock()
	defer dst.writeMu.Unlock()

	tx, err := dst.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Discard pgstore's fresh state (its auto-genesis row) so the source is copied
	// verbatim.
	for _, t := range []string{"events", "objects", "meta"} {
		if _, err := tx.Exec(ctx, `DELETE FROM `+t); err != nil {
			return fmt.Errorf("clear %s: %w", t, err)
		}
	}

	if err := migrateEvents(ctx, src, tx); err != nil {
		return fmt.Errorf("copy events: %w", err)
	}
	if err := migrateObjects(ctx, src, tx); err != nil {
		return fmt.Errorf("copy objects: %w", err)
	}
	if err := migrateMeta(ctx, src, tx); err != nil {
		return fmt.Errorf("copy meta: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	// The copied events used OVERRIDING SYSTEM VALUE, which does NOT advance the
	// identity sequence — restart it past the migrated revisions so new writes
	// continue monotonically from maxRev+1.
	if _, err := dst.pool.Exec(ctx, fmt.Sprintf(
		`ALTER TABLE events ALTER COLUMN revision RESTART WITH %d`, maxRev+1)); err != nil {
		return fmt.Errorf("restart events identity: %w", err)
	}

	// Flush every bulk-loaded page to disk NOW, while all event partitions still
	// exist, and drain the checkpointer's pending-fsync queue. This is not just for
	// durability — it closes a real corruption trap: migrate's just-written event
	// partitions are dirty and NOT yet checkpointed, and the first post-migrate
	// compaction tick DROPs whole partitions whose revisions are all older than the
	// retention window (which, for a migrated backlog, is essentially all of them).
	// If a partition file is unlinked by that DROP while the checkpointer still holds
	// a pending fsync for it, Postgres hits fsync-ENOENT and PANICs (data_sync_retry
	// defaults off), leaving an unrecoverable WAL — observed live on the engix99
	// cutover. Checkpointing here means every migrated partition is durably flushed
	// (and its fsync request retired) before any DROP can reach it. Requires the
	// connecting role to be a superuser or hold pg_checkpoint (PG15+).
	if _, err := dst.pool.Exec(ctx, `CHECKPOINT`); err != nil {
		return fmt.Errorf("post-migration CHECKPOINT failed (grant the connecting role pg_checkpoint, "+
			"or run CHECKPOINT as a superuser, before starting the apiserver — otherwise the first "+
			"compaction can drop not-yet-flushed partitions and PANIC Postgres): %w", err)
	}
	return nil
}

func flushBatch(ctx context.Context, tx pgx.Tx, batch *pgx.Batch) error {
	if batch.Len() == 0 {
		return nil
	}
	return tx.SendBatch(ctx, batch).Close()
}

func migrateEvents(ctx context.Context, src *sql.DB, tx pgx.Tx) error {
	rows, err := src.QueryContext(ctx, `SELECT revision, key, event_type, value, created_at FROM events ORDER BY revision`)
	if err != nil {
		return err
	}
	defer rows.Close()
	batch := &pgx.Batch{}
	for rows.Next() {
		var rev, createdAt uint64
		var key, evType string
		var value []byte // NULL -> nil, fine for BYTEA
		if err := rows.Scan(&rev, &key, &evType, &value, &createdAt); err != nil {
			return err
		}
		batch.Queue(
			`INSERT INTO events (revision, key, event_type, value, created_at) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5)`,
			rev, key, evType, value, createdAt)
		if batch.Len() >= migrateBatchSize {
			if err := flushBatch(ctx, tx, batch); err != nil {
				return err
			}
			batch = &pgx.Batch{}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flushBatch(ctx, tx, batch)
}

func migrateObjects(ctx context.Context, src *sql.DB, tx pgx.Tx) error {
	rows, err := src.QueryContext(ctx, `SELECT key, value, create_revision, mod_revision, version, lease_expires_at FROM objects`)
	if err != nil {
		return err
	}
	defer rows.Close()
	batch := &pgx.Batch{}
	for rows.Next() {
		var key string
		var value []byte
		var createRev, modRev, version uint64
		var lease sql.NullInt64
		if err := rows.Scan(&key, &value, &createRev, &modRev, &version, &lease); err != nil {
			return err
		}
		var leaseVal any
		if lease.Valid {
			leaseVal = lease.Int64
		}
		batch.Queue(
			`INSERT INTO objects (key, value, create_revision, mod_revision, version, lease_expires_at) VALUES ($1, $2, $3, $4, $5, $6)`,
			key, value, createRev, modRev, version, leaseVal)
		if batch.Len() >= migrateBatchSize {
			if err := flushBatch(ctx, tx, batch); err != nil {
				return err
			}
			batch = &pgx.Batch{}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flushBatch(ctx, tx, batch)
}

func migrateMeta(ctx context.Context, src *sql.DB, tx pgx.Tx) error {
	rows, err := src.QueryContext(ctx, `SELECT key, value FROM meta`)
	if err != nil {
		return err
	}
	defer rows.Close()
	batch := &pgx.Batch{}
	for rows.Next() {
		var key string
		var value int64
		if err := rows.Scan(&key, &value); err != nil {
			return err
		}
		batch.Queue(`INSERT INTO meta (key, value) VALUES ($1, $2)`, key, value)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flushBatch(ctx, tx, batch)
}
