package pgstore

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// schemaStmts are the Postgres-dialect counterpart to sqlstore's schemaSQLite: the
// same objects/events/meta logical model (see storage-sql/docs/postgres-ha-design.md
// §1), translated to Postgres types and idioms. One statement per element because
// the pgx driver runs a single statement per Exec (extended protocol).
//
//   - BLOB -> BYTEA, INTEGER -> BIGINT.
//   - key columns are COLLATE "C" (byte order), NOT Postgres's locale-based
//     default collation: the whole storage layer assumes byte-wise key ordering
//     (prefix-range scans via prefixRangeEnd, continue tokens, ORDER BY key), the
//     same as SQLite's BINARY collation. Without it, range bounds like
//     "/pods/default/" < "/pods/default0" don't hold and recursive lists return
//     nothing.
//   - revision is `bigint GENERATED ALWAYS AS IDENTITY` (crash-safe, WAL-logged
//     with the row — design §3: what makes max(revision)+1 safe across a Patroni
//     failover once a promoted standby holds every acked revision).
//   - events is RANGE-PARTITIONED by revision (design §7.2) so compaction reclaims
//     history by DROP PARTITION (O(1), no autovacuum churn) instead of a bulk
//     DELETE. The partition key (revision) is therefore in the PRIMARY KEY.
//     Partitions are created by ensureUpcomingPartitions (at Setup and by the
//     maintenance loop, which stays ahead of the current revision).
var schemaStmts = []string{
	`CREATE TABLE IF NOT EXISTS objects (
		key              TEXT COLLATE "C" PRIMARY KEY,
		value            BYTEA NOT NULL,
		create_revision  BIGINT NOT NULL,
		mod_revision     BIGINT NOT NULL,
		version          BIGINT NOT NULL,
		lease_expires_at BIGINT
	)`,
	`CREATE TABLE IF NOT EXISTS events (
		revision   BIGINT GENERATED ALWAYS AS IDENTITY,
		key        TEXT COLLATE "C" NOT NULL,
		event_type TEXT NOT NULL CHECK (event_type IN ('CREATE', 'UPDATE', 'DELETE')),
		value      BYTEA,
		created_at BIGINT NOT NULL DEFAULT 0,
		PRIMARY KEY (revision)
	) PARTITION BY RANGE (revision)`,
	`CREATE INDEX IF NOT EXISTS events_key_idx ON events (key, revision)`,
	// PARTIAL, because the sweep's predicate is partial. PostgreSQL has NO native row TTL —
	// no EXPIRE, and pg_cron/pg_partman are extensions this image does not ship — so lease
	// expiry is our maintenance sweep, and the closest thing to a "Postgres TTL" is making
	// that sweep's scan free. It was not: MEASURED on engix99, the sweep planned as
	//
	//   Seq Scan on objects ... Rows Removed by Filter: 30228, Buffers: shared hit=3591
	//
	// to find THREE expiring rows, on every maintenance tick. Only a tiny minority of
	// objects ever carry a lease (3 of 30,231 there), so indexing the whole column would be
	// mostly dead weight; WHERE lease_expires_at IS NOT NULL indexes exactly the rows the
	// sweep can act on and skips the 99.99% it cannot.
	`CREATE INDEX IF NOT EXISTS objects_lease_expiry_idx ON objects (lease_expires_at) WHERE lease_expires_at IS NOT NULL`,
	`CREATE TABLE IF NOT EXISTS meta (
		key   TEXT COLLATE "C" PRIMARY KEY,
		value BIGINT NOT NULL
	)`,
}

// partitionSize is how many revisions one events partition spans. Compaction
// drops whole partitions once their entire revision range is at/below the
// watermark, so this is the reclaim granularity. A var so tests can shrink it.
var partitionSize uint64 = 1_000_000

// partitionAhead is how many partitions past the current revision's own to keep
// pre-created, so a write never lands on a not-yet-existing partition between
// maintenance ticks.
const partitionAhead = 2

// createPartition creates events partition n (revision range [n*size, (n+1)*size))
// if it doesn't already exist. n and size are internal, never caller input, so
// interpolating them is safe.
func createPartition(ctx context.Context, pool *pgxpool.Pool, n uint64) error {
	lo := n * partitionSize
	hi := (n + 1) * partitionSize
	_, err := pool.Exec(ctx, fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS events_p%d PARTITION OF events FOR VALUES FROM (%d) TO (%d)`, n, lo, hi))
	return err
}

// ensureUpcomingPartitions makes sure the partition holding the current revision
// and the next partitionAhead exist, so writes never outrun their partition. Cheap
// and idempotent; called at Setup and every maintenance tick.
func ensureUpcomingPartitions(ctx context.Context, pool *pgxpool.Pool) error {
	var maxRev uint64
	if err := pool.QueryRow(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&maxRev); err != nil {
		return err
	}
	base := maxRev / partitionSize
	for n := base; n <= base+partitionAhead; n++ {
		if err := createPartition(ctx, pool, n); err != nil {
			return err
		}
	}
	return nil
}

// Setup applies the schema, creates the initial events partitions, and seeds the
// genesis event if events is empty so a brand-new store's revision starts at 1
// (APIObjectVersioner rejects 0) — mirroring sqlstore.Setup / etcd.
//
// The genesis row does NOT specify revision: the GENERATED ALWAYS identity assigns
// it (1, being the first insert). WHERE NOT EXISTS keeps it idempotent across
// restarts. Its key "" never collides with a real key and sorts before every prefix.
func Setup(ctx context.Context, pool *pgxpool.Pool) error {
	for _, stmt := range schemaStmts {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	if err := ensureUpcomingPartitions(ctx, pool); err != nil {
		return err
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO events (key, event_type, value, created_at)
		SELECT '', 'DELETE', NULL, EXTRACT(EPOCH FROM now())::bigint
		WHERE NOT EXISTS (SELECT 1 FROM events)`)
	return err
}
