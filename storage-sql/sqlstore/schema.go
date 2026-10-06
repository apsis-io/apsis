package sqlstore

import (
	"context"
	"database/sql"
)

// schemaSQLite creates the objects/events tables if they don't already exist.
// This is a stand-in for real migration tooling (goose, planned separately)
// good enough for a fresh database in tests and the initial prototype.
const schemaSQLite = `
CREATE TABLE IF NOT EXISTS objects (
	key              TEXT PRIMARY KEY,
	value            BLOB NOT NULL,
	create_revision  INTEGER NOT NULL,
	mod_revision     INTEGER NOT NULL,
	version          INTEGER NOT NULL,
	lease_expires_at INTEGER
);

CREATE TABLE IF NOT EXISTS events (
	revision   INTEGER PRIMARY KEY AUTOINCREMENT,
	key        TEXT NOT NULL,
	event_type TEXT NOT NULL CHECK (event_type IN ('CREATE', 'UPDATE', 'DELETE')),
	value      BLOB
);
CREATE INDEX IF NOT EXISTS events_key_idx ON events (key, revision);

CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value INTEGER NOT NULL
);

-- Only a handful of objects ever carry a lease (corev1 Events within their
-- --event-ttl), so a partial index on just the leased rows keeps the TTL sweep's
-- scan and its MIN(lease_expires_at) due-check cheap without indexing every
-- object row. Created IF NOT EXISTS on every Setup, so existing databases pick
-- it up on their next boot with no migration step.
CREATE INDEX IF NOT EXISTS objects_lease_expiry_idx
	ON objects (lease_expires_at) WHERE lease_expires_at IS NOT NULL;
`

// Setup applies the schema to db, migrates it forward if it already exists
// from before a column was added, and seeds a genesis event if the events
// table is empty, so a brand-new store's current revision is 1 rather than
// 0 — mirroring etcd, whose MVCC revision starts at 1 for an empty store.
// storage.APIObjectVersioner treats 0 as "illegal", so without this every
// List/Watch against a store that has never been written to would fail.
// The genesis row's key is "" (never a real key, always sorts before every
// real prefix, so it's naturally excluded from prefix range scans).
func Setup(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, schemaSQLite); err != nil {
		return err
	}
	if err := addEventsCreatedAtColumn(ctx, db); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `
		INSERT INTO events (revision, key, event_type, value, created_at)
		SELECT 1, '', 'DELETE', NULL, unixepoch('now')
		WHERE NOT EXISTS (SELECT 1 FROM events)
	`)
	return err
}

// addEventsCreatedAtColumn adds events.created_at (needed for time-based
// compaction — see maintenance.go) if it isn't already there. Setup runs on
// every startup, not just once, and SQLite has no "ADD COLUMN IF NOT
// EXISTS", so this checks PRAGMA table_info first rather than blindly
// attempting the ALTER (which errors on an already-migrated database).
//
// The DEFAULT 0 is deliberate, not a placeholder: on a database that
// predates this column, every existing row retroactively looks "infinitely
// old" the instant this migration runs, so the very first compaction tick
// after upgrading reclaims the entire pre-existing backlog automatically —
// no separate one-off backfill script needed. Freshly-inserted rows always
// write a real unixepoch('now') explicitly (see writeStmts.insertEvent and
// the genesis-row insert above) rather than relying on this default.
func addEventsCreatedAtColumn(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT 1 FROM pragma_table_info('events') WHERE name = 'created_at'`)
	if err != nil {
		return err
	}
	exists := rows.Next()
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	if exists {
		return nil
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE events ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0`)
	return err
}
