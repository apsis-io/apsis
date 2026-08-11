//go:build !cgosqlite

package sqlstore

import (
	"fmt"
	"sync"

	"modernc.org/sqlite"
)

// This is the DEFAULT build: the pure-Go modernc.org/sqlite driver — no CGO, no
// C toolchain, cross-compiles trivially. Build with `-tags cgosqlite` to swap in
// the CGO C driver instead (driver_cgo.go); the two files provide the same three
// driver-coupled things (name, DSN syntax, commit-hook registration) behind
// mutually-exclusive build tags, so the rest of sqlstore is driver-agnostic.
//
// Trade-off vs the C driver: modernc's page cache (PRAGMA cache_size) is Go-heap
// (anon) memory, so it counts against the process's GC heap and adds GC pressure;
// the C build's cache is malloc'd off-heap. See WithCacheSize and the docs.

const sqliteDriverName = "sqlite"

// driverSupportsReplica reports whether this driver can be used with the embedded
// litestream replica (WithReplica). litestream itself uses the modernc driver, so
// only the modernc build shares a consistent WAL view with it; see driver_cgo.go.
const driverSupportsReplica = true

var registerDriverOnce sync.Once

// registerSQLiteDriver wires globalCommitNotifier to every connection's commit
// hook so watchers wake immediately on a write. modernc's RegisterConnectionHook
// is package-level (driver-wide), so this runs exactly once per process.
func registerSQLiteDriver() {
	registerDriverOnce.Do(func() {
		sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
			if hr, ok := conn.(sqlite.HookRegisterer); ok {
				hr.RegisterCommitHook(func() int32 {
					globalCommitNotifier.broadcast()
					return 0 // non-zero would abort the commit as a rollback
				})
			}
			return nil
		})
	})
}

// sqliteDSN renders p into modernc's URL-pragma DSN syntax (_pragma=name(value)).
// busy_timeout and temp_store are always applied; the rest are conditional.
func sqliteDSN(target string, p dsnParams) string {
	q := "_pragma=busy_timeout(5000)&_pragma=temp_store(memory)"
	if p.cacheSize != 0 {
		q += fmt.Sprintf("&_pragma=cache_size(%d)", p.cacheSize)
	}
	if p.synchronous != "" {
		q += fmt.Sprintf("&_pragma=synchronous(%s)", p.synchronous)
	}
	if p.journalWAL {
		q += "&_pragma=journal_mode(WAL)"
	}
	if p.autoVacuum {
		q += "&_pragma=auto_vacuum(incremental)"
	}
	dsn := target + "?" + q
	if p.txImmediate {
		dsn += "&_txlock=immediate" // a modernc DSN option, not a PRAGMA
	}
	return dsn
}
