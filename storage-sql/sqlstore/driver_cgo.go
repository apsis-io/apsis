//go:build cgosqlite

package sqlstore

import (
	"database/sql"
	"fmt"
	"strings"
	"sync"

	sqlite3 "github.com/mattn/go-sqlite3"
)

// This is the CGO build (`go build -tags cgosqlite`, needs CGO_ENABLED=1 + a C
// toolchain): the mattn/go-sqlite3 driver over the real C SQLite amalgamation,
// swapped in for the default pure-Go modernc driver (driver_modernc.go). Both
// files provide the same three driver-coupled things (name, DSN syntax,
// commit-hook registration) behind mutually-exclusive build tags.
//
// Why anyone would want this: the C driver's page cache (PRAGMA cache_size) is
// malloc'd OFF the Go GC heap, so it doesn't inflate GC pressure / heap growth
// the way modernc's Go-heap cache does — relevant on memory-constrained nodes.
// (It still counts toward the process's memcg RSS, so it is not a substitute for
// a real memory-limit raise.) Cost: CGO, a C toolchain, and no trivial
// cross-compilation. Link the system libsqlite3 instead of the bundled
// amalgamation by adding mattn's own `-tags libsqlite3` alongside `cgosqlite`.

const sqliteDriverName = "sqlite3_apsis"

// driverSupportsReplica is false for the cgo build: the embedded litestream
// replica uses the modernc driver internally, and mixing two in-process SQLite
// implementations on one WAL breaks the durability frontier (litestream's view
// can lag the mattn/C app's committed writes, so DurableRevision over-reports —
// a silent data-loss risk). Open rejects WithReplica under this build; use the
// default (modernc) build for replica durability. See storage-sql/docs.
const driverSupportsReplica = false

var registerDriverOnce sync.Once

// registerSQLiteDriver registers a mattn/go-sqlite3 driver ("sqlite3_apsis")
// whose ConnectHook (a) sets PRAGMA temp_store=MEMORY — mattn, unlike modernc,
// has no _temp_store DSN key — and (b) wires globalCommitNotifier to each
// connection's commit hook so watchers wake immediately on a write. Runs exactly
// once per process (a duplicate sql.Register would panic).
func registerSQLiteDriver() {
	registerDriverOnce.Do(func() {
		sql.Register(sqliteDriverName, &sqlite3.SQLiteDriver{
			ConnectHook: func(conn *sqlite3.SQLiteConn) error {
				if _, err := conn.Exec("PRAGMA temp_store=MEMORY", nil); err != nil {
					return err
				}
				conn.RegisterCommitHook(func() int {
					globalCommitNotifier.broadcast()
					return 0 // non-zero would abort the commit as a rollback
				})
				return nil
			},
		})
	})
}

// sqliteDSN renders p into mattn's DSN param syntax (_name=value). temp_store is
// set in the ConnectHook above (mattn has no _temp_store DSN key), not here.
func sqliteDSN(target string, p dsnParams) string {
	kv := []string{"_busy_timeout=5000"}
	if p.cacheSize != 0 {
		kv = append(kv, fmt.Sprintf("_cache_size=%d", p.cacheSize))
	}
	if p.synchronous != "" {
		kv = append(kv, "_synchronous="+p.synchronous)
	}
	if p.journalWAL {
		kv = append(kv, "_journal_mode=WAL")
	}
	if p.autoVacuum {
		kv = append(kv, "_auto_vacuum=incremental")
	}
	if p.txImmediate {
		kv = append(kv, "_txlock=immediate")
	}
	return target + "?" + strings.Join(kv, "&")
}
