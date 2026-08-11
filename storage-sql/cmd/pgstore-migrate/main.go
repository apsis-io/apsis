// Command pgstore-migrate copies a sqlstore (SQLite) database into a fresh
// pgstore (Postgres) database, preserving every object, event, and revision
// (client resourceVersions stay valid), via pgstore.MigrateFromSQLite.
//
// Run it OFFLINE — the apiserver whose SQLite DB you're migrating must be
// stopped so nothing writes to it during the copy — then restart the apiserver
// pointed at Postgres with --storage-pg-dsn:
//
//	# 1. stop the apiserver
//	# 2. migrate its DB into a fresh Postgres database
//	pgstore-migrate --sqlite-file /dev/shm/kas-sqlite/kas.db \
//	    --pg-dsn 'postgres://kube:pw@127.0.0.1:5432/kube?sslmode=disable'
//	# 3. restart the apiserver with --storage-pg-dsn '<same dsn>'
//
// The destination must be a FRESH Postgres database (empty); its schema is
// applied on open. The Postgres server needs wal_level=logical for the
// apiserver's watch path afterward (not for the migration itself).
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/apsis-io/apsis/storage-sql/pgstore"
	_ "modernc.org/sqlite" // registers the "sqlite" driver for sql.Open
)

func main() {
	sqliteFile := flag.String("sqlite-file", "", "path to the source sqlstore SQLite database (e.g. kas.db)")
	pgDSN := flag.String("pg-dsn", "", "destination Postgres connection string/URL (a FRESH database; its schema is applied)")
	flag.Parse()
	if *sqliteFile == "" || *pgDSN == "" {
		fmt.Fprintln(os.Stderr, "usage: pgstore-migrate --sqlite-file <path> --pg-dsn <conn>")
		flag.PrintDefaults()
		os.Exit(2)
	}
	ctx := context.Background()

	src, err := sql.Open("sqlite", "file:"+*sqliteFile+"?_pragma=busy_timeout(5000)")
	if err != nil {
		log.Fatalf("open sqlite %q: %v", *sqliteFile, err)
	}
	defer src.Close()
	if err := src.PingContext(ctx); err != nil {
		log.Fatalf("open sqlite %q: %v", *sqliteFile, err)
	}

	dst, err := pgstore.Open(ctx, *pgDSN)
	if err != nil {
		log.Fatalf("open postgres: %v", err)
	}
	defer dst.Close()

	log.Printf("migrating %s -> Postgres ...", *sqliteFile)
	if err := pgstore.MigrateFromSQLite(ctx, src, dst); err != nil {
		log.Fatalf("migration failed: %v", err)
	}
	log.Printf("migration complete")
}
