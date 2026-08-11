//go:build !pg

package app

import (
	"context"
	"fmt"
	"time"
)

// pgConfigureBackend (default/no-pg build): this binary — the lean "sqlite image"
// — was built without Postgres support, so it carries no pgx/pgstore. If
// --storage-pg-dsn is set, fail clearly and point at the pg build. Build with
// `-tags pg` (the "pg image") to get the real implementation (pgbackend_pg.go).
func pgConfigureBackend(_ context.Context, _ string, _ time.Duration, _ bool) (any, error) {
	return nil, fmt.Errorf("--storage-pg-dsn is set but this binary was built without Postgres support; rebuild the kube-apiserver-sqlite with -tags pg")
}
