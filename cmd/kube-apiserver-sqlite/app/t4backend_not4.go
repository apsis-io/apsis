//go:build !t4

package app

import (
	"context"
	"fmt"
	"time"
)

// t4ConfigureBackend (default/no-t4 build): this binary carries no t4store, so
// --storage-t4-datadir has nothing to open. Fail clearly and point at the t4 build.
// Build with `-tags t4` (the "t4 image") to get the real implementation (t4backend_t4.go).
func t4ConfigureBackend(_ context.Context, _, _ string, _ bool, _ time.Duration) (any, func(), error) {
	return nil, nil, fmt.Errorf("--storage-t4-datadir is set but this binary was built without t4 support; rebuild the kube-apiserver-sqlite with -tags t4")
}
