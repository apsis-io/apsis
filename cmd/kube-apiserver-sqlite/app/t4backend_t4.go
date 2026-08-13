//go:build t4

package app

import (
	"context"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	"github.com/apsis-io/apsis/storage-sql/t4store"
	"github.com/apsis-io/apsis/storage-sql/t4store/objectfs"
	"github.com/t4db/t4"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/klog/v2"
)

// t4ConfigureBackend (t4 build) opens an embedded t4 node at dataDir and registers
// factory.CreateSQLite to build t4store-backed storage.Interfaces over it — t4's NATIVE KV
// API, not its etcd-compatible gRPC endpoint, so there is no serialization or loopback
// network hop between the apiserver and a database running in its own process.
//
// One node is shared by every resource; each resource gets its own Store over it, so the
// TTL sweep interval is set once here rather than per Store (see t4store.WithSweepInterval).
// Only compiled into a binary built with `-tags t4`; the default build gets the !t4 stub.
func t4ConfigureBackend(ctx context.Context, dataDir, archiveDir string, archiveSync bool, sweep time.Duration) (marker any, closeFn func(), err error) {
	cfg := t4.Config{DataDir: dataDir}

	// An archive is not optional in any real deployment. t4 reclaims a WAL segment only after
	// the uploader has archived it, and the uploader only exists when an ObjectStore is set —
	// so with none configured the WAL grows forever. Measured on an idle cluster: ~6 new
	// segments a minute, 8,400 a day, first segment still present 41 minutes later.
	if archiveDir == "" {
		klog.InfoS("kube-apiserver-sqlite: WARNING no --storage-t4-archive set; t4's WAL " +
			"will grow WITHOUT BOUND (segments are only reclaimed once archived) and nothing " +
			"survives loss of the data directory. Acceptable for a scratch cluster, not for a " +
			"control plane you intend to keep.")
	} else {
		store, sErr := t4store.OpenArchive(ctx, archiveDir)
		if sErr != nil {
			return nil, nil, sErr
		}
		cfg.ObjectStore = store
		// Synchronous archiving makes every write wait for a second fsync, on the archive's
		// disk. That is the right trade only when the DATA directory is not itself durable
		// (an emptyDir, a ramdisk); with a real volume the local WAL fsync already protects
		// every acknowledged write, and archiving asynchronously keeps write latency at one
		// fsync instead of two.
		cfg.WALSyncUpload = &archiveSync
		if _, isLocal := store.(*objectfs.Store); isLocal && sameVolume(dataDir, archiveDir) {
			klog.InfoS("kube-apiserver-sqlite: --storage-t4-archive is on the SAME volume as "+
				"the data directory; this reclaims the WAL but adds no durability, since one disk "+
				"failure takes both", "dataDir", dataDir, "archiveDir", archiveDir)
		}
		klog.InfoS("kube-apiserver-sqlite: t4 WAL archiving enabled",
			"archive", archiveDir, "synchronous", archiveSync)
	}

	node, err := t4.Open(cfg)
	if err != nil {
		return nil, nil, err
	}
	klog.InfoS("kube-apiserver-sqlite: storing objects via t4store (embedded t4, native API)",
		"dataDir", dataDir, "ttlSweepInterval", sweep)

	var stores []*t4store.Store
	// t4 is EMBEDDED, so there is no connection to lose — but "no remote" is not the same
	// as "always healthy", and a probe that can only answer yes is the defect this whole
	// seam exists to fix. Reading the current revision touches the store for real: it fails
	// if the node is closed or its data directory has gone away.
	factory.CreateSQLiteHealthCheck = func(
		_ storagebackend.Config, _ <-chan struct{},
	) (func() error, error) {
		return func() error {
			if node.CurrentRevision() == 0 {
				return fmt.Errorf("t4 node reports revision 0: not open, or its data directory is gone")
			}
			return nil
		}, nil
	}
	factory.CreateSQLite = func(
		c storagebackend.ConfigForResource,
		newFunc, newListFunc func() runtime.Object,
		resourcePrefix string,
	) (storage.Interface, factory.DestroyFunc, error) {
		s := t4store.New(node, c.Codec, newFunc, newListFunc, resourcePrefix, c.GroupResource,
			t4store.WithSweepInterval(sweep))
		stores = append(stores, s)
		return s, func() { _ = s.Close() }, nil
	}
	return node, func() {
		for _, s := range stores {
			_ = s.Close()
		}
		_ = node.Close()
	}, nil
}

// sameVolume reports whether two paths live on the same filesystem, so an archive that adds no
// failure-domain separation can say so rather than imply durability it does not have.
//
// It walks up to the nearest existing ancestor, because this runs BEFORE t4 creates the data
// directory: statting a path that does not exist yet would quietly return false and the
// warning would never fire, which is worse than not having the check at all.
func sameVolume(a, b string) bool {
	da, oka := deviceOf(a)
	db, okb := deviceOf(b)
	return oka && okb && da == db
}

func deviceOf(path string) (uint64, bool) {
	for p := filepath.Clean(path); ; p = filepath.Dir(p) {
		var st syscall.Stat_t
		if err := syscall.Stat(p, &st); err == nil {
			return uint64(st.Dev), true
		}
		if p == "/" || p == "." {
			return 0, false
		}
	}
}
