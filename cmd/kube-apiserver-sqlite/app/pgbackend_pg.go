//go:build pg

package app

import (
	"context"
	"time"

	"github.com/apsis-io/apsis/storage-sql/pgstore"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/klog/v2"
)

// pgConfigureBackend (pg build) opens a pgstore.DB against dsn, starts its
// maintenance loop if compaction > 0, and registers factory.CreateSQLite to build
// pgstore-backed storage.Interfaces. Returns the DB as the opaque SQLiteDB marker.
// Only compiled into a binary built with `-tags pg` (the "pg image") — the default
// "sqlite image" gets the !pg stub instead, so it never pulls in pgx.
func pgConfigureBackend(ctx context.Context, dsn string, compaction time.Duration, replicaReads bool) (marker any, err error) {
	var opts []pgstore.Option
	if replicaReads {
		klog.InfoS("kube-apiserver-sqlite: enabling pgstore revision-gated replica reads (reads off standbys)")
		opts = append(opts, pgstore.WithReplicaReads())
	}
	pgdb, err := pgstore.Open(ctx, dsn, opts...)
	if err != nil {
		return nil, err
	}
	if compaction > 0 {
		klog.InfoS("kube-apiserver-sqlite: enabling pgstore compaction/TTL sweep", "interval", compaction)
		pgdb.StartMaintenance(compaction)
	}
	// The datastore half of /readyz. Without it the probe answers "this process is alive"
	// and nothing more, which is how a four-minute outage on 2026-08-13 reported 200
	// throughout while PostgreSQL refused every query with 57P03.
	factory.CreateSQLiteHealthCheck = func(
		_ storagebackend.Config, _ <-chan struct{},
	) (func() error, error) {
		return func() error {
			pctx, cancel := context.WithTimeout(context.Background(), storageProbeTimeout)
			defer cancel()
			return pgdb.Ping(pctx)
		}, nil
	}
	factory.CreateSQLite = func(
		c storagebackend.ConfigForResource,
		newFunc, newListFunc func() runtime.Object,
		resourcePrefix string,
	) (storage.Interface, factory.DestroyFunc, error) {
		s := pgstore.New(pgdb, c.Codec, newFunc, newListFunc, resourcePrefix, c.GroupResource)
		return s, func() {}, nil
	}
	return pgdb, nil
}
