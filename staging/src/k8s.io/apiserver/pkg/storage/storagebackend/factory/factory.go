/*
Copyright 2016 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package factory

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/etcd3/metrics"
	"k8s.io/apiserver/pkg/storage/storagebackend"
)

// DestroyFunc is to destroy any resources used by the storage returned in Create() together.
type DestroyFunc func()

// CreateSQLite, when non-nil, is consulted by Create before its usual
// Type-based dispatch whenever c.SQLiteDB is set. Not called directly by
// this package at import time — registered by whoever links in a sqlstore
// implementation (see storage-sql/sqlstore), so this package itself never
// needs to import it (avoiding an import cycle: sqlstore already depends on
// this package for the DestroyFunc type).
var CreateSQLite func(c storagebackend.ConfigForResource, newFunc, newListFunc func() runtime.Object, resourcePrefix string) (storage.Interface, DestroyFunc, error)

// Create creates a storage backend based on given config.
func Create(c storagebackend.ConfigForResource, newFunc, newListFunc func() runtime.Object, resourcePrefix string) (storage.Interface, DestroyFunc, error) {
	if c.SQLiteDB != nil && CreateSQLite != nil {
		return CreateSQLite(c, newFunc, newListFunc, resourcePrefix)
	}
	switch c.Type {
	case storagebackend.StorageTypeETCD2:
		return nil, nil, fmt.Errorf("%s is no longer a supported storage backend", c.Type)
	case storagebackend.StorageTypeUnset, storagebackend.StorageTypeETCD3:
		return newETCD3Storage(c, newFunc, newListFunc, resourcePrefix)
	default:
		return nil, nil, fmt.Errorf("unknown storage type: %s", c.Type)
	}
}

// CreateSQLiteHealthCheck is the health/readiness twin of CreateSQLite, and it exists
// because its ABSENCE cost a four-minute control-plane outage nobody's monitoring saw.
//
// Create (above) short-circuits on c.SQLiteDB, but CreateHealthCheck and CreateReadyCheck
// did not: they dispatch on c.Type, which a non-etcd backend leaves unset, so they built an
// etcd3 probe against an --etcd-servers value that is a placeholder. That probe fails
// permanently, so cmd/kube-apiserver-sqlite set SkipHealthEndpoints and removed the storage
// probe ENTIRELY rather than let it report false unhealth — a reasonable local decision that
// left /healthz and /readyz structurally unable to notice the datastore was gone. On
// 2026-08-13 both returned 200 for the whole window in which PostgreSQL could not serve a
// single query.
//
// A readiness probe that does not touch the datastore cannot answer "can this apiserver
// serve", only "is this process alive" — and a probe that answers a narrower question than
// the one being asked does not return "unknown", it returns "yes".
//
// Left nil, behaviour is exactly as before.
var CreateSQLiteHealthCheck func(c storagebackend.Config, stopCh <-chan struct{}) (func() error, error)

// CreateHealthCheck creates a healthcheck function based on given config.
func CreateHealthCheck(c storagebackend.Config, stopCh <-chan struct{}) (func() error, error) {
	if c.SQLiteDB != nil && CreateSQLiteHealthCheck != nil {
		return CreateSQLiteHealthCheck(c, stopCh)
	}
	switch c.Type {
	case storagebackend.StorageTypeETCD2:
		return nil, fmt.Errorf("%s is no longer a supported storage backend", c.Type)
	case storagebackend.StorageTypeUnset, storagebackend.StorageTypeETCD3:
		return newETCD3HealthCheck(c, stopCh)
	default:
		return nil, fmt.Errorf("unknown storage type: %s", c.Type)
	}
}

func CreateReadyCheck(c storagebackend.Config, stopCh <-chan struct{}) (func() error, error) {
	if c.SQLiteDB != nil && CreateSQLiteHealthCheck != nil {
		return CreateSQLiteHealthCheck(c, stopCh)
	}
	switch c.Type {
	case storagebackend.StorageTypeETCD2:
		return nil, fmt.Errorf("%s is no longer a supported storage backend", c.Type)
	case storagebackend.StorageTypeUnset, storagebackend.StorageTypeETCD3:
		return newETCD3ReadyCheck(c, stopCh)
	default:
		return nil, fmt.Errorf("unknown storage type: %s", c.Type)
	}
}

func CreateProber(c storagebackend.Config) (Prober, error) {
	switch c.Type {
	case storagebackend.StorageTypeETCD2:
		return nil, fmt.Errorf("%s is no longer a supported storage backend", c.Type)
	case storagebackend.StorageTypeUnset, storagebackend.StorageTypeETCD3:
		return newETCD3ProberMonitor(c)
	default:
		return nil, fmt.Errorf("unknown storage type: %s", c.Type)
	}
}

func CreateMonitor(c storagebackend.Config) (metrics.Monitor, error) {
	switch c.Type {
	case storagebackend.StorageTypeETCD2:
		return nil, fmt.Errorf("%s is no longer a supported storage backend", c.Type)
	case storagebackend.StorageTypeUnset, storagebackend.StorageTypeETCD3:
		return newETCD3ProberMonitor(c)
	default:
		return nil, fmt.Errorf("unknown storage type: %s", c.Type)
	}
}

// Prober is an interface that defines the Probe function for doing etcd readiness/liveness checks.
type Prober interface {
	Probe(ctx context.Context) error
	Close() error
}
