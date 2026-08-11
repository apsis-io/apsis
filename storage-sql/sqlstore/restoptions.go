package sqlstore

import (
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
)

// RESTOptionsGetter is the seam this whole prototype exists to exercise:
// instead of EtcdOptions.ApplyTo wiring a genericapiserver.Config's
// RESTOptionsGetter to an etcd3-backed factory, this hands every resource a
// storage.Interface backed by a Store. All resources share one DB (and so
// one global revision counter across the whole keyspace, matching etcd's
// own single flat store), differing only in their key prefix.
//
// Usable directly wherever a generic.RESTOptionsGetter is expected — for an
// aggregated API server (see storage-sql/wardle) that's typically
// serverConfig.RESTOptionsGetter after skipping EtcdOptions.ApplyTo; for
// core kube-apiserver it's config.KubeAPIs.ControlPlane.Generic.RESTOptionsGetter
// after skipping the equivalent, before Config.Complete().
type RESTOptionsGetter struct {
	db              *DB
	prefix          string
	codec           runtime.Codec
	encodeVersioner runtime.GroupVersioner
}

// NewRESTOptionsGetter returns a RESTOptionsGetter. prefix is the base key
// prefix (e.g. "/registry"); each resource gets prefix+"/"+resource.Resource,
// mirroring what a real storagebackend.Config-derived factory computes.
func NewRESTOptionsGetter(db *DB, prefix string, codec runtime.Codec, encodeVersioner runtime.GroupVersioner) *RESTOptionsGetter {
	return &RESTOptionsGetter{db: db, prefix: prefix, codec: codec, encodeVersioner: encodeVersioner}
}

func (g *RESTOptionsGetter) GetRESTOptions(resource schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	return generic.RESTOptions{
		StorageConfig: &storagebackend.ConfigForResource{
			Config: storagebackend.Config{
				Codec:           g.codec,
				EncodeVersioner: g.encodeVersioner,
			},
			GroupResource: resource,
		},
		Decorator: func(
			config *storagebackend.ConfigForResource,
			resourcePrefix string,
			keyFunc func(obj runtime.Object) (string, error),
			newFunc, newListFunc func() runtime.Object,
			getAttrsFunc storage.AttrFunc,
			trigger storage.IndexerFuncs,
			indexers *cache.Indexers,
		) (storage.Interface, factory.DestroyFunc, error) {
			s := New(g.db, config.Codec, newFunc, newListFunc, resourcePrefix, resource)
			return s, func() {}, nil
		},
		DeleteCollectionWorkers: 1,
		ResourcePrefix:          g.prefix + "/" + resource.Resource,
		CountMetricPollPeriod:   time.Minute,
	}, nil
}

// wrappingRESTOptionsGetter delegates everything to inner (a real,
// etcd3-backed getter) except the Decorator, which it replaces with one
// backed by sqlstore. This is the better fit for a server with many
// distinct resource types and API groups (core kube-apiserver: pods,
// services, deployments, ...) where recomputing the correct per-resource
// Codec/EncodeVersioner/ResourcePrefix ourselves would just be reimplementing
// what the real StorageFactory-derived getter already gets right — instead,
// ask it, then swap out only the one thing that matters here.
type wrappingRESTOptionsGetter struct {
	inner generic.RESTOptionsGetter
	db    *DB
}

// WrapRESTOptionsGetter returns a generic.RESTOptionsGetter that answers
// every GetRESTOptions call exactly as inner would, except that objects end
// up stored via sqlstore instead of whatever backend inner was configured
// for (normally etcd3). Call this after the real config/options machinery
// has already built inner (so Codec/EncodeVersioner/ResourcePrefix are
// correct for every resource) but before Config.Complete(), since storage
// construction happens later, during server chain creation.
func WrapRESTOptionsGetter(inner generic.RESTOptionsGetter, db *DB) generic.RESTOptionsGetter {
	return &wrappingRESTOptionsGetter{inner: inner, db: db}
}

func (w *wrappingRESTOptionsGetter) GetRESTOptions(resource schema.GroupResource, example runtime.Object) (generic.RESTOptions, error) {
	opts, err := w.inner.GetRESTOptions(resource, example)
	if err != nil {
		return opts, err
	}
	db := w.db
	opts.Decorator = func(
		config *storagebackend.ConfigForResource,
		resourcePrefix string,
		keyFunc func(obj runtime.Object) (string, error),
		newFunc, newListFunc func() runtime.Object,
		getAttrsFunc storage.AttrFunc,
		trigger storage.IndexerFuncs,
		indexers *cache.Indexers,
	) (storage.Interface, factory.DestroyFunc, error) {
		s := New(db, config.Codec, newFunc, newListFunc, resourcePrefix, resource)
		return s, func() {}, nil
	}
	return opts, nil
}
