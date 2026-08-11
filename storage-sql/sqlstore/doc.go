// Package sqlstore implements k8s.io/apiserver/pkg/storage.Interface directly
// against a SQL database, without emulating etcd's gRPC API (contrast with
// k3s's kine). The initial (and so far only) backend is SQLite, targeting
// single-node control planes where there is exactly one writer by
// construction and no consensus problem to solve. A Postgres backend for HA
// deployments, sharing this same schema and CAS logic, is planned but not
// yet implemented.
//
// Schema: two tables. "objects" holds current live state, one row per key.
// "events" is an append-only log of every write; its auto-incrementing
// primary key doubles as the global monotonic revision counter that backs
// resourceVersion, so there is no separate counter to maintain.
//
// Both tables are actively bounded, via the maintenance loop opted into by
// Open's WithCompactionInterval (see maintenance.go): "events" is compacted
// on a rolling time window (nothing keeps it from growing forever if this
// isn't enabled — it wasn't, for a long time, and a live cluster's
// events table grew to 96% of its total database size before this
// existed), and objects with a lease (TTL, e.g. corev1 Events via
// --event-ttl) are actively expired — a real Deleted event, not a
// lazily-filtered read, matching real etcd's own active lease expiry.
//
// Compaction follows etcd/kine's shape rather than a naive delete-by-age: it
// advances a persisted compaction watermark (meta.compact_revision), below
// which reads/watches get ResourceExpired so a lagging client relists cleanly;
// and it physically keeps, for every key, its single latest event as a
// reconstruction base (plus the current revision), so an object idle since
// before the window is still resolvable by watch and exact reads. DELETE
// events are self-contained (they carry the pre-delete value), so a watcher
// never has to reach back into possibly-compacted history to describe a
// deletion. An earlier version deleted purely by age, taking those base rows
// with it — which silently broke watch on every idle key and froze the
// generic Cacher on a live cluster until an apiserver restart.
package sqlstore
