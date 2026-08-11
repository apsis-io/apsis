// Package t4store implements storage.Interface directly over t4's native KV API — not
// through t4's etcd-compatible gRPC endpoint, which would put an encode/decode and a network
// hop in front of an embedded database. It reuses the shared storecore (Reader/Writer
// orchestration: RV validation, compaction gating, exact-at reads, continue-token paging, the
// CAS write retry loops) and implements only the per-backend driver surface over t4.Node.
//
// The contrast with sqlstore/pgstore is that t4 is already a full MVCC store — read-at-
// revision, revision-pinned paginated range, watch-from-rev, compaction, per-key leases — so
// this is a MAPPING job, the driver methods being near-one-to-one with t4.Node, rather than a
// build-MVCC-on-top-of-a-relational-store job. Snapshot reads that the SQL backends have to
// reconstruct from their events log are a single ReadOption here.
package t4store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"github.com/t4db/t4"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
)

// defaultSweepInterval bounds how late a TTL'd object can outlive its deadline. etcd's own
// lease timers are sub-second; sqlstore/pgstore sweep on their maintenance interval (minutes).
// A second is the compromise a single-node store can afford: the sweep is one prefix scan.
const defaultSweepInterval = time.Second

type Store struct {
	node          *t4.Node
	codec         runtime.Codec
	versioner     storage.Versioner
	newFunc       func() runtime.Object
	newListFunc   func() runtime.Object
	prefix        string
	groupResource schema.GroupResource
	reader        *storecore.Reader
	writer        *storecore.Writer

	sweepInterval time.Duration
	stopOnce      sync.Once
	stop          chan struct{}
	stopped       chan struct{}

	transformer      *storecore.SwappableTransformer
	watchMu          sync.Mutex
	progressWatchers map[*watcher]struct{}
}

// StoreOption configures a Store at construction.
type StoreOption func(*Store)

// WithTransformer sets the at-rest value transformer (omit for identity).
func WithTransformer(t value.Transformer) StoreOption {
	return func(s *Store) { s.transformer.Set(t) }
}

// WithSweepInterval sets how often this Store looks for TTL-expired objects; 0 disables the
// sweep entirely. It is worth setting deliberately: unlike the SQL backends, whose sweep is
// one loop per database, this one is per Store — and an apiserver builds a Store per resource,
// so the default would otherwise mean dozens of goroutines each scanning their prefix every
// second. The cost of a longer interval is only how late a TTL'd object can outlive its
// deadline (kube's own use of TTL, corev1 Events, is measured in hours).
func WithSweepInterval(d time.Duration) StoreOption {
	return func(s *Store) { s.sweepInterval = d }
}

func New(node *t4.Node, codec runtime.Codec, newFunc, newListFunc func() runtime.Object, prefix string, gr schema.GroupResource, opts ...StoreOption) *Store {
	s := &Store{
		node: node, codec: codec, versioner: storage.APIObjectVersioner{},
		newFunc: newFunc, newListFunc: newListFunc, prefix: prefix, groupResource: gr,
		sweepInterval: defaultSweepInterval,
		stop:          make(chan struct{}),
		stopped:       make(chan struct{}),
		transformer:   storecore.NewSwappableTransformer(nil),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.reader = &storecore.Reader{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: gr, Driver: s, Transformer: s.transformer}
	s.writer = &storecore.Writer{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: gr, Driver: s, Transformer: s.transformer}
	// Genesis: consume revision 1 on a fresh store so an empty collection reports a legal
	// (non-zero) list RV, and so the first real write lands strictly above a "watch from
	// current" boundary. The key sorts before every "/…"-prefixed real key and is never
	// listed or watched under a resource prefix, so it's invisible to all operations.
	if node.CurrentRevision() == 0 {
		_, _ = node.Create(context.Background(), "\x00t4store-genesis", []byte{}, 0)
	}
	if s.sweepInterval > 0 {
		go s.sweepLoop()
	} else {
		close(s.stopped) // nothing to wait for in Close
	}
	return s
}

// Close stops the TTL sweeper. It does not close the underlying t4 node — the node's
// lifetime is the caller's, since several Stores (one per resource) share one node.
func (s *Store) Close() error {
	s.stopOnce.Do(func() {
		close(s.stop)
		<-s.stopped
	})
	return nil
}

var _ storage.Interface = (*Store)(nil)

func (s *Store) Versioner() storage.Versioner { return s.versioner }

// SetTransformer swaps the at-rest value transformer, returning a function that restores the
// previous one. Safe against concurrent reads and writes — this is the hook an
// encryption-provider-config reload uses.
func (s *Store) SetTransformer(t value.Transformer) (restore func()) {
	return s.transformer.Set(t)
}

// ── storage.Interface (delegated to the shared storecore orchestration) ──

func (s *Store) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	return s.writer.Create(ctx, key, obj, out, ttl)
}
func (s *Store) Delete(ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, cachedExistingObject runtime.Object, opts storage.DeleteOptions) error {
	return s.writer.Delete(ctx, key, out, preconditions, validateDeletion, cachedExistingObject, opts)
}
func (s *Store) GuaranteedUpdate(ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object) error {
	return s.writer.GuaranteedUpdate(ctx, key, destination, ignoreNotFound, preconditions, tryUpdate, cachedExistingObject)
}
func (s *Store) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	return s.reader.Get(ctx, key, opts, out)
}
func (s *Store) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	return s.reader.GetList(ctx, key, opts, listObj)
}

// ── storecore.ReadDriver over t4.Node ──

func kvToRow(kv *t4.KeyValue) *storecore.Row {
	if kv == nil {
		return nil
	}
	return &storecore.Row{Value: kv.Value, ModRev: uint64(kv.Revision)}
}

func (s *Store) ReadRow(ctx context.Context, key string, minRev uint64) (*storecore.Row, error) {
	// minRev is a freshness floor. Single-node t4's HEAD is always >= any past revision;
	// a minRev in the future is a too-large RV.
	if minRev > 0 {
		if cur := uint64(s.node.CurrentRevision()); cur < minRev {
			return nil, storage.NewTooLargeResourceVersionError(minRev, cur, 0)
		}
	}
	kv, err := s.node.Get(key)
	if err != nil {
		return nil, err
	}
	return kvToRow(kv), nil
}

func (s *Store) ReadEventAt(ctx context.Context, key string, atRev uint64) (*storecore.Row, error) {
	kv, err := s.node.Get(key, t4.WithRevision(int64(atRev)))
	if err != nil {
		return nil, err
	}
	return kvToRow(kv), nil
}

func (s *Store) ScanObjects(ctx context.Context, keyPrefix, startKey string, recursive bool, limit int64, minRev uint64, yield func(key string, value []byte, modRev uint64) error) error {
	var opts []t4.ReadOption
	if minRev > 0 {
		opts = append(opts, t4.WithRevision(int64(minRev)))
	}
	if !recursive {
		kv, err := s.node.Get(startKey, opts...)
		if err != nil {
			return err
		}
		if kv == nil {
			return nil
		}
		return yield(kv.Key, kv.Value, uint64(kv.Revision))
	}
	lopts := append(opts, t4.WithFromKey(startKey)) // startKey already encodes exclusive resume (lastKey+"\x00")
	if limit > 0 {
		lopts = append(lopts, t4.WithLimit(limit))
	}
	kvs, err := s.node.List(keyPrefix, lopts...)
	if err != nil {
		return err
	}
	for _, kv := range kvs {
		if err := yield(kv.Key, kv.Value, uint64(kv.Revision)); err != nil {
			return err // ErrStopScan or a real error; storecore distinguishes
		}
	}
	return nil
}

func (s *Store) CountObjects(ctx context.Context, keyPrefix, startKey string, recursive bool) (int64, error) {
	if !recursive {
		kv, err := s.node.Get(startKey)
		if err != nil || kv == nil {
			return 0, err
		}
		return 1, nil
	}
	kvs, err := s.node.List(keyPrefix, t4.WithFromKey(startKey))
	if err != nil {
		return 0, err
	}
	return int64(len(kvs)), nil
}

func (s *Store) CurrentRevision(ctx context.Context) (uint64, error) {
	return uint64(s.node.CurrentRevision()), nil
}

// CompactWatermark translates between two off-by-one conventions. t4 reports the compaction
// TARGET, and — like etcd — a read pinned to exactly that revision is still servable (the
// state as of the target is what compaction preserves; only strictly older points are gone).
// storecore's watermark instead means "the newest revision that is GONE", which is the
// sql backends' natural value (MIN(revision)-1 over their surviving events log). Off by one
// in the wrong direction here rejects a list at exactly the compaction boundary, which the
// upstream suite exercises via a continue token resumed right after a compact-to-latest.
func (s *Store) CompactWatermark(ctx context.Context) (uint64, error) {
	target := s.node.CompactRevision()
	if target <= 0 {
		return 0, nil
	}
	return uint64(target - 1), nil
}

// ── storecore.WriteDriver over t4's native CAS (Create / Update / DeleteIfRevision) ──

func (s *Store) Write(ctx context.Context, key string, value []byte, expectRev uint64, eventType string, ttl *uint64) (uint64, error) {
	switch eventType {
	case storecore.EventDelete:
		newRev, cur, ok, err := s.node.DeleteIfRevision(ctx, key, int64(expectRev))
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, &storecore.Conflict{Current: kvToRow(cur)}
		}
		return uint64(newRev), nil
	case storecore.EventPut:
		if expectRev == 0 {
			newRev, err := s.node.Create(ctx, key, value, leaseFor(ttl))
			if errors.Is(err, t4.ErrKeyExists) {
				cur, _ := s.node.Get(key)
				return 0, &storecore.Conflict{Current: kvToRow(cur)}
			}
			if err != nil {
				return 0, err
			}
			return uint64(newRev), nil
		}
		lease, err := s.updateLease(key, ttl)
		if err != nil {
			return 0, err
		}
		newRev, cur, ok, err := s.node.Update(ctx, key, value, int64(expectRev), lease)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, &storecore.Conflict{Current: kvToRow(cur)}
		}
		return uint64(newRev), nil
	}
	return 0, fmt.Errorf("t4store: unknown eventType %q", eventType)
}

// ── TTL, carried in t4's native per-KV lease field ──
//
// t4's Node treats `lease` as an opaque int64 tag it stores, replicates and reports back on
// every read and watch event; the grant/keepalive/expire *lifecycle* lives one layer up, in
// t4's etcd shim. storage.Interface's TTL is much simpler than an etcd lease (a per-object
// deadline, never shared, never renewed by a keepalive stream), so instead of maintaining
// lease records we store the deadline itself in the tag — the same unix-seconds value
// sqlstore/pgstore keep in objects.lease_expires_at, just carried by t4 rather than a column.
// This Store owns its node, so there's no collision with the shim's real lease IDs.
func leaseFor(ttl *uint64) int64 {
	if ttl == nil || *ttl == 0 {
		return 0
	}
	return time.Now().Unix() + int64(*ttl)
}

// updateLease resolves the lease for an update. A non-nil ttl is an explicit specification
// (0 clears any deadline, matching etcd's convention); a nil ttl means "this update doesn't
// speak to expiry" — the common GuaranteedUpdate case — so the existing deadline must be
// preserved rather than silently dropped, which would make a TTL'd object immortal on its
// first update (exactly the bug the sqlstore lease sweep was written to fix).
//
// Preserving costs one extra read, because storecore.Row carries only value+modRev. The
// production fix is a Lease field on Row so the read the writer already did upstream carries
// it — deliberately not done here, to keep a bench prototype out of shared production code.
func (s *Store) updateLease(key string, ttl *uint64) (int64, error) {
	if ttl != nil {
		return leaseFor(ttl), nil
	}
	cur, err := s.node.Get(key)
	if err != nil || cur == nil {
		return 0, err
	}
	return cur.Lease, nil
}

func (s *Store) sweepLoop() {
	defer close(s.stopped)
	t := time.NewTicker(s.sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			_ = s.SweepExpired(context.Background())
		}
	}
}

// SweepExpired deletes every object under the store's prefix whose lease deadline has passed.
// Each deletion is a real CAS-conditioned delete through the normal write path, so (a) an
// object that was legitimately rewritten between the scan and the delete just reports its own
// conflict and is skipped rather than force-deleted, and (b) live watchers see a genuine
// DELETE event — active expiry, the same as etcd's lease revocation, not a read-time filter.
func (s *Store) SweepExpired(ctx context.Context) error {
	kvs, err := s.node.List(s.prefix)
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	for _, kv := range kvs {
		if kv.Lease == 0 || kv.Lease > now {
			continue
		}
		if _, _, _, err := s.node.DeleteIfRevision(ctx, kv.Key, kv.Revision); err != nil {
			return err
		}
	}
	return nil
}

// ── interface stubs / trivia ──

// Stats reports how many objects live under this resource's prefix and how large the stored
// (post-transformer) values average. The Cacher uses it to size its watch-cache; a stub
// makes every resource look empty.
func (s *Store) Stats(ctx context.Context) (storage.Stats, error) {
	kvs, err := s.node.List(s.prefix)
	if err != nil {
		return storage.Stats{}, err
	}
	if len(kvs) == 0 {
		return storage.Stats{}, nil
	}
	var total int64
	for _, kv := range kvs {
		total += int64(len(kv.Value))
	}
	return storage.Stats{
		ObjectCount:                     int64(len(kvs)),
		EstimatedAverageObjectSizeBytes: total / int64(len(kvs)),
	}, nil
}

func (s *Store) ReadinessCheck() error                               { return nil }
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error { return nil }
func (s *Store) CompactRevision() int64                              { return s.node.CompactRevision() }

// ── progress notifications ──

func (s *Store) addProgressWatcher(w *watcher) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.progressWatchers == nil {
		s.progressWatchers = map[*watcher]struct{}{}
	}
	s.progressWatchers[w] = struct{}{}
}

func (s *Store) removeProgressWatcher(w *watcher) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	delete(s.progressWatchers, w)
}

// RequestWatchProgress asks every ProgressNotify watcher to report the current revision now,
// rather than waiting out its interval. This is the watch cache's lever for a consistent read:
// it needs to know the store has caught up to some revision without issuing a list.
// Non-blocking by design — a watcher with a request already pending needs no second one.
func (s *Store) RequestWatchProgress(ctx context.Context) error {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	for w := range s.progressWatchers {
		select {
		case w.progressReq <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s *Store) GetCurrentResourceVersion(ctx context.Context) (uint64, error) {
	return uint64(s.node.CurrentRevision()), nil
}
