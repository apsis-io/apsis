package pgstore

import (
	"context"
	"errors"
	"sync"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
)

// Store implements a subset of k8s.io/apiserver/pkg/storage.Interface against a
// Postgres DB. P0 covers the CRUD + point-read write path; GetList, Watch, Count,
// and Compact are subsequent commits. Ported from sqlstore's Store — the state
// helpers are dialect-agnostic; the write path is adapted to Postgres (read-first
// CAS inside the writeMu-serialized transaction, RETURNING for the revision).
type Store struct {
	db            *DB
	codec         runtime.Codec
	versioner     storage.Versioner
	newFunc       func() runtime.Object
	newListFunc   func() runtime.Object
	prefix        string
	groupResource schema.GroupResource
	transformer   *storecore.SwappableTransformer

	// watchers holds every active watcher (map[*watcher]struct{}) so
	// RequestWatchProgress can push a bookmark to each; see watch.go.
	watchers sync.Map

	// reader/writer are the shared read + write halves (Get/GetList and
	// Create/Delete/GuaranteedUpdate) — storecore.Reader/Writer over this Store as their
	// Read/WriteDriver (see reader.go). P4 §6.
	reader *storecore.Reader
	writer *storecore.Writer
}

// New returns a Store backed by db, which must already have the schema applied
// (Open does this). prefix scopes every key, like etcd3.New's "/registry/pods".

// StoreOption configures a Store at construction.
type StoreOption func(*Store)

// WithTransformer sets the at-rest value transformer — kube-apiserver builds one per
// resource from --encryption-provider-config, and without it every value (Secrets included)
// is stored exactly as the codec produced it. Omit for identity.
func WithTransformer(t value.Transformer) StoreOption {
	return func(s *Store) { s.transformer.Set(t) }
}

func New(db *DB, codec runtime.Codec, newFunc, newListFunc func() runtime.Object, prefix string, groupResource schema.GroupResource, opts ...StoreOption) *Store {
	s := &Store{
		db:            db,
		codec:         codec,
		versioner:     storage.APIObjectVersioner{},
		newFunc:       newFunc,
		newListFunc:   newListFunc,
		prefix:        prefix,
		groupResource: groupResource,
		transformer:   storecore.NewSwappableTransformer(nil),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.reader = &storecore.Reader{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: groupResource, Driver: s, Transformer: s.transformer}
	s.writer = &storecore.Writer{Codec: codec, Versioner: s.versioner, Prefix: prefix, GroupResource: groupResource, Driver: s, Transformer: s.transformer}
	return s
}

var _ storage.Interface = (*Store)(nil)

func (s *Store) Versioner() storage.Versioner { return s.versioner }

// SetTransformer swaps the at-rest value transformer, returning a function that restores the
// previous one. Safe against concurrent reads and writes — this is the hook an
// encryption-provider-config reload uses.
func (s *Store) SetTransformer(t value.Transformer) (restore func()) {
	return s.transformer.Set(t)
}

// eventPut/eventDelete are the caller-facing write intent; the stored event_type
// column is finer-grained (CREATE/UPDATE/DELETE) so a watcher maps straight to
// Added/Modified/Deleted.
const (
	eventPut    = "PUT"
	eventDelete = "DELETE"

	labelCreate = "CREATE"
	labelUpdate = "UPDATE"
	labelDelete = "DELETE"
)

// row is a snapshot of one objects-table row.
type row struct {
	value     []byte
	createRev uint64
	modRev    uint64
	version   uint64
}

// queryer is satisfied by both *pgxpool.Pool and pgx.Tx, so read helpers can run
// standalone or inside a write transaction.
type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

const selectObjectQuery = `SELECT value, create_revision, mod_revision, version FROM objects WHERE key = $1`

func readRow(ctx context.Context, q queryer, key string) (*row, error) {
	var r row
	err := q.QueryRow(ctx, selectObjectQuery, key).Scan(&r.value, &r.createRev, &r.modRev, &r.version)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return &r, nil
}

func (s *Store) currentRevision(ctx context.Context) (uint64, error) {
	var rev uint64
	err := s.db.pool.QueryRow(ctx, `SELECT COALESCE(MAX(revision), 0) FROM events`).Scan(&rev)
	return rev, err
}

// decode reverses the at-rest transformer and the codec. The key authenticates the value,
// so it has to be the row's own key, not the watch prefix.
func (s *Store) decode(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	_, err := storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		Decode(ctx, key, data, rev, out)
	return err
}

// decodeDeleted is decode for the value a DELETE event carries: an unreadable one is a
// corrupt object being removed, which the watch stream reports as such.
func (s *Store) decodeDeleted(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	return storecore.Coder{Codec: s.codec, Versioner: s.versioner, Transformer: s.transformer}.
		DecodeDeletedEvent(ctx, key, data, rev, out)
}

// validateMinimumResourceVersion errors if minimumResourceVersion names a
// revision newer than anything this store has produced (a "from the future" read).
func (s *Store) validateMinimumResourceVersion(ctx context.Context, minimumResourceVersion string) error {
	return s.reader.ValidateMinimumResourceVersion(ctx, minimumResourceVersion)
}

// leaseExpiresAt computes the lease_expires_at for a new object: nil (no expiry)
// if ttl is unset or 0, else now+ttl. Enforcement (the maintenance sweep) is a
// later commit; for now the column is just recorded.
func leaseExpiresAt(ttl *uint64) any { return storecore.LeaseExpiresAt(ttl) }

// write applies one create/update/delete as a single serialized transaction:
// insert the event (assigning the monotonic revision via RETURNING), then
// compare-and-swap the objects row. Serialized through db.writeMu so revisions
// commit in order (Watch needs monotonic commit order — design §0 single-writer).
// Because it holds writeMu there's no concurrent writer, so a read-first CAS is
// race-free and (unlike sqlstore's optimistic path) burns no revision on conflict.
func (s *Store) Write(ctx context.Context, key string, value []byte, expectRev uint64, eventType string, ttl *uint64) (uint64, error) {
	s.db.writeMu.Lock()
	defer s.db.writeMu.Unlock()

	tx, err := s.db.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rolled back unless Commit succeeds

	cur, err := readRow(ctx, tx, key)
	if err != nil {
		return 0, err
	}

	// CAS precondition. expectRev==0 => key must NOT exist (create / delete-if-
	// absent); expectRev>0 => key must exist with mod_revision == expectRev.
	if expectRev == 0 {
		if cur != nil {
			return 0, &storecore.Conflict{Current: rowToCore(cur)}
		}
	} else if cur == nil || cur.modRev != expectRev {
		return 0, &storecore.Conflict{Current: rowToCore(cur)}
	}

	// Insert the event first — it assigns the revision. A DELETE carries the
	// pre-delete value so the tombstone is self-contained (watcher decodes it
	// without chasing compacted history).
	var label string
	var evValue []byte
	switch {
	case eventType == eventDelete:
		label = labelDelete
		if cur != nil {
			evValue = cur.value
		}
	case expectRev == 0:
		label = labelCreate
		evValue = value
	default:
		label = labelUpdate
		evValue = value
	}
	var rev uint64
	if err := tx.QueryRow(ctx,
		`INSERT INTO events (key, event_type, value, created_at)
		 VALUES ($1, $2, $3, EXTRACT(EPOCH FROM now())::bigint) RETURNING revision`,
		key, label, evValue,
	).Scan(&rev); err != nil {
		return 0, err
	}

	// Apply the object change.
	switch {
	case eventType == eventDelete:
		_, err = tx.Exec(ctx, `DELETE FROM objects WHERE key = $1`, key)
	case expectRev == 0: // create
		_, err = tx.Exec(ctx,
			`INSERT INTO objects (key, value, create_revision, mod_revision, version, lease_expires_at)
			 VALUES ($1, $2, $3, $3, 1, $4)`,
			key, value, rev, leaseExpiresAt(ttl))
	case ttl == nil: // update, preserve existing lease
		_, err = tx.Exec(ctx,
			`UPDATE objects SET value = $1, mod_revision = $2, version = version + 1 WHERE key = $3`,
			value, rev, key)
	default: // update, set lease
		_, err = tx.Exec(ctx,
			`UPDATE objects SET value = $1, mod_revision = $2, version = version + 1, lease_expires_at = $3 WHERE key = $4`,
			value, rev, leaseExpiresAt(ttl), key)
	}
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return rev, nil
}

func (s *Store) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	return s.writer.Create(ctx, key, obj, out, ttl)
}
func (s *Store) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	return s.reader.Get(ctx, key, opts, out)
}
func (s *Store) Delete(
	ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, cachedExistingObject runtime.Object, opts storage.DeleteOptions,
) error {
	return s.writer.Delete(ctx, key, out, preconditions, validateDeletion, cachedExistingObject, opts)
}
func (s *Store) GuaranteedUpdate(
	ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object,
) error {
	return s.writer.GuaranteedUpdate(ctx, key, destination, ignoreNotFound, preconditions, tryUpdate, cachedExistingObject)
}
