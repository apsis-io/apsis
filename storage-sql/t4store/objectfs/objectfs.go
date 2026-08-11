// Package objectfs is a filesystem-backed t4 object.Store, built on google/renameio.
//
// t4 ships an S3/MinIO store, an in-memory one for tests, and cipher/metrics wrappers — no
// filesystem implementation. That gap is load-bearing rather than cosmetic, because of how t4
// reclaims its write-ahead log: a WAL segment is deleted from local disk only after the
// uploader has archived it (node.go:1226), and the uploader is only constructed when an
// ObjectStore is configured (node.go:435). Run t4 with no object store and nothing ever
// removes a segment — measured on an idle cluster at ~6 new segments a minute, 8,400 a day,
// with the first segment still present 41 minutes later. That is not survivable on a control
// plane, and it is why a store here is a prerequisite rather than an enhancement.
//
// Pointed at a directory on a DIFFERENT volume from the data directory, this also buys real
// (if partial) durability: archives survive the loss of the primary disk, though not the loss
// of the machine. Pointed at the same volume it only solves the reclaim problem — still worth
// having, but say so out loud rather than calling it durability.
//
// The durable-atomic-write part is google/renameio, not hand-rolled: it does temp file, fsync,
// atomic rename, and cleanup on every failure path, and its own source cites Ts'o on why the
// fsync cannot be skipped even on an ordered filesystem ("without the fsync(2) a zero-length
// file is a valid and possible outcome after the rename"). The Go CDK's fileblob, the other
// obvious candidate, contains no fsync at all — fine for a cache, wrong for the only durable
// copy of a WAL segment. renameio deliberately stops at the file; the parent-directory fsync
// below is the one piece it leaves to the caller, because a rename is metadata and a directory
// entry can be lost even when the file contents survived.
//
// What it deliberately does not implement: object.VersionedStore (per-version reads), which
// Fork and RestorePoint need — those pin specific object VERSIONS, which a plain directory has
// no history for.
//
// That is a narrower limitation than it first appears, and this comment previously overstated
// it by saying restore-from-archive does not work. It does. Reading the latest checkpoint from
// the object store is t4's DEFAULT first-boot path — RestorePoint's own documentation defines
// itself as bootstrapping "rather than reading the latest checkpoint from ObjectStore" — and
// checkpoint.Manager.Restore takes a plain object.Store. Versioning buys point-in-time
// pinning, not recovery. Proven end to end against this store by
// TestRestoreFromFilesystemArchive: a node whose data directory does not exist comes up from
// the archive alone and every object is present.
package objectfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/google/renameio/v2"
	"github.com/t4db/t4/pkg/object"
)

// Store is an object.Store over a directory tree. Keys map to relative paths, so a key
// containing "/" becomes nested directories.
type Store struct {
	root string
}

var _ object.Store = (*Store)(nil)

// New opens (creating if needed) a filesystem object store rooted at dir.
func New(dir string) (*Store, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return nil, fmt.Errorf("objectfs: create root %q: %w", abs, err)
	}
	return &Store{root: abs}, nil
}

// Root is the directory the store writes to.
func (s *Store) Root() string { return s.root }

// path maps a key to a file path, refusing anything that would escape the root. Keys come
// from t4 itself, so this is defence in depth rather than untrusted input — but a store whose
// keys can address the whole filesystem is not a thing to leave lying around.
func (s *Store) path(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("objectfs: empty key")
	}
	clean := filepath.Clean("/" + strings.TrimPrefix(key, "/"))
	p := filepath.Join(s.root, clean)
	if p != s.root && !strings.HasPrefix(p, s.root+string(os.PathSeparator)) {
		return "", fmt.Errorf("objectfs: key %q escapes the store root", key)
	}
	return p, nil
}

// Put writes key durably, then atomically. Both properties are required, and the order is the
// whole point: t4 deletes its local WAL segment once Put returns nil, so if the archive were
// still only in the page cache at that moment, a machine that lost power would lose the last
// durable copy of acknowledged writes. So the data is fsynced, and then the rename that
// publishes it is itself fsynced via the parent directory — a rename is metadata, and an
// unsynced directory entry can be lost even when the file contents survived.
func (s *Store) Put(ctx context.Context, key string, r io.Reader) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	dir := filepath.Dir(p)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("objectfs: create %q: %w", dir, err)
	}

	pending, err := renameio.NewPendingFile(p,
		renameio.WithTempDir(dir), // same directory, so the rename is never cross-device
		renameio.WithStaticPermissions(0o600))
	if err != nil {
		return fmt.Errorf("objectfs: stage %q: %w", key, err)
	}
	// Cleanup is a no-op once the file has been atomically replaced, and removes the partial
	// otherwise — so a failed Put never leaves a half-written object or a stray temp behind.
	defer pending.Cleanup()

	if _, err := io.Copy(pending, r); err != nil {
		return fmt.Errorf("objectfs: write %q: %w", key, err)
	}
	// fsync + atomic rename.
	if err := pending.CloseAtomicallyReplace(); err != nil {
		return fmt.Errorf("objectfs: publish %q: %w", key, err)
	}
	return syncDir(dir)
}

// syncDir fsyncs a directory so a rename into it survives power loss.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("objectfs: open dir %q: %w", dir, err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("objectfs: fsync dir %q: %w", dir, err)
	}
	return nil
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	p, err := s.path(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p)
	if errors.Is(err, os.ErrNotExist) {
		return nil, object.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("objectfs: open %q: %w", key, err)
	}
	return f, nil
}

func (s *Store) Delete(ctx context.Context, key string) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("objectfs: delete %q: %w", key, err)
	}
	// The removal is durable once the directory entry is synced — this store's whole job is
	// to be the place a WAL segment can be safely forgotten from, so its own deletes have to
	// stick too.
	if err := syncDir(filepath.Dir(p)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// DeleteMany removes each key, syncing each affected directory once rather than per key.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	dirs := map[string]struct{}{}
	var firstErr error
	for _, key := range keys {
		p, err := s.path(key)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = fmt.Errorf("objectfs: delete %q: %w", key, err)
		}
		dirs[filepath.Dir(p)] = struct{}{}
	}
	for dir := range dirs {
		if err := syncDir(dir); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// List returns every key under prefix, lexicographically. Dot-prefixed entries are skipped:
// that is where renameio stages a pending write, and a caller listing WAL segments must never
// be handed a name whose contents are still being written.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	err := filepath.Walk(s.root, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil // raced with a delete
			}
			return err
		}
		if info.IsDir() || strings.HasPrefix(filepath.Base(p), ".") {
			return nil
		}
		rel, relErr := filepath.Rel(s.root, p)
		if relErr != nil {
			return relErr
		}
		key := filepath.ToSlash(rel)
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("objectfs: list %q: %w", prefix, err)
	}
	sort.Strings(keys)
	return keys, nil
}
