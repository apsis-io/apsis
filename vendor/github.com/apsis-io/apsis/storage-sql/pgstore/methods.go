package pgstore

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

// Stats reports the object count and estimated average object size under the
// store's prefix (etcd3 uses these for cache sizing).
func (s *Store) Stats(ctx context.Context) (storage.Stats, error) {
	where, args := keyRangeWhere(s.prefix, true, 1)
	var count int64
	var avgSize *float64
	err := s.db.pool.QueryRow(ctx,
		`SELECT COUNT(*), AVG(LENGTH(value)) FROM objects WHERE `+where, args...,
	).Scan(&count, &avgSize)
	if err != nil {
		return storage.Stats{}, err
	}
	avg := 0.0
	if avgSize != nil {
		avg = *avgSize
	}
	return storage.Stats{ObjectCount: count, EstimatedAverageObjectSizeBytes: int64(avg)}, nil
}

func (s *Store) ReadinessCheck() error {
	return s.db.pool.Ping(context.Background())
}

func (s *Store) GetCurrentResourceVersion(ctx context.Context) (uint64, error) {
	return s.currentRevision(ctx)
}

// EnableResourceSizeEstimation is an optional metrics hook; not implemented here.
func (s *Store) EnableResourceSizeEstimation(storage.KeysFunc) error { return nil }

// RequestWatchProgress pushes a Bookmark carrying the store's current revision to
// every active bookmark-capable watcher — the generic Cacher relies on this to
// let a watch-list wait terminate when the watched resource is otherwise idle but
// the global revision counter has moved on (see sqlstore's RequestWatchProgress).
func (s *Store) RequestWatchProgress(ctx context.Context) error {
	rev, err := s.currentRevision(ctx)
	if err != nil {
		return err
	}

	// A progress notification is a PROMISE: "you have been given every event up to rev".
	// The store's current revision is not that promise — it is the revision of the newest
	// write, whether or not the live stream ever delivered it. Sending it unconditionally
	// made this the most dangerous line in the package.
	//
	// The generic Cacher advances the watch cache's resource version on these bookmarks, and
	// with ConsistentListFromCache a LIST is served from that cache once it claims to be
	// fresh at the store's current revision. So while the logical-decoding stream was dead on
	// engix99 (2026-07-25), every LIST returned STALE ROWS STAMPED WITH A CURRENT COLLECTION
	// resourceVersion — objects hours out of date, advertised as current, with no way for a
	// client to tell. GET was correct throughout, because it reads the database. That is
	// strictly worse than the dead watch that caused it: a frozen watch is a liveness failure
	// somebody eventually notices, and a LIST that lies about its own freshness is a
	// correctness failure that nobody does. It also silently invalidated the informer-resync
	// "convergence" we believed we were degrading gracefully into, since a resync IS a LIST.
	//
	// So the bookmark now carries what the READER has actually decoded, and if the stream is
	// not currently being read at all we return an error instead. An error here surfaces as a
	// failed or timed-out LIST — loud, and recoverable by relisting later — rather than as
	// confident stale data.
	if streamRev, healthy, haveReader := s.db.watchStreamPosition(); haveReader {
		if !healthy {
			return fmt.Errorf("pgstore: refusing to report watch progress: the logical "+
				"decoding stream is not currently delivering (last decoded revision %d, store "+
				"revision %d). Reporting progress here would let the watch cache serve stale "+
				"objects under a current resourceVersion", streamRev, rev)
		}
		// Behind only by whatever is in flight; the reader sees events for EVERY resource, so
		// this is a truthful bound even for a resource that is completely idle.
		if streamRev < rev {
			rev = streamRev
		}
	}
	if rev == 0 {
		// Nothing has been decoded yet and there is nothing truthful to claim.
		return nil
	}
	s.watchers.Range(func(k, _ any) bool {
		w := k.(*watcher)
		if !w.pred.AllowWatchBookmarks {
			return true
		}
		bookmark := s.newFunc()
		if err := s.versioner.UpdateObject(bookmark, rev); err != nil {
			return true // best-effort
		}
		select {
		case w.resultCh <- watch.Event{Type: watch.Bookmark, Object: bookmark}:
		default: // full buffer: drop rather than block other watchers
		}
		return true
	})
	return nil
}
