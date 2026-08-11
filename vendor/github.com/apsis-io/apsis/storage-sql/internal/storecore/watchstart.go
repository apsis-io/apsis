package storecore

import (
	"context"

	"k8s.io/apiserver/pkg/storage"
)

// WatchStart is the decision every backend has to make before it opens a watch stream:
// does current state replay first, does the replay end with a bookmark, and from which
// revision does the live stream resume.
type WatchStart struct {
	// SendInitial replays current state as synthetic ADDED events before live events.
	SendInitial bool
	// SendBookmark closes that replay with an InitialEventsEnd-annotated bookmark.
	SendBookmark bool
	// RequestedRev is the parsed opts.ResourceVersion (0 for ""/"0").
	RequestedRev uint64
	// Since is the revision the live stream resumes AFTER. When SendInitial is set the
	// caller must overwrite it with the revision its replay snapshot was actually taken
	// at (see PinnedSince) — the value here is only the pre-snapshot estimate.
	Since uint64
}

// DecideWatchStart resolves opts into a WatchStart, mirroring etcd3's
// areInitialEventsRequired + isInitialEventsEndBookmarkRequired. Both rules are easy to get
// subtly wrong, and neither is exercised by a watch test that doesn't set SendInitialEvents:
//
//   - Whether state replays first is NOT "was a resource version given". An explicit
//     SendInitialEvents decides it outright, at ANY resource version — a watch-list request
//     resuming at RV 500 still wants the collection replayed. Only when SendInitialEvents is
//     unset does the legacy "RV 0 means current state first" rule apply. Treating RV=0 as
//     the trigger means SendInitialEvents=false watchers get a replay they didn't ask for,
//     AND watch-list requests at a real RV silently get no initial events at all — they just
//     block until their timeout.
//
//   - The closing bookmark additionally requires AllowWatchBookmarks. A client that didn't
//     ask for bookmarks must not receive one mid-stream.
func DecideWatchStart(versioner storage.Versioner, opts storage.ListOptions) (WatchStart, error) {
	requested, err := versioner.ParseResourceVersion(opts.ResourceVersion)
	if err != nil {
		return WatchStart{}, err
	}
	explicit := opts.SendInitialEvents != nil
	return WatchStart{
		SendInitial:  (!explicit && requested == 0) || (explicit && *opts.SendInitialEvents),
		SendBookmark: explicit && *opts.SendInitialEvents && opts.Predicate.AllowWatchBookmarks,
		RequestedRev: requested,
		Since:        requested,
	}, nil
}

// ResolveWatchStart completes a WatchStart against the store, returning the revision the
// live stream must resume after.
//
// For a replaying watch the requested RV is deliberately DISCARDED in favour of the store's
// current revision: the replay already carries every change up to the snapshot it was taken
// at, so resuming from anything older re-delivers events the client just received. (etcd3
// reaches the same value indirectly, by overwriting initialRev with its first list page's
// header revision.) All the requested RV is good for there is rejecting a request from the
// future. A non-replaying watch is the opposite case — it resumes pure history, so that
// revision genuinely has to still exist.
func (r *Reader) ResolveWatchStart(ctx context.Context, ws *WatchStart) error {
	if !ws.SendInitial {
		if ws.RequestedRev == 0 {
			// "Everything from now on", with no replay: start at the current revision.
			current, err := r.Driver.CurrentRevision(ctx)
			if err != nil {
				return err
			}
			ws.Since = current
			return nil
		}
		return r.CheckNotCompacted(ctx, ws.RequestedRev)
	}
	current, err := r.Driver.CurrentRevision(ctx)
	if err != nil {
		return err
	}
	if ws.RequestedRev > current {
		return storage.NewTooLargeResourceVersionError(ws.RequestedRev, current, 1)
	}
	ws.Since = current
	return nil
}
