// Package storecore holds the backend-agnostic core shared by sqlstore (SQLite) and
// pgstore (Postgres) — design §6, phase P4. Both are implementations of
// k8s.io/apiserver/pkg/storage.Interface over the same logical model (an append-only
// events log assigning monotonic revisions + an objects table of current state), and
// they share a large amount of PURE, dialect-independent logic: codec decode/encode,
// the objState the conditional ops work against, revision/lease helpers, and the
// compaction/continue error semantics. That logic lives here once; each backend keeps
// only its SQL dialect + driver specifics (placeholders, collation, partitioning,
// write batching, and the watch source).
//
// This is the FIRST extraction step. The larger pieces the design calls out — CAS
// write orchestration, GetList continue/remaining, the compaction + lease-sweep loops,
// and watch fan-out — are extracted incrementally over a small driver interface
// (applyWriteBatch, queryEventsSince/queryObjectsRange, current/compactRevision,
// watchStream), keeping BOTH backends green on the upstream conformance suite at every
// step. See docs/postgres-ha-design.md §6 and the P4 plan.
package storecore

import (
	"reflect"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
)

// ObjState mirrors etcd3's internal type of the same name: the object a conditional
// operation (GuaranteedUpdate/Delete) is working against, alongside its raw encoded
// form (so a no-op update is detectable by byte comparison) and the revision it was
// read at (0 means "does not exist").
type ObjState struct {
	Obj  runtime.Object
	Data []byte
	Rev  uint64
	// Stale marks a value read through an out-of-date transformer (an older encryption
	// key). GuaranteedUpdate writes such a value back even when the update is a no-op, so
	// a key rotation actually takes effect instead of waiting for a real change.
	Stale bool
}

// LeaseExpiresAt computes the lease_expires_at value for a write: a nil or zero ttl
// means "no expiry" (nil), otherwise an absolute unix-seconds deadline.
func LeaseExpiresAt(ttl *uint64) any {
	if ttl == nil || *ttl == 0 {
		return nil
	}
	return time.Now().Unix() + int64(*ttl)
}

// NewObjectLike returns a constructor for fresh zero-value objects of example's
// concrete type (via reflection) — etcd3's getNewItemFunc analogue, needed where an
// internal apiserver caller passes only an example object.
func NewObjectLike(example runtime.Object) (func() runtime.Object, error) {
	v, err := conversion.EnforcePtr(example)
	if err != nil {
		return nil, err
	}
	t := v.Type()
	return func() runtime.Object {
		return reflect.New(t).Interface().(runtime.Object)
	}, nil
}

// NewListItem returns a fresh zero-value pointer to a list's element type (e.g. *v1.Pod
// for a []v1.Pod items slice) — the GetList analogue of NewObjectLike.
func NewListItem(listItems reflect.Value) runtime.Object {
	return reflect.New(listItems.Type().Elem()).Interface().(runtime.Object)
}

// NextCompactionWatermark computes the compaction watermark to advance to, from the
// highest revision older than the retention window (oldMax), the store's current MAX
// revision (maxRev), and the currently-stored watermark (storedC). advance is false when
// there's nothing new to reclaim. The newest event is never gated off — an idle store
// must stay watchable from "now" — so the watermark is clamped strictly below maxRev.
// This is the shared compaction POLICY; each backend reads the three inputs with its own
// SQL and reclaims below the watermark with its own mechanism (sqlstore chunked-DELETE
// keeping each key's base, pgstore DROP PARTITION), which is why only this decision is
// shared and the maintenance loops are not (design §6 P4 step 4).
func NextCompactionWatermark(oldMax, maxRev, storedC uint64) (newC uint64, advance bool) {
	if oldMax == 0 {
		return 0, false // nothing old enough to compact yet
	}
	newC = oldMax
	if newC >= maxRev {
		newC = maxRev - 1
	}
	if newC <= storedC {
		return 0, false // watermark already at or past here
	}
	return newC, true
}

// The compacted-history messages, copied verbatim from etcd3's errors.go so a client sees
// byte-identical text whichever backend serves it — these strings are user-visible (kubectl
// prints them) and the upstream conformance suite asserts on them.
const (
	// WatchExpiredMessage is etcd3's interpretWatchError text for ErrCompacted.
	WatchExpiredMessage = "The resourceVersion for the provided watch is too old."
	// ListExpiredMessage is etcd3's interpretListError text for a non-paged ErrCompacted.
	ListExpiredMessage = "The resourceVersion for the provided list is too old."
	// ContinueExpiredMessage is etcd3's continueExpired: the compacted-continue case where
	// even a fresh resume token couldn't be built.
	ContinueExpiredMessage = "The provided continue parameter is too old " +
		"to display a consistent list result. You can start a new list without " +
		"the continue parameter."
	// InconsistentContinueMessage is etcd3's inconsistentContinue: a compacted continue that
	// CAN be resumed from latest, at the cost of an inconsistent page boundary.
	InconsistentContinueMessage = "The provided continue parameter is too old " +
		"to display a consistent list result. You can start a new list without " +
		"the continue parameter, or use the continue token in this response to " +
		"retrieve the remainder of the results. Continuing with the provided " +
		"token results in an inconsistent list - objects that were created, " +
		"modified, or deleted between the time the first chunk was returned " +
		"and now may show up in the list."
)

// CheckCompacted reports whether a read pinned to requestedRev can still be served,
// given the store's current compaction watermark compactRev (the newest revision that
// has been compacted away). requestedRev 0 ("current", not a specific point) always
// passes. A requestedRev at or below the watermark returns a ResourceExpired error —
// the exact type real etcd3 returns for ErrCompacted, which client-go's Reflector
// recognizes (apierrors.IsResourceExpired) and relists on rather than surfacing.
func CheckCompacted(requestedRev, compactRev uint64) error {
	return checkCompacted(requestedRev, compactRev, WatchExpiredMessage)
}

// CheckCompactedForList is CheckCompacted for a list read pinned to a past revision. Same
// condition, different message — etcd3 distinguishes the two (interpretWatchError vs
// interpretListError) and clients surface the text verbatim to users.
func CheckCompactedForList(requestedRev, compactRev uint64) error {
	return checkCompacted(requestedRev, compactRev, ListExpiredMessage)
}

func checkCompacted(requestedRev, compactRev uint64, message string) error {
	if requestedRev == 0 || requestedRev > compactRev {
		return nil
	}
	return apierrors.NewResourceExpired(message)
}

// CompactableEventsSQL returns the SELECT identifying which events rows a compaction to the
// given watermark may reclaim. Both SQL backends run it; only the placeholder syntax differs
// (wm appears twice, limit once).
//
// The rule is not "everything at or below the watermark". A row is reclaimable only if it is
// a tombstone, or some NEWER event for the same key also sits at or below the watermark —
// which is to say, every key keeps its latest surviving event as a RECONSTRUCTION BASE.
// That base is what answers "what did this key look like at revision R" for a key that has
// been idle since before the retention window: without it, the newest event at or below R
// simply doesn't exist any more, and history reads (watch's previous-object lookup, exact
// reads, a revision-pinned list) silently lose the object rather than reporting it expired.
// etcd keeps the same thing, for the same reason.
//
// The global MAX is also never reclaimed, so the store's current revision can't regress to
// zero on an idle store (APIObjectVersioner treats a zero resource version as illegal).
func CompactableEventsSQL(wm, limit string) string {
	return `
		SELECT e.revision FROM events e
		WHERE e.revision <= ` + wm + `
		  AND e.revision < (SELECT MAX(revision) FROM events)
		  AND (
		    e.event_type = 'DELETE'
		    OR EXISTS (SELECT 1 FROM events n
		               WHERE n.key = e.key AND n.revision > e.revision AND n.revision <= ` + wm + `)
		  )
		ORDER BY e.revision
		LIMIT ` + limit
}

// EventsChangedSinceSQL asks whether anything in a key range has been written since a given
// revision. It is the guard on the as-of read path below: if nothing in the range has
// changed, the current objects table IS the state as of that revision, and the cheap indexed
// scan is not just faster but exactly equivalent.
func EventsChangedSinceSQL(rangeWhere, rev string) string {
	return `SELECT EXISTS (SELECT 1 FROM events WHERE ` + rangeWhere + ` AND revision > ` + rev + `)`
}

// AsOfObjectsSQL reconstructs a key range as it stood at a past revision: for each key, its
// newest event at or below that revision, minus the keys whose newest such event is a
// tombstone (they did not exist yet, or had already been deleted).
//
// This is what makes a paged list a SNAPSHOT. A continue token carries the revision its first
// page was read at, and reading later pages out of the live objects table instead means an
// object created mid-pagination shows up in a page it does not belong to, while one deleted
// mid-pagination vanishes from a page that should still contain it — the client assembles a
// list that never existed at any single point in time. Compaction retains exactly the rows
// this needs (see CompactableEventsSQL); a revision below the watermark is rejected before
// reaching here, so a missing base is not a case that can arise.
func AsOfObjectsSQL(rangeWhere, rev, limit string) string {
	q := `
		SELECT e.key, e.value, e.revision FROM events e
		JOIN (
			SELECT key, MAX(revision) AS rev FROM events
			WHERE ` + rangeWhere + ` AND revision <= ` + rev + `
			GROUP BY key
		) m ON m.key = e.key AND m.rev = e.revision
		WHERE e.event_type <> 'DELETE'
		ORDER BY e.key`
	if limit != "" {
		q += ` LIMIT ` + limit
	}
	return q
}

// MissingBasesSQL selects the objects that have lost their entire event history — rows whose
// key has no surviving event at all. Such an object reads fine and looks healthy, but its
// value at any past revision is unreconstructable, so a revision-pinned list silently omits
// it. Shared because both backends were damaged by the same class of bug (a compaction that
// reclaimed by age or by partition, taking each key's last surviving event with it) and both
// repair it the same way: reinsert the base from the objects row.
const MissingBasesSQL = `
	SELECT o.key, o.value, o.mod_revision, o.version
	FROM objects o
	WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.key = o.key)
	ORDER BY o.mod_revision`

// CountMissingBasesSQL is MissingBasesSQL reduced to its count — the read-only check.
const CountMissingBasesSQL = `
	SELECT count(*) FROM objects o
	WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.key = o.key)`
