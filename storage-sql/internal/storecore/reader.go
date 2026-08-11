package storecore

import (
	"context"
	"fmt"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/conversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
)

// maxListChunk caps GetList's per-round-trip raw-row fetch when it grows past the
// caller's requested limit hunting for predicate matches — mirrors etcd3's maxLimit.
const maxListChunk = 10000

// Row is one objects/events row as the shared reader needs it (current value + the
// revision it was last modified at). Backends convert their own row type to this at the
// ReadDriver boundary.
type Row struct {
	Value  []byte
	ModRev uint64
}

// ReadDriver is the per-backend read surface the shared Reader orchestrates over. Each
// method is exactly the SQL/driver-specific part the two backends can't share (dialect,
// database/sql vs pgx, sqlstore's read pool vs pgstore's revision-gated replica routing);
// everything above it — RV validation, compaction gating, exact-at reads, and the
// growing-chunk paged list with remaining-count/continue-token handling — is shared.
type ReadDriver interface {
	// ReadRow returns key's current objects row, or nil if absent. minRev is the read's
	// floor revision (0 = consistent/latest) — a backend with replica reads may serve it
	// from a standby caught up past minRev.
	ReadRow(ctx context.Context, key string, minRev uint64) (*Row, error)
	// ReadEventAt returns key's value as of atRev from the events log (nil if the key
	// didn't exist yet or was deleted by then).
	ReadEventAt(ctx context.Context, key string, atRev uint64) (*Row, error)
	// ScanObjects issues ONE page query — objects in key order from startKey within
	// keyPrefix's range (recursive) or the single key (non-recursive), at most limit rows
	// (0 = unlimited) — and calls yield for each. yield returning ErrStopScan stops the
	// scan cleanly (any other error aborts). minRev is the list's pinned revision.
	ScanObjects(ctx context.Context, keyPrefix, startKey string, recursive bool, limit int64, minRev uint64, yield func(key string, value []byte, modRev uint64) error) error
	// CountObjects returns the number of keys from startKey to the end of keyPrefix's
	// range — the whole remaining range (etcd3's getResp.Count), for remainingItemCount.
	CountObjects(ctx context.Context, keyPrefix, startKey string, recursive bool) (int64, error)
	// CurrentRevision is the store's newest revision (max events.revision, 0 if none).
	CurrentRevision(ctx context.Context) (uint64, error)
	// CompactRevision is the compaction watermark (newest revision reclaimed, 0 if none).
	CompactWatermark(ctx context.Context) (uint64, error)
}

// ErrStopScan is returned from a ScanObjects yield to end the page scan cleanly.
var ErrStopScan = fmt.Errorf("storecore: stop scan")

// Reader implements the shared read half of storage.Interface (Get + GetList) over a
// ReadDriver. Codec/Versioner/Prefix/GroupResource mirror the backend Store's own.
type Reader struct {
	Codec         runtime.Codec
	Versioner     storage.Versioner
	Prefix        string
	GroupResource schema.GroupResource
	Driver        ReadDriver
	// Transformer is the optional at-rest value transformer (nil = identity).
	Transformer value.Transformer
}

func (r *Reader) coder() Coder {
	return Coder{Codec: r.Codec, Versioner: r.Versioner, Transformer: r.Transformer}
}

// decode reverses the transformer and codec for one stored value. The key is not
// decoration: it authenticates the value, so a value that moved keys fails to decrypt.
func (r *Reader) decode(ctx context.Context, key string, data []byte, rev uint64, out runtime.Object) error {
	_, err := r.coder().Decode(ctx, key, data, rev, out)
	return err
}

// ValidateMinimumResourceVersion errors if minimumResourceVersion names a revision
// newer than anything this store has produced (a "from the future" read).
func (r *Reader) ValidateMinimumResourceVersion(ctx context.Context, minimumResourceVersion string) error {
	if minimumResourceVersion == "" {
		return nil
	}
	minRev, err := r.Versioner.ParseResourceVersion(minimumResourceVersion)
	if err != nil {
		return err
	}
	actual, err := r.Driver.CurrentRevision(ctx)
	if err != nil {
		return err
	}
	if minRev > actual {
		return storage.NewTooLargeResourceVersionError(minRev, actual, 0)
	}
	return nil
}

// CheckNotCompacted returns a ResourceExpired error if requestedRev has been compacted
// away (0 = current always passes).
func (r *Reader) CheckNotCompacted(ctx context.Context, requestedRev uint64) error {
	if requestedRev == 0 {
		return nil
	}
	c, err := r.Driver.CompactWatermark(ctx)
	if err != nil {
		return err
	}
	return CheckCompacted(requestedRev, c)
}

// checkNotCompactedForList is CheckNotCompacted for a revision-pinned list — same check,
// etcd3's list-flavoured message (see CheckCompactedForList).
func (r *Reader) checkNotCompactedForList(ctx context.Context, requestedRev uint64) error {
	if requestedRev == 0 {
		return nil
	}
	c, err := r.Driver.CompactWatermark(ctx)
	if err != nil {
		return err
	}
	return CheckCompactedForList(requestedRev, c)
}

// Get answers a point read. An explicit resourceVersion is NotOlderThan-N: the driver
// may serve it from a caught-up standby (RV ""/"0" parse to floor 0 → primary).
func (r *Reader) Get(ctx context.Context, key string, opts storage.GetOptions, out runtime.Object) error {
	preparedKey, err := storage.PrepareKey(r.Prefix, key, false)
	if err != nil {
		return err
	}
	if err := r.ValidateMinimumResourceVersion(ctx, opts.ResourceVersion); err != nil {
		return err
	}
	floor, _ := r.Versioner.ParseResourceVersion(opts.ResourceVersion)
	row, err := r.Driver.ReadRow(ctx, preparedKey, floor)
	if err != nil {
		return err
	}
	if row == nil {
		if opts.IgnoreNotFound {
			return runtime.SetZeroValue(out)
		}
		return storage.NewKeyNotFoundError(preparedKey, 0)
	}
	return r.decode(ctx, preparedKey, row.Value, row.ModRev, out)
}

// getListExactAt answers a single-key list pinned to ResourceVersionMatchExact from the
// events log (objects only holds current state; reconstructing a whole prefix as of a
// past revision isn't implemented, and isn't needed by the common exact-single-key case).
func (r *Reader) getListExactAt(ctx context.Context, key string, atRevision uint64, opts storage.ListOptions, listObj runtime.Object, v reflect.Value) error {
	if err := r.checkNotCompactedForList(ctx, atRevision); err != nil {
		return err
	}
	row, err := r.Driver.ReadEventAt(ctx, key, atRevision)
	if err != nil {
		return err
	}
	if row != nil {
		obj := NewListItem(v)
		if err := r.decode(ctx, key, row.Value, row.ModRev, obj); err != nil {
			return err
		}
		if ok, err := opts.Predicate.Matches(obj); err == nil && ok {
			v.Set(reflect.Append(v, reflect.ValueOf(obj).Elem()))
		} else if err != nil {
			return err
		}
	}
	if v.IsNil() {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}
	return r.Versioner.UpdateList(listObj, atRevision, "", nil)
}

// inconsistentContinueError mirrors etcd3's handleCompactedErrorForPaging: on a continue
// whose snapshot revision was compacted, return 410 ResourceExpired with an INCONSISTENT
// continue token (rv=-1 = "resume from latest") so the pager resumes from current rather
// than the store silently serving current objects at the stale revision.
func inconsistentContinueError(continueKey, keyPrefix string) error {
	newToken, err := storage.EncodeContinue(continueKey, keyPrefix, -1)
	if err != nil {
		return apierrors.NewResourceExpired(ContinueExpiredMessage)
	}
	statusError := apierrors.NewResourceExpired(InconsistentContinueMessage)
	statusError.ErrStatus.ListMeta.Continue = newToken
	return statusError
}

// GetList answers a list/range read: RV validation, the exact-single-key and
// compacted-continue special cases, then the growing-chunk paged scan (a non-trivial
// predicate is applied per raw row like etcd3, so one bounded page can contain zero
// matches — the chunk doubles until the limit fills or the range is exhausted) plus the
// remaining-item-count and continue-token bookkeeping.
func (r *Reader) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	keyPrefix, err := storage.PrepareKey(r.Prefix, key, opts.Recursive)
	if err != nil {
		return err
	}
	listPtr, err := meta.GetItemsPtr(listObj)
	if err != nil {
		return err
	}
	v, err := conversion.EnforcePtr(listPtr)
	if err != nil || v.Kind() != reflect.Slice {
		return fmt.Errorf("need ptr to slice: %v", err)
	}

	if err := r.ValidateMinimumResourceVersion(ctx, opts.ResourceVersion); err != nil {
		return err
	}
	withRev, continueKey, err := storage.ValidateListOptions(keyPrefix, r.Versioner, opts)
	if err != nil {
		return err
	}

	if !opts.Recursive && opts.ResourceVersionMatch == metav1.ResourceVersionMatchExact && withRev > 0 {
		return r.getListExactAt(ctx, keyPrefix, uint64(withRev), opts, listObj, v)
	}

	// A paged continue whose snapshot revision has been compacted can't be served
	// consistently — match etcd3 with an inconsistent-continue token (rv=-1). A resume
	// token (rv=-1) arrives as withRev==0, so this only fires for the first continue past
	// a compaction, never the resume.
	if continueKey != "" && withRev > 0 {
		if cErr := r.CheckNotCompacted(ctx, uint64(withRev)); cErr != nil {
			if apierrors.IsResourceExpired(cErr) {
				return inconsistentContinueError(continueKey, keyPrefix)
			}
			return cErr
		}
	} else if withRev > 0 {
		// A first-page (or unpaged) list pinned to a past revision: no continue token to
		// hand back, so a compacted revision is a plain 410 — etcd3's non-paging
		// interpretListError. Reaching the driver instead would either surface a
		// backend-specific "compacted" error verbatim (on a store with real snapshot reads)
		// or, worse, quietly serve CURRENT objects while claiming the requested revision.
		if cErr := r.checkNotCompactedForList(ctx, uint64(withRev)); cErr != nil {
			return cErr
		}
	}

	// Pin the list to a revision BEFORE reading anything, rather than reporting whatever the
	// store had reached once the scan finished. Reporting the later revision claims data the
	// list does not contain: a write that lands mid-scan, to a key the scan has already
	// passed, is absent from the result but covered by the resource version attached to it —
	// so a client that lists and then watches from that version never learns about it. etcd3
	// gets this for free (its Range response reports the revision it was served at); here it
	// has to be read first and the scan pinned to it. The as-of guard in the driver keeps
	// that cheap: the pin is current as of right now, so nothing has changed since it yet.
	if withRev == 0 {
		rev, err := r.Driver.CurrentRevision(ctx)
		if err != nil {
			return err
		}
		withRev = int64(rev)
	}

	startKey := keyPrefix
	if continueKey != "" {
		startKey = continueKey
	}
	pageStartKey := startKey // before the loop mutates startKey (for the remaining count)

	limit := opts.Predicate.Limit
	paging := limit > 0
	chunkSize := limit

	var lastKey string
	var hasMore bool
	for {
		var chunkRawCount int64
		hasMore = false
		fetch := int64(0)
		if paging {
			fetch = chunkSize + 1 // +1 sentinel row tells us more remain in this chunk
		}
		scanErr := r.Driver.ScanObjects(ctx, keyPrefix, startKey, opts.Recursive, fetch, uint64(withRev),
			func(k string, val []byte, modRev uint64) error {
				if paging && int64(v.Len()) >= limit {
					hasMore = true
					return ErrStopScan
				}
				chunkRawCount++
				if paging && chunkRawCount > chunkSize {
					hasMore = true
					return ErrStopScan
				}
				lastKey = k
				obj := NewListItem(v)
				// k, not the list prefix: each row authenticates against its OWN key.
				if err := r.decode(ctx, k, val, modRev, obj); err != nil {
					return err
				}
				ok, err := opts.Predicate.Matches(obj)
				if err != nil {
					return err
				}
				if ok {
					v.Set(reflect.Append(v, reflect.ValueOf(obj).Elem()))
				}
				return nil
			})
		if scanErr != nil && scanErr != ErrStopScan {
			return scanErr
		}

		if !paging || !hasMore || int64(v.Len()) >= limit {
			break
		}
		startKey = lastKey + "\x00"
		if chunkSize < maxListChunk {
			chunkSize *= 2
			if chunkSize > maxListChunk {
				chunkSize = maxListChunk
			}
		}
	}

	// remainingItemCount = (total keys from pageStart to range end) - limit, done by
	// PrepareContinueToken. The count must be the whole remaining range (etcd3's
	// getResp.Count), not this page's rows. Only when there's a next page AND the
	// predicate is empty (PrepareContinueToken returns nil remaining for a selector).
	var itemsCount int64
	if hasMore && opts.Predicate.Empty() {
		if itemsCount, err = r.Driver.CountObjects(ctx, keyPrefix, pageStartKey, opts.Recursive); err != nil {
			return err
		}
	}

	continueValue, remainingItemCount, err := storage.PrepareContinueToken(lastKey, keyPrefix, withRev, itemsCount, hasMore, opts)
	if err != nil {
		return err
	}
	if v.IsNil() {
		v.Set(reflect.MakeSlice(v.Type(), 0, 0))
	}
	return r.Versioner.UpdateList(listObj, uint64(withRev), continueValue, remainingItemCount)
}
