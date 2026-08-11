package storecore

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
)

// EventPut/EventDelete are the caller-facing write intent the shared write path passes
// to the driver's Write; the stored event_type is finer-grained (CREATE/UPDATE/DELETE),
// which each backend derives.
const (
	EventPut    = "PUT"
	EventDelete = "DELETE"
)

// Conflict is returned by WriteDriver.Write when a compare-and-swap did not apply
// because the key's current mod_revision didn't match what the caller expected. Current
// is the key's current row (nil if it doesn't exist), so the retry loops refresh from it
// without a second read — mirrors etcd3's GetOnFailure.
type Conflict struct {
	Current *Row
}

func (c *Conflict) Error() string { return "storecore: revision conflict" }

// WriteDriver is the per-backend write surface: the CAS write engine (the part that
// genuinely differs — sqlstore's optimistic batched single-connection write that burns a
// revision on conflict, vs pgstore's writeMu-serialized read-first transaction that
// doesn't). Everything above it (Create/GuaranteedUpdate/Delete orchestration, the state
// helpers, precondition/no-op handling, the retry loop) is shared. It embeds ReadDriver
// because the state helpers read current state through ReadRow.
type WriteDriver interface {
	ReadDriver
	// Write applies value at key as a single atomic op: succeed iff key's current
	// mod_revision == expectRev (expectRev 0 = key must not exist). eventType is
	// EventPut or EventDelete (a nil value with EventDelete removes the key). Returns
	// the new global revision, or a *Conflict carrying the current row on a CAS mismatch.
	Write(ctx context.Context, key string, value []byte, expectRev uint64, eventType string, ttl *uint64) (uint64, error)
}

// Writer implements the shared write half of storage.Interface (Create, Delete,
// GuaranteedUpdate) over a WriteDriver.
type Writer struct {
	Codec         runtime.Codec
	Versioner     storage.Versioner
	Prefix        string
	GroupResource schema.GroupResource
	Driver        WriteDriver
	// Transformer is the optional at-rest value transformer (nil = identity).
	Transformer value.Transformer
}

// currentState reads the live row for key and decodes it (a consistent/primary read —
// floor 0 — the write path always needs the latest).
func (w *Writer) currentState(ctx context.Context, key string, ignoreNotFound bool, newObj func() runtime.Object) (*ObjState, error) {
	r, err := w.Driver.ReadRow(ctx, key, 0)
	if err != nil {
		return nil, err
	}
	return w.stateFromRow(ctx, key, r, ignoreNotFound, newObj)
}

func (w *Writer) stateFromRow(ctx context.Context, key string, r *Row, ignoreNotFound bool, newObj func() runtime.Object) (*ObjState, error) {
	obj := newObj()
	if r == nil {
		if !ignoreNotFound {
			return nil, storage.NewKeyNotFoundError(key, 0)
		}
		if err := runtime.SetZeroValue(obj); err != nil {
			return nil, err
		}
		return &ObjState{Obj: obj}, nil
	}
	// ObjState.Data is the PLAIN form: it's what gets byte-compared against a re-encode,
	// and what the caller's output object is decoded from.
	plain, stale, err := w.coder().FromStorage(ctx, key, r.Value)
	if err != nil {
		return nil, err
	}
	if err := w.coder().DecodePlain(plain, r.ModRev, obj); err != nil {
		return nil, err
	}
	return &ObjState{Obj: obj, Data: plain, Rev: r.ModRev, Stale: stale}, nil
}

func (w *Writer) coder() Coder {
	return Coder{Codec: w.Codec, Versioner: w.Versioner, Transformer: w.Transformer}
}

// currentStateOfCorruptObject backs unsafe deletion (DeleteOptions.ExpectTransformOrDecodeError,
// how a cluster admin removes an object that can no longer be decoded — a rotated-away
// encryption key, a bad write). The caller asserts the stored value is unreadable, so this
// reads the row WITHOUT requiring it to decode and returns a state with a nil Obj: there is
// genuinely no object to hand to a precondition, a validator, or the caller's out.
//
// If the value decodes perfectly the assertion was wrong, and that has to be an error rather
// than a delete: the whole point of the flag is to bypass the normal safety checks, so
// honouring it against a healthy object would turn a recovery tool into a way to destroy a
// live object unconditionally.
func (w *Writer) currentStateOfCorruptObject(ctx context.Context, key string, newObj func() runtime.Object) (*ObjState, error) {
	r, err := w.Driver.ReadRow(ctx, key, 0)
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, storage.NewKeyNotFoundError(key, 0)
	}
	if _, err := w.coder().Decode(ctx, key, r.Value, r.ModRev, newObj()); err != nil {
		return &ObjState{Data: r.Value, Rev: r.ModRev}, nil
	}
	return nil, storage.NewInvalidObjError(key, "unsafe deletion is not allowed because the object is decodable from storage")
}

func (w *Writer) stateFromObject(obj runtime.Object) (*ObjState, error) {
	rev, err := w.Versioner.ObjectResourceVersion(obj)
	if err != nil {
		return nil, fmt.Errorf("couldn't get resource version: %v", err)
	}
	clone := obj.DeepCopyObject()
	if err := w.Versioner.PrepareObjectForStorage(clone); err != nil {
		return nil, fmt.Errorf("PrepareObjectForStorage failed: %v", err)
	}
	data, err := w.coder().EncodePlain(clone)
	if err != nil {
		return nil, err
	}
	return &ObjState{Obj: obj, Data: data, Rev: rev}, nil
}

func (w *Writer) initialState(ctx context.Context, key string, cachedExistingObject runtime.Object, ignoreNotFound bool, newObj func() runtime.Object) (*ObjState, error) {
	if cachedExistingObject != nil {
		return w.stateFromObject(cachedExistingObject)
	}
	return w.currentState(ctx, key, ignoreNotFound, newObj)
}

// decodePlain decodes bytes that are already in plain form — everything the write path holds
// (a fresh encode, or an ObjState.Data) is plain, never storage form.
func (w *Writer) decodePlain(data []byte, rev uint64, out runtime.Object) error {
	return w.coder().DecodePlain(data, rev, out)
}

// Create inserts obj at key iff the key does not yet exist.
func (w *Writer) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	preparedKey, err := storage.PrepareKey(w.Prefix, key, false)
	if err != nil {
		return err
	}
	if rv, err := w.Versioner.ObjectResourceVersion(obj); err == nil && rv != 0 {
		return storage.ErrResourceVersionSetOnCreate
	}
	if err := w.Versioner.PrepareObjectForStorage(obj); err != nil {
		return fmt.Errorf("PrepareObjectForStorage failed: %v", err)
	}
	data, err := w.coder().EncodePlain(obj)
	if err != nil {
		return err
	}
	stored, err := w.coder().ToStorage(ctx, preparedKey, data)
	if err != nil {
		return err
	}

	rev, err := w.Driver.Write(ctx, preparedKey, stored, 0, EventPut, &ttl)
	var conflict *Conflict
	if errors.As(err, &conflict) {
		return storage.NewKeyExistsError(preparedKey, 0)
	}
	if err != nil {
		return err
	}
	if out != nil {
		return w.decodePlain(data, rev, out)
	}
	return nil
}

// Delete removes key after preconditions + validateDeletion pass, retrying against
// current state on a conflict; it reports the pre-delete object at the tombstone's
// revision.
// refreshAfterRejectedSuggestion decides what to do when a precondition or delete-validation
// rejects the state we were working from. If that state came from a real read it's simply a
// rejection (retry=false, rejection returned). If it came from the caller's suggested object,
// the rejection may only mean the suggestion was stale — so re-read, and retry ONLY if the
// revision actually moved. Comparing revisions matters: without it, a suggestion that was
// perfectly current gets rejected, re-read, and then rejected a SECOND time, so a caller's
// validateDeletion (or precondition) runs twice for one Delete. etcd3 does the same
// comparison in conditionalDelete, and the upstream suite asserts on the call count.
func (w *Writer) refreshAfterRejectedSuggestion(
	ctx context.Context, preparedKey string, newObj func() runtime.Object,
	origState **ObjState, origStateIsCurrent *bool, rejection error,
) (retry bool, err error) {
	if *origStateIsCurrent {
		return false, rejection
	}
	cachedRev := (*origState).Rev
	fresh, err := w.currentState(ctx, preparedKey, false, newObj)
	if err != nil {
		return false, err
	}
	*origState = fresh
	*origStateIsCurrent = true
	if cachedRev == fresh.Rev {
		return false, rejection // the suggestion was current after all
	}
	return true, nil
}

func (w *Writer) Delete(
	ctx context.Context, key string, out runtime.Object, preconditions *storage.Preconditions,
	validateDeletion storage.ValidateObjectFunc, cachedExistingObject runtime.Object, opts storage.DeleteOptions,
) error {
	preparedKey, err := storage.PrepareKey(w.Prefix, key, false)
	if err != nil {
		return err
	}
	newObj, err := NewObjectLike(out)
	if err != nil {
		return err
	}

	// An unsafe delete never trusts a suggested object: the assertion is about what's
	// actually in storage right now. Gated exactly as etcd3 gates it.
	unsafe := opts.ExpectTransformOrDecodeError &&
		utilfeature.DefaultFeatureGate.Enabled(features.AllowUnsafeMalformedObjectDeletion)

	var origState *ObjState
	if unsafe {
		origState, err = w.currentStateOfCorruptObject(ctx, preparedKey, newObj)
	} else {
		origState, err = w.initialState(ctx, preparedKey, cachedExistingObject, false, newObj)
	}
	if err != nil {
		return err
	}
	origStateIsCurrent := unsafe || cachedExistingObject == nil

	for {
		if preconditions != nil {
			if err := preconditions.Check(preparedKey, origState.Obj); err != nil {
				retry, rErr := w.refreshAfterRejectedSuggestion(ctx, preparedKey, newObj, &origState, &origStateIsCurrent, err)
				if !retry {
					return rErr
				}
				continue
			}
		}
		if err := validateDeletion(ctx, origState.Obj); err != nil {
			retry, rErr := w.refreshAfterRejectedSuggestion(ctx, preparedKey, newObj, &origState, &origStateIsCurrent, err)
			if !retry {
				return rErr
			}
			continue
		}

		rev, err := w.Driver.Write(ctx, preparedKey, nil, origState.Rev, EventDelete, nil)
		var conflict *Conflict
		if errors.As(err, &conflict) {
			// An unsafe delete re-asserts its premise on every retry. The object changed
			// under us, and it may well have changed into one that reads back perfectly —
			// at which point this is no longer a corrupt object being cleaned up, it's an
			// ordinary object about to be deleted with the safety checks switched off.
			if unsafe {
				if origState, err = w.currentStateOfCorruptObject(ctx, preparedKey, newObj); err != nil {
					return err
				}
			} else if origState, err = w.stateFromRow(ctx, preparedKey, conflict.Current, false, newObj); err != nil {
				return err
			}
			origStateIsCurrent = true
			continue
		}
		if err != nil {
			return err
		}
		if origState.Obj == nil {
			return nil // unsafe delete: nothing decodable to hand back in out
		}
		// Decode the pre-delete value but report the tombstone's new revision.
		return w.decodePlain(origState.Data, rev, out)
	}
}

// GuaranteedUpdate applies tryUpdate to key's current object and writes the result,
// retrying against fresh state on a conflict; a tryUpdate that produces no change
// short-circuits without a write.
func (w *Writer) GuaranteedUpdate(
	ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object,
) error {
	preparedKey, err := storage.PrepareKey(w.Prefix, key, false)
	if err != nil {
		return err
	}
	newObj, err := NewObjectLike(destination)
	if err != nil {
		return err
	}

	origState, err := w.initialState(ctx, preparedKey, cachedExistingObject, ignoreNotFound, newObj)
	if err != nil {
		return err
	}
	origStateIsCurrent := cachedExistingObject == nil

	for {
		if err := preconditions.Check(preparedKey, origState.Obj); err != nil {
			if origStateIsCurrent {
				return err
			}
			if origState, err = w.currentState(ctx, preparedKey, ignoreNotFound, newObj); err != nil {
				return err
			}
			origStateIsCurrent = true
			continue
		}

		updated, ttl, err := tryUpdate(origState.Obj, storage.ResponseMeta{ResourceVersion: origState.Rev})
		if err != nil {
			if origStateIsCurrent {
				return err
			}
			if origState, err = w.currentState(ctx, preparedKey, ignoreNotFound, newObj); err != nil {
				return err
			}
			origStateIsCurrent = true
			continue
		}
		if err := w.Versioner.PrepareObjectForStorage(updated); err != nil {
			return fmt.Errorf("PrepareObjectForStorage failed: %v", err)
		}
		data, err := w.coder().EncodePlain(updated)
		if err != nil {
			return err
		}

		// A byte-identical result looks like a no-op, but only two things make skipping the
		// write safe, and both have to be checked:
		//
		//  - The bytes compared must be the bytes actually IN the store. If origState came
		//    from the caller's suggested object they are merely what re-encoding that
		//    suggestion produces, which can differ from what's stored — a value written by
		//    an older serialization, or under a different transformer configuration. Skipping
		//    then means the caller's update silently never happens, and the object it gets
		//    back claims a revision at which its own change was never applied. So confirm
		//    against a real read first, and restart the loop if that read disagrees.
		//
		//  - The stored value must not be stale (read through an out-of-date transformer).
		//    Skipping there would leave it encrypted under a retired key indefinitely, since
		//    nothing else ever rewrites an unchanged object.
		if origState.Rev != 0 && !origState.Stale && bytes.Equal(data, origState.Data) {
			if !origStateIsCurrent {
				if origState, err = w.currentState(ctx, preparedKey, ignoreNotFound, newObj); err != nil {
					return err
				}
				origStateIsCurrent = true
				if origState.Stale || !bytes.Equal(data, origState.Data) {
					continue
				}
			}
			return w.decodePlain(origState.Data, origState.Rev, destination) // no-op update
		}

		stored, err := w.coder().ToStorage(ctx, preparedKey, data)
		if err != nil {
			return err
		}
		rev, err := w.Driver.Write(ctx, preparedKey, stored, origState.Rev, EventPut, ttl)
		var conflict *Conflict
		if errors.As(err, &conflict) {
			if origState, err = w.stateFromRow(ctx, preparedKey, conflict.Current, ignoreNotFound, newObj); err != nil {
				return err
			}
			origStateIsCurrent = true
			continue
		}
		if err != nil {
			return err
		}
		return w.decodePlain(data, rev, destination)
	}
}
