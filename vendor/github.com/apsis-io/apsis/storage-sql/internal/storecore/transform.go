package storecore

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/value"
)

// Coder is the encode/decode half every read and write goes through: the codec that turns
// objects into bytes, and the value.Transformer that turns those bytes into what actually
// lands in the database.
//
// The transformer is what makes encryption at rest possible — kube-apiserver's
// --encryption-provider-config builds one per resource, and without it a Secret is stored
// as readable protobuf in kas.db (or in Postgres), which is exactly the property the
// encryption config exists to remove. It is also the mechanism the upstream conformance
// suite uses to inject read failures, so a backend that ignores it can't be tested for how
// it behaves when stored data can't be read back.
//
// A nil Transformer means identity — the transformer is optional, and every backend that
// doesn't configure one behaves exactly as it did before.
type Coder struct {
	Codec       runtime.Codec
	Versioner   storage.Versioner
	Transformer value.Transformer
}

// dataCtx binds the decrypted value to its key, so a value moved to a different key fails
// to authenticate rather than silently decrypting. Mirrors etcd3's authenticatedDataString.
func dataCtx(key string) value.Context { return value.DefaultContext(key) }

// The encode/decode pipeline is deliberately split into its codec half and its transformer
// half, because the write path needs BOTH forms of a value and must not confuse them:
//
//   plain  = codec(object)          — what gets compared, and what gets decoded back
//   stored = transformer(plain)     — what the database holds
//
// Writing `stored` but decoding the caller's output from `plain` is not an optimisation, it's
// required. Real encryption is non-deterministic (a fresh nonce per call), so `stored` bytes
// differ on every encode of an identical object: comparing those would defeat every no-op
// short-circuit, and feeding them back through the transformer to produce the caller's
// output does work that has no reason to exist — and, with a transformer that has side
// effects on read, recurses.

// FromStorage reverses the transformer. stale reports that the value was read through an
// out-of-date transformer (an older encryption key) and wants rewriting.
func (c Coder) FromStorage(ctx context.Context, key string, stored []byte) (plain []byte, stale bool, err error) {
	if c.Transformer == nil {
		return stored, false, nil
	}
	plain, stale, err = c.Transformer.TransformFromStorage(ctx, stored, dataCtx(key))
	if err != nil {
		return nil, false, storage.NewInternalError(err)
	}
	return plain, stale, nil
}

// ToStorage applies the transformer to codec output.
func (c Coder) ToStorage(ctx context.Context, key string, plain []byte) ([]byte, error) {
	if c.Transformer == nil {
		return plain, nil
	}
	return c.Transformer.TransformToStorage(ctx, plain, dataCtx(key))
}

// EncodePlain serializes obj with the codec only — no transformer.
func (c Coder) EncodePlain(obj runtime.Object) ([]byte, error) {
	return runtime.Encode(c.Codec, obj)
}

// DecodePlain deserializes codec output, stamping rev as the resourceVersion. Use it on
// bytes that have already been through FromStorage, or that never went to storage at all.
func (c Coder) DecodePlain(plain []byte, rev uint64, out runtime.Object) error {
	if err := runtime.DecodeInto(c.Codec, plain, out); err != nil {
		return err
	}
	return c.Versioner.UpdateObject(out, rev)
}

// Decode is the read path: reverse the transformer, then the codec.
func (c Coder) Decode(ctx context.Context, key string, stored []byte, rev uint64, out runtime.Object) (stale bool, err error) {
	plain, stale, err := c.FromStorage(ctx, key, stored)
	if err != nil {
		return false, err
	}
	return stale, c.DecodePlain(plain, rev, out)
}

// Encode is the write path's convenience wrapper: codec, then transformer.
func (c Coder) Encode(ctx context.Context, key string, obj runtime.Object) ([]byte, error) {
	plain, err := c.EncodePlain(obj)
	if err != nil {
		return nil, err
	}
	return c.ToStorage(ctx, key, plain)
}

// Decode is the transformer-free shorthand kept for callers that only have a codec.
func Decode(codec runtime.Codec, versioner storage.Versioner, data []byte, rev uint64, out runtime.Object) error {
	return Coder{Codec: codec, Versioner: versioner}.DecodePlain(data, rev, out)
}

// SwappableTransformer is a value.Transformer whose delegate can be replaced while the store
// is running. kube-apiserver supports reloading --encryption-provider-config without a
// restart, which means the transformer a Store was built with is not necessarily the one it
// should be using an hour later; holding the delegate behind an atomic pointer is what lets a
// reload take effect without rebuilding every Store (and without a data race against in-flight
// reads). A nil delegate is identity.
type SwappableTransformer struct {
	cur atomic.Pointer[value.Transformer]
}

func NewSwappableTransformer(t value.Transformer) *SwappableTransformer {
	s := &SwappableTransformer{}
	s.Set(t)
	return s
}

// Set installs t and returns a function restoring the previous delegate.
func (s *SwappableTransformer) Set(t value.Transformer) (restore func()) {
	prev := s.cur.Swap(&t)
	return func() { s.cur.Store(prev) }
}

func (s *SwappableTransformer) get() value.Transformer {
	if p := s.cur.Load(); p != nil {
		return *p
	}
	return nil
}

func (s *SwappableTransformer) TransformFromStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, bool, error) {
	t := s.get()
	if t == nil {
		return data, false, nil
	}
	return t.TransformFromStorage(ctx, data, dataCtx)
}

func (s *SwappableTransformer) TransformToStorage(ctx context.Context, data []byte, dataCtx value.Context) ([]byte, error) {
	t := s.get()
	if t == nil {
		return data, nil
	}
	return t.TransformToStorage(ctx, data, dataCtx)
}

// CorruptObjectDeletedError reports a DELETE event whose stored value can't be read back —
// the encryption key it was written under is gone, or the bytes are damaged.
//
// It matters that this is distinguishable from any other watch failure. The object is being
// removed, so there is nothing left to repair, and a client cannot resync its way out of it:
// what it needs to know is that a delete happened and the object's final state is
// unrecoverable. Reporting it as a generic 500 hides that, and hides the one signal an
// operator has that data at rest has gone bad. Carrying an API status (rather than being
// wrapped into one at the edge) means the watch stream delivers it verbatim, the way etcd3's
// corruptObjectDeletedError does.
type CorruptObjectDeletedError struct {
	Key string
	Err error
}

func (e *CorruptObjectDeletedError) Error() string {
	return fmt.Sprintf("saw a DELETED event, but object data is corrupt - %v", e.Err)
}

func (e *CorruptObjectDeletedError) Unwrap() error { return e.Err }

// Status implements apierrors.APIStatus, so a watcher's error path emits it unchanged.
func (e *CorruptObjectDeletedError) Status() metav1.Status {
	return metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    http.StatusInternalServerError,
		Reason:  metav1.StatusReasonStoreReadError,
		Message: e.Error(),
	}
}

// DecodeDeletedEvent decodes the value a DELETE event carries, reporting an unreadable one as
// a CorruptObjectDeletedError rather than a bare decode failure.
func (c Coder) DecodeDeletedEvent(ctx context.Context, key string, stored []byte, rev uint64, out runtime.Object) error {
	if _, err := c.Decode(ctx, key, stored, rev, out); err != nil {
		return &CorruptObjectDeletedError{Key: key, Err: err}
	}
	return nil
}
