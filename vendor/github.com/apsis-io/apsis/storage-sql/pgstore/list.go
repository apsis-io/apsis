package pgstore

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
)

// prefixRangeEnd returns the exclusive upper bound of the key range that has
// prefix as its prefix (prefix with its last non-0xff byte incremented).
func prefixRangeEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return ""
}

// pagedKeyRangeSQL builds the WHERE clause (with $1[/$2] placeholders) and args
// for a range scan that may resume partway through keyPrefix's range. The upper
// bound is always derived from the ORIGINAL keyPrefix, never re-derived from a
// continuation startKey.
//
// Continuation start keys arrive as lastKey+"\x00" ("resume strictly after
// lastKey" — from PrepareContinueToken and the chunk-growth loop). Postgres TEXT
// cannot hold a 0x00 byte, so instead of `key >= lastKey+"\x00"` we strip the
// marker and use the equivalent `key > lastKey` (no key sorts between them).
func pagedKeyRangeSQL(keyPrefix, startKey string, recursive bool) (where string, args []any) {
	if !recursive {
		return "key = $1", []any{startKey}
	}
	op := ">="
	if strings.HasSuffix(startKey, "\x00") {
		op = ">"
		startKey = startKey[:len(startKey)-1]
	}
	if end := prefixRangeEnd(keyPrefix); end != "" {
		return "key " + op + " $1 AND key < $2", []any{startKey, end}
	}
	return "key " + op + " $1", []any{startKey}
}

const compactRevisionKey = "compact_revision"

// readCompactRevision returns the compaction watermark (0 if never compacted):
// the highest revision that's been reclaimed, so the oldest still-servable
// revision is watermark+1.
func readCompactRevision(ctx context.Context, q queryer) (uint64, error) {
	var v uint64
	err := q.QueryRow(ctx, `SELECT value FROM meta WHERE key = $1`, compactRevisionKey).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

// CompactRevision reports the compaction watermark (see readCompactRevision).
func (s *Store) CompactRevision() int64 {
	c, err := readCompactRevision(context.Background(), s.db.pool)
	if err != nil {
		return 0
	}
	return int64(c)
}

// checkNotCompacted returns a ResourceExpired error (which client-go's Reflector
// recognizes and relists on) if requestedRev has been compacted away. 0 (current)
// always passes.
func (s *Store) checkNotCompacted(ctx context.Context, requestedRev uint64) error {
	return s.reader.CheckNotCompacted(ctx, requestedRev)
}

// readEventAt reconstructs key's value as of atRevision from the events log: the
// most recent event for key at or before atRevision. nil if the key didn't exist
// yet or had been deleted by then.
func readEventAt(ctx context.Context, q queryer, key string, atRevision uint64) (*row, error) {
	var evType string
	var val []byte
	var rev uint64
	err := q.QueryRow(ctx,
		`SELECT revision, event_type, value FROM events WHERE key = $1 AND revision <= $2 ORDER BY revision DESC LIMIT 1`,
		key, atRevision,
	).Scan(&rev, &evType, &val)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	}
	if evType == labelDelete {
		return nil, nil
	}
	return &row{value: val, modRev: rev}, nil
}

func (s *Store) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	return s.reader.GetList(ctx, key, opts, listObj)
}
