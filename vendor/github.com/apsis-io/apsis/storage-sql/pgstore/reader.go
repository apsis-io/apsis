package pgstore

import (
	"context"
	"fmt"

	"github.com/apsis-io/apsis/storage-sql/internal/storecore"
)

// Store implements storecore.ReadDriver — the SQL/pgx-specific read surface the shared
// storecore.Reader (Get/GetList/RV-validation/compaction gating) orchestrates over. The
// P3 revision-gated replica routing (readerFor) lives here, in the driver.

func rowToCore(r *row) *storecore.Row {
	if r == nil {
		return nil
	}
	return &storecore.Row{Value: r.value, ModRev: r.modRev}
}

func (s *Store) ReadRow(ctx context.Context, key string, minRev uint64) (*storecore.Row, error) {
	r, err := readRow(ctx, s.db.readerFor(ctx, minRev), key)
	if err != nil {
		return nil, err
	}
	return rowToCore(r), nil
}

func (s *Store) ReadEventAt(ctx context.Context, key string, atRev uint64) (*storecore.Row, error) {
	r, err := readEventAt(ctx, s.db.readerFor(ctx, atRev), key, atRev)
	if err != nil {
		return nil, err
	}
	return rowToCore(r), nil
}

// ScanObjects fetches one page and buffers it BEFORE yielding any of it. The buffering is
// not just about releasing the read connection early (though it does that too): yield runs
// arbitrary caller code — decode, an at-rest transformer, predicate matching — and a cursor
// left open across it would let rows written during that work appear later in the same page.
// A page has to be a single point-in-time read, the way one etcd Range request is.
func (s *Store) ScanObjects(ctx context.Context, keyPrefix, startKey string, recursive bool, limit int64, minRev uint64, yield func(key string, value []byte, modRev uint64) error) error {
	where, args := pagedKeyRangeSQL(keyPrefix, startKey, recursive)
	query := `SELECT key, value, mod_revision FROM objects WHERE ` + where + ` ORDER BY key`
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT $%d", len(args)+1)
		args = append(args, limit)
	}

	// A pinned revision only needs the history path if this range has actually moved since.
	// The guard matters: minRev is set for every paged list with a continue token, which is
	// the informer initial-list and `kubectl get --chunk-size` path — on a range nobody is
	// writing to, that stays an indexed objects scan rather than a history join.
	if minRev > 0 {
		changed, err := s.rangeChangedSince(ctx, keyPrefix, startKey, recursive, minRev)
		if err != nil {
			return err
		}
		if changed {
			rangeWhere, rangeArgs := pagedKeyRangeSQL(keyPrefix, startKey, recursive)
			args = append(rangeArgs, minRev)
			limitClause := ""
			if limit > 0 {
				limitClause = fmt.Sprintf("$%d", len(args)+1)
				args = append(args, limit)
			}
			query = storecore.AsOfObjectsSQL(rangeWhere, fmt.Sprintf("$%d", len(rangeArgs)+1), limitClause)
		}
	}

	rows, err := s.db.readerFor(ctx, minRev).Query(ctx, query, args...)
	if err != nil {
		return err
	}
	type scanned struct {
		key    string
		val    []byte
		modRev uint64
	}
	var page []scanned
	for rows.Next() {
		var r scanned
		if err := rows.Scan(&r.key, &r.val, &r.modRev); err != nil {
			rows.Close()
			return err
		}
		page = append(page, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, r := range page {
		if err := yield(r.key, r.val, r.modRev); err != nil {
			return err // ErrStopScan or a real error; the caller distinguishes
		}
	}
	return nil
}

func (s *Store) CountObjects(ctx context.Context, keyPrefix, startKey string, recursive bool) (int64, error) {
	where, args := pagedKeyRangeSQL(keyPrefix, startKey, recursive)
	var count int64
	err := s.db.pool.QueryRow(ctx, `SELECT COUNT(*) FROM objects WHERE `+where, args...).Scan(&count)
	return count, err
}

func (s *Store) CurrentRevision(ctx context.Context) (uint64, error) { return s.currentRevision(ctx) }

func (s *Store) CompactWatermark(ctx context.Context) (uint64, error) {
	return readCompactRevision(ctx, s.db.pool)
}

// rangeChangedSince reports whether any event under the range has a revision above minRev.
func (s *Store) rangeChangedSince(ctx context.Context, keyPrefix, startKey string, recursive bool, minRev uint64) (bool, error) {
	where, args := pagedKeyRangeSQL(keyPrefix, startKey, recursive)
	var changed bool
	err := s.db.readerFor(ctx, minRev).QueryRow(ctx,
		storecore.EventsChangedSinceSQL(where, fmt.Sprintf("$%d", len(args)+1)),
		append(args, minRev)...).Scan(&changed)
	return changed, err
}
