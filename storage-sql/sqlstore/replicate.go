package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/benbjohnson/litestream"
	lsfile "github.com/benbjohnson/litestream/file"
	"github.com/superfly/ltx"
)

// isEmptyReplica reports whether a restore error means the replica simply has
// nothing to restore yet (a fresh deployment) rather than a real failure — in
// which case Open goes on to create a new, empty DB. Litestream v0.5 surfaces
// this as either ErrNoSnapshots or, from CalcRestorePlan on an empty replica,
// an ltx "transaction not available" error; neither is an errors.Is-able
// exported sentinel, so we have to match both (version-sensitive by necessity).
func isEmptyReplica(err error) bool {
	if errors.Is(err, litestream.ErrNoSnapshots) {
		return true
	}
	return err != nil && strings.Contains(err.Error(), "transaction not available")
}

// replicator wraps an embedded Litestream DB+Replica that continuously ships
// this store's WAL to a durable replica — so the primary DB can live on tmpfs
// (RAM) for write speed while staying crash-restorable. Litestream runs
// in-process (its own goroutines), not as a sidecar, and sqlstore drives
// restore-on-boot itself (see restoreIfMissing), so there's no separate process
// to supervise and no cross-process boot ordering. See WithReplica.
type replicator struct {
	store *litestream.Store
	lsdb  *litestream.DB
	path  string
}

// dirSyncReplicaClient wraps Litestream's local file.ReplicaClient so every
// committed LTX rename (`.ltx.tmp` -> `.ltx`) is followed by an fsync of the
// parent directory. Upstream file.ReplicaClient fsyncs the temp file before
// rename but never fsyncs the parent directory, which on Btrfs/XFS/ext4 lets
// an unclean power loss drop an earlier rename while committing later ones
// (leaving a middle `.ltx.tmp` hole that bricks restore-on-boot).
type dirSyncReplicaClient struct {
	*lsfile.ReplicaClient
}

func (c *dirSyncReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	info, err := c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
	if err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Dir(c.LTXFilePath(level, minTXID, maxTXID))); err != nil {
		return nil, fmt.Errorf("sqlstore: fsync replica ltx dir: %w", err)
	}
	return info, nil
}

func syncDir(dir string) error {
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := df.Sync()
	closeErr := df.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// fileReplicaClient builds a Litestream file replica client from a
// file://<path> URL. Only local-file replicas are supported, deliberately: it
// keeps the dependency surface to litestream + litestream/file and avoids the
// AWS SDK that the s3 replica client would pull in. (An off-box replica is a
// future option; it's a client swap, not a design change.)
func fileReplicaClient(rawURL string) (*dirSyncReplicaClient, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("sqlstore: invalid replica URL %q: %w", rawURL, err)
	}
	if u.Scheme != "file" {
		return nil, fmt.Errorf("sqlstore: unsupported replica scheme %q (only file:// is supported)", u.Scheme)
	}
	// file:///abs/path -> Path="/abs/path"; file://relative/path -> Host="relative".
	p := u.Path
	if u.Host != "" {
		p = u.Host + u.Path
	}
	return &dirSyncReplicaClient{ReplicaClient: lsfile.NewReplicaClient(p)}, nil
}

// restoreIfMissing restores dbPath from the replica when the primary is absent
// (e.g. a tmpfs DB wiped by a reboot) — and, since a corrupt primary is as
// unservable as a missing one, also when the primary is present but fails
// PRAGMA quick_check (torn pages from a bad disk, a partial write, an operator
// accident). The corrupt case matters doubly: without the check the corrupt
// primary would boot, serve until a query hits a bad page, and — worse —
// replicate its corrupt pages TOWARD the good replica, destroying the recovery
// path. Self-healing order is deliberately non-destructive: restore into a
// temp file first, and only after the replica has actually delivered a good
// copy move the corrupt primary aside (kept as <path>.corrupt-<unix ts> for
// forensics, with its -wal/-shm), clear Litestream's local staging dir (its
// stale L0 position refers to the corrupt lineage and would poison the replica
// on the next sync), and rename the restored copy into place. If the replica
// is empty, a MISSING primary is a fresh deployment (Open creates a new DB as
// usual), but a CORRUPT one fails closed — silently replacing possibly-
// recoverable data with an empty store would be data loss by another name.
func restoreIfMissing(ctx context.Context, dbPath, rawURL string, logger *slog.Logger) (restored bool, err error) {
	corrupt := false
	if _, statErr := os.Stat(dbPath); statErr == nil {
		qerr := quickCheck(ctx, dbPath)
		if qerr == nil {
			return false, nil
		}
		if !isCorruptionError(qerr) {
			return false, qerr // transient (permissions, I/O): not ours to "heal"
		}
		corrupt = true
		if logger != nil {
			logger.Error("sqlstore: primary database failed integrity check; restoring from replica", "db", dbPath, "error", qerr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return false, statErr
	}

	client, err := fileReplicaClient(rawURL)
	if err != nil {
		return false, err
	}
	if _, _, healErr := healOrphanedLTXTempFiles(client.Path(), logger); healErr != nil {
		return false, fmt.Errorf("sqlstore: heal orphaned ltx.tmp files: %w", healErr)
	}
	lsdb := litestream.NewDB(dbPath)
	if logger != nil {
		lsdb.SetLogger(logger)
	}
	rep := litestream.NewReplicaWithClient(lsdb, client)

	tmpPath := dbPath + ".restore-tmp"
	os.Remove(tmpPath)
	err = rep.Restore(ctx, litestream.RestoreOptions{OutputPath: tmpPath})
	if isEmptyReplica(err) {
		if corrupt {
			return false, fmt.Errorf("sqlstore: primary database at %q is corrupt and the replica at %q has nothing to restore — refusing to discard it (fix or remove the file manually)", dbPath, rawURL)
		}
		return false, nil // fresh replica: nothing to restore, Open will create a new DB
	}
	if err != nil {
		os.Remove(tmpPath)
		return false, fmt.Errorf("sqlstore: litestream restore: %w", err)
	}

	if corrupt {
		suffix := fmt.Sprintf(".corrupt-%d", time.Now().Unix())
		for _, suf := range []string{"", "-wal", "-shm"} {
			if rerr := os.Rename(dbPath+suf, dbPath+suf+suffix); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
				os.Remove(tmpPath)
				return false, fmt.Errorf("sqlstore: moving corrupt primary aside: %w", rerr)
			}
		}
		if logger != nil {
			logger.Warn("sqlstore: corrupt primary preserved for forensics", "path", dbPath+suffix)
		}
	}
	// Clear Litestream's local staging dir in either case: whether it survived
	// a partial wipe or belongs to the corrupt lineage, its stale L0 position
	// would mislead the next replication pass against the restored DB.
	os.RemoveAll(lsdb.MetaPath())
	if err := os.Rename(tmpPath, dbPath); err != nil {
		return false, fmt.Errorf("sqlstore: moving restored database into place: %w", err)
	}
	return true, nil
}

// healOrphanedLTXTempFiles scans replicaDir for Litestream `*.ltx.tmp` staging
// files left behind by an unclean power loss. Litestream's file.ReplicaClient
// writes `.ltx.tmp`, calls f.Sync(), and renames `.ltx.tmp` -> `.ltx`, but
// does not fsync the parent directory afterward. On a sudden power loss after
// f.Sync() the complete, CRC-valid `.ltx.tmp` can survive un-renamed while
// subsequent `.ltx` files are committed — leaving a TXID gap that bricks
// rep.Restore with "non-contiguous ltx files" (IX 2026-12-02 incident).
//
// For each `*.ltx.tmp` whose stripped name parses as a valid LTX TXID range:
//   - If the final `.ltx` already exists and verifies cleanly, the duplicate
//     `.ltx.tmp` is removed.
//   - Otherwise, the `.ltx.tmp` is verified end-to-end with ltx.Decoder.Verify()
//     (header, page checksums, and trailer CRC64) AND checked that its header
//     MinTXID/MaxTXID matches the filename.
//   - Valid files are promoted atomically via os.Rename (preserving header
//     ModTime) and their parent directory is fsynced.
//   - Corrupt, truncated, or header-mismatched files are NEVER promoted; they
//     are moved aside to `<path>.corrupt-<unix>` for forensics.
func healOrphanedLTXTempFiles(replicaDir string, logger *slog.Logger) (promoted, quarantined int, err error) {
	if _, statErr := os.Stat(replicaDir); errors.Is(statErr, os.ErrNotExist) {
		return 0, 0, nil
	} else if statErr != nil {
		return 0, 0, statErr
	}

	syncedDirs := map[string]struct{}{}
	walkErr := filepath.WalkDir(replicaDir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".ltx.tmp") {
			return nil
		}
		finalName := strings.TrimSuffix(d.Name(), ".tmp")
		minTXID, maxTXID, perr := ltx.ParseFilename(finalName)
		if perr != nil {
			return nil // not a Litestream LTX temp file
		}

		finalPath := filepath.Join(filepath.Dir(path), finalName)
		if _, statErr := os.Stat(finalPath); statErr == nil {
			// Final .ltx already exists; remove stale .tmp only if final verifies.
			if _, verr := verifyLTXFile(finalPath, minTXID, maxTXID); verr == nil {
				_ = os.Remove(path)
				syncedDirs[filepath.Dir(path)] = struct{}{}
				return nil
			}
		}

		hdr, verr := verifyLTXFile(path, minTXID, maxTXID)
		if verr != nil {
			quarantinePath := fmt.Sprintf("%s.corrupt-%d", path, time.Now().Unix())
			if rerr := os.Rename(path, quarantinePath); rerr != nil {
				return fmt.Errorf("quarantine corrupt %s: %w", path, rerr)
			}
			syncedDirs[filepath.Dir(path)] = struct{}{}
			quarantined++
			if logger != nil {
				logger.Warn("sqlstore: quarantined corrupt orphaned .ltx.tmp file",
					"path", path, "quarantined", quarantinePath, "error", verr)
			}
			return nil
		}

		if rerr := os.Rename(path, finalPath); rerr != nil {
			return fmt.Errorf("promote %s -> %s: %w", path, finalPath, rerr)
		}
		if hdr.Timestamp > 0 {
			ts := time.UnixMilli(hdr.Timestamp).UTC()
			_ = os.Chtimes(finalPath, ts, ts)
		}
		syncedDirs[filepath.Dir(path)] = struct{}{}
		promoted++
		if logger != nil {
			logger.Warn("sqlstore: promoted CRC-verified orphaned .ltx.tmp file after unclean shutdown",
				"file", finalPath, "minTXID", minTXID.String(), "maxTXID", maxTXID.String())
		}
		return nil
	})
	if walkErr != nil {
		return promoted, quarantined, walkErr
	}

	for dir := range syncedDirs {
		_ = syncDir(dir)
	}
	return promoted, quarantined, nil
}

func verifyLTXFile(path string, wantMin, wantMax ltx.TXID) (ltx.Header, error) {
	f, err := os.Open(path)
	if err != nil {
		return ltx.Header{}, err
	}
	defer f.Close()

	dec := ltx.NewDecoder(f)
	if err := dec.Verify(); err != nil {
		return ltx.Header{}, err
	}
	hdr := dec.Header()
	if hdr.MinTXID != wantMin || hdr.MaxTXID != wantMax {
		return ltx.Header{}, fmt.Errorf("ltx header txid range %s-%s does not match filename %s-%s",
			hdr.MinTXID, hdr.MaxTXID, wantMin, wantMax)
	}
	return hdr, nil
}

// quickCheck runs PRAGMA quick_check(1) against the database file and returns
// nil iff it reports "ok". It opens its own short-lived connection: Open calls
// this before any pool exists, and an unclean-shutdown WAL is recovered by
// SQLite as part of this open (which is why the connection must not be
// read-only — WAL recovery needs write access, and a read-only probe would
// false-positive on a perfectly valid crashed database).
func quickCheck(ctx context.Context, dbPath string) error {
	db, err := sql.Open(sqliteDriverName, sqliteDSN("file:"+url.PathEscape(dbPath), dsnParams{}))
	if err != nil {
		return err
	}
	defer db.Close()
	var result string
	if err := db.QueryRowContext(ctx, `PRAGMA quick_check(1)`).Scan(&result); err != nil {
		return err
	}
	if result != "ok" {
		return fmt.Errorf("quick_check: %s", result)
	}
	return nil
}

// isCorruptionError distinguishes "this file is damaged" (self-healable from
// the replica) from transient failures like permissions or I/O errors (which
// restoring would paper over, not fix). SQLite has no errors.Is-able sentinel
// through database/sql, so this matches its two corruption signatures plus
// quickCheck's own non-ok report.
func isCorruptionError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "quick_check:") ||
		strings.Contains(s, "file is not a database") ||
		strings.Contains(s, "database disk image is malformed")
}

// startReplication opens an embedded Litestream replica on dbPath and begins
// continuous replication to rawURL. syncInterval bounds the crash loss window —
// how stale the durable replica may lag the RAM primary; <=0 uses Litestream's
// own default (1s).
//
// The whole lifecycle is driven through litestream.Store (per Litestream's
// official go-library guide) rather than DB.Open()+Replica.Start() by hand: the
// Store owns starting and stopping the replication and compaction monitors in
// the correct order, which is what a hand-rolled version got wrong — it
// deadlocked DB.Close against the still-running monitor on SQLite's per-process
// locks.
func startReplication(ctx context.Context, dbPath, rawURL string, syncInterval time.Duration, logger *slog.Logger) (*replicator, error) {
	client, err := fileReplicaClient(rawURL)
	if err != nil {
		return nil, err
	}
	lsdb := litestream.NewDB(dbPath)
	if logger != nil {
		lsdb.SetLogger(logger)
	}
	replica := litestream.NewReplicaWithClient(lsdb, client)
	lsdb.Replica = replica
	client.Replica = replica // preserves the replica's file permissions (per the guide)

	// Always set a positive interval: Litestream leaves SyncInterval at 0 by
	// default, and 0 means "no periodic replica sync" — the DB monitor still
	// stages LTX locally (next to the primary, which for a tmpfs primary is
	// itself in RAM and wiped on reboot) but nothing is ever uploaded to the
	// durable replica, silently defeating the whole point. So <=0 means "use
	// the 1s default" here, never "disable".
	if syncInterval <= 0 {
		syncInterval = time.Second
	}
	replica.SyncInterval = syncInterval
	lsdb.MonitorInterval = syncInterval

	// Keep the WAL small so it never reaches Litestream's default ~500MB
	// blocking TRUNCATE checkpoint — a truncate blocks every new transaction
	// (lease heartbeats included) and waits for existing readers to drain, the
	// exact multi-second stall that costs the CP its leases under concurrent
	// write load. For a RAM (tmpfs) primary a bloated WAL is doubly bad: it lives
	// in RAM, charged to the apiserver's memory limit. So:
	//   - MinCheckpointPageN small: frequent PASSIVE (non-blocking) checkpoints
	//     hold the live WAL to a few MB — reads stay fast, memory stays low.
	//   - TruncatePageN small: if a long reader ever does force a blocking
	//     TRUNCATE, it's on a small WAL, so the write-lock hold (and the
	//     busy_timeout amplification stacked behind it) is brief, not seconds.
	//   - CheckpointInterval short: trims the WAL on time even under low/bursty
	//     write volume.
	// All three still only checkpoint frames Litestream has already replicated,
	// so durability is unchanged — this bounds size/latency, not what's shipped.
	lsdb.MinCheckpointPageN = 2048 // ~8MB before a passive checkpoint
	lsdb.TruncatePageN = 16384     // ~64MB blocking-truncate backstop (vs ~500MB default)
	lsdb.CheckpointInterval = 10 * time.Second

	// Two compaction levels (L0 + one more) are Litestream's documented minimum.
	levels := litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: 30 * time.Second},
	}
	store := litestream.NewStore([]*litestream.DB{lsdb}, levels)
	if err := store.Open(ctx); err != nil {
		return nil, fmt.Errorf("sqlstore: litestream store open: %w", err)
	}
	return &replicator{store: store, lsdb: lsdb, path: dbPath}, nil
}

// stage forces Litestream to sync the SQLite WAL into its local L0 LTX
// staging (no replica upload — that stays on the replica's own SyncInterval).
// Needed because SyncStatus/inSync compare the replica against the STAGED
// position (db.Pos), not the live WAL: commits the monitor hasn't staged yet
// are invisible to both sides of that comparison. See trackDurability.
func (r *replicator) stage(ctx context.Context) error {
	return r.lsdb.Sync(ctx)
}

// inSync reports whether the replica has caught up to the primary's staged
// position (nothing staged is at risk) — used by the durability-frontier
// tracker, which must call stage first for this to cover recent commits.
func (r *replicator) inSync(ctx context.Context) bool {
	st, err := r.lsdb.SyncStatus(ctx)
	return err == nil && st.InSync
}

// close stops the embedded replica via the Store, which shuts down the
// replication + compaction monitors in order and does a final graceful sync.
//
// CRITICAL ordering (per the Litestream go-library guide): this may run only
// AFTER the application's own SQLite connections are closed. Closing Litestream
// while sqlstore's read/write pools are still open deadlocks on SQLite's
// per-process locks — which is exactly the hang the hand-rolled DB.Close+
// Replica.Stop version hit. DB.Close (sqlite.go) enforces the order: it closes
// the pools first, then calls this.
func (r *replicator) close(ctx context.Context) error {
	return r.store.Close(ctx)
}
