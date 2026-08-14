package pgstore

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"k8s.io/klog/v2"
)

// P1 watch: a single logical-decoding reader per DB tails Postgres's WAL (one
// pgoutput replication slot on the events table), decodes each committed INSERT
// into a liveEvent, and fans it out in-process to every active watcher (design
// §2d — one shared slot, NOT one per watch). Watchers get historical catch-up
// from the events table (a bounded query) up to a bridge revision, then join this
// live stream. Requires the server's wal_level=logical.
const (
	logreplPublication = "pgstore_events_pub"
	logreplSlot        = "pgstore_events_slot"
)

// reconnectRelistAfter bounds how long the logical-decoding reader will keep
// silently retrying a dropped replication connection before forcing every watcher
// to relist (see run). Without this bound a persistent stream failure — the slot
// gone missing after a failover, a demoted node the reader can't leave, a
// misconfigured non-read-write DSN — degrades right back into the silent freeze the
// reconnect loop exists to prevent: watchers get no events and no error, so the
// apiserver's watch cache serves stale LISTs indefinitely. Past this bound we make
// them relist instead (they re-read consistent current state via the normal query
// path, which is unaffected by the broken WAL stream). A var so tests can lower it.
var reconnectRelistAfter = 30 * time.Second

// liveEvent is one decoded events-table INSERT.
type liveEvent struct {
	rev    uint64
	key    string
	evType string
	value  []byte
}

// liveSub is one watcher's subscription to the fan-out: a buffered channel, plus
// an overflow flag the reader sets if the channel fills (a slow watcher then
// errors and the client relists, rather than the reader blocking every watcher).
type liveSub struct {
	ch       chan liveEvent
	overflow atomic.Bool
}

type logicalReader struct {
	dsn     string // kept so the reader can reconnect on a dropped replication connection
	mu      sync.Mutex
	subs    map[*liveSub]struct{}
	relCols map[uint32][]string // pgoutput relationID -> ordered column names
	stopCtx context.Context
	cancel  context.CancelFunc
	done    chan struct{}

	// missedEvents reports how many events exist in an open revision range — the question
	// "did we skip anything?" when the decoded revision sequence jumps. A field for the same
	// reason as recreateSlot: the reader owns a replication connection, not a pool.
	missedEvents func(ctx context.Context, afterRev, beforeRev uint64) (int, error)
	// lastDecodedRev is the previous revision handed to the fan-out, for that gap check.
	lastDecodedRev uint64
	// gapCh carries gap checks OFF the delivery path. The check issues a pool query, and a
	// synchronous query here blocks the replication receive loop — which stops draining the
	// socket, backs up the walsender's output, and makes pq_is_send_pending() true, so
	// WalSndLoop sleeps and the publisher's shutdown waits on us. Measured on engix99: a
	// 402s shutdown with the walsender at ~1 tick/s (no spin), ≈13 × the 30s query timeout.
	// The gap check is a DIAGNOSTIC; it must never be able to stall delivery.
	// Depth ONE, deliberately. Gaps are not rare — rolled-back transactions leave them by
	// design — and during a shutdown every queued check blocks the full query timeout
	// against a pool that cannot serve. A deeper queue would just bank minutes of useless
	// work; the check is a diagnostic and a dropped duplicate costs nothing.
	gapCh     chan gapReq
	gapWG     sync.WaitGroup
	gapQueued atomic.Uint64 // gap checks accepted onto the queue
	gapDone   atomic.Uint64 // gap checks finished (or dropped) — tests wait on equality
	// recreateSlot repairs a slot that can no longer be decoded from (see
	// maybeRecreateSlot). A field rather than a *DB reference so the reader keeps owning
	// only the replication connection, and so tests can substitute it.
	recreateSlot func(context.Context) error
	// streamRev is the highest revision this reader has DECODED AND FANNED OUT, across every
	// resource — the only revision we are entitled to tell a watch cache it is current at.
	// See RequestWatchProgress.
	streamRev atomic.Uint64
	// lastMessageAt (unix nanos) is when the replication stream last delivered anything at
	// all, keepalives included; streamAttached says a connection is currently established.
	// Together they answer "is this reader actually hearing from PostgreSQL right now".
	lastMessageAt  atomic.Int64
	streamAttached atomic.Bool
	// unreadable counts CONSECUTIVE failures that say the slot's position cannot be read.
	// Reset by any healthy stream. Only touched by run/receive, which are one goroutine.
	unreadable int
	// streamEndUnreadable records whether the last stream end was one of those failures.
	streamEndUnreadable bool
}

// slotRecreateAfterFailures is how many consecutive unreadable-slot failures we tolerate
// before recreating the slot. More than one because the response is destructive-ish (the
// undelivered window is given up and every watcher relists), few because until it happens
// watch is entirely dead. A var so tests can drive it.
var slotRecreateAfterFailures = 3

// minHealthyStream is how long a replication stream must survive to count as healthy. A
// stream that dies faster than this is failing on connect in all but name, and reconnecting
// without pause would spin as fast as PostgreSQL can accept connections — which is exactly
// what an undecodable slot does now that a stream end is no longer swallowed: connect
// succeeds, the server errors immediately, repeat.
var minHealthyStream = 5 * time.Second

// logreplConnectTimeout bounds each step of the replication handshake (dial, IDENTIFY
// SYSTEM, START_REPLICATION). Generous — this is a local or same-network Postgres and the
// point is to fail eventually rather than to fail fast.
// A var, not a const, so tests can shorten it — the failure it guards against is a stall,
// and a test for a stall has to be able to provoke one quickly.
var logreplConnectTimeout = 30 * time.Second

// receiveSilenceLimit is how long a replication connection may deliver NOTHING — not even a
// keepalive — before it is treated as dead. Generous relative to pgoutput's keepalive
// cadence, and the difference between an outage that heals itself in half a minute and one
// that is silent until somebody notices the cluster is only reconciling on informer resync.
var receiveSilenceLimit = 30 * time.Second

// ensureLogicalReader lazily sets up the publication + slot and starts the reader,
// memoized on the DB. Called by the first Watch.
func (d *DB) ensureLogicalReader(ctx context.Context) (*logicalReader, error) {
	d.logreplMu.Lock()
	existing := d.logrepl
	d.logreplMu.Unlock()
	if existing != nil {
		return existing, nil
	}

	// Set up and dial WITHOUT holding logreplMu. Holding it across the replication
	// handshake meant one stalled dial parked every other watcher behind the mutex, so a
	// single hung connection disabled watch for the entire apiserver rather than failing
	// the one Watch that provoked it. The dial is bounded now too, but a bounded stall is
	// still a stall nobody else should have to wait out.
	if err := d.setupLogicalDecoding(ctx); err != nil {
		return nil, err
	}
	r, err := d.startLogicalReader()
	if err != nil {
		return nil, err
	}

	// Publish, unless someone else won the race — in which case close ours and use theirs,
	// so the loser's spare replication connection is not leaked against the slot.
	d.logreplMu.Lock()
	defer d.logreplMu.Unlock()
	if d.logrepl != nil {
		go r.close()
		return d.logrepl, nil
	}
	d.logrepl = r
	return r, nil
}

// countEventsBetween answers "did the stream skip anything between these two revisions" —
// exclusive at both ends, because both are revisions we did decode.
func (d *DB) countEventsBetween(ctx context.Context, afterRev, beforeRev uint64) (int, error) {
	var n int
	err := d.pool.QueryRow(ctx,
		`SELECT count(*) FROM events WHERE revision > $1 AND revision < $2`, afterRev, beforeRev).Scan(&n)
	return n, err
}

// waitStreaming blocks until the replication stream is actually attached, or the limit
// passes. Callers use it before deciding that "everything after this revision arrives on the
// live stream" — a claim that is simply false while nothing is streaming.
func (r *logicalReader) waitStreaming(ctx context.Context, limit time.Duration) error {
	deadline := time.Now().Add(limit)
	for {
		if r.streamAttached.Load() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("pgstore: the logical replication stream did not attach within %s", limit)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// watchStreamPosition reports how far the live watch stream has actually been decoded, and
// whether it is currently being decoded at all. Both answers are needed before telling a
// watch cache that it is up to date — see Store.RequestWatchProgress.
//
// No reader means nobody is watching through this DB, so there is no cache to mislead; the
// caller treats that as "no constraint" rather than as unhealthy.
func (d *DB) watchStreamPosition() (rev uint64, healthy bool, haveReader bool) {
	d.logreplMu.Lock()
	r := d.logrepl
	d.logreplMu.Unlock()
	if r == nil {
		return 0, false, false
	}
	last := time.Unix(0, r.lastMessageAt.Load())
	healthy = r.streamAttached.Load() && time.Since(last) <= receiveSilenceLimit
	return r.streamRev.Load(), healthy, true
}

// setupLogicalDecoding creates the publication and replication slot if absent
// (neither CREATE supports IF NOT EXISTS, so guard on the catalog).
func (d *DB) setupLogicalDecoding(ctx context.Context) error {
	var exists bool
	if err := d.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)`, logreplPublication).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := d.pool.Exec(ctx, fmt.Sprintf(`CREATE PUBLICATION %s FOR TABLE events`, logreplPublication)); err != nil {
			// A racing creator is fine.
			if !strings.Contains(err.Error(), "already exists") {
				return err
			}
		}
	}
	if err := d.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)`, logreplSlot).Scan(&exists); err != nil {
		return err
	}
	// If the slot already exists it's managed by someone else — in HA, Patroni
	// declares pgstore_events_slot as a PERMANENT slot and keeps it synced across
	// failover (the failover-safe-watch mechanism). Record that so Close does NOT drop
	// it: dropping a Patroni-managed slot would fight Patroni's slot lifecycle. We only
	// own (and clean up) a slot we created ourselves.
	d.slotPreexisted = exists

	// Should this be a PG17 failover slot — one PostgreSQL itself synchronizes to
	// standbys, validating it against the new timeline on promotion? Only if the cluster
	// says so by enabling slot synchronization. Making a slot a failover slot without a
	// slotsync worker to maintain it would be strictly worse than the status quo: Patroni
	// EXCLUDES failover slots from its own permanent-slot copy (slots.py filters
	// `NOT failover`), so we would opt out of the copy mechanism and get nothing back.
	failover := d.syncReplicationSlotsEnabled(ctx)

	if !exists {
		if err := d.createSlot(ctx, failover); err != nil {
			return err
		}
	} else if failover {
		// The HA path, and the one that matters: Patroni created the slot, and Patroni
		// (4.1.3) has no way to create or alter it as a failover slot — it passes only
		// (name, plugin) to pg_create_logical_replication_slot and issues no
		// ALTER_REPLICATION_SLOT anywhere. So if this is left to the cluster manager it
		// simply never happens. Upgrading it here is not overreach: the cluster asked for
		// slot synchronization by turning it on, and this is what that request requires.
		if err := d.enableSlotFailover(ctx); err != nil {
			// Not fatal. Watch works fine on a non-failover slot until a promotion, and
			// refusing to start the apiserver over a durability-of-the-watch-slot concern
			// would trade a future degradation for an outage right now.
			klog.Warningf("pgstore: could not make replication slot %s failover-capable (%v). "+
				"Watch still works, but on promotion the slot's position is not validated "+
				"against the new timeline — a slot left pinned before a timeline fork cannot "+
				"be decoded from and needs recreating.", logreplSlot, err)
		}
	}
	return nil
}

// syncReplicationSlotsEnabled reports whether the cluster runs PostgreSQL's native
// replication-slot synchronization (PG17+). current_setting's missing_ok form rather than
// SHOW, because SHOW on an unknown GUC is an error on PG16 and older.
func (d *DB) syncReplicationSlotsEnabled(ctx context.Context) bool {
	var setting *string
	if err := d.pool.QueryRow(ctx, `SELECT current_setting('sync_replication_slots', true)`).Scan(&setting); err != nil {
		klog.V(2).InfoS("pgstore: could not read sync_replication_slots", "err", err)
		return false
	}
	return setting != nil && (*setting == "on" || *setting == "true")
}

// createSlot creates the logical slot, as a failover slot when the cluster synchronizes
// slots. The failover argument exists only from PG17, so pre-17 servers get the 2-arg form.
func (d *DB) createSlot(ctx context.Context, failover bool) error {
	sql := `SELECT pg_create_logical_replication_slot($1, 'pgoutput')`
	if failover {
		sql = `SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)`
	}
	if _, err := d.pool.Exec(ctx, sql, logreplSlot); err != nil {
		// A racing creator is fine.
		if !strings.Contains(err.Error(), "already exists") {
			return err
		}
	}
	return nil
}

// recreateLogicalSlot drops and recreates the slot, which is the only way back from a
// position PostgreSQL cannot decode (there is no "reset this slot" — pg_replication_slot_advance
// cannot move a slot whose current position is unreadable).
//
// It recreates a PATRONI-MANAGED slot too, and that is deliberate, in tension with Close's
// refusal to drop one (pg.go). The two are not the same act. Close dropping it would remove
// an object Patroni declares and expects to exist, fighting its lifecycle over a slot that
// works. This recreates, under the same name, an object that has ALREADY stopped working —
// and Patroni will not repair it, because its guarantee is that a slot by that name exists,
// which a broken slot satisfies. Left alone, that is a permanently dead watch that looks
// healthy to the cluster manager.
func (d *DB) recreateLogicalSlot(ctx context.Context) error {
	if _, err := d.pool.Exec(ctx,
		`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1`,
		logreplSlot); err != nil {
		return fmt.Errorf("dropping slot: %w", err)
	}
	if err := d.createSlot(ctx, d.syncReplicationSlotsEnabled(ctx)); err != nil {
		return fmt.Errorf("recreating slot: %w", err)
	}
	return nil
}

// enableSlotFailover makes an existing slot a failover slot, so PostgreSQL synchronizes it
// to standbys and a promotion cannot leave it pinned to a position on the old timeline.
//
// Only ALTER_REPLICATION_SLOT can do this, and only over a replication connection — there is
// no SQL equivalent — so this opens its own short-lived one. It must run BEFORE the reader
// attaches: ALTER_REPLICATION_SLOT on an active slot is refused.
func (d *DB) enableSlotFailover(ctx context.Context) error {
	var isFailover bool
	if err := d.pool.QueryRow(ctx,
		`SELECT failover FROM pg_replication_slots WHERE slot_name=$1`, logreplSlot).Scan(&isFailover); err != nil {
		return err
	}
	if isFailover {
		return nil
	}

	cfg, err := pgconn.ParseConfig(d.dsn)
	if err != nil {
		return err
	}
	cfg.RuntimeParams["replication"] = "database"
	dialCtx, cancel := context.WithTimeout(ctx, logreplConnectTimeout)
	defer cancel()
	conn, err := pgconn.ConnectConfig(dialCtx, cfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	// The slot name is a compile-time constant, not user input — there is no parameter
	// binding on the replication protocol to use even if it were.
	if _, err := conn.Exec(dialCtx, fmt.Sprintf("ALTER_REPLICATION_SLOT %s ( FAILOVER true )", logreplSlot)).ReadAll(); err != nil {
		return err
	}
	klog.InfoS("pgstore: replication slot is now a failover slot; PostgreSQL will synchronize it to standbys",
		"slot", logreplSlot)
	return nil
}

// startLogicalReader sets up the reader and opens its replication connection, then
// launches the decode/fan-out loop. The loop RECONNECTS on a dropped replication
// connection (see run), so a transient walsender disconnect / slot deactivation /
// failover doesn't silently freeze every downstream watch cache.
func (d *DB) startLogicalReader() (*logicalReader, error) {
	stopCtx, cancel := context.WithCancel(context.Background())
	r := &logicalReader{
		dsn:          d.dsn,
		subs:         map[*liveSub]struct{}{},
		relCols:      map[uint32][]string{},
		stopCtx:      stopCtx,
		cancel:       cancel,
		done:         make(chan struct{}),
		gapCh:        make(chan gapReq, 1),
		recreateSlot: d.recreateLogicalSlot,
		missedEvents: d.countEventsBetween,
	}
	// Connect once synchronously so the first Watch fails fast on a genuine
	// misconfiguration (bad DSN, wal_level != logical, missing REPLICATION priv)
	// rather than looping in the background forever.
	conn, startLSN, err := r.connect()
	if err != nil && slotUnreadableError(err) {
		// Except for this, which is not a misconfiguration and must not be handed back to
		// the caller: an apiserver that starts against an already-broken slot would fail
		// EVERY Watch, forever, with no path back — the background self-heal below never
		// runs because the reader never starts. Repaired on the first failure rather than
		// the third: there is no stream yet to lose, and unlike mid-stream this cannot be
		// a passing condition, because START_REPLICATION was refused outright.
		klog.Errorf("pgstore: replication slot %s cannot be started (%v); recreating it. "+
			"Watch history before now is unreadable and clients will relist.", logreplSlot, err)
		recreateCtx, recreateCancel := context.WithTimeout(context.Background(), logreplConnectTimeout)
		if rErr := d.recreateLogicalSlot(recreateCtx); rErr != nil {
			klog.Errorf("pgstore: could not recreate replication slot %s: %v", logreplSlot, rErr)
		} else {
			conn, startLSN, err = r.connect()
		}
		recreateCancel()
	}
	if err != nil {
		cancel()
		return nil, err
	}
	r.gapWG.Add(1)
	go r.gapChecker()
	go r.run(conn, startLSN)
	return r, nil
}

// connect opens a replication connection and starts streaming the slot from the slot's own
// position. The slot retains its confirmed position across reconnects, so a reconnect never
// loses events (it may re-deliver a few, which are idempotent by revision downstream).
func (r *logicalReader) connect() (*pgconn.PgConn, pglogrepl.LSN, error) {
	cfg, err := pgconn.ParseConfig(r.dsn)
	if err != nil {
		return nil, 0, err
	}
	cfg.RuntimeParams["replication"] = "database"
	// Every step here is bounded. All three used context.Background() with no timeout and
	// no connect_timeout in the DSN, so a replication handshake that stalled — a backend
	// sitting in "startup", which is precisely what a stuck walsender looks like in
	// pg_stat_activity — blocked forever. Forever is not a failure mode a watch path can
	// have: the slot never goes active, no events are decoded, and nothing downstream
	// reconciles, with no error anywhere to say so.
	dialCtx, cancelDial := context.WithTimeout(context.Background(), logreplConnectTimeout)
	defer cancelDial()
	conn, err := pgconn.ConnectConfig(dialCtx, cfg)
	if err != nil {
		return nil, 0, err
	}
	// Start at 0, ALWAYS, and let PostgreSQL resume the slot from its own
	// confirmed_flush_lsn. The slot is the authority on where it is.
	//
	// This previously passed IdentifySystem's XLogPos — the server's CURRENT WAL end — which
	// answers a different question and silently DISCARDS EVENTS. The startpoint does not
	// control where WAL reading begins (that is restart_lsn, unconditionally); it controls
	// where OUTPUT begins. A startpoint below confirmed_flush is clamped up to it, but one
	// ABOVE is taken at face value: everything in between is decoded, emitted to nobody, and
	// then confirmed past. No error on either side.
	//
	// So it was harmless exactly while the slot was caught up, and lossy precisely when it
	// was not — on reconnect after downtime, when there is most to lose and least reason to
	// suspect anything. Measured, not reasoned: two slots created together, 4.4 MB behind,
	// same WAL, same publication — the one streamed from 0 delivered all five events and the
	// one streamed from the WAL end delivered none. See
	// TestStartReplicationAboveConfirmedFlushSkipsEvents.
	//
	// Resuming from the slot may re-deliver events we already saw. That is fine and always
	// was — downstream dedups by revision, which is precisely why 0 is the safe choice.
	startLSN := pglogrepl.LSN(0)
	if err := pglogrepl.StartReplication(dialCtx, conn, logreplSlot, startLSN,
		pglogrepl.StartReplicationOptions{PluginArgs: []string{
			"proto_version '1'", "publication_names '" + logreplPublication + "'",
		}}); err != nil {
		conn.Close(context.Background())
		return nil, 0, err
	}
	return conn, startLSN, nil
}

func (r *logicalReader) subscribe() *liveSub {
	s := &liveSub{ch: make(chan liveEvent, 2048)}
	r.mu.Lock()
	r.subs[s] = struct{}{}
	r.mu.Unlock()
	return s
}

func (r *logicalReader) unsubscribe(s *liveSub) {
	r.mu.Lock()
	delete(r.subs, s)
	r.mu.Unlock()
}

func (r *logicalReader) fanOut(e liveEvent) {
	// Every delivered event passes through here, which is why the skip check lives here and
	// not at the decode site: a check wired into one of several call paths is a check that
	// silently does not run on the others. (Proved the hard way — with it at the decode site,
	// deleting the call left the test suite green, because the test called it directly.)
	r.checkForSkippedEvents(e.rev)

	// Record the stream position BEFORE delivery and regardless of who is subscribed: this
	// is the reader's knowledge of how far it has decoded, not any one watcher's progress,
	// and a progress notification for an idle resource depends on events for OTHER resources
	// having been seen.
	for {
		prev := r.streamRev.Load()
		if e.rev <= prev || r.streamRev.CompareAndSwap(prev, e.rev) {
			break
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for s := range r.subs {
		select {
		case s.ch <- e:
		default:
			s.overflow.Store(true) // slow watcher: it will error + relist
		}
	}
}

// overflowAll marks every current subscription overflowed and wakes any watcher
// blocked waiting for an event, so it observes the flag and errors out (its client
// relists). Called when the live stream has been down long enough (reconnectRelistAfter)
// that continuing to serve a frozen watch cache is worse than forcing a relist.
func (r *logicalReader) overflowAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for s := range r.subs {
		s.overflow.Store(true)
		// A watcher checks overflow only when it receives an event, so wake one that's
		// blocked on an idle channel with a sentinel; the overflow flag is checked
		// before the event's contents, so the zero value is harmless. Best-effort: if
		// the buffer is full there are already queued events that will trigger the check.
		select {
		case s.ch <- liveEvent{}:
		default:
		}
	}
}

// logreplGoodbyeTimeout bounds the farewell below. It exists so that a server which is
// already wedged cannot wedge US: without it, hanging our own shutdown would just move
// the 120s hang from PostgreSQL to the apiserver.
var logreplGoodbyeTimeout = 3 * time.Second

// confirmAndEnd tells the server where we got to, and that we are done, BEFORE the
// connection goes away.
//
// WHY IT MATTERS, and it is not politeness: a logical walsender exits only when the
// client's FLUSH position reaches what the server sent (WalSndDone). PostgreSQL cannot
// finish shutting down until every walsender has exited. If we simply drop the
// connection, the server is left waiting for a confirmation from a client that no longer
// exists — and it has no bound on that wait unless wal_sender_timeout is set (see
// patroni.yml, which now sets it; this and that are a PAIR).
//
// CONFIRMING FIRST IS WHAT MAKES THE RACE UNLOSEABLE. After this, the walsender's exit
// condition is ALREADY SATISFIED, so it does not matter whether the server ever learns we
// are gone: it has everything it was waiting for. A clean FIN would usually tell it
// anyway, but a container whose network namespace is torn down mid-connection sends no
// FIN at all, which is exactly the case that burned a 120s grace period and ended in
// SIGKILL and crash recovery on 2026-08-13.
//
// Best effort by construction. If the stream ended because the connection broke, both
// sends fail immediately and harmlessly — the server already knows, because a broken
// connection is how it found out.
func (r *logicalReader) confirmAndEnd(conn *pgconn.PgConn, pos pglogrepl.LSN) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		// WALWritePosition alone is enough: pglogrepl assigns it to the flush and apply
		// positions when those are zero, and FLUSH is the one WalSndDone reads.
		if err := pglogrepl.SendStandbyStatusUpdate(context.Background(), conn,
			pglogrepl.StandbyStatusUpdate{WALWritePosition: pos}); err != nil {
			klog.V(2).Infof("pgstore: final position confirm on shutdown failed (harmless if the connection was already down): %v", err)
			return
		}
		// CopyDone is the explicit "the stream is over" that lets the walsender conclude
		// now rather than on its next check. It waits for the server's reply, which is
		// why the whole thing is bounded above.
		if _, err := pglogrepl.SendStandbyCopyDone(context.Background(), conn); err != nil {
			klog.V(2).Infof("pgstore: CopyDone on shutdown failed: %v", err)
		}
	}()
	select {
	case <-done:
	case <-time.After(logreplGoodbyeTimeout):
		klog.V(2).Infof("pgstore: shutdown farewell did not complete within %s; closing anyway", logreplGoodbyeTimeout)
	}
}

func (r *logicalReader) close() {
	r.cancel()
	// The gap worker holds a pool connection while it queries. If close() returned before
	// it exited, a stopped reader would leak that goroutine into whatever ran next.
	r.gapWG.Wait()
	<-r.done
}

// run drives the replication receive loop and, crucially, RECONNECTS when the
// connection drops. Without reconnect a transient walsender disconnect (a network
// blip, the slot's backend terminated, a Patroni failover) silently stops the
// fan-out: every watcher's channel just goes idle with no error, so the apiserver's
// watch cache freezes at the last-seen revision and serves stale LISTs indefinitely
// until the apiserver restarts. Reconnecting resumes the stream — the slot kept its
// confirmed position, so anything missed replays (lossless; a re-delivered event is
// deduped by revision downstream).
func (r *logicalReader) run(conn *pgconn.PgConn, startLSN pglogrepl.LSN) {
	defer close(r.done)
	clientXLogPos := startLSN
	for {
		streamStart := time.Now()
		r.streamEndUnreadable = false
		r.streamAttached.Store(true)
		r.lastMessageAt.Store(time.Now().UnixNano())
		clientXLogPos = r.receive(conn, clientXLogPos)
		r.streamAttached.Store(false)
		if r.stopCtx.Err() != nil {
			r.confirmAndEnd(conn, clientXLogPos)
			conn.Close(context.Background())
			return // deliberate Close
		}
		conn.Close(context.Background())
		r.noteStreamEnd(time.Since(streamStart) >= minHealthyStream)
		r.maybeRecreateSlot()

		// The connection dropped (not a stop). Reconnect from the last processed
		// position, backing off, so the watch self-heals instead of freezing. If the
		// outage outlasts reconnectRelistAfter, force watchers to relist rather than
		// leave them on a frozen cache — re-signalled every reconnectRelistAfter so a
		// watcher that relisted mid-outage doesn't become the next silent-freeze victim
		// if the outage drags on.
		backoff := 200 * time.Millisecond
		lastRelist := time.Now()
		// A stream that died instantly is a failure, not a disconnect: pause before
		// redialing exactly as if connect() had failed, or a slot that errors the moment
		// it starts streaming becomes a connection storm against the database.
		if time.Since(streamStart) < minHealthyStream {
			select {
			case <-r.stopCtx.Done():
				return
			case <-time.After(backoff):
			}
			backoff *= 2
		}
		for {
			if r.stopCtx.Err() != nil {
				return
			}
			var err error
			conn, _, err = r.connect()
			if err == nil {
				klog.V(2).Info("pgstore: logical replication reader reconnected")
				break
			}
			// START_REPLICATION itself is refused when the slot has been invalidated
			// (WAL removed past it) — the same "cannot be read from here" condition that
			// arrives mid-stream in the decode-failure case, just detected earlier.
			if slotUnreadableError(err) {
				r.unreadable++
				r.maybeRecreateSlot()
			}
			if time.Since(lastRelist) >= reconnectRelistAfter {
				klog.Warningf("pgstore: logical replication reader down >%s; forcing watchers to relist", reconnectRelistAfter)
				r.overflowAll()
				lastRelist = time.Now()
			}
			klog.Warningf("pgstore: logical replication reader reconnect failed (retry in %s): %v", backoff, err)
			select {
			case <-r.stopCtx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
}

// noteStreamEnd updates the consecutive-unreadable count from how the last stream ended.
// healthy means the stream ran long enough to have been doing its job — anything that
// survived that long was working, whatever ended it, so the count starts over.
func (r *logicalReader) noteStreamEnd(healthy bool) {
	switch {
	case healthy:
		r.unreadable = 0
	case r.streamEndUnreadable:
		r.unreadable++
	default:
		r.unreadable = 0
	}
}

// maybeRecreateSlot repairs a replication slot that PostgreSQL cannot decode from, once it
// is clear the condition is not passing.
//
// This is the only automatic protection there is on a single-node cluster. PG17 failover
// slots (see setupLogicalDecoding) synchronize a slot ACROSS NODES, and the worker that does
// it runs on a standby — with no standby there is nothing to synchronize to and nothing
// running, so that mechanism is permanently inert on a single-member deployment. What is
// left is this: a slot that cannot be read from is not a slot, and waiting for an operator
// to notice means watch stays dead for as long as nobody is looking. That was hours, once.
//
// Recreating gives up the undelivered window, which sounds worse than it is: we act only on
// errors that mean the slot's position is UNREADABLE, so those events cannot be delivered by
// any means, by us or by anyone. Nothing recoverable is discarded. The events themselves are
// still in the events table, so a relisting watcher reads the same state it would have
// assembled from the events it missed — the cost is a relist, not correctness.
func (r *logicalReader) maybeRecreateSlot() {
	if r.unreadable < slotRecreateAfterFailures || r.recreateSlot == nil {
		return
	}
	klog.Errorf("pgstore: replication slot %s has failed %d consecutive times with an unreadable "+
		"position; recreating it. Watch events between the slot's position and now cannot be read "+
		"by anyone and will not be delivered — every watcher is being forced to relist, which "+
		"re-reads the same state from the database.", logreplSlot, r.unreadable)

	ctx, cancel := context.WithTimeout(r.stopCtx, logreplConnectTimeout)
	defer cancel()
	if err := r.recreateSlot(ctx); err != nil {
		// Left for the next round. Common and legitimate: the old slot is still marked
		// active until the walsender exits, and an active slot cannot be dropped.
		klog.Errorf("pgstore: could not recreate replication slot %s: %v — watch stays "+
			"degraded to relist-only; if this persists the slot needs recreating by hand.",
			logreplSlot, err)
		return
	}
	r.unreadable = 0
	r.overflowAll() // the gap is real: make every watcher relist across it
	klog.Errorf("pgstore: replication slot %s recreated; live watch resumes from now.", logreplSlot)
}

// slotUnreadableError reports whether err says the slot's position cannot be read — as
// opposed to the ordinary transients (connection refused, primary restarting, slot briefly
// active elsewhere) that a reconnect fixes on its own.
//
// Every case here is terminal for the slot's CURRENT position and not for the database:
// nothing waits it out, and the events behind it are gone from the WAL, not merely delayed.
// That distinction is what makes recreating the slot safe rather than lossy.
func slotUnreadableError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	msg := err.Error()
	if errors.As(err, &pgErr) {
		msg = pgErr.Message + " " + pgErr.Detail
	}
	msg = strings.ToLower(msg)
	for _, sig := range []string{
		// Decode walked into WAL that is not there — the engix99 shape, where the slot
		// was pinned before a timeline fork and the pre-fork segment ends early.
		"could not find record while sending logically-decoded data",
		"invalid record length",
		"missing contrecord",
		// The slot fell behind max_slot_wal_keep_size and PostgreSQL invalidated it. Both
		// wordings: PG18 says "access", older servers said "get changes from". Taken from a
		// live PG18 rather than from memory — the first version of this list had only the
		// older phrasing and silently matched nothing, which the end-to-end test caught.
		"can no longer access replication slot",
		"can no longer get changes from replication slot",
		"has already been removed",
		// The slot's position belongs to a timeline this server does not have. Note the
		// narrowness: NOT the similar-looking "requested starting point … is ahead of the
		// WAL flush position", which means the client asked for something that has not
		// happened yet — recoverable, and not worth destroying a slot over.
		"is not in this server's history",
	} {
		if strings.Contains(msg, sig) {
			return true
		}
	}
	return false
}

// receive runs the decode/fan-out loop on one connection — decode pgoutput INSERTs
// on events into liveEvents and fan them out, sending periodic standby status
// updates so the slot's WAL is released — and returns the last processed WAL
// position when the connection errors or a stop is requested (run reconnects or
// exits accordingly).
func (r *logicalReader) receive(conn *pgconn.PgConn, startPos pglogrepl.LSN) pglogrepl.LSN {
	clientXLogPos := startPos
	const standbyInterval = 10 * time.Second
	nextStandby := time.Now().Add(standbyInterval)

	// Liveness is measured by what we RECEIVE, never by our writes succeeding. A write
	// into a half-open socket succeeds into the kernel buffer for minutes, so "SendStandby
	// didn't error" says nothing about whether anyone is listening. pgoutput sends
	// keepalives, so a healthy stream is never silent for long; silence past this bound
	// means the connection is not carrying a stream, whatever either end believes.
	lastMessage := time.Now()

	for {
		if r.stopCtx.Err() != nil {
			return clientXLogPos
		}
		if time.Now().After(nextStandby) {
			// DIAGNOSTIC (#20 logical-walsender shutdown spin). This position IS the
			// server's sentPtr: a keepalive advertises sentPtr itself (walsender.c:4123
			// sends `XLogRecPtrIsInvalid(writePtr) ? sentPtr : writePtr`, and WalSndDone
			// pings with InvalidXLogRecPtr), and we adopt it at :832. So the LAST value
			// logged here before a stream goes quiet is WHERE THE DECODER WAS WHEN IT GOT
			// STUCK.
			//
			// That number is otherwise unobtainable: the postmaster refuses new
			// connections with 57P03 for the entire shutdown window and terminates every
			// regular backend, so no SQL sampler can survive to read it — we voided a
			// live probe on exactly that, 65.85s after its last usable sample. The
			// apiserver stays up during a postgres-only stop, so this log does survive.
			klog.Infof("pgstore: logical reader at %s (slot %s)", clientXLogPos, logreplSlot)
			if err := pglogrepl.SendStandbyStatusUpdate(context.Background(), conn,
				pglogrepl.StandbyStatusUpdate{WALWritePosition: clientXLogPos}); err != nil {
				return clientXLogPos // connection error: run reconnects
			}
			nextStandby = time.Now().Add(standbyInterval)
		}

		ctx, cancel := context.WithDeadline(r.stopCtx, nextStandby)
		msg, err := conn.ReceiveMessage(ctx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) {
				if time.Since(lastMessage) > receiveSilenceLimit {
					klog.Warningf("pgstore: no replication message in %s (limit %s); "+
						"treating the stream as dead and reconnecting",
						time.Since(lastMessage).Round(time.Second), receiveSilenceLimit)
					return clientXLogPos
				}
				continue // deadline for the next standby update
			}
			return clientXLogPos // stop or connection error: run decides
		}
		lastMessage = time.Now()
		r.lastMessageAt.Store(lastMessage.UnixNano())

		// A non-CopyData message here is the server saying something about the STREAM, and
		// the only safe response is to stop reading and let run() reconnect. This used to
		// be a bare `continue`, which discarded exactly the messages that mean "this
		// stream is over" — CopyDone, ErrorResponse — leaving the loop waiting forever for
		// CopyData that could never arrive, and sending standby updates into a connection
		// that had left COPY mode. An ErrorResponse dropped here may well have contained
		// the reason for the outage it then caused.
		if endsStream(msg) {
			r.reportStreamEnd(msg)
			return clientXLogPos
		}
		cd := msg.(*pgproto3.CopyData)
		switch cd.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(cd.Data[1:])
			if err != nil {
				continue
			}
			// CONFIRM THE KEEPALIVE'S POSITION, not just positions we decoded events at.
			//
			// A keepalive says "I have decoded and sent you everything up to here". Almost
			// all WAL on this cluster belongs to tables outside our publication, so if the
			// only thing that ever advances our confirmed position is an events-table row,
			// we sit arbitrarily far behind the server forever. Three consequences, all
			// seen live:
			//
			//   - POSTGRES CAN NEVER SHUT DOWN CLEANLY. A fast shutdown waits for
			//     walsenders, and a logical walsender exits only once the client's flush
			//     position reaches what it sent (WalSndDone). Ours never did, so every
			//     teardown of the CP database burned its full 120s grace and ended in
			//     SIGKILL — leaving the cluster "in production", crash-recovering, and
			//     BUMPING THE TIMELINE ON EVERY RESTART. That counter reached 76. A
			//     timeline bump per restart is also the precondition for the slot-strand
			//     class of outage, so this was quietly manufacturing the conditions for a
			//     much worse failure.
			//   - The slot pins WAL it does not need, pushing towards
			//     max_slot_wal_keep_size and the invalidation the self-heal then has to
			//     repair.
			//   - Monitoring reads the slot as permanently lagging, so real lag is
			//     indistinguishable from this.
			//
			// Safe, and not the over-confirming hazard that ate events on resume: that one
			// claimed a position the SERVER had never told us about. This claims exactly
			// what it just told us. A transaction still in flight is protected by
			// restart_lsn, which is a separate pointer and is not moved by this.
			if pkm.ServerWALEnd > clientXLogPos {
				clientXLogPos = pkm.ServerWALEnd
			}
			if pkm.ReplyRequested {
				nextStandby = time.Time{} // send an update on the next loop
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(cd.Data[1:])
			if err != nil {
				continue
			}
			r.handleWAL(xld.WALData)
			// NEVER CLAIM A POSITION THE SERVER HAS NOT REPORTED. WALStart + len(WALData)
			// is the idiom from pglogrepl's own example, and it is only correct for
			// PHYSICAL replication, where WALData really is raw WAL bytes. Under logical
			// decoding WALData is the OUTPUT PLUGIN'S message — pgoutput protocol bytes —
			// whose length has no relationship to the WAL span the record occupied. The
			// sum can therefore land AHEAD of anything the server ever sent.
			//
			// That is not cosmetic: it wedges every shutdown of a logical publisher.
			// WalSndDone exits only when `sentPtr == replicatedPtr` EXACTLY
			// (walsender.c), so a client permanently a few bytes ahead makes that equality
			// unsatisfiable, proc_exit(0) is never reached, and the walsender spins at
			// ~100% of a core until an external timeout kills the postmaster — Patroni's
			// primary_stop_timeout, then SIGKILL and crash recovery. MEASURED on engix99
			// by reading the walsender's own memory mid-hang: replicatedPtr was
			// 0x676595842 against a sentPtr of 0x676595828, ahead by exactly 26 bytes,
			// identical across six samples spanning 36 seconds.
			//
			// Capping is deliberately the narrow fix: it can only ever LOWER the position
			// we confirm, so it cannot resurrect the over-confirming hazard the comment
			// above warns about — a claim the server never made is exactly what this
			// prevents.
			clientXLogPos = clientPosFromXLogData(xld)
		}
	}
}

// checkForSkippedEvents is the answer to a failure that is worse than any outage: a watch
// cache that missed ONE event and stayed wrong indefinitely. Observed live — an endpointslice
// updated 13 seconds after an apiserver start, 55 seconds before the replication stream
// attached, never delivered, and still wrong 27 hours later. Every LIST-based reader saw an
// empty kubernetes Service, so nothing in the cluster could reach the apiserver by its own
// service IP, behind a completely healthy-looking control plane.
//
// The reader sees events for EVERY resource, so the revision sequence it decodes is the one
// place a skip is detectable at all. A jump is not proof of a skip — the revision sequence
// has legitimate holes wherever a transaction rolled back — so the events table decides:
// rows that exist in the gap and never reached the fan-out are events we lost.
//
// There is no way to deliver them after the fact. A watcher's position has already moved
// past them, so re-emitting would be filtered out as old, and the gap sits BELOW where every
// watcher now is. The only correct response is the expensive one: make everyone relist, and
// say so loudly. Rare by construction, and vastly cheaper than being silently wrong for a
// day.
// gapReq is one queued gap check: "did anything exist between these two revisions?"
type gapReq struct{ prev, rev uint64 }

// checkForSkippedEvents records the decoded revision and, when the sequence jumps, QUEUES
// the "did we skip anything?" query instead of running it here.
//
// The detection stays inline because it is pure bookkeeping and must see every event in
// order. The QUERY does not: it is diagnostic, it talks to the database, and on the
// delivery path a slow or unserviceable pool becomes a stalled reader — see gapCh.
func (r *logicalReader) checkForSkippedEvents(rev uint64) {
	prev := r.lastDecodedRev
	r.lastDecodedRev = rev
	// First event of this reader's life: nothing to compare against. The bridge from the
	// events table is what covers everything before it.
	if prev == 0 || rev <= prev+1 || r.missedEvents == nil || r.gapCh == nil {
		return
	}
	select {
	case r.gapCh <- gapReq{prev: prev, rev: rev}:
		r.gapQueued.Add(1)
	default:
		// Dropping is deliberate and must be VISIBLE: an unbounded queue here would trade a
		// stalled reader for unbounded memory, and a silent drop would make a missed skip
		// indistinguishable from no skip.
		klog.V(2).InfoS("pgstore: gap check dropped, queue full", "from", prev, "to", rev)
	}
}

// gapChecker drains queued gap checks. One goroutine, so checks cannot fan out under load,
// and it exits when the reader stops.
func (r *logicalReader) gapChecker() {
	defer r.gapWG.Done()
	for {
		select {
		case <-r.stopCtx.Done():
			return
		case g, ok := <-r.gapCh:
			if !ok {
				return
			}
			r.runGapCheck(g)
			r.gapDone.Add(1)
		}
	}
}

func (r *logicalReader) runGapCheck(g gapReq) {
	ctx, cancel := context.WithTimeout(r.stopCtx, logreplConnectTimeout)
	defer cancel()
	missed, err := r.missedEvents(ctx, g.prev, g.rev)
	if err != nil {
		klog.V(2).InfoS("pgstore: could not check the decoded revision gap", "from", g.prev, "to", g.rev, "err", err)
		return
	}
	if missed == 0 {
		return // a hole in the sequence, not a skip: rolled-back transactions leave these
	}
	klog.Errorf("pgstore: THE WATCH STREAM SKIPPED %d EVENT(S) between revisions %d and %d. "+
		"They cannot be delivered now — every watcher is already past them — so all watchers "+
		"are being forced to relist, which re-reads the same state from the database. Without "+
		"this, the affected objects would stay wrong in every watch cache until something "+
		"happened to write them again.", missed, g.prev, g.rev)
	r.overflowAll()
}

// waitGapChecks blocks until every ACCEPTED gap check has finished. Tests only — the
// production path deliberately never waits, which is the entire point of the queue.
// Counter equality rather than a sleep: a sleep would make these tests pass on timing
// instead of on the thing they assert.
func (r *logicalReader) waitGapChecks() {
	deadline := time.Now().Add(5 * time.Second)
	for r.gapDone.Load() < r.gapQueued.Load() {
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// handleWAL decodes one pgoutput logical message: RelationMessages record a
// relation's column order; InsertMessages on events become liveEvents.
func (r *logicalReader) handleWAL(walData []byte) {
	logicalMsg, err := pglogrepl.Parse(walData)
	if err != nil {
		return
	}
	switch m := logicalMsg.(type) {
	case *pglogrepl.RelationMessage:
		cols := make([]string, len(m.Columns))
		for i, c := range m.Columns {
			cols[i] = c.Name
		}
		r.relCols[m.RelationID] = cols
	case *pglogrepl.InsertMessage:
		cols := r.relCols[m.RelationID]
		if cols == nil || m.Tuple == nil {
			return
		}
		e, ok := decodeEventTuple(cols, m.Tuple.Columns)
		if ok {
			r.fanOut(e)
		}
	}
}

// decodeEventTuple maps a pgoutput text-format tuple (column order from the
// RelationMessage) to a liveEvent. bytea comes as the text hex form ("\x...").
func decodeEventTuple(cols []string, tuple []*pglogrepl.TupleDataColumn) (liveEvent, bool) {
	var e liveEvent
	haveRev := false
	for i, name := range cols {
		if i >= len(tuple) {
			break
		}
		c := tuple[i]
		if c.DataType == 'n' { // null
			continue
		}
		switch name {
		case "revision":
			rev, err := strconv.ParseUint(string(c.Data), 10, 64)
			if err != nil {
				return e, false
			}
			e.rev = rev
			haveRev = true
		case "key":
			e.key = string(c.Data)
		case "event_type":
			e.evType = string(c.Data)
		case "value":
			e.value = decodeBytea(c.Data)
		}
	}
	return e, haveRev
}

func decodeBytea(data []byte) []byte {
	s := string(data)
	if strings.HasPrefix(s, `\x`) {
		b, err := hex.DecodeString(s[2:])
		if err == nil {
			return b
		}
	}
	return append([]byte(nil), data...)
}

// errWatchOverflow is delivered (as an Error event) when a watcher fell too far
// behind the live stream and dropped events — the client relists.
var errWatchOverflow = errors.New("pgstore: watch fell behind the live stream; relist required")

// endsStream reports whether a message means the replication stream is over. Anything that
// is not CopyData does: CopyDone and ErrorResponse say so explicitly, and anything else is
// a protocol state we did not expect and must not keep reading through.
//
// This used to be a bare `continue`, which made "the stream is over" indistinguishable from
// "nothing has arrived yet". The reader then waited forever for CopyData that could never
// come, sending standby updates into a connection that had left COPY mode — a silent,
// permanent loss of watch behind a completely healthy readyz.
func endsStream(msg pgproto3.BackendMessage) bool {
	_, isCopyData := msg.(*pgproto3.CopyData)
	return !isCopyData
}

// reportStreamEnd says why the stream ended, at a volume matching how likely it is to
// recur, and forces watchers off a frozen cache when it will not fix itself.
func (r *logicalReader) reportStreamEnd(msg pgproto3.BackendMessage) {
	switch m := msg.(type) {
	case *pgproto3.CopyDone:
		klog.V(2).InfoS("pgstore: replication stream ended by the server; reconnecting")
	case *pgproto3.ErrorResponse:
		// Loud, and in the server's own words. This is frequently NOT self-healing: a
		// decode failure at a bad WAL position recurs on every reconnect, because each
		// attempt resumes the slot from the same place and walks into the same record.
		// Seen live as "invalid record length at 0/6A6019F8: expected at least 24, got 0",
		// which needs an operator, not patience.
		pgErr := pgconn.ErrorResponseToPgError(m)
		r.streamEndUnreadable = slotUnreadableError(pgErr)
		klog.Errorf("pgstore: LOGICAL REPLICATION STREAM FAILED: %v — watches are degraded "+
			"to relist-only until this is resolved. If it repeats at the same WAL position "+
			"the slot cannot be decoded from where it stands; reconnecting alone will not "+
			"clear it, and after %d such failures the slot is recreated automatically.",
			pgErr, slotRecreateAfterFailures)
		// A frozen watch cache is worse than an expensive relist, and not making watchers
		// wait out a doomed reconnect loop is the entire reason the overflow path exists.
		r.overflowAll()
	default:
		klog.Warningf("pgstore: unexpected %T on the replication stream; reconnecting", m)
	}
}

// clientPosFromXLogData is the position we may confirm after processing one XLogData
// message. It exists as a named function so the invariant below is testable: the value
// can never exceed what the server itself reported.
func clientPosFromXLogData(xld pglogrepl.XLogData) pglogrepl.LSN {
	return min(xld.WALStart+pglogrepl.LSN(len(xld.WALData)), xld.ServerWALEnd)
}
