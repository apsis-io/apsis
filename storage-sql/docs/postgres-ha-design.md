# Postgres HA storage backend — architecture design

Status: **design** (no code yet). Counterpart to the single-node `sqlstore` (SQLite)
backend, providing an HA `k8s.io/apiserver/pkg/storage.Interface` implementation for
multi-node control planes. Grounded in how `sqlstore` implements the contract today.

---

## 0. The reframing that drives everything: Patroni HA is single-writer

The single most important fact: **Patroni gives you one primary + streaming standbys +
automatic failover — exactly one node accepts writes at any instant.** So `sqlstore`'s
entire single-writer logical model carries over almost unchanged: one monotonic revision
counter, one write path, events-log MVCC. **The HA lives in the Postgres replication
layer, below the `storage.Interface` implementation.**

This is why Patroni beats multi-master Postgres (BDR / Citus multi-primary): the latter
would force distributed revision assignment, conflict resolution, and hybrid-logical
clocks — a fundamentally harder design. Patroni sidesteps all of it. Everything below
follows from "single writer, with failover."

---

## 1. What carries over from `sqlstore` (~80%)

Confirmed against the code:

- **Schema** — `objects` (current state: `create_revision`/`mod_revision`/`version`/
  `lease_expires_at`), `events` (append-only MVCC log, monotonic `revision` PK), `meta`
  (`compact_revision`). Near-verbatim; dialect tweaks only.
- **Revision model** — one monotonic counter (`events.revision INTEGER PRIMARY KEY
  AUTOINCREMENT` → PG `bigint GENERATED ALWAYS AS IDENTITY`). `currentRevision =
  max(revision)`; compaction watermark = `min(revision) - 1`. Genesis revision is 1,
  never 0 (matches etcd; `sqlstore` already handles this).
- **CAS writes** — `UPDATE objects SET … WHERE key=? AND mod_revision=?`; identical
  semantics on PG's row-level MVCC.
- **The whole `storage.Interface` surface** — Get / GetList / Create / Delete /
  GuaranteedUpdate / Watch / Count / Compact, including the continue-token /
  `remainingItemCount` (= etcd3 `getResp.Count` semantics) / `checkNotCompacted` logic,
  plus the lease-sweep and compaction maintenance loops. **Shared logic, not
  reimplemented** (see §6).
- **Watch semantics** — stream from the events log `WHERE revision > since`;
  `SendInitialEvents` from `objects`.

---

## 2. What fundamentally differs (~20% — the real work)

### 2a. Durability: litestream → Postgres synchronous replication
`sqlstore` today: tmpfs RAM-primary + litestream WAL-ship to a durable file; durable once
fsync'd + shipped, but single-node. pgstore: a write is durable when committed on the
primary **and acked by ≥1 synchronous standby** — durability is now multi-*node*,
surviving total primary loss (which litestream cannot). Litestream is dropped; PG WAL +
streaming replication is the substrate.

### 2b. Failover tolerance in the impl
Connect via **libpq multi-host + `target_session_attrs=read-write`** — the driver
auto-discovers the current primary among the listed hosts; no VIP/HAProxy. On failover
(~1–30s) in-flight writes fail; the impl must reconnect and surface a **retryable** error
(not a data error), so the apiserver retries rather than crash-loops. Directly analogous
to the CP bind-race work.

### 2c. Revision monotonicity across failover — the correctness crux → §3.

### 2d. Watch via logical decoding on latest Postgres (PG17+/18) — BASELINE
Not deferred: **failover slots** (logical replication slots synchronized to standbys —
`failover = true` + `synchronized_standby_slots`, PG17+) remove the one blocker (dirty
slot failover), making logical decoding the baseline and strictly better than poll+NOTIFY.

- **One shared slot per apiserver, fanned out in-process.** A single process-wide
  logical-replication reader decodes the stream once and fans out in memory to every
  `watch.Interface` by prefix+predicate — mirroring `sqlstore`'s one-poller→many-watchers
  design. **Not a slot per watch** (k8s watchers are numerous + ephemeral; a slot each
  would be catastrophic for WAL retention). This single-shared-slot choice is what makes
  it operationally safe.
- **Decode path.** A slot on the `events` table via built-in `pgoutput` (or a narrow
  custom plugin), consumed over the streaming-replication protocol (`START_REPLICATION
  SLOT … LOGICAL`) with Go `jackc/pglogrepl` + `pgx`. Each committed `events` INSERT =
  exactly one revision = one watch event.
- **Ordering is exact and free.** Single writer ⇒ commits totally ordered ⇒ the stream is
  in strict revision order. No poll latency, no missed-write race, none of NOTIFY's
  best-effort caveats — strictly better than `sqlstore`'s poll+commit-hook.
- **Failover resumability.** The slot's confirmed LSN is the durable cursor. With
  `failover=true` the slot is synced to standbys, so after a Patroni promotion the new
  primary already holds it at ~the same LSN; the reader reconnects and resumes with **no
  gap, no lost events**. `synchronized_standby_slots` stops the primary advancing the slot
  ahead of the standby that must inherit it. This is the precise guarantee pre-PG17 lacked.
- **Revision↔LSN split.** Track the apiserver-facing position by our `revision` column;
  track the slot by LSN. A watcher joining at `since=N` gets historical catch-up from a
  bounded `events` revision-range query (the `sqlstore` path) up to the live slot
  position, then joins the live fan-out — so "resume from an old RV" never demands
  unbounded WAL retention on the slot.
- **Replica-served watches.** A standby consumes its own synced slot (logical decoding on
  standbys is PG16+), giving watch read-scaling off standbys, gated by §2e revision-lag.
- **The one real cost — slot WAL retention.** A stuck consumer retains WAL (bloat → disk
  pressure → worst case a wedged primary). The single-shared-slot design keeps the blast
  radius to one slot per apiserver; bound it hard with `max_slot_wal_keep_size` (drop the
  slot rather than wedge the primary), plus a health-check that recreates the slot +
  forces a full relist on drop.

### 2e. Replica reads + replication lag (new problem `sqlstore` never had)
Standbys lag. Serving an `RV=N` read from a replica at `RV<N` violates the apiserver's
consistency contract. Rule: **gate replica reads on revision** — since the revision *is* a
table row, "replica has revision N" == "the `events` row N is visible there," directly
checkable (`pg_last_wal_replay_lsn` → revision). Consistent/latest reads → primary or a
proven-caught-up standby; `RV=N` reads → any standby with applied-revision ≥ N. Buys
read-scaling for List/Get/Watch off standbys while preserving RV semantics.

### 2f. Compaction bloat → partition `events`
Same chunked-DELETE compaction + lease sweep, but PG DELETEs make dead tuples → autovacuum
must keep up (the analog of the `auto_vacuum=incremental` work). **PG-native win: range-
partition `events` by revision so compaction = `DROP PARTITION` (O(1), zero vacuum)
instead of DELETE.** Decided in from day one (§7).

---

## 3. Revision monotonicity across failover — the deep section

**Invariant:** revision is strictly monotonic and never reused, *even across a primary
failover.* Violations corrupt watch (repeated revisions), list-consistency, and the
compaction watermark.

- **Async replication can lose acked commits → the new primary reissues those revisions to
  *different* data → split revision space.** Therefore **synchronous replication is
  mandatory for *correctness*, not merely durability.** `synchronous_mode=on` in Patroni +
  ≥1 sync standby; Patroni only promotes a node that held the synced commits. Cost: every
  write waits on a sync-standby ack (LAN sub-ms to a few ms). This is the fundamental HA
  tradeoff — stated plainly.
- **The guarantee then reduces to:** revision is the identity assigned at `events` insert,
  WAL-logged with the row, acknowledged durable only once the sync standby has it. A
  promoted standby has every acked revision and continues from `max(revision)+1`. **The
  storage impl just reads `max(revision)` — same as `sqlstore`.** Do NOT lean on a bare
  sequence's cached position for the ordering guarantee.
- **Old primary returns (split-brain):** Patroni + Raft DCS fences it (no DCS leader lock
  ⇒ can't accept writes); it `pg_rewind`s onto the new timeline and rejoins as standby. No
  reuse.

---

## 4. Topology: Patroni + built-in Raft DCS

3 nodes: 1 primary, 2 standbys (≥1 synchronous). Patroni on each using its **built-in Raft
DCS (pysyncobj)** — **no external etcd/consul**, which is the whole point: we're
*replacing* etcd, so the CP's own storage can't depend on it. Patroni owns leader
election, sync-standby designation, failover/switchover, `pg_rewind`, and leader exposure.
The apiserver's storage backend lists all 3 PG hosts; libpq finds the primary.

**Minimum version: PostgreSQL 17** (hard floor). Failover slots +
`synchronized_standby_slots` are the correctness mechanism for gap-free watch across
failover (§2d). Target latest (PG18) in practice.

---

## 5. Failure model (explicit, comparable to the etcd we replace)

- Standby down: no impact (writes still HA if a sync standby remains; the
  `synchronous_mode_strict` knob trades availability vs. the guarantee).
- Primary down: promote a synced standby in seconds; brief write stall; **no data/revision
  loss**; reads continue from standbys.
- 2 of 3 down: Raft loses quorum → **writes correctly stop** rather than split-brain —
  same majority-quorum behavior as etcd.
- Partition: minority fenced read-only; majority keeps the leader.

---

## 6. Code sharing: sqlstore ↔ pgstore

Extract a backend-agnostic core (encode/decode, CAS orchestration, continue-token /
remaining / `checkNotCompacted`, watch fan-out, lease-sweep + compaction loops, revision
helpers) over a **small driver interface** (`applyWriteBatch`, `queryEventsSince`,
`queryObjectsRange`, `current/compactRevision`, `watchStream`); sqlite and pg become two
drivers. **Sequencing:** stand pgstore up as a sibling first, extract the shared core
*once the PG specifics are proven* — the watch/durability/lag differences are real, so
avoid premature abstraction.

---

## 7. Decisions (all settled — implementation-ready)

1. **Sync-rep mode: `synchronous_commit = remote_write`** (baseline). Sufficient for
   durability + revision-across-failover correctness (the WAL is on the sync standby).
   Cheaper than `remote_apply`; replica-read consistency is handled by §2e revision-gating
   rather than paying `remote_apply` on every write. `remote_apply` remains a knob if
   replica-read lag becomes a problem.
2. **Partition `events` by revision range: YES**, from day one — O(1) compaction via
   `DROP PARTITION`, no autovacuum churn on the hot log.
3. **Watch: logical-decoding baseline** (§2d). Settled — no poll-first phase.
4. **Replica reads: v1 primary-only**, v2 adds revision-gated replica read-scaling.
   De-risks v1 (no lag reasoning in the first cut); the revision-gating design (§2e) is
   ready when we turn it on.
5. **Bootstrap / deployment: self-hosted Patroni as static pods, run by perigeos**
   (DECIDED — perigeos already runs the current `kube-apiserver-sqlite` as a static pod
   via `--static-pod-path`, so Patroni+Postgres deploy the same way, no new mechanism).
   Cluster bring-up order: Patroni Raft quorum forms → PG primary elected → apiserver
   connects, **retry-connecting until a leader exists** (same tolerance as §2b failover).
   The CP's storage being PG means PG+Patroni must be up first — the same
   "restore-before-serve" ordering already handled for litestream, now a cluster-bring-up
   concern. The 3 PG nodes must map to **3 distinct failure domains** so it's genuinely HA
   and not merely co-located. pgstore/the CP owns the cluster lifecycle (bootstrap +
   ordering built into P2), the way `sqlstore` owns its SQLite file + litestream today.

---

## 8. Implementation phases

- **P0 — dialect port.** `pgstore` sibling package: schema (partitioned `events`), the
  `storage.Interface` surface reusing sqlstore's shared helpers, CAS writes, GetList /
  continue / compaction / lease-sweep against a single PG (no HA yet). Run the upstream
  conformance suite (`k8s.io/apiserver/pkg/storage/testing`) green against one PG, same as
  `sqlstore/store_test.go` does for SQLite.
- **P1 — watch via logical decoding.** Single shared slot + in-process fan-out (§2d),
  historical catch-up bridge, slot-retention bounding. Conformance watch tests green.
- **P2 — HA.** Patroni + Raft DCS (3 nodes), synchronous_mode, libpq multi-host discovery,
  failover-slot config, retryable-error/reconnect handling. Failover test: kill primary
  under write load, assert no revision regression / no watch gap / bounded write stall.
- **P3 — replica read-scaling.** Revision-gated reads off standbys (§2e), replica-served
  watches.
- **P4 — extract shared core** (§6) once pg specifics are proven; keep both drivers green
  on the conformance suite.

Verification mirrors the sqlstore workflow throughout: upstream conformance suite +
`-race`, then `breeze` build→test→images, then a real `kubectl`/apiserver proof.
