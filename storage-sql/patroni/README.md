# apsis Patroni image — pgstore's HA Postgres cluster (P2)

The HA counterpart to the single-node `kube-postgres` static pod: **one image, run as
3 static pods by perigeos**, forming a single Patroni cluster (1 primary + 2 standbys,
≥1 synchronous) that pgstore-backed kube-apiservers talk to. This is P2 of the Postgres
HA design (`storage-sql/docs/postgres-ha-design.md` §4, §7).

Why Patroni + its **built-in Raft DCS (pysyncobj)** and *not* etcd/consul: we are
*replacing* etcd, so the control plane's own storage must not depend on it. Raft gives
leader election / fencing / quorum with no external dependency.

## What's here

| file | role |
|------|------|
| `Containerfile` | `postgres:18` + `patroni[raft]` (pysyncobj) + `psycopg2`, in a venv. |
| `patroni.yml` | cluster-wide, correctness-bearing config (baked into the image). |
| `patroni-entrypoint.sh` | fixes host-mount perms as root, drops to `postgres`, execs Patroni. |
| `patroni-post-init.sh` | one-time: creates the `kube` database on the fresh primary. |
| `manifests/kube-postgres-ha.pg1.yaml` | example static pod for one node (deploy 3). |

Build (also a breeze `patroni-image` stage): `ci/patroni-image.sh <commit>` →
`kube-postgres-patroni:v1.36.0-patroni`, published as an OCI artifact next to the
`-sqlstore` / `-pgstore` images.

## The correctness settings (why they're non-negotiable)

- **`synchronous_mode: true` + `synchronous_commit: remote_write`** — *correctness, not
  just durability* (design §3). An async failover can lose acked commits; our revision
  counter (`max(revision)+1`) would then re-issue used revisions to different data → a
  split revision space that breaks watch/list resumption. Sync mode makes Patroni
  promote only a standby that held the synced commits, so revisions never regress.
- **`wal_level: logical`** — pgstore's watch is logical decoding (design §2d / P1).
- **`use_pg_rewind` + `wal_log_hints`** — a demoted old primary rejoins without a full
  re-clone.
- **`locale: C` at initdb** — pgstore keys are `COLLATE "C"` (byte order); a locale
  default silently breaks prefix-range lists.
- **PostgreSQL 17+ (we ship 18)** — hard floor: failover slots are the gap-free-watch
  mechanism (below).

## Deploy (3 nodes, 3 failure domains)

1. Put a per-node manifest on each of the 3 nodes' `--static-pod-path` (perigeos runs
   them). Copy `manifests/kube-postgres-ha.pg1.yaml` and change **only** the per-node
   deltas — `PATRONI_NAME`, `PATRONI_RAFT_SELF_ADDR`, `PATRONI_RAFT_PARTNER_ADDRS`, and
   the `CONNECT_ADDRESS`es (this node's IP). Everything else (scope, credentials, ports)
   is identical. The 3 nodes **must** be in 3 distinct failure domains — co-locating them
   is not HA.
2. **Bring-up order** (design §7.5): the Patroni Raft quorum forms → a PG primary is
   elected → `post_init` creates the `kube` DB → *then* the apiserver connects. The
   apiserver tolerates PG not being ready yet — `pgstore.Open` now bounded-retries the
   connection (commit 4f30148a), so a cold boot where the apiserver starts first just
   waits instead of crash-looping.

## Apiserver DSN (primary discovery, no VIP)

The pgstore apiserver lists all 3 hosts and lets libpq/pgx find the writable primary
(design §2b) — no virtual IP, no load balancer:

```
--storage-pg-dsn=host=192.168.100.201,192.168.100.202,192.168.100.203 \
                 port=5432 user=kube password=<...> dbname=kube \
                 target_session_attrs=read-write sslmode=disable
```

`target_session_attrs=read-write` makes pgx skip standbys and connect to the primary;
on failover, pool connections to the old primary break and reconnect to the new one.
(pgx v5 — pgxpool — honors multi-host + `target_session_attrs`; pgstore passes the DSN
straight through.)

## Rolling image upgrade (per-node, no data loss)

Roll one pod at a time to a UNIQUE image tag (e.g. `v1.36.0-<commit>`, so recon's
level-triggered image-restart fires): repoint a manifest, wait for that node to rejoin
`streaming` at `lag 0`, then the next. Roll the **standbys first, the leader last**.

For the leader, **prefer a plain manifest-repoint (kill + let Patroni failover) over a
graceful `patronictl switchover`** when `ttl` is high (we run `ttl=60`). A switchover
DEMOTES the old leader before promoting the new one; if the old leader hangs in
shutdown it keeps holding the leader lock, and with `ttl=60` the cluster can sit
**leaderless (writes stalled) for up to the full ttl** before the lock expires — a real
~90s write-outage was hit exactly this way (2026-07-24). A plain repoint doesn't depend
on a clean demote: the pod restarts, Patroni fails over to a synced standby, and the
apiserver's reconnecting watch (`a3c016e1`) + multi-host DSN follow the new primary. If
you do switchover, verify it completed within a few seconds and force `patronictl
failover --candidate <synced-standby>` (or kill the stuck old leader) if it hangs.

## P2 HA follow-ups — DONE (2026-07-24)

All three, verified in production (the live engix99 cutover survived two real leader flaps):

1. **`synchronized_standby_slots` — gap-free watch across failover.** The primary's logical
   WAL sender now holds decoded changes until the sync standby has the WAL, so the watch
   consumer can never see an event whose commit isn't yet on the standby. Patroni 4.x
   doesn't manage this GUC and it can't be static (the value is the moving primary's
   *current* sync-standby slot, and a listed-but-disconnected slot stalls the sender), so
   **`patroni-syncslots.sh`** reconciles it every 5s: on the primary, the active sync-standby
   slot only; on a standby, cleared. Validated locally (sync-standby-down and failover both
   re-target it with no stall). Commit `6d20730c`.
2. **Use the Patroni-managed permanent slot.** pgstore records whether the slot pre-existed
   and `Close` no longer drops a slot it didn't create, so it *uses* Patroni's permanent
   `pgstore_events_slot` (create-if-absent, no drop). Commit `b65366ca`.
3. **Reconnect on a dropped watch.** The logical reader reconnects on a dropped replication
   connection (resuming from the slot's retained position), so a watch survives a walsender
   drop / failover instead of silently freezing the watch cache. Commit `a3c016e1` —
   proven live under two failovers during the cutover.
4. **Bounded reconnect → forced relist.** Reconnect (item 3) self-heals a *transient* drop,
   but if the stream stays down — the slot went missing on a promoted node, the reader is
   stuck on a demoted node, a non-read-write DSN — retrying forever silently degrades right
   back into the frozen-cache freeze. So after `reconnectRelistAfter` (30s) of failed
   reconnects the reader forces every watcher to relist (re-read consistent current state via
   the normal query path, unaffected by the broken WAL stream) instead of serving stale.

   This makes explicit the two config dependencies items 1–2 already imply, both required for
   watch to survive a failover — a misconfig of either degrades (now loudly, via forced
   relist) rather than silently:
   - **The slot must be a permanent slot synced to standbys** (item 1's
     `synchronized_standby_slots` + item 2's Patroni permanent `pgstore_events_slot`), so the
     *promoted* node already has a consumable `pgstore_events_slot`. A single-node deployment
     has no failover and so no sync requirement; the slot simply persists in its data dir.
   - **The apiserver DSN must be multi-host + `target_session_attrs=read-write`** (see "Apiserver
     DSN" above), so the reader's *replication* reconnect re-resolves to the new primary rather
     than landing on a demoted (read-only) standby, where the synced slot isn't consumable.
