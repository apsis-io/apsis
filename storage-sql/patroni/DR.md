# Disaster recovery — apsis Patroni Postgres cluster

Patroni gives **HA** (survive a node loss via streaming replication + failover) but not
**DR**. A correlated loss of all 3 nodes, an operator mistake (`DROP`/bad migration), or
physical/logical corruption that replicates to the standbys, all destroy the data with no
in-cluster recovery. DR needs two things, both kept OFF the PG nodes' failure domain:

1. **Continuous WAL archiving** — every WAL segment copied to an external archive as it
   fills, so any point in time can be replayed.
2. **Periodic base backups** — a full physical snapshot (`patroni-backup.sh`), the floor a
   PITR replays forward from.

Together they give **point-in-time recovery**: restore the latest base backup, replay
archived WAL up to a chosen instant (e.g. just before a bad `DROP`).

## 1. Enable continuous archiving

Set cluster-wide via the DCS (takes effect on a reload, no restart — these are the
authoritative running values). NOT baked into the image by default: archiving that can't
reach its destination stalls WAL recycling → disk fills → the primary wedges, so it's
opt-in once an archive location exists.

```sh
patronictl edit-config   # add under postgresql.parameters:
#   archive_mode: "on"
#   archive_command: 'test ! -f /archive/%f && cp %p /archive/%f'   # local mounted volume, OR:
#   archive_command: 'restic backup --stdin --stdin-filename %f < %p'   # object store, OR aws s3 cp %p s3://.../%f
#   archive_timeout: 60s    # bound the RPO on a low-write cluster (force a segment at least this often)
```

`archive_command` MUST return non-zero on failure and be idempotent — PG keeps a WAL
segment until it archives successfully, so a broken command safely stalls (it does not
lose WAL) but will eventually fill `pg_wal`; alert on `pg_stat_archiver.failed_count`.
`/archive` (or the object store) must live on a **different failure domain** than the PG
nodes — a backup on the same host that dies with them is not a backup.

## 2. Schedule base backups

```sh
storage-sql/patroni/hack/patroni-backup.sh /mnt/offsite/kas-pg/$(date +%F)
```

Run it on a schedule (cron/systemd timer) writing off-cluster. It streams the WAL
generated during the backup (`-X stream`) so each base backup is standalone; keep at least
the last two plus all WAL since the older one. Backups pin WAL in the archive until they're
pruned, so prune base backups and their now-unneeded WAL together.

## 3. Restore (point-in-time)

The cluster's `kube` DB is the whole control plane, so a restore is a full-cluster
rebuild, not an in-place fix. Do it while the CP is down (or onto fresh hosts), then point
the apiserver back at the rebuilt cluster.

1. **Stop Patroni on all nodes** (or provision clean hosts) so nothing races the restore
   or re-elects a leader over the corrupt data. Remove the old Raft state and PGDATA on
   the node you'll restore onto.
2. **Restore the base backup** into PGDATA (`cp -a .../basebackup/* $PGDATA` / `pg_basebackup`
   output is already a data dir), `chown -R postgres`, `chmod 700 $PGDATA`.
3. **Configure recovery** in PGDATA:
   ```
   restore_command = 'cp /archive/%f %p'        # the inverse of archive_command
   recovery_target_time = '2026-07-24 21:45:00+00'   # just before the bad event; omit to replay ALL WAL
   recovery_target_action = 'promote'
   ```
   `touch $PGDATA/recovery.signal`.
4. **Start Postgres standalone** (not Patroni) and let it replay to the target; confirm the
   data is correct (`SELECT count(*) FROM objects`, spot-check the pod/node you expected).
5. **Re-bootstrap Patroni** on this node with the recovered PGDATA as the new primary
   (Patroni adopts an existing initialized data dir), then add the other two nodes back —
   they clone fresh from the new primary (`pg_basebackup`, the same path a normal
   replica-add takes).
6. **Repoint the apiserver** at the cluster (it was already on the multi-host DSN; a
   restart via `pgstore.Open`'s bounded retry reconnects). resourceVersions are preserved
   iff you replayed to a real past revision — the events/objects rows carry them.

## Test it

A backup you've never restored is a hope, not a backup. Periodically restore the latest
base backup + WAL onto a scratch node and diff `SELECT count(*) FROM objects` against the
live primary — the same "restore-before-you-need-it" discipline the SQLite CP proved with
its litestream restores.
