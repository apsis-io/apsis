#!/bin/sh
# Full physical base backup of the apsis Patroni Postgres cluster, for disaster
# recovery (design: the CP's storage owns its own durability). Streaming replication
# gives HA — surviving a node loss — but NOT recovery from a correlated loss of all
# nodes, an operator mistake, or logical/physical corruption that replicates. This takes
# a consistent pg_basebackup of the current primary; combined with continuous WAL
# archiving (see DR.md) it supports point-in-time recovery.
#
# Run it against the cluster's multi-host DSN so it always finds the primary; keep the
# output on a DIFFERENT failure domain than the PG nodes (the whole point of a backup).
#
# Usage:  patroni-backup.sh <output-dir> ["host=n1,n2,n3 port=5432 user=kube ..."]
set -eu

OUT="${1:?usage: patroni-backup.sh <output-dir> [dsn]}"
DSN="${2:-${PATRONI_BACKUP_DSN:-host=127.0.0.1,127.0.0.1,127.0.0.1 port=5432,5433,5434 user=kube dbname=postgres target_session_attrs=read-write sslmode=disable}}"

# Resolve the primary's host:port from the DSN (target_session_attrs=read-write lands on
# it) so pg_basebackup — which takes -h/-p, not a multi-host conninfo — hits the leader.
prim=$(psql "$DSN" -X -tAc "select inet_server_addr()||' '||inet_server_port()" 2>/dev/null) || {
	echo "backup: cannot reach a writable primary via the DSN" >&2; exit 1; }
host=$(echo "$prim" | cut -d' ' -f1); port=$(echo "$prim" | cut -d' ' -f2)
# inet_server_addr() is empty for a unix-socket/loopback bind; fall back to 127.0.0.1.
[ -n "$host" ] || host=127.0.0.1
[ "$host" = "127.0.0.1" ] || [ "$host" = "::1" ] || host=127.0.0.1  # basebackup runs on the host, reach the leader via its published port

dest="$OUT/basebackup"
echo "backup: primary=$host:$port -> $dest"
mkdir -p "$dest"
# pg_basebackup opens a REPLICATION connection, which the cluster's pg_hba grants to the
# `replicator` user (host replication replicator ... scram) — not kube — so authenticate
# as replicator with its password (same cluster credential the standbys use).
# -X stream: fetch the WAL generated during the backup so it's self-consistent standalone.
# -c fast: immediate checkpoint (don't wait out a spread checkpoint). -P: progress.
: "${PATRONI_REPLICATION_PASSWORD:?set PATRONI_REPLICATION_PASSWORD (the cluster replication credential)}"
PGCONNECT_TIMEOUT=10 PGPASSWORD="$PATRONI_REPLICATION_PASSWORD" \
	pg_basebackup -h "$host" -p "$port" -U replicator -D "$dest" -Fp -X stream -c fast -P

echo "backup: OK. Restore per DR.md. Keep this OFF the PG nodes' failure domain."
