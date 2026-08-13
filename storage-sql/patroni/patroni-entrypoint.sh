#!/bin/sh
# Static-pod entrypoint for the apsis Patroni image. Runs as root to fix up the
# host-mounted directories (a hostPath is created root-owned each boot, and host /run
# is tmpfs so the socket dir is fresh every start), then drops to the postgres user
# (uid 999) to run Patroni — initdb and pg_ctl refuse to run as root.
set -eu

PGDATA_PARENT=/var/lib/postgresql/data
RAFT_DIR="${PATRONI_RAFT_DATA_DIR:-/var/lib/patroni/raft}"
SOCKET_DIR=/var/run/postgresql

mkdir -p "$PGDATA_PARENT" "$RAFT_DIR" "$SOCKET_DIR"
# Postgres (uid 999) owns its data + Patroni's Raft state; the socket dir is
# world-writable so postgres can create the socket there (same as kube-postgres).
chown -R postgres:postgres "$PGDATA_PARENT" "$RAFT_DIR"
chmod 0700 "$PGDATA_PARENT"
chmod 0777 "$SOCKET_DIR"

# CROSS-CONTAINER INTERLOCK ON THE DATA DIRECTORY. Hold an exclusive lock for this
# container's whole life, so a second container can never run a postmaster against the same
# pgdata.
#
# This is not hypothetical (engix99, 2026-07-25 21:29 UTC). The supervisor asked for this
# machine to stop and launched its replacement 158 ms later without waiting; stops there have
# been observed taking 31 s and being abandoned outright. So the old container kept running
# its postmaster on this directory while the new one started a second. They wrote the same
# WAL for over an hour. PostgreSQL's own interlock could not save it: postmaster.pid records
# a PID as the WRITER sees it, and across PID namespaces "is that PID alive?" is meaningless
# — which is exactly why the file said "wrong PID: 49 instead of 55" rather than preventing
# anything. The eventual result was a WAL segment rewritten from offset 0 and a replication
# slot that could not be decoded from, i.e. no watch, for six hours.
#
# A file lock is the right primitive precisely because it lives on the INODE: it is shared
# through the bind mount and honoured across PID, mount and IPC namespaces, which is more
# than can be said for PIDs, shared memory keys or anything else in postmaster.pid.
#
# WAITING rather than failing fast is deliberate. The normal case for contention is a
# replacement container racing a not-yet-finished predecessor, which resolves itself the
# moment the old one exits — the lock is released by the kernel, so it cannot be leaked by a
# process that died badly. Failing immediately would turn every slightly-slow restart into a
# dead control plane; waiting turns it into a slightly slower restart. Only if the holder is
# still there after PGDATA_LOCK_WAIT do we refuse, loudly, because at that point starting
# anyway is the thing that corrupts the cluster.
PGDATA_LOCK="$PGDATA_PARENT/.apsis-pgdata.lock"
: > "$PGDATA_LOCK" 2>/dev/null || true
chown postgres:postgres "$PGDATA_LOCK" 2>/dev/null || true
# fd 9 stays open across the exec below, so the lock is held for as long as anything in this
# container lives, and released by the kernel when the last of them exits.
exec 9>"$PGDATA_LOCK"
if ! flock -w "${PGDATA_LOCK_WAIT:-90}" -x 9; then
	echo "patroni-entrypoint: REFUSING TO START — another container still holds $PGDATA_LOCK" >&2
	echo "  after ${PGDATA_LOCK_WAIT:-90}s. Its postmaster is presumably still running on" >&2
	echo "  $PGDATA_PARENT. Starting a second one would give this data directory two writers," >&2
	echo "  which corrupts WAL. Whoever stopped the previous container did not wait for it to" >&2
	echo "  terminate; fix that, or raise PGDATA_LOCK_WAIT if stops here are legitimately slow." >&2
	exit 1
fi

# Dual-postmaster guard: the backstop for the case the lock above cannot cover — two
# postmasters inside THIS container (see patroni-pmguard.sh).
gosu postgres /usr/local/bin/patroni-pmguard.sh &

# Maintain synchronized_standby_slots on the primary (gap-free watch across failover —
# see patroni-syncslots.sh). Background loop beside Patroni, as postgres; it retries
# until PG is up and reparents to Patroni (PID 1 after the exec below), dying with it.
# RECONCILE THE DYNAMIC CONFIG INTO THE DCS. Everything under bootstrap.dcs in patroni.yml
# applies ONLY when Patroni initialises a new cluster; on an existing one the DCS is the
# source of truth and the file is decoration. We shipped primary_stop_timeout and
# wal_sender_timeout on 2026-08-13 to bound a control-plane hang, verified them inside the
# running container, and measured no change — because neither was ever in effect. One-shot,
# never fatal, opt out with PATRONI_SKIP_DCS_RECONCILE=1.
gosu postgres /usr/local/bin/patroni-dcs-reconcile.sh &

gosu postgres /usr/local/bin/patroni-syncslots.sh &

exec gosu postgres patroni /etc/patroni/patroni.yml
