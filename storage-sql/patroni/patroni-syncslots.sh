#!/bin/sh
# synchronized_standby_slots maintainer (gap-free watch across failover — design §2d).
#
# Patroni 4.x does NOT manage synchronized_standby_slots, and it can't be a static /
# cluster-wide parameter: the correct value is the CURRENT sync standby's physical
# replication slot, which moves with the primary and must NEVER name a DISCONNECTED
# slot — PG's logical WAL sender waits for every listed slot to confirm WAL, so a
# listed-but-inactive slot STALLS the sender = the watch cache freeze we fixed in
# a3c016e1. So reconcile it every few seconds instead:
#   - on the primary: set it to the ACTIVE sync-standby slot(s) — pg_stat_replication
#     sync_state in ('sync','quorum'), joined to the physical slot by member name
#     (Patroni names a member's slot == its application_name). Only active + only sync,
#     so an async-standby blip or a fully-down standby never stalls the sender.
#   - on a standby: clear it (a demoted ex-primary must not hold a stale list).
# SIGHUP GUC — applied via ALTER SYSTEM + pg_reload_conf(), no restart; reloads only on
# an actual change. Runs as a background loop beside Patroni (see the entrypoint), as
# the postgres user over the local unix socket. Resilient: any psql error (PG not up
# yet, transient) just retries next tick.
set -u

INTERVAL="${SYNCSLOTS_INTERVAL:-5}"
SU="${PATRONI_SUPERUSER_USERNAME:-kube}"
q() { psql -X -q -h /var/run/postgresql -U "$SU" -d postgres -tAc "$1" 2>/dev/null; }

set_guc() { # $1 = desired value (may be empty); reload only if it changed
	cur=$(q "SHOW synchronized_standby_slots") || return 0
	[ "$cur" = "$1" ] && return 0
	q "ALTER SYSTEM SET synchronized_standby_slots = '$1'" >/dev/null || return 0
	q "SELECT pg_reload_conf()" >/dev/null || return 0
	echo "syncslots: synchronized_standby_slots '$cur' -> '$1'"
}

while true; do
	primary=$(q "SELECT NOT pg_is_in_recovery()")
	if [ "$primary" = "t" ]; then
		slots=$(q "SELECT COALESCE(string_agg(rs.slot_name, ',' ORDER BY rs.slot_name), '')
		            FROM pg_replication_slots rs
		            JOIN pg_stat_replication sr ON sr.application_name = rs.slot_name
		            WHERE rs.slot_type = 'physical' AND rs.active
		              AND sr.sync_state IN ('sync', 'quorum')")
		set_guc "${slots:-}"
	elif [ "$primary" = "f" ]; then
		set_guc ""
	fi
	sleep "$INTERVAL"
done
