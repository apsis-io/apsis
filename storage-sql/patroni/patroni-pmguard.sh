#!/bin/sh
# Dual-postmaster guard.
#
# THE INCIDENT (engix99, 2026-07-25 22:42 UTC). Two postmasters ran on one pgdata inside
# this container for over an HOUR. The second one — with its own stale view of the write
# position — forked a new timeline at 22:42:45 and rewrote an already-complete WAL segment
# from offset 0 at 22:42:57, getting 6.01 MB in. PostgreSQL's own interlock then fired:
#
#   LOG: lock file "postmaster.pid" contains wrong PID: 49 instead of 55
#   LOG: performing immediate shutdown because data directory lock file is invalid
#
# The interlock works, and it is the only reason this was survivable. But it is checked by
# each postmaster against ITSELF, and only notices once the other one has overwritten
# postmaster.pid. Until that moment two processes write the same WAL, and afterwards the
# one that notices is the one that dies — which is not necessarily the one that should. The
# result here was a replication slot stranded on a WAL segment that no longer decodes, and
# watch dead behind a green readyz until someone read the logs by hand.
#
# Patroni never knew. It logged "no action. I am (pg1), the leader with the lock" every ten
# seconds throughout.
#
# WHAT THIS DOES. Every few seconds, count the postmasters on this data directory. One is
# normal. Two is an emergency that PostgreSQL will eventually resolve by killing whichever
# one happens to notice, so resolve it promptly and deliberately instead: SIGQUIT the
# postmaster whose PID is NOT the one in postmaster.pid.
#
# That rule is deliberately the same one PostgreSQL applies to itself, for two reasons.
# It is the upstream-blessed resolution rather than an invention of ours, and on the night
# in question it picks correctly: from 21:29 to 22:42 the pid file named the live
# postmaster, so the intruder would have been killed an hour BEFORE it forked a timeline
# and rewrote WAL. Not preventing the duplicate — that is Patroni's process management and
# is a separate bug — but bounding the window in which two writers can damage the cluster
# to seconds instead of an hour.
#
# WHAT IT WILL NOT DO. Kill anything on a single reading, on an unreadable pid file, or on
# a pid file naming a process that is not a live postmaster. In every one of those cases it
# logs and does nothing: a false positive here means killing a healthy control-plane
# database, which is worse than the condition it guards against being reported late.
set -u

INTERVAL="${PMGUARD_INTERVAL:-5}"
# Consecutive detections before acting. Two postmasters is not a transient state, but a
# postmaster starting or stopping can be momentarily ambiguous, and the cost of being wrong
# is an outage.
CONFIRMATIONS="${PMGUARD_CONFIRMATIONS:-3}"
PGDATA="${PMGUARD_PGDATA:-/var/lib/postgresql/data/pgdata}"

log() { echo "pmguard: $*"; }

# is_postmaster tests one pid, by parsing argv PROPERLY: NUL-separated fields, argv[0]'s
# basename exactly "postgres", and a "-D" whose following argument is exactly $PGDATA.
#
# The obvious implementation — grep the command line for "postgres" and the data directory —
# is wrong in a way that took a killed test shell to demonstrate. It matches any process
# whose command line merely MENTIONS them: a psql one-liner, a monitoring command, an
# operator's shell, the script that launched the guard. Since this code goes on to SIGQUIT
# what it finds, a substring match makes it a process killer aimed at anything that talks
# about the database. Backends are excluded for free by the same strictness — setproctitle
# rewrites their argv to "postgres: walsender …", which has no -D and whose argv[0] is not a
# path ending in postgres.
is_postmaster() {
	[ -r "/proc/$1/cmdline" ] || return 1
	# The executable must actually BE postgres where we can see it (same-uid processes;
	# unreadable means we fall back to the argv test alone rather than guessing).
	exe=$(readlink "/proc/$1/exe" 2>/dev/null || true)
	if [ -n "$exe" ] && [ "${exe##*/}" != "postgres" ]; then
		return 1
	fi
	# Walk the NUL-separated argv in the shell. Deliberately not awk: RS="\0" is a gawk
	# extension and this image's awk is mawk, where it silently parses nothing — a guard
	# that quietly never fires, which is the failure mode this whole file exists to prevent.
	pm_field=0
	pm_argv0=
	pm_expect=0
	pm_found=0
	while IFS= read -r pm_arg; do
		pm_field=$((pm_field + 1))
		if [ "$pm_field" -eq 1 ]; then
			pm_argv0=${pm_arg##*/}
			continue
		fi
		if [ "$pm_expect" -eq 1 ]; then
			[ "$pm_arg" = "$PGDATA" ] && pm_found=1
			pm_expect=0
		elif [ "$pm_arg" = "-D" ]; then
			pm_expect=1
		fi
	done <<-EOF
		$(tr '\0' '\n' < "/proc/$1/cmdline" 2>/dev/null)
	EOF
	[ "$pm_argv0" = "postgres" ] && [ "$pm_found" -eq 1 ]
}

# postmasters lists the PIDs of every postmaster on $PGDATA, one per line.
#
# Narrowed by ONE grep across /proc rather than by testing every process: the strict check
# above costs a couple of forks, and a host can carry a thousand PIDs. Scanning them all
# took longer than the guard's own poll interval, so it could spend its whole life between
# ticks and never confirm anything — slow enough to not work, which looked like working.
postmasters() {
	for cmdfile in $(grep -lsaF -- "$PGDATA" /proc/[0-9]*/cmdline 2>/dev/null); do
		pid=${cmdfile#/proc/}
		pid=${pid%/cmdline}
		if is_postmaster "$pid"; then
			echo "$pid"
		fi
	done
}

# describe prints what a PID is, for the log line that a human will read afterwards.
describe() {
	pid=$1
	started=$(stat -c %y "/proc/$pid" 2>/dev/null || echo "unknown")
	cmd=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || echo "gone")
	echo "pid=$pid started=$started cmd=[$cmd]"
}

streak=0
while true; do
	sleep "$INTERVAL"

	pids=$(postmasters)
	count=$(echo "$pids" | grep -c '[0-9]' || true)

	# THE CROSS-CONTAINER CASE, which the count below cannot see. If the intruder is in
	# another container it is not in our /proc at all, so we look like the only postmaster
	# while another one writes the same directory — which is precisely what happened on
	# engix99 and precisely why this check exists separately.
	#
	# The tell is postmaster.pid naming a PID that is not ours: PIDs are namespace-local, so
	# a foreign writer's entry cannot match any postmaster we can see. Reported and NOT
	# acted on, deliberately — that number means nothing in our namespace, and killing it
	# would kill whatever local process happens to hold it. The lock in the entrypoint is
	# what PREVENTS this; all this can honestly do is stop it being invisible.
	if [ "$count" -eq 1 ] && [ -r "$PGDATA/postmaster.pid" ]; then
		filed=$(head -n1 "$PGDATA/postmaster.pid" 2>/dev/null || true)
		case "$filed" in
		'' | *[!0-9]*) : ;;
		*)
			if [ "$filed" != "$pids" ]; then
				log "FOREIGN POSTMASTER OWNS $PGDATA — postmaster.pid names pid $filed," \
					"but the only postmaster in THIS namespace is $pids. Another container" \
					"is almost certainly running a second postmaster against this data" \
					"directory: two writers, one WAL. Not killing pid $filed — across PID" \
					"namespaces that number is not the process we mean. Stop the other" \
					"container. (Prevented by the entrypoint's flock; if this fires, that" \
					"lock was bypassed or predates this deployment.)"
			fi
			;;
		esac
	fi

	if [ "$count" -le 1 ]; then
		if [ "$streak" -gt 0 ]; then
			log "postmaster count back to $count; stand down"
		fi
		streak=0
		continue
	fi

	streak=$((streak + 1))
	log "DUAL POSTMASTER DETECTED on $PGDATA — $count postmasters are writing the same data" \
		"directory. This corrupts WAL and can corrupt heap. Detection $streak/$CONFIRMATIONS."
	for pid in $pids; do
		log "  $(describe "$pid")"
	done
	[ "$streak" -ge "$CONFIRMATIONS" ] || continue

	owner=$(head -n1 "$PGDATA/postmaster.pid" 2>/dev/null || true)
	case "$owner" in
	'' | *[!0-9]*)
		log "postmaster.pid is missing or does not start with a PID (got '$owner'); NOT killing" \
			"anything — without knowing which postmaster owns the directory, a guess is as" \
			"likely to kill the healthy one. Resolve by hand."
		continue
		;;
	esac
	if ! echo "$pids" | grep -qx "$owner"; then
		log "postmaster.pid names pid $owner, which is not one of the running postmasters;" \
			"NOT killing anything — this is a stale or foreign pid file and the rule below" \
			"would kill every real postmaster. Resolve by hand."
		continue
	fi

	for pid in $pids; do
		[ "$pid" = "$owner" ] && continue
		log "KILLING pid $pid: it is writing $PGDATA but postmaster.pid belongs to $owner." \
			"This is the same resolution PostgreSQL's own lock-file interlock performs, taken" \
			"now rather than whenever one of them next notices."
		kill -QUIT "$pid" 2>/dev/null || log "  kill -QUIT $pid failed (already gone?)"
	done
	streak=0
done
