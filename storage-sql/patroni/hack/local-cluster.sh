#!/bin/sh
# Local 3-node Patroni test cluster — all 3 nodes on ONE host via a podman network
# (distinct container IPs, so it's a REAL 3-node Raft cluster: real primary/standby,
# real sync replication, real failover). This is NOT production HA — the 3 nodes share
# the one host's fate — it's a harness for validating the HA mechanics and the pgstore
# failover-safe slot before a real 3-host bring-up. Production is one node PER host, on
# 3 distinct failure domains (see ../README.md).
#
# Usage:  local-cluster.sh up | status | failover | down
set -eu

IMG="${PATRONI_IMAGE:-kube-postgres-patroni:v1.36.0-patroni}"
NET=patroni-test
SUBNET=10.123.0.0/24
IP1=10.123.0.11 IP2=10.123.0.12 IP3=10.123.0.13

pql() { node=$1; shift; podman exec "$node" gosu postgres psql -h /var/run/postgresql -U kube -d kube "$@"; }

any_live() { for n in pg1 pg2 pg3; do [ "$(podman inspect -f '{{.State.Running}}' "$n" 2>/dev/null)" = true ] && { echo "$n"; return; }; done; }

leader() {
	for n in pg1 pg2 pg3; do
		podman inspect "$n" >/dev/null 2>&1 || continue
		[ "$(pql "$n" -tAc 'select not pg_is_in_recovery()' 2>/dev/null || true)" = t ] && { echo "$n"; return; }
	done
}

start_node() {
	name=$1 ip=$2 partners=$3
	podman run -d --name "$name" --network "$NET" --ip "$ip" \
		-e PATRONI_NAME="$name" -e PATRONI_SCOPE=kube-pg -e PATRONI_NAMESPACE=/apsis \
		-e PATRONI_RAFT_DATA_DIR=/var/lib/patroni/raft \
		-e PATRONI_RAFT_SELF_ADDR="$ip:2222" -e PATRONI_RAFT_PARTNER_ADDRS="$partners" \
		-e PATRONI_RESTAPI_LISTEN=0.0.0.0:8008 -e PATRONI_RESTAPI_CONNECT_ADDRESS="$ip:8008" \
		-e PATRONI_POSTGRESQL_LISTEN=0.0.0.0:5432 -e PATRONI_POSTGRESQL_CONNECT_ADDRESS="$ip:5432" \
		-e PATRONI_SUPERUSER_USERNAME=kube -e PATRONI_SUPERUSER_PASSWORD=testpw \
		-e PATRONI_REPLICATION_USERNAME=replicator -e PATRONI_REPLICATION_PASSWORD=testpw \
		"$IMG" >/dev/null && echo "started $name at $ip"
}

cmd_up() {
	podman rm -f pg1 pg2 pg3 >/dev/null 2>&1 || true
	podman network exists "$NET" 2>/dev/null || podman network create --subnet "$SUBNET" "$NET" >/dev/null
	start_node pg1 "$IP1" "$IP2:2222,$IP3:2222"
	start_node pg2 "$IP2" "$IP1:2222,$IP3:2222"
	start_node pg3 "$IP3" "$IP1:2222,$IP2:2222"
	echo "waiting for quorum + replica bootstrap..."
	for _ in $(seq 1 30); do
		sleep 5
		n=$(any_live) || continue
		syncs=$(pql "$n" -tAc "select count(*) from pg_stat_replication where sync_state='sync'" 2>/dev/null || echo 0)
		[ "${syncs:-0}" -ge 1 ] && break
	done
	cmd_status
}

cmd_status() { n=$(any_live); podman exec "$n" patronictl -c /etc/patroni/patroni.yml list; }

# Kill the primary under a synchronously-committed write and prove: automatic promotion
# of the sync standby, zero data loss, cluster still writable, and the pgstore slot
# survived the promotion.
cmd_failover() {
	L=$(leader); echo "leader before: $L"
	pql "$L" -c "CREATE TABLE IF NOT EXISTS ha_test(id int primary key, note text);
	             INSERT INTO ha_test VALUES (1,'before-failover') ON CONFLICT DO NOTHING;" >/dev/null
	echo "hard-killing leader $L ..."; podman kill "$L" >/dev/null
	echo "waiting for failover..."; sleep 40
	N=$(leader); echo "leader after:  $N"
	[ -n "$N" ] && [ "$N" != "$L" ] || { echo "FAIL: no new leader promoted"; return 1; }
	got=$(pql "$N" -tAc "select note from ha_test where id=1" 2>/dev/null || true)
	[ "$got" = before-failover ] || { echo "FAIL: pre-failover row lost (got '$got')"; return 1; }
	pql "$N" -c "INSERT INTO ha_test VALUES (2,'after-failover') ON CONFLICT DO NOTHING;" >/dev/null
	slot=$(pql "$N" -tAc "select slot_name from pg_replication_slots where slot_name='pgstore_events_slot'" 2>/dev/null || true)
	[ "$slot" = pgstore_events_slot ] || { echo "FAIL: pgstore slot did not survive failover"; return 1; }
	echo "PASS: promoted $N, zero data loss, writable, pgstore_events_slot survived"
	cmd_status
}

cmd_down() {
	podman rm -f pg1 pg2 pg3 >/dev/null 2>&1 || true
	podman network rm -f "$NET" >/dev/null 2>&1 || true
	echo "cluster torn down"
}

case "${1:-}" in
	up) cmd_up ;;
	status) cmd_status ;;
	failover) cmd_failover ;;
	down) cmd_down ;;
	*) echo "usage: $0 up | status | failover | down" >&2; exit 2 ;;
esac
