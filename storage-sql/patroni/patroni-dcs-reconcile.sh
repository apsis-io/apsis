#!/usr/bin/env python3
"""Reconcile the dynamic configuration we SHIP into the DCS of an ALREADY-BOOTSTRAPPED cluster.

WHY THIS EXISTS, and it is not a nicety. Everything under `bootstrap.dcs` in patroni.yml is
used exactly once: when Patroni initialises a NEW cluster. After that the dynamic
configuration lives in the DCS, and editing the file changes nothing at all. So every setting
we ship there — ttl, synchronous_mode, primary_stop_timeout, and every postgresql parameter —
is INERT on a cluster that already exists.

That is not theoretical. On 2026-08-13 we shipped `primary_stop_timeout: 60` to bound a hang
that had taken the control plane down for four minutes, rolled the image, verified line 71 of
/etc/patroni/patroni.yml INSIDE THE RUNNING CONTAINER, and measured the identical 120.2-second
hang afterwards. The file was there. The setting was never in effect. The same is true of
`wal_sender_timeout: 30s`, shipped the same day for the same incident.

*** ARTIFACT VERIFIED IS NOT EFFECT VERIFIED. *** A file inside the image, read out of the
running container, is still only a claim about what SHOULD apply.

WHAT THIS DOES: waits for the local Patroni REST API, compares the dynamic settings this image
ships against GET /config, and PATCHes only the ones that differ. It logs every change with
both values, and logs explicitly when there is nothing to do — a silent reconciler is
indistinguishable from one that never ran.

WHAT IT DELIBERATELY DOES NOT DO:
  - It does not loop. A live `patronictl edit-config` is a legitimate operator action and a
    reconciler that fights it every few seconds would be worse than the drift it fixes. This
    runs once per container start: the image asserts its intent when it arrives, and a human
    who overrides it afterwards keeps the override until the next roll.
  - It does not touch `slots` (patroni-syncslots.sh owns the one dynamic slot setting we
    manage) or `initdb` (bootstrap-only by definition).
  - It never fails the container. A cluster running with the previous dynamic config is worse
    than one running with the intended config and strictly better than one that will not start,
    so every error here is logged and swallowed.

Set PATRONI_SKIP_DCS_RECONCILE=1 to disable.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

import yaml

CONFIG = os.environ.get("PATRONI_CONFIG", "/etc/patroni/patroni.yml")
API = os.environ.get("PATRONI_RECONCILE_API", "http://127.0.0.1:8008")
DEADLINE = float(os.environ.get("PATRONI_RECONCILE_WAIT", "300"))

# The scalar dynamic settings this image owns. Deliberately a NAMED list rather than
# "everything under bootstrap.dcs": the blast radius of reconciling a key we have not thought
# about is a cluster-wide behaviour change on every container start.
OWNED_SCALARS = (
    "ttl",
    "loop_wait",
    "retry_timeout",
    "maximum_lag_on_failover",
    "synchronous_mode",
    "synchronous_mode_strict",
    "primary_stop_timeout",
)


def log(msg):
    print("patroni-dcs-reconcile: " + msg, file=sys.stderr, flush=True)


def api(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}


def main():
    if os.environ.get("PATRONI_SKIP_DCS_RECONCILE"):
        log("disabled by PATRONI_SKIP_DCS_RECONCILE")
        return

    with open(CONFIG) as f:
        shipped = (yaml.safe_load(f) or {}).get("bootstrap", {}).get("dcs", {}) or {}

    desired = {k: shipped[k] for k in OWNED_SCALARS if k in shipped}
    ship_params = (shipped.get("postgresql") or {}).get("parameters") or {}

    end = time.time() + DEADLINE
    live = None
    while time.time() < end:
        try:
            live = api("GET", "/config")
            break
        except (urllib.error.URLError, OSError, ValueError) as e:
            time.sleep(2)
            last = e
    if live is None:
        log("REST API never answered within %ss; leaving the DCS alone (%s)" % (DEADLINE, last))
        return

    patch = {k: v for k, v in desired.items() if live.get(k) != v}
    live_params = (live.get("postgresql") or {}).get("parameters") or {}
    param_patch = {k: v for k, v in ship_params.items() if str(live_params.get(k)) != str(v)}
    if param_patch:
        patch["postgresql"] = {"parameters": param_patch}

    if not patch:
        log("dynamic config already matches this image; nothing to do "
            "(checked %d settings and %d postgresql parameters)"
            % (len(desired), len(ship_params)))
        return

    for k, v in patch.items():
        if k == "postgresql":
            for pk, pv in v["parameters"].items():
                log("postgresql.%s: %r -> %r" % (pk, live_params.get(pk), pv))
        else:
            log("%s: %r -> %r" % (k, live.get(k), v))

    try:
        api("PATCH", "/config", patch)
    except Exception as e:  # noqa: BLE001 - never fail the container over this
        log("PATCH /config failed, leaving the DCS as it was: %s" % e)
        return

    # CONFIRM, DO NOT ASSERT. A PATCH that returns 200 has been accepted, not applied — the
    # value goes to the DCS and the local view catches up afterwards, so re-reading
    # immediately shows the OLD value. That race cost a wrong reading while this script was
    # being written: the change had landed and the check said it had not.
    #
    # This whole file exists because a setting was believed to be in effect and was not.
    # Logging "applied" without reading it back would rebuild that defect inside its own fix.
    deadline = time.time() + 30
    while time.time() < deadline:
        time.sleep(2)
        try:
            now = api("GET", "/config")
        except Exception:  # noqa: BLE001
            continue
        now_params = (now.get("postgresql") or {}).get("parameters") or {}
        missed = [k for k, v in desired.items() if now.get(k) != v]
        missed += ["postgresql." + k for k, v in ship_params.items()
                   if str(now_params.get(k)) != str(v)]
        if not missed:
            log("confirmed in the DCS after re-reading it: %d change(s)" % len(patch))
            return
    log("PATCH was accepted but these are still not in the DCS 30s later: %s "
        "— the setting is NOT in effect, do not treat it as applied" % ", ".join(missed))


if __name__ == "__main__":
    main()
