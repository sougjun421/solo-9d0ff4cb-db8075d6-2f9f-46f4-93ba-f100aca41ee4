#!/usr/bin/env python3
"""Compose-parity acceptance drill for "验卷后启动" (volume preflight).

Talks to a running control plane over HTTP while a producer and a sidecar
worker run as separate processes (the same topology as docker compose), so the
probes travel the real claim/report routes and the shared data volume.

Scenarios (each asserts and prints one line):

    pass            both legs pass -> exactly one job with the submitted plan,
                    and that job still delivers end to end
    leg-fail        one source-leg check fails -> no job, staging leg still
                    checked to completion
    readback-fail   the control-side read-back fails -> no job, source leg ok
    silent          one leg never reports -> no job at the 10 s deadline; the
                    worker's late report afterwards is ignored

Usage:
    python scripts/preflight_drill.py --api http://127.0.0.1:8090 --scenario pass
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

TOKEN = "local-drill-worker"


def req(method, url, body=None, *, worker=False, timeout=20.0):
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    if worker:
        headers["X-Drill-Worker"] = TOKEN
    r = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read() or b"{}")
        except ValueError:
            return exc.code, {}


def run_state(api, run_id):
    return req("GET", f"{api}/api/runs/{run_id}")[1]


def runs(api):
    return req("GET", f"{api}/api/runs")[1]["runs"]


def submit(api, **body):
    payload = {"filename": "recon.csv", "lines": 20, "order": "main_first"}
    payload.update(body)
    status, data = req("POST", f"{api}/api/preflights", payload)
    assert status == 202, (status, data)
    return data


def wait_preflight(api, probe_id, timeout=20.0):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        _, last = req("GET", f"{api}/api/preflights/{probe_id}")
        if last.get("decided"):
            return last
        time.sleep(0.1)
    raise AssertionError(f"preflight not decided: {last}")


def wait_verdict(api, probe_id, verdict, timeout=20.0):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        _, last = req("GET", f"{api}/api/preflights/{probe_id}")
        if last.get("verdict") == verdict:
            return last
        time.sleep(0.1)
    raise AssertionError(f"verdict {verdict} not reached: {last}")


def statuses(snap, leg_id):
    leg = next(item for item in snap["legs"] if item["id"] == leg_id)
    return {c["name"]: c["status"] for c in leg["checks"]}


def check(name, ok, info):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {info}", flush=True)
    if not ok:
        raise SystemExit(1)


def wait_run(api, run_id, phases, timeout=25.0):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = run_state(api, run_id)
        if last.get("phase") in phases:
            return last
        time.sleep(0.1)
    return last


def scenario_pass(api, data_dir):
    base = len(runs(api))
    pf = submit(api, lines=37, filename="nightly.csv", order="sidecar_first")
    snap = wait_preflight(api, pf["probe_id"])
    check(
        "pass verdict",
        snap["verdict"] == "passed" and snap["created"] is True,
        f"verdict={snap['verdict']} elapsed={snap['elapsed_s']}s "
        f"remaining-window-respected={snap['elapsed_s'] <= snap['timeout_s']}",
    )
    check(
        "pass legs",
        statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "ok"}
        and statuses(snap, "staging") == {"sidecar_write": "ok", "control_read": "ok"},
        f"source={statuses(snap, 'source')} staging={statuses(snap, 'staging')}",
    )
    all_runs = runs(api)
    new = [r for r in all_runs if r["run_id"] == snap["created_run_id"]]
    check(
        "exactly one job, submitted plan",
        len(all_runs) == base + 1
        and len(new) == 1
        and new[0]["lines"] == 37
        and new[0]["filename"] == "nightly.csv"
        and new[0]["plan"]["order"] == "sidecar_first"
        and new[0]["attempt"] == 1,
        f"runs={len(all_runs)} plan.order={new[0]['plan']['order'] if new else None}",
    )

    final = wait_run(api, new[0]["run_id"], {"published", "main_failed", "retrying"})
    check(
        "created job delivers",
        final.get("phase") == "published" and final.get("downloadable") is True,
        f"phase={final.get('phase')} sha={str(final.get('published_sha256'))[:12]}",
    )
    with urllib.request.urlopen(final["download_url"], timeout=10) as resp:
        body = resp.read()
    check(
        "download matches",
        len(body) == final["published_bytes"] and body.count(b"\n") == 38,
        f"{len(body)} bytes, {body.count(bytes([10]))} lines (header + 37)",
    )
    check(
        "probe files not delivered",
        not list((data_dir / "published").rglob(".probe-*")),
        f"no .probe-* under {data_dir / 'published'}",
    )


def scenario_failure(api, expect_failed_leg, expect_failed_checks, note):
    base = len(runs(api))
    pf = submit(api, lines=11, filename="bad.csv")
    snap = wait_preflight(api, pf["probe_id"])
    check(
        f"{note} verdict",
        snap["verdict"] == "failed" and snap["created"] is False,
        f"verdict={snap['verdict']} failures={snap['failures']}",
    )
    got = statuses(snap, expect_failed_leg)
    check(
        f"{note} check status",
        all(got[name] == status for name, status in expect_failed_checks.items()),
        f"{expect_failed_leg}={got}",
    )
    other = "staging" if expect_failed_leg == "source" else "source"
    other_status = statuses(snap, other)
    check(
        f"{note} other leg still checked",
        all(s == "ok" for s in other_status.values()),
        f"{other}={other_status}",
    )
    check(
        f"{note} no job created",
        len(runs(api)) == base,
        f"runs unchanged at {base}",
    )
    return snap


def scenario_silent(api):
    base = len(runs(api))
    started = time.monotonic()
    pf = submit(api, lines=11, filename="silent.csv")
    snap = wait_preflight(api, pf["probe_id"], timeout=20)
    elapsed = time.monotonic() - started
    check(
        "silent verdict at the deadline",
        snap["verdict"] == "failed" and snap["created"] is False,
        f"verdict={snap['verdict']} elapsed={elapsed:.2f}s timeout={snap['timeout_s']}s",
    )
    check(
        "silent: healthy leg still checked",
        statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "ok"},
        f"source={statuses(snap, 'source')}",
    )
    staging = statuses(snap, "staging")
    check(
        "silent: missing check named",
        staging["sidecar_write"] == "failed" and staging["control_read"] == "failed",
        f"staging={staging}",
    )
    # The worker reports after the deadline (see DRILL_PREFLIGHT_FAULT=hang).
    time.sleep(2.5)
    after = req("GET", f"{api}/api/preflights/{pf['probe_id']}")[1]
    ignored = [e for e in after["events"] if e["kind"] == "report-ignored"]
    check(
        "late report ignored, verdict unchanged",
        after["verdict"] == "failed"
        and after["created"] is False
        and len(runs(api)) == base
        and len(ignored) >= 1,
        f"report-ignored events={len(ignored)} runs={len(runs(api))}",
    )


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:8090")
    ap.add_argument(
        "--data-dir",
        default="/tmp/drill/data",
        type=Path,
        help="control plane DRILL_DATA_DIR, for the file-layout assertions",
    )
    ap.add_argument(
        "--scenario", required=True, choices=("pass", "leg-fail", "readback-fail", "silent")
    )
    args = ap.parse_args(argv)
    api = args.api.rstrip("/")
    if args.scenario == "pass":
        scenario_pass(api, args.data_dir)
    elif args.scenario == "leg-fail":
        scenario_failure(
            api,
            "source",
            {"main_write": "ok", "sidecar_read": "failed"},
            "sidecar read-back injected failure",
        )
    elif args.scenario == "readback-fail":
        scenario_failure(
            api,
            "staging",
            {"sidecar_write": "ok", "control_read": "failed"},
            "control read-back injected failure",
        )
    else:
        scenario_silent(api)
    print(f"scenario {args.scenario}: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
