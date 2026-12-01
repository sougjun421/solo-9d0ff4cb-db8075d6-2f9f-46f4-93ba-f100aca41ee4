"""Preflight ("验卷后启动") tests.

The console can submit a plan and have the control plane verify two volume
legs within a fixed 10 s window before any Job exists:

* source leg  - main container writes a probe into the source directory, the
                sidecar reads it back and compares the submission content;
* staging leg - the sidecar writes a separate probe into the upload staging
                directory, the control plane reads it back itself.

A failed or silent leg must not stop the other leg from being checked; only
four successful checks inside the deadline create the Job with the submitted
plan; late/duplicate reports must never create a second Job or change a
finished verdict.
"""
from __future__ import annotations

import time

import pytest

from app import create_app
from app.preflight import PreflightManager
from app.state import RunStore


@pytest.fixture()
def make_app(tmp_path):
    apps = []

    def factory(*, scheduler=True, timeout=10.0, faults=None):
        app = create_app(
            data_root=tmp_path / "data",
            worker_token="test-worker",
            start_scheduler=scheduler,
            preflight_timeout=timeout,
            preflight_faults=faults,
        )
        apps.append(app)
        return app

    yield factory
    for app in apps:
        app.extensions["orchestrator"].shutdown()
        app.extensions["preflights"].shutdown()


@pytest.fixture()
def mgr(tmp_path):
    managers = []

    def factory(*, timeout=0.4, faults=None):
        manager = PreflightManager(
            RunStore(tmp_path / f"mgr-{len(managers)}"),
            timeout=timeout,
            faults=faults or {},
        )
        managers.append(manager)
        return manager

    yield factory
    for manager in managers:
        manager.shutdown()


def submit(client, **overrides):
    body = {"filename": "recon.csv", "lines": 12, "order": "main_first"}
    body.update(overrides)
    resp = client.post("/api/preflights", json=body)
    assert resp.status_code == 202, resp.get_data(as_text=True)
    return resp.get_json()


def wait_decided(client, probe_id, timeout=12.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/api/preflights/{probe_id}").get_json()
        if last["decided"]:
            return last
        time.sleep(0.02)
    raise AssertionError(f"preflight was not decided in time: {last}")


def leg(pf, leg_id):
    return next(item for item in pf["legs"] if item["id"] == leg_id)


def check_statuses(pf, leg_id):
    return {c["name"]: c["status"] for c in leg(pf, leg_id)["checks"]}


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------
def test_both_legs_pass_then_job_created_with_submitted_plan(make_app):
    app = make_app()
    client = app.test_client()
    pf = submit(
        client,
        lines=17,
        filename="nightly.csv",
        main_exit_code=0,
        upload_fail_once=True,
    )
    snap = wait_decided(client, pf["probe_id"])

    assert snap["verdict"] == "passed" and snap["passed"] is True
    assert snap["decided"] is True and snap["created"] is True
    assert check_statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "ok"}
    assert check_statuses(snap, "staging") == {"sidecar_write": "ok", "control_read": "ok"}
    assert snap["elapsed_s"] <= snap["timeout_s"]

    # Exactly one run, created with the submitted parameters.
    runs = client.get("/api/runs").get_json()["runs"]
    assert len([r for r in runs if r["run_id"] == snap["created_run_id"]]) == 1
    run = client.get(f"/api/runs/{snap['created_run_id']}").get_json()
    assert run["filename"] == "nightly.csv"
    assert run["lines"] == 17
    assert run["plan"]["order"] == "main_first"
    assert run["plan"]["upload_fail_once"] is True
    assert run["plan"]["upload_fail_remaining"] == 1
    assert "preflight" in run["events"][0]["detail"]

    # The probe is not a delivered file: it is cleaned up and never published.
    store = app.extensions["store"]
    assert not list((store.root / "published").rglob(".probe-*"))
    assert not list((store.runs_dir).rglob(".probe-*"))
    assert not list((store.uploads_dir).rglob(".probe-*"))

    # The created job is a normal job: main container + sidecar still work.
    final = wait_until(client, run["run_id"], lambda r: r["phase"] in ("published", "retrying"))
    assert final["main_exit_code"] == 0


def wait_until(client, run_id, predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/api/runs/{run_id}").get_json()
        if predicate(last):
            return last
        time.sleep(0.02)
    raise AssertionError(f"timed out; last={last}")


def test_preflight_does_not_create_run_before_verdict(make_app):
    app = make_app()
    client = app.test_client()
    pf = submit(client, lines=3)
    # Immediately after submission there is no job for this probe yet.
    early = client.get(f"/api/preflights/{pf['probe_id']}").get_json()
    if not early["decided"]:
        assert early["created"] is False
    wait_decided(client, pf["probe_id"])
    runs = client.get("/api/runs").get_json()["runs"]
    assert any(r["run_id"] == pf["run_id"] for r in runs)


# ---------------------------------------------------------------------------
# One leg fails / never reports: the other leg is still checked; no job
# ---------------------------------------------------------------------------
def test_sidecar_read_failure_still_checks_staging_leg_and_creates_nothing(make_app):
    app = make_app(faults={"sidecar_read": "fail"})
    client = app.test_client()
    pf = submit(client, lines=9)
    snap = wait_decided(client, pf["probe_id"])

    assert snap["verdict"] == "failed"
    assert snap["created"] is False
    # The broken source leg is reported as failed...
    assert check_statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "failed"}
    assert leg(snap, "source")["status"] == "failed"
    # ...but the staging leg still ran to completion.
    assert check_statuses(snap, "staging") == {"sidecar_write": "ok", "control_read": "ok"}
    assert leg(snap, "staging")["status"] == "ok"
    assert any("source/sidecar_read" in f for f in snap["failures"])

    # No job was created.
    assert client.get("/api/runs").get_json()["runs"] == []
    assert snap["created_run_id"] is None


def test_main_write_failure_skips_sidecar_read_and_still_checks_staging(make_app):
    # A write failure in the source leg: the sidecar read is still attempted
    # (and fails on the missing file), while the staging leg is unaffected.
    app = make_app(faults={"main_write": "fail"})
    client = app.test_client()
    pf = submit(client, lines=4)
    snap = wait_decided(client, pf["probe_id"])

    assert snap["verdict"] == "failed" and snap["created"] is False
    assert check_statuses(snap, "source")["main_write"] == "failed"
    assert check_statuses(snap, "source")["sidecar_read"] == "failed"
    assert check_statuses(snap, "staging") == {"sidecar_write": "ok", "control_read": "ok"}
    assert client.get("/api/runs").get_json()["runs"] == []


def test_missing_report_at_deadline_creates_nothing(make_app):
    # The sidecar never reports its staging write; the control cannot read it
    # back either. At the deadline both are marked missing and no job appears.
    app = make_app(timeout=0.8, faults={"sidecar_write": "hang"})
    client = app.test_client()
    started = time.monotonic()
    pf = submit(client, lines=4)
    snap = wait_decided(client, pf["probe_id"], timeout=6.0)
    elapsed = time.monotonic() - started

    assert snap["verdict"] == "failed" and snap["created"] is False
    assert elapsed >= 0.7  # the verdict waited for the deadline, not longer
    assert elapsed < 4.0
    assert check_statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "ok"}
    staging = check_statuses(snap, "staging")
    assert staging["sidecar_write"] == "failed"
    assert staging["control_read"] == "failed"
    details = {
        c["name"]: c["detail"]
        for item in snap["legs"]
        for c in item["checks"]
    }
    assert "deadline" in details["sidecar_write"]
    assert "no report" in details["control_read"] or "failed" in details["control_read"]
    assert client.get("/api/runs").get_json()["runs"] == []


def test_control_read_failure_is_isolated(make_app):
    app = make_app(faults={"control_read": "fail"})
    client = app.test_client()
    pf = submit(client, lines=6)
    snap = wait_decided(client, pf["probe_id"])
    assert snap["verdict"] == "failed" and snap["created"] is False
    assert check_statuses(snap, "source") == {"main_write": "ok", "sidecar_read": "ok"}
    assert check_statuses(snap, "staging") == {"sidecar_write": "ok", "control_read": "failed"}
    assert client.get("/api/runs").get_json()["runs"] == []


# ---------------------------------------------------------------------------
# Late / duplicate / forged reports
# ---------------------------------------------------------------------------
def test_late_report_after_verdict_cannot_create_a_job(mgr):
    manager = mgr(timeout=0.4, faults={"sidecar_write": "hang"})
    pf = manager.submit(filename="late.csv", lines=5, plan={"order": "main_first"})

    write = manager.claim_main_write()
    assert write and write["probe_id"] == pf.probe_id
    assert manager.report_main_write(pf.probe_id, pf.token, ok=True)["accepted"]
    read = manager.claim_sidecar_read()
    assert read is not None
    assert manager.report_sidecar_read(pf.probe_id, pf.token, ok=True)["accepted"]
    assert manager.claim_sidecar_write() is not None  # claimed but never reports

    # Wait past the deadline and tick: verdict is failure, no run exists.
    time.sleep(0.55)
    manager.tick()
    assert pf.decided and pf.passed is False and pf.created is False
    assert manager.store.list_runs() == []

    # The sidecar's late success report changes nothing.
    late = manager.report_sidecar_write(pf.probe_id, pf.token, ok=True)
    assert late["accepted"] is False and "ignored" in late["reason"]
    assert pf.created is False and pf.passed is False
    assert manager.store.list_runs() == []
    assert any(e["kind"] == "report-ignored" for e in pf.events)


def test_duplicate_report_is_ignored_and_verdict_stable(mgr):
    manager = mgr(timeout=5.0, faults={"control_read": "fail"})
    pf = manager.submit(filename="dup.csv", lines=5, plan={"order": "main_first"})
    manager.claim_main_write()
    first = manager.report_main_write(pf.probe_id, pf.token, ok=True)
    assert first["accepted"]
    second = manager.report_main_write(pf.probe_id, pf.token, ok=False, error="late lie")
    assert second["accepted"] is False and "duplicate" in second["reason"]
    assert pf.checks["main_write"].status == "ok"


def test_wrong_probe_token_is_rejected_and_does_not_affect_verdict(mgr):
    manager = mgr(timeout=5.0)
    pf = manager.submit(filename="tok.csv", lines=5, plan={"order": "main_first"})
    manager.claim_main_write()
    bad = manager.report_main_write(pf.probe_id, "not-the-token", ok=False, error="forged")
    assert bad["accepted"] is False and "stale probe token" in bad["reason"]
    assert pf.checks["main_write"].status == "pending"
    ok = manager.report_main_write(pf.probe_id, pf.token, ok=True)
    assert ok["accepted"] is True


def test_duplicate_full_verdict_never_creates_two_runs(mgr):
    manager = mgr(timeout=5.0)
    pf = manager.submit(filename="twice.csv", lines=5, plan={"order": "main_first"})

    for claim, report in (
        (manager.claim_main_write, manager.report_main_write),
        (manager.claim_sidecar_read, manager.report_sidecar_read),
        (manager.claim_sidecar_write, manager.report_sidecar_write),
    ):
        job = claim()
        assert job is not None
        if job["check"] == "sidecar-write":
            # The sidecar actually stages the probe; the control plane reads it.
            from pathlib import Path

            Path(job["staging_path"]).parent.mkdir(parents=True, exist_ok=True)
            Path(job["staging_path"]).write_bytes(job["content"].encode())
        assert report(pf.probe_id, pf.token, ok=True)["accepted"]
    manager.claim_sidecar_write()  # nothing left
    # Control read happens on the next tick.
    manager.tick()
    assert pf.decided and pf.passed and pf.created
    runs_after_first = manager.store.list_runs()
    assert len(runs_after_first) == 1

    # Replay every success report; none is accepted and no second run appears.
    assert manager.report_main_write(pf.probe_id, pf.token, ok=True)["accepted"] is False
    assert manager.report_sidecar_read(pf.probe_id, pf.token, ok=True)["accepted"] is False
    assert manager.report_sidecar_write(pf.probe_id, pf.token, ok=True)["accepted"] is False
    assert len(manager.store.list_runs()) == 1
    # The created run is the one the preflight reserved, with the submitted plan.
    run = manager.store.list_runs()[0]
    assert run["run_id"] == pf.run_id and run["plan"]["order"] == "main_first"


def test_control_read_runs_only_after_the_sidecar_reports_its_write(mgr):
    """A slow write is not mistaken for a broken staging directory."""
    from pathlib import Path

    manager = mgr(timeout=5.0)
    pf = manager.submit(filename="order.csv", lines=5, plan={"order": "main_first"})
    manager.claim_main_write()
    manager.report_main_write(pf.probe_id, pf.token, ok=True)
    manager.claim_sidecar_read()
    manager.report_sidecar_read(pf.probe_id, pf.token, ok=True)
    job = manager.claim_sidecar_write()
    assert job is not None
    # The probe is already on the volume but the sidecar has not reported yet:
    # the control plane must not read it back early and must not decide.
    Path(job["staging_path"]).parent.mkdir(parents=True, exist_ok=True)
    Path(job["staging_path"]).write_bytes(job["content"].encode())
    manager.tick()
    assert pf.checks["control_read"].status == "pending"
    assert pf.decided is False
    assert manager.report_sidecar_write(pf.probe_id, pf.token, ok=True)["accepted"]
    manager.tick()
    assert pf.decided and pf.passed and pf.created


def test_pass_after_deadline_is_not_accepted(mgr):
    manager = mgr(timeout=0.25)
    pf = manager.submit(filename="slow.csv", lines=5, plan={"order": "main_first"})
    manager.claim_main_write()
    manager.report_main_write(pf.probe_id, pf.token, ok=True)
    manager.claim_sidecar_read()
    manager.report_sidecar_read(pf.probe_id, pf.token, ok=True)
    manager.claim_sidecar_write()
    manager.report_sidecar_write(pf.probe_id, pf.token, ok=True)  # staging is ready
    time.sleep(0.3)
    manager.tick()  # control read would have succeeded, but only now
    assert pf.decided and pf.passed is False and pf.created is False
    assert manager.store.list_runs() == []


# ---------------------------------------------------------------------------
# Existing jobs keep working while a preflight is pending
# ---------------------------------------------------------------------------
def test_job_is_created_even_if_the_console_never_polls(make_app):
    """The verdict and run creation happen server-side; closing the page is fine."""
    app = make_app()
    client = app.test_client()
    pf = submit(client, lines=7, filename="closed-tab.csv")
    # Do not poll the preflight at all; just wait past the 10 s window.
    time.sleep(1.2)
    runs = client.get("/api/runs").get_json()["runs"]
    assert any(r["run_id"] == pf["run_id"] for r in runs)
    snap = client.get(f"/api/preflights/{pf['probe_id']}").get_json()
    assert snap["passed"] is True and snap["created"] is True
    assert snap["decided_at"]


def test_existing_run_continues_while_preflight_pending(make_app):
    app = make_app(faults={"sidecar_write": "hang"})
    client = app.test_client()
    # An existing job, started directly, must not be affected by the pending
    # preflight and must still deliver.
    created = client.post(
        "/api/runs", json={"order": "main_first", "lines": 8}
    ).get_json()
    pf = submit(client, lines=8)

    run = wait_until(client, created["run_id"], lambda r: r["phase"] == "published")
    assert run["downloadable"] is True
    # The preflight did not create a second run and is still checking.
    pending = client.get(f"/api/preflights/{pf['probe_id']}").get_json()
    assert pending["created"] is False
    listed = client.get("/api/runs").get_json()["runs"]
    assert len(listed) == 1 and listed[0]["run_id"] == created["run_id"]


# ---------------------------------------------------------------------------
# Validation and transport
# ---------------------------------------------------------------------------
def test_preflight_rejects_bad_form_without_creating_anything(make_app):
    app = make_app()
    client = app.test_client()
    bad = client.post("/api/preflights", json={"lines": -1})
    assert bad.status_code == 400
    bad = client.post("/api/preflights", json={"order": "nope"})
    assert bad.status_code == 400
    assert client.get("/api/preflights").get_json()["preflights"] == []
    assert client.get("/api/runs").get_json()["runs"] == []
    assert client.get("/api/preflights/unknown").status_code == 404


def test_probe_routes_require_worker_token(make_app):
    app = make_app(scheduler=False)
    client = app.test_client()
    assert client.post("/api/jobs/preflight/claim-main-write").status_code == 401
    assert client.post("/api/jobs/preflight/claim-sidecar-read").status_code == 401
    assert client.post("/api/jobs/preflight/claim-sidecar-write").status_code == 401
    assert (
        client.post("/api/jobs/preflight/deadbeef/main-write", json={}).status_code == 401
    )
    client.post("/api/jobs/preflight/claim-main-write", headers={"X-Drill-Worker": "test-worker"})


def test_probe_http_transport_round_trip(make_app):
    """Compose mode uses the HTTP probe routes; drive all three over HTTP."""
    import hashlib
    import threading
    from pathlib import Path

    from werkzeug.serving import make_server

    app = make_app(scheduler=False)
    client = app.test_client()
    pf = submit(client, lines=5, filename="http.csv")
    probe_id = pf["probe_id"]

    server = make_server("127.0.0.1", 0, app, threaded=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    headers = {"X-Drill-Worker": "test-worker", "Content-Type": "application/json"}

    import json
    import urllib.error
    import urllib.request

    def post(path, body=None):
        data = json.dumps(body or {}).encode() if body is not None else b"{}"
        req = urllib.request.Request(
            base + path, data=data, headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as exc:  # 409 = rejected report
            return json.loads(exc.read() or b"{}")

    try:
        job = post("/api/jobs/preflight/claim-main-write")["job"]
        assert job and job["probe_id"] == probe_id and job["check"] == "main-write"
        # Write the probe exactly like the producer does over the shared volume.
        Path(job["path"]).write_bytes(job["content"].encode())
        assert post(f"/api/jobs/preflight/{probe_id}/main-write", {"token": job["token"], "ok": True})[
            "accepted"
        ]

        read_job = post("/api/jobs/preflight/claim-sidecar-read")["job"]
        assert read_job and read_job["probe_id"] == probe_id
        shown = Path(read_job["source_path"]).read_bytes()
        ok = shown == read_job["content"].encode() and hashlib.sha256(shown).hexdigest() == read_job["sha256"]
        assert ok
        assert post(
            f"/api/jobs/preflight/{probe_id}/sidecar-read",
            {"token": read_job["token"], "ok": ok},
        )["accepted"]

        write_job = post("/api/jobs/preflight/claim-sidecar-write")["job"]
        assert write_job and write_job["probe_id"] == probe_id
        Path(write_job["staging_path"]).parent.mkdir(parents=True, exist_ok=True)
        Path(write_job["staging_path"]).write_bytes(write_job["content"].encode())
        assert post(
            f"/api/jobs/preflight/{probe_id}/sidecar-write",
            {"token": write_job["token"], "ok": True},
        )["accepted"]

        snap = wait_decided(client, probe_id)
        assert snap["passed"] is True and snap["created"] is True
        # Forged token over HTTP is refused.
        forged = post(
            f"/api/jobs/preflight/{probe_id}/sidecar-write",
            {"token": "forged", "ok": True},
        )
        assert forged["accepted"] is False
        assert len(client.get("/api/runs").get_json()["runs"]) == 1
    finally:
        server.shutdown()
        server.server_close()
