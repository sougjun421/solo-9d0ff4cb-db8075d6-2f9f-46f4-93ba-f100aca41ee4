"""Simulated Job containers and their control-plane clients.

The drill runs the same worker code in two deployment modes:

* **compose** - ``producer`` and ``sidecar`` are separate services that talk to
  the Flask control plane over HTTP, write into the shared ``data`` volume and
  poll for work, mirroring a Job pod with two containers;
* **in-process** - the same loops run as daemon threads inside Flask, using a
  direct store client, so a plain ``flask run`` and the tests need no containers.

Both clients expose the same five operations, so the container logic is written
once:

    claim_main()                         -> job or None
    report_produced(run_id, token, sha, size)
    report_exit(run_id, token, exit_code)
    claim_upload()                       -> job or None
    report_upload_result(job, success, error)

Preflight ("验卷后启动") adds three probe operations:

    claim_probe(check_id)                -> probe job or None
    report_probe(probe, ok, error)

* producer: ``main-write``  - write the probe into the source directory;
* sidecar:  ``sidecar-read`` - read that probe back and compare the content;
            ``sidecar-write`` - write a separate probe into the upload staging
            directory (the control plane reads it back itself).

The probe files are named ``.probe-<token>`` and never participate in the
delivery: the producer output, staging upload and published file are untouched.

The producer generates the reconciliation file itself and writes it to the
attempt directory (the shared volume). The sidecar copies that file to the
local upload directory, streaming and verifying it, exactly like a real
uploader would.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Optional, Protocol

from .sample import render_reconciliation
from .state import RunStore, UploadJob

_CHUNK = 64 * 1024


def log(role: str, message: str) -> None:
    print(f"[{role}] {time.strftime('%H:%M:%S')} {message}", flush=True)


# ---------------------------------------------------------------------------
# Clients
# ---------------------------------------------------------------------------
class Client(Protocol):
    def claim_main(self) -> Optional[dict[str, Any]]: ...
    def report_produced(
        self, run_id: str, attempt_token: str, sha256: str, size: int
    ) -> dict[str, Any]: ...
    def report_exit(
        self, run_id: str, attempt_token: str, exit_code: int
    ) -> dict[str, Any]: ...
    def claim_upload(self) -> Optional[dict[str, Any]]: ...
    def report_upload_result(
        self, job: dict[str, Any], *, success: bool, error: Optional[str] = None
    ) -> dict[str, Any]: ...
    def claim_probe(self, check_id: str) -> Optional[dict[str, Any]]: ...
    def report_probe(
        self, probe: dict[str, Any], *, ok: bool, error: Optional[str] = None
    ) -> dict[str, Any]: ...


class StoreClient:
    """Direct client used by in-process workers and unit tests."""

    def __init__(self, store: RunStore, preflights=None):
        self.store = store
        self.preflights = preflights

    def claim_main(self) -> Optional[dict[str, Any]]:
        return self.store.claim_producer()

    def report_produced(
        self, run_id: str, attempt_token: str, sha256: str, size: int
    ) -> dict[str, Any]:
        return self.store.register_produced(
            run_id, attempt_token=attempt_token, sha256=sha256, size=size
        )

    def report_exit(
        self, run_id: str, attempt_token: str, exit_code: int
    ) -> dict[str, Any]:
        return self.store.main_exit(run_id, exit_code, attempt_token=attempt_token)

    def claim_upload(self) -> Optional[dict[str, Any]]:
        job = self.store.claim_sidecar()
        if job is None:
            return None
        return upload_job_to_dict(job)

    def report_upload_result(
        self, job: dict[str, Any], *, success: bool, error: Optional[str] = None
    ) -> dict[str, Any]:
        return self.store.complete_upload(
            _dict_to_job(job), success=success, error=error
        )

    # -- preflight probes ------------------------------------------------
    def claim_probe(self, check_id: str) -> Optional[dict[str, Any]]:
        if self.preflights is None:
            return None
        claim = {
            "main-write": self.preflights.claim_main_write,
            "sidecar-read": self.preflights.claim_sidecar_read,
            "sidecar-write": self.preflights.claim_sidecar_write,
        }.get(check_id)
        return claim() if claim else None

    def report_probe(
        self, probe: dict[str, Any], *, ok: bool, error: Optional[str] = None
    ) -> dict[str, Any]:
        if self.preflights is None:
            return {"accepted": False, "reason": "preflight disabled"}
        report = {
            "main-write": self.preflights.report_main_write,
            "sidecar-read": self.preflights.report_sidecar_read,
            "sidecar-write": self.preflights.report_sidecar_write,
        }.get(probe.get("check", ""))
        if report is None:
            return {"accepted": False, "reason": "unknown preflight check"}
        return report(
            str(probe["probe_id"]), str(probe.get("token", "")), ok=ok, error=error
        )


class ApiClient:
    """HTTP client used by the compose ``producer`` / ``sidecar`` services."""

    def __init__(
        self,
        base_url: str,
        *,
        token: str,
        timeout: float = 10.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    # -- plumbing --------------------------------------------------------
    def _request(
        self, method: str, path: str, payload: Optional[dict[str, Any]] = None
    ) -> dict[str, Any]:
        data = None
        headers = {"X-Drill-Worker": self.token, "Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            f"{self.base_url}{path}", data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = resp.read()
                return json.loads(body or b"{}")
        except urllib.error.HTTPError as exc:
            try:
                body = json.loads(exc.read() or b"{}")
            except (ValueError, OSError):
                body = {}
            body.setdefault("http_status", exc.code)
            return body
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            return {"accepted": False, "reason": f"control plane unreachable: {exc}"}

    def wait_ready(self, timeout: float = 120.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                    f"{self.base_url}/api/healthz", timeout=3.0
                ) as resp:
                    if resp.status == 200:
                        return True
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
                pass
            time.sleep(0.5)
        return False

    # -- contract --------------------------------------------------------
    def claim_main(self) -> Optional[dict[str, Any]]:
        return self._request("POST", "/api/jobs/claim-main").get("job")

    def report_produced(
        self, run_id: str, attempt_token: str, sha256: str, size: int
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/jobs/{run_id}/produced",
            {"attempt_token": attempt_token, "sha256": sha256, "size": size},
        )

    def report_exit(
        self, run_id: str, attempt_token: str, exit_code: int
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/jobs/{run_id}/exit",
            {"attempt_token": attempt_token, "exit_code": exit_code},
        )

    def claim_upload(self) -> Optional[dict[str, Any]]:
        return self._request("POST", "/api/jobs/claim-upload").get("job")

    def report_upload_result(
        self, job: dict[str, Any], *, success: bool, error: Optional[str] = None
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/jobs/{job['run_id']}/upload-result",
            {
                "attempt": job.get("attempt"),
                "attempt_token": job.get("attempt_token"),
                "upload_token": job.get("upload_token"),
                "source_path": job.get("source_path"),
                "staging_path": job.get("staging_path"),
                "expected_sha256": job.get("expected_sha256"),
                "expected_bytes": job.get("expected_bytes"),
                "success": success,
                "error": error,
            },
        )

    # -- preflight probes ------------------------------------------------
    def claim_probe(self, check_id: str) -> Optional[dict[str, Any]]:
        return self._request(
            "POST", f"/api/jobs/preflight/claim-{check_id}"
        ).get("job")

    def report_probe(
        self, probe: dict[str, Any], *, ok: bool, error: Optional[str] = None
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/jobs/preflight/{probe['probe_id']}/{probe['check']}",
            {"token": probe.get("token", ""), "ok": ok, "error": error},
        )


def upload_job_to_dict(job: UploadJob) -> dict[str, Any]:
    return {
        "run_id": job.run_id,
        "attempt": job.attempt,
        "attempt_token": job.attempt_token,
        "upload_token": job.upload_token,
        "source_path": job.source_path,
        "staging_path": job.staging_path,
        "expected_sha256": job.expected_sha256,
        "expected_bytes": job.expected_bytes,
        "simulate_failure": job.simulate_failure,
        "upload_delay": job.upload_delay,
    }


def _dict_to_job(job: dict[str, Any]) -> UploadJob:
    return UploadJob(
        run_id=str(job["run_id"]),
        attempt=int(job.get("attempt", -1)),
        attempt_token=str(job.get("attempt_token", "")),
        upload_token=str(job.get("upload_token", "")),
        source_path=str(job.get("source_path", "")),
        staging_path=str(job.get("staging_path", "")),
        expected_sha256=str(job.get("expected_sha256", "")),
        expected_bytes=int(job.get("expected_bytes", -1)),
        simulate_failure=bool(job.get("simulate_failure", False)),
        upload_delay=float(job.get("upload_delay", 0.0) or 0.0),
    )


# ---------------------------------------------------------------------------
# Container bodies
# ---------------------------------------------------------------------------
def write_file_atomically(path: str | os.PathLike[str], data: bytes) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.{os.getpid()}.{threading.get_ident()}.part")
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        tmp.replace(target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def producer_handle(client: Client, job: dict[str, Any], stop: threading.Event) -> None:
    """One main-container execution: generate, report, hold, exit."""
    run_id = job["run_id"]
    token = job["attempt_token"]
    attempt = int(job["attempt"])
    plan = job.get("plan") or {}
    filename = job["filename"]
    lines = int(job.get("lines", 0))
    log("producer", f"run {run_id} attempt {attempt}: generating {filename} ({lines} rows)")

    produce_delay = float(plan.get("produce_delay", 0) or 0)
    if produce_delay > 0:
        stop.wait(produce_delay)

    data = render_reconciliation(run_id=run_id, attempt=attempt, lines=lines)
    try:
        write_file_atomically(job["producer_path"], data)
    except OSError as exc:
        log("producer", f"run {run_id}: write failed: {exc}")
        client.report_exit(run_id, token, 1)
        return

    digest = hashlib.sha256(data).hexdigest()
    result = client.report_produced(run_id, token, digest, len(data))
    if not result.get("accepted"):
        log("producer", f"run {run_id}: produced report rejected: {result.get('reason')}")
        return
    log("producer", f"run {run_id}: wrote {len(data)} bytes sha256 {digest[:12]}...")

    main_delay = float(plan.get("main_delay", 0) or 0)
    if main_delay > 0:
        stop.wait(main_delay)
    exit_code = int(plan.get("main_exit_code", 0) or 0)
    result = client.report_exit(run_id, token, exit_code)
    log(
        "producer",
        f"run {run_id} attempt {attempt}: exited {exit_code} "
        f"({result.get('accepted') and 'accepted' or result.get('reason')})",
    )


def copy_and_verify(
    source: str, staging: str, expected_sha256: str, expected_bytes: int
) -> tuple[bool, str]:
    """Stream source -> staging, then verify what actually landed."""
    src = Path(source)
    dst = Path(staging)
    tmp = dst.with_name(f".{dst.name}.{os.getpid()}.{threading.get_ident()}.part")
    try:
        dst.parent.mkdir(parents=True, exist_ok=True)
        with open(src, "rb") as fsrc, open(tmp, "wb") as fdst:
            while True:
                chunk = fsrc.read(_CHUNK)
                if not chunk:
                    break
                fdst.write(chunk)
            fdst.flush()
            os.fsync(fdst.fileno())
        digest = hashlib.sha256()
        size = 0
        with open(tmp, "rb") as verify:
            while True:
                chunk = verify.read(_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
        if size != expected_bytes:
            tmp.unlink(missing_ok=True)
            return False, f"uploaded {size} bytes, expected {expected_bytes}"
        if digest.hexdigest() != expected_sha256:
            tmp.unlink(missing_ok=True)
            return False, "uploaded copy checksum mismatch"
        tmp.replace(dst)
        return True, f"uploaded {size} bytes to {dst}"
    except FileNotFoundError:
        return False, "produced file disappeared before the sidecar read it"
    except OSError as exc:
        tmp.unlink(missing_ok=True)
        return False, f"sidecar copy failed: {exc}"


def sidecar_handle(client: Client, job: dict[str, Any], stop: threading.Event) -> None:
    """One upload execution: wait out the throttle, copy, verify, report."""
    run_id = job["run_id"]
    delay = float(job.get("upload_delay", 0) or 0)
    if delay > 0:
        stop.wait(delay)

    if job.get("simulate_failure"):
        reason = "simulated sidecar upload failure"
        log("sidecar", f"run {run_id} attempt {job['attempt']}: injecting failure")
        result = client.report_upload_result(job, success=False, error=reason)
        log("sidecar", f"run {run_id}: failure reported ({result.get('reason')})")
        return

    ok, message = copy_and_verify(
        job["source_path"],
        job["staging_path"],
        job["expected_sha256"],
        int(job["expected_bytes"]),
    )
    result = client.report_upload_result(
        job, success=ok, error=None if ok else message
    )
    log(
        "sidecar",
        f"run {run_id} attempt {job['attempt']}: {message} "
        f"({result.get('accepted') and 'accepted' or result.get('reason')})",
    )


# ---------------------------------------------------------------------------
# Preflight probes ("验卷后启动")
# ---------------------------------------------------------------------------
def _probe_fault(probe: dict[str, Any]) -> Optional[str]:
    """Simulate a broken volume leg when fault injection is enabled."""
    fault = probe.get("fault")
    if fault not in ("fail", "hang"):
        return None
    if fault == "hang":
        # Stay silent until the control plane's deadline has long passed.
        remaining = float(probe.get("deadline_in_s", 0) or 0)
        time.sleep(max(0.0, remaining) + 1.0)
        return "silent past the deadline (fault injection)"
    return "forced failure (fault injection)"


def probe_handle(
    client: Client, check_id: str, probe: dict[str, Any], stop: threading.Event
) -> None:
    """Run one probe step and report it. Never raises past the worker loop."""
    fault = _probe_fault(probe)
    if fault is not None:
        log("probe", f"{check_id}: {fault}")
        client.report_probe(probe, ok=False, error=fault)
        return

    if check_id == "main-write":
        data = str(probe.get("content", "")).encode("utf-8")
        # The deadline may already have passed while a busy worker waited.
        if stop.is_set():
            return
        try:
            write_file_atomically(probe["path"], data)
        except OSError as exc:
            client.report_probe(probe, ok=False, error=f"write failed: {exc}")
            log("probe", f"main-write failed: {exc}")
            return
        client.report_probe(probe, ok=True)
        log("probe", f"main-write ok: {probe['size']} bytes into the source directory")
        return

    if check_id == "sidecar-read":
        try:
            with open(probe["source_path"], "rb") as fh:
                data = fh.read()
        except OSError as exc:
            client.report_probe(probe, ok=False, error=f"read failed: {exc}")
            log("probe", f"sidecar-read failed: {exc}")
            return
        if data != str(probe.get("content", "")).encode("utf-8"):
            client.report_probe(
                probe, ok=False, error="read-back content does not match this submission"
            )
            log("probe", "sidecar-read failed: content mismatch")
            return
        client.report_probe(probe, ok=True)
        log("probe", "sidecar-read ok: source-directory content matches")
        return

    if check_id == "sidecar-write":
        data = str(probe.get("content", "")).encode("utf-8")
        try:
            write_file_atomically(probe["staging_path"], data)
        except OSError as exc:
            client.report_probe(probe, ok=False, error=f"write failed: {exc}")
            log("probe", f"sidecar-write failed: {exc}")
            return
        client.report_probe(probe, ok=True)
        log("probe", "sidecar-write ok: probe staged for the control plane")
        return

    log("probe", f"unknown probe check {check_id}")


# ---------------------------------------------------------------------------
# Worker pools
# ---------------------------------------------------------------------------
def _loop(
    client: Client,
    role: str,
    claim,
    handle,
    stop: threading.Event,
    *,
    poll: float,
    max_concurrent: int,
    wake: threading.Event | None = None,
) -> None:
    slots = threading.Semaphore(max_concurrent)
    threads: list[threading.Thread] = []

    def run_one(job: dict[str, Any]) -> None:
        try:
            handle(client, job, stop)
        except Exception as exc:  # keep the worker alive whatever one job does
            log(role, f"job crashed: {type(exc).__name__}: {exc}")
        finally:
            slots.release()

    while not stop.is_set():
        if not slots.acquire(timeout=0.5):
            threads = [t for t in threads if t.is_alive()]
            continue
        try:
            job = claim()
        except Exception as exc:
            log(role, f"claim failed: {type(exc).__name__}: {exc}")
            job = None
        if job is None:
            slots.release()
            if wake is not None:
                # An operator action (create/retry/rerun) sets the event so a
                # fresh job is picked up immediately; otherwise poll.
                wake.wait(poll)
                wake.clear()
            else:
                stop.wait(poll)
            continue
        thread = threading.Thread(target=run_one, args=(job,), daemon=True)
        thread.start()
        threads.append(thread)
        threads = [t for t in threads if t.is_alive()]

    for thread in threads:
        thread.join(timeout=5)


def run_producer_loop(
    client: Client,
    stop: threading.Event,
    *,
    poll: float = 0.15,
    max_concurrent: int = 4,
    wake: threading.Event | None = None,
) -> None:
    _loop(
        client,
        "producer",
        lambda: client.claim_main(),
        lambda c, job, s: producer_handle(c, job, s),
        stop,
        poll=poll,
        max_concurrent=max_concurrent,
        wake=wake,
    )


def run_sidecar_loop(
    client: Client,
    stop: threading.Event,
    *,
    poll: float = 0.15,
    max_concurrent: int = 4,
    wake: threading.Event | None = None,
) -> None:
    _loop(
        client,
        "sidecar",
        lambda: client.claim_upload(),
        lambda c, job, s: sidecar_handle(c, job, s),
        stop,
        poll=poll,
        max_concurrent=max_concurrent,
        wake=wake,
    )


PRODUCER_PROBES = ("main-write",)
SIDECAR_PROBES = ("sidecar-read", "sidecar-write")


def run_probe_loop(
    client: Client,
    checks: tuple[str, ...],
    stop: threading.Event,
    *,
    poll: float = 0.15,
    max_concurrent: int = 4,
    wake: threading.Event | None = None,
) -> None:
    """Preflight probe loop; each ``checks`` entry is claimed independently."""

    def claim() -> Optional[tuple[str, dict[str, Any]]]:
        for check_id in checks:
            try:
                probe = client.claim_probe(check_id)
            except Exception as exc:  # noqa: BLE001 - keep probing the other checks
                log("probe", f"claim {check_id} failed: {type(exc).__name__}: {exc}")
                continue
            if probe is not None:
                return check_id, probe
        return None

    def handle(c: Client, item: tuple[str, dict[str, Any]], s: threading.Event) -> None:
        probe_handle(c, item[0], item[1], s)

    _loop(
        client,
        "probe",
        claim,
        handle,
        stop,
        poll=poll,
        max_concurrent=max_concurrent,
        wake=wake,
    )


class InProcessWorkers:
    """Producer + sidecar threads bound to one in-process store."""

    def __init__(
        self,
        store: RunStore,
        *,
        poll: float = 0.1,
        max_concurrent: int = 8,
        preflights=None,
    ):
        self.store = store
        self.preflights = preflights
        self.stop = threading.Event()
        self.wake_event = threading.Event()
        self.client = StoreClient(store, preflights)
        self._poll = poll
        self._max = max_concurrent
        self._threads: list[threading.Thread] = []

    def start(self) -> "InProcessWorkers":
        def thread(name: str, target, *args, **kwargs):
            return threading.Thread(
                target=target,
                args=args,
                kwargs={
                    "poll": self._poll,
                    "max_concurrent": self._max,
                    "wake": self.wake_event,
                    **kwargs,
                },
                name=name,
                daemon=True,
            )

        self._threads = [
            thread("drill-producer", run_producer_loop, self.client, self.stop),
            thread("drill-sidecar", run_sidecar_loop, self.client, self.stop),
            thread(
                "drill-producer-probes",
                run_probe_loop,
                self.client,
                PRODUCER_PROBES,
                self.stop,
            ),
            thread(
                "drill-sidecar-probes",
                run_probe_loop,
                self.client,
                SIDECAR_PROBES,
                self.stop,
            ),
        ]
        for thread_obj in self._threads:
            thread_obj.start()
        return self

    def wake(self) -> None:
        self.wake_event.set()

    def shutdown(self, timeout: float = 5.0) -> None:
        self.stop.set()
        self.wake_event.set()
        for thread in self._threads:
            thread.join(timeout=timeout)
