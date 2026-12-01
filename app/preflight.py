"""Pre-start volume preflight ("验卷后启动").

The console can ask the control plane to *check the volumes before creating the
Job*. A submitted plan is held (no run exists yet) and two independent probe
legs run inside the same 10 s window:

* **source leg** - the main container writes a probe file into the source
  directory (``runs/<run_id>/attempt-1/``); the sidecar reads it back and
  compares it with the content generated at submission time;
* **staging leg** - the sidecar writes a separate probe file into the upload
  staging directory (``uploads/<run_id>/attempt-1/``); the control plane reads
  it back and compares it with the same submission content.

A leg that fails or never reports does not stop the other leg from being
checked. The run (Job) is created with the *submitted* plan only if all four
checks (write + read for each leg) succeed within the deadline. Otherwise no
run is created and the console shows the result per leg.

Late or duplicate reports can never create a second run or change a verdict
that has already been made: every submission has a unique probe id and probe
token, the manager records the first result per check, and once ``decided`` is
set every further report is dropped.

Probe files are deliberately named ``.probe-<token>`` and are never referenced
by the delivery path; they are not part of what gets published.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .state import RunStore, new_token, now_iso, safe_filename

DEFAULT_TIMEOUT_S = 10.0

# Check ids in display order.
CHECKS = ("main_write", "sidecar_read", "sidecar_write", "control_read")

CHECK_INFO = {
    "main_write": {
        "actor": "主容器",
        "leg": "source",
        "action": "写入源文件目录探测文件",
    },
    "sidecar_read": {
        "actor": "边车",
        "leg": "source",
        "action": "读回源文件目录探测文件",
    },
    "sidecar_write": {
        "actor": "边车",
        "leg": "staging",
        "action": "写入上传暂存目录探测文件",
    },
    "control_read": {
        "actor": "控制端",
        "leg": "staging",
        "action": "读回上传暂存目录探测文件",
    },
}

LEG_INFO = {
    "source": {"label": "源文件目录（主容器写 → 边车读回）"},
    "staging": {"label": "上传暂存目录（边车写 → 控制端读回）"},
}

# Fault injection knobs for tests: "check=fail" or "check=hang", comma
# separated, e.g. DRILL_PREFLIGHT_FAULT="sidecar_read=hang".
FAULT_TARGETS = frozenset(CHECKS)
FAULT_MODES = frozenset({"fail", "hang"})


def parse_faults(raw: str | None) -> dict[str, str]:
    faults: dict[str, str] = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        if "=" in part:
            name, mode = part.split("=", 1)
        elif ":" in part:
            name, mode = part.split(":", 1)
        else:
            continue
        name, mode = name.strip(), mode.strip().lower()
        if name in FAULT_TARGETS and mode in FAULT_MODES:
            faults[name] = mode
    return faults


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass
class ProbeCheck:
    name: str
    status: str = "pending"  # pending | ok | failed
    detail: str = ""
    at: Optional[str] = None

    def as_dict(self) -> dict[str, Any]:
        info = CHECK_INFO[self.name]
        return {
            "name": self.name,
            "leg": info["leg"],
            "actor": info["actor"],
            "action": info["action"],
            "status": self.status,
            "detail": self.detail,
            "at": self.at,
        }


@dataclass
class Preflight:
    probe_id: str
    run_id: str
    filename: str
    lines: int
    plan: dict[str, Any]
    token: str
    content: bytes
    source_path: str
    staging_path: str
    submitted_mono: float
    submitted_at: str
    deadline_mono: float
    timeout: float
    faults: dict[str, str] = field(default_factory=dict)
    checks: dict[str, ProbeCheck] = field(default_factory=dict)
    claimed: dict[str, bool] = field(default_factory=dict)
    decided: bool = False
    passed: bool = False
    created: bool = False
    decided_at: Optional[str] = None
    cleanup_at: Optional[float] = None
    failures: list[str] = field(default_factory=list)
    events: list[dict[str, str]] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    @property
    def content_sha256(self) -> str:
        return _digest(self.content)

    def log(self, kind: str, detail: str) -> None:
        self.events.append({"at": now_iso(), "kind": kind, "detail": detail})

    def elapsed(self) -> float:
        return max(0.0, time.monotonic() - self.submitted_mono)

    def as_dict(self) -> dict[str, Any]:
        now = time.monotonic()
        decided = self.decided
        verdict = "passed" if decided and self.passed else "failed" if decided else "checking"
        legs = []
        for leg_id in ("source", "staging"):
            members = [
                self.checks[name]
                for name in CHECKS
                if CHECK_INFO[name]["leg"] == leg_id
            ]
            statuses = [c.status for c in members]
            if all(s == "ok" for s in statuses):
                leg_status = "ok"
            elif any(s == "failed" for s in statuses):
                leg_status = "failed"
            else:
                leg_status = "pending"
            legs.append(
                {
                    "id": leg_id,
                    "label": LEG_INFO[leg_id]["label"],
                    "status": leg_status,
                    "checks": [c.as_dict() for c in members],
                }
            )
        return {
            "probe_id": self.probe_id,
            "run_id": self.run_id,
            "filename": self.filename,
            "lines": self.lines,
            "plan": dict(self.plan),
            "verdict": verdict,
            "passed": bool(decided and self.passed),
            "decided": decided,
            "created": self.created,
            "created_run_id": self.run_id if self.created else None,
            "timeout_s": self.timeout,
            "remaining_s": 0.0 if decided else max(0.0, self.deadline_mono - now),
            "elapsed_s": round(self.elapsed(), 3),
            "submitted_at": self.submitted_at,
            "decided_at": self.decided_at,
            "failures": list(self.failures),
            "legs": legs,
            "events": [dict(e) for e in self.events],
        }


class PreflightManager:
    """Owns pending preflights, the deadline monitor and run creation."""

    def __init__(
        self,
        store: RunStore,
        *,
        timeout: float = DEFAULT_TIMEOUT_S,
        faults: Optional[dict[str, str]] = None,
        wake: Optional[Callable[[], None]] = None,
        logger: Any = None,
        keep: int = 200,
    ):
        self.store = store
        self.timeout = max(0.05, float(timeout))
        self.faults = dict(faults or {})
        self._wake = wake
        self._logger = logger
        self._keep = keep
        self._items: dict[str, Preflight] = {}
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # -- lifecycle -------------------------------------------------------
    def start(self) -> "PreflightManager":
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._monitor, name="drill-preflight", daemon=True
            )
            self._thread.start()
        return self

    def shutdown(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def _wake_workers(self) -> None:
        if self._wake is not None:
            try:
                self._wake()
            except Exception:  # noqa: BLE001 - waking is best effort
                pass

    # -- submission / lookup --------------------------------------------
    def submit(
        self, *, filename: str, lines: int, plan: dict[str, Any]
    ) -> Preflight:
        probe_id = new_token()
        run_id = new_token()[:12]
        token = new_token()
        content = (
            f"drill-preflight probe_id={probe_id} token={token} "
            f"nonce={secrets.token_hex(16)}\n"
        ).encode("utf-8")
        source_path = self.store.runs_dir / run_id / "attempt-1" / f".probe-{token}"
        staging_path = self.store.uploads_dir / run_id / "attempt-1" / f".probe-{token}"
        source_path.parent.mkdir(parents=True, exist_ok=True)
        now = time.monotonic()
        pf = Preflight(
            probe_id=probe_id,
            run_id=run_id,
            filename=safe_filename(filename),
            lines=int(lines),
            plan=dict(plan),
            token=token,
            content=content,
            source_path=str(source_path),
            staging_path=str(staging_path),
            submitted_mono=now,
            submitted_at=now_iso(),
            deadline_mono=now + self.timeout,
            timeout=self.timeout,
            faults=dict(self.faults),
            checks={name: ProbeCheck(name) for name in CHECKS},
            claimed={name: False for name in CHECKS},
        )
        pf.log(
            "submitted",
            f"preflight accepted for {pf.filename} ({pf.lines} rows); "
            f"both legs must pass within {self.timeout:g}s before the job is created",
        )
        with self._lock:
            self._items[probe_id] = pf
            self._prune_locked()
        self._wake_workers()
        return pf

    def get(self, probe_id: str) -> Optional[Preflight]:
        with self._lock:
            return self._items.get(probe_id)

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._items.values())
        items.reverse()  # newest first
        out = []
        for pf in items:
            with pf.lock:
                out.append(pf.as_dict())
        return out

    def _prune_locked(self) -> None:
        if len(self._items) <= self._keep:
            return
        for probe_id in list(self._items):
            if len(self._items) <= self._keep:
                break
            if self._items[probe_id].decided:
                del self._items[probe_id]

    # -- worker claims ---------------------------------------------------
    def _claim(self, name: str) -> Optional[dict[str, Any]]:
        now = time.monotonic()
        with self._lock:
            for pf in list(self._items.values()):
                with pf.lock:
                    if pf.decided or pf.claimed.get(name):
                        continue
                    if now >= pf.deadline_mono:
                        continue
                    if not self._claimable_locked(pf, name):
                        continue
                    pf.claimed[name] = True
                    common = {
                        "probe_id": pf.probe_id,
                        # Route-style check id, matching the worker claim/report paths.
                        "check": name.replace("_", "-"),
                        "run_id": pf.run_id,
                        "token": pf.token,
                        "content": pf.content.decode("utf-8"),
                        "sha256": pf.content_sha256,
                        "size": len(pf.content),
                        "deadline_in_s": max(0.0, pf.deadline_mono - now),
                    }
                    if name == "main_write":
                        return {
                            **common,
                            "path": pf.source_path,
                            "fault": pf.faults.get("main_write"),
                        }
                    if name == "sidecar_read":
                        return {
                            **common,
                            "source_path": pf.source_path,
                            "fault": pf.faults.get("sidecar_read"),
                        }
                    if name == "sidecar_write":
                        return {
                            **common,
                            "staging_path": pf.staging_path,
                            "fault": pf.faults.get("sidecar_write"),
                        }
        return None

    def _claimable_locked(self, pf: Preflight, name: str) -> bool:
        if name == "sidecar_read":
            # Only ask the sidecar to read once the main container has either
            # written its probe or conclusively failed; otherwise the read
            # would race the write.
            return pf.checks["main_write"].status != "pending"
        return True

    def claim_main_write(self) -> Optional[dict[str, Any]]:
        return self._claim("main_write")

    def claim_sidecar_read(self) -> Optional[dict[str, Any]]:
        return self._claim("sidecar_read")

    def claim_sidecar_write(self) -> Optional[dict[str, Any]]:
        return self._claim("sidecar_write")

    # -- worker reports --------------------------------------------------
    def _resolve(
        self,
        probe_id: str,
        token: str,
        name: str,
        *,
        ok: bool,
        detail: str,
    ) -> dict[str, Any]:
        pf = self.get(probe_id)
        if pf is None:
            return {"accepted": False, "reason": "unknown preflight"}
        with pf.lock:
            if not token or not hmac.compare_digest(token, pf.token):
                return {"accepted": False, "reason": "stale probe token"}
            if pf.decided:
                pf.log(
                    "report-ignored",
                    f"late {name} report after the verdict ({'passed' if pf.passed else 'failed'}); ignored",
                )
                return {
                    "accepted": False,
                    "reason": "preflight already decided; report ignored",
                    "verdict": "passed" if pf.passed else "failed",
                }
            if time.monotonic() > pf.deadline_mono:
                self._decide_locked(pf, time.monotonic(), at_deadline=True)
                pf.log("report-ignored", f"late {name} report after the deadline; ignored")
                return {
                    "accepted": False,
                    "reason": "deadline passed; report ignored",
                    "verdict": "passed" if pf.passed else "failed",
                }
            check = pf.checks[name]
            if check.status != "pending":
                pf.log("report-ignored", f"duplicate {name} report; ignored")
                return {"accepted": False, "reason": "duplicate report; ignored"}
            check.status = "ok" if ok else "failed"
            check.detail = detail
            check.at = now_iso()
            pf.log(
                f"{name}-{'ok' if ok else 'failed'}",
                detail,
            )
            if name == "sidecar_write" and not ok:
                # Without a staged probe there is nothing for the control plane
                # to read back; resolve that check now so the verdict does not
                # wait for the deadline.
                control = pf.checks["control_read"]
                if control.status == "pending":
                    control.status = "failed"
                    control.detail = "no staged probe to read back (sidecar write failed)"
                    control.at = now_iso()
            self._maybe_decide_locked(pf, time.monotonic())
            return {
                "accepted": True,
                "verdict": "passed" if pf.passed else "failed" if pf.decided else "checking",
                "created": pf.created,
            }

    def report_main_write(
        self,
        probe_id: str,
        token: str,
        *,
        ok: bool,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        detail = (
            "probe written to the source directory"
            if ok
            else f"write failed: {error or 'unknown error'}"
        )
        return self._resolve(probe_id, token, "main_write", ok=ok, detail=detail)

    def report_sidecar_read(
        self,
        probe_id: str,
        token: str,
        *,
        ok: bool,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        detail = (
            "read back from the source directory; content matches this submission"
            if ok
            else f"read-back failed: {error or 'content mismatch'}"
        )
        return self._resolve(probe_id, token, "sidecar_read", ok=ok, detail=detail)

    def report_sidecar_write(
        self,
        probe_id: str,
        token: str,
        *,
        ok: bool,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        detail = (
            "probe written to the upload staging directory"
            if ok
            else f"write failed: {error or 'unknown error'}"
        )
        return self._resolve(probe_id, token, "sidecar_write", ok=ok, detail=detail)

    # -- control-side read-back + deadline -------------------------------
    def _poll_control_read_locked(self, pf: Preflight) -> None:
        check = pf.checks["control_read"]
        if check.status != "pending" or pf.decided:
            return
        write = pf.checks["sidecar_write"]
        if write.status == "pending":
            # The control plane reads back what the sidecar reported writing;
            # nothing is there to check until the write step has a verdict.
            return
        if write.status == "failed":
            # Kept for safety; a failed write normally resolves this in
            # ``_resolve`` so the verdict does not wait for the deadline.
            check.status = "failed"
            check.detail = "no staged probe to read back (sidecar write failed)"
            check.at = now_iso()
            pf.log("control_read-failed", check.detail)
            return
        fault = pf.faults.get("control_read")
        if fault == "hang":
            return  # simulate a control plane that never reads the staging dir
        from pathlib import Path

        staged = Path(pf.staging_path)
        try:
            data = staged.read_bytes()
        except FileNotFoundError:
            return
        except OSError as exc:
            check.status = "failed"
            check.detail = f"read-back failed: {exc}"
            check.at = now_iso()
            pf.log("control_read-failed", check.detail)
            return
        if fault == "fail":
            check.status = "failed"
            check.detail = "read-back failed: forced mismatch (fault injection)"
            check.at = now_iso()
            pf.log("control_read-failed", check.detail)
            return
        if data != pf.content:
            check.status = "failed"
            check.detail = "read-back failed: content does not match this submission"
        else:
            check.status = "ok"
            check.detail = "read back from the staging directory; content matches this submission"
        check.at = now_iso()
        pf.log(f"control_read-{check.status}", check.detail)

    def tick(self) -> None:
        now = time.monotonic()
        with self._lock:
            items = list(self._items.values())
        for pf in items:
            with pf.lock:
                if pf.cleanup_at is not None and now >= pf.cleanup_at:
                    pf.cleanup_at = None
                    self._cleanup_probe_files(pf)
                if pf.decided:
                    continue
                self._poll_control_read_locked(pf)
                if now > pf.deadline_mono:
                    self._decide_locked(pf, now, at_deadline=True)
                else:
                    self._maybe_decide_locked(pf, now)

    def _monitor(self) -> None:
        while not self._stop.wait(0.05):
            try:
                self.tick()
            except Exception as exc:  # noqa: BLE001 - a bad probe must not kill the monitor
                if self._logger is not None:
                    self._logger.exception("preflight monitor error: %s", exc)

    # -- verdict ---------------------------------------------------------
    def _maybe_decide_locked(self, pf: Preflight, now: float) -> None:
        if pf.decided:
            return
        statuses = {name: pf.checks[name].status for name in CHECKS}
        if all(s == "ok" for s in statuses.values()):
            if now <= pf.deadline_mono:
                self._decide_locked(pf, now, passed=True)
            else:
                # Everything succeeded, but only after the window closed: the
                # job is not created (the deadline is part of the contract).
                self._decide_locked(pf, now, at_deadline=True)
            return
        if any(s == "failed" for s in statuses.values()) and all(
            s != "pending" for s in statuses.values()
        ):
            self._decide_locked(pf, now, passed=False)

    def _decide_locked(
        self,
        pf: Preflight,
        now: float,
        *,
        at_deadline: bool = False,
        passed: Optional[bool] = None,
    ) -> None:
        if pf.decided:
            return
        if at_deadline:
            for name in CHECKS:
                check = pf.checks[name]
                if check.status == "pending":
                    check.status = "failed"
                    check.detail = "no report before the deadline"
                    check.at = now_iso()
                    pf.log(f"{name}-missing", check.detail)
        pf.decided = True
        pf.decided_at = now_iso()
        ok = all(pf.checks[name].status == "ok" for name in CHECKS)
        within = now <= pf.deadline_mono
        # ``passed`` is supplied by the caller when the verdict was reached by
        # a complete check set (the only path that can create a job).
        pf.passed = bool(passed) if passed is not None else (ok and within)
        if pf.passed:
            pf.log("verdict", "both legs passed; creating the job with the submitted plan")
            try:
                self.store.create_run(
                    filename=pf.filename,
                    lines=pf.lines,
                    plan=dict(pf.plan),
                    run_id=pf.run_id,
                    note=(
                        f"created after volume preflight {pf.probe_id} passed "
                        f"in {pf.elapsed():.2f}s (4/4 checks within {pf.timeout:g}s)"
                    ),
                )
                pf.created = True
                pf.log("job-created", f"job {pf.run_id} created with the submitted parameters")
            except ValueError as exc:
                # Never create a second run for the same submission.
                pf.passed = False
                pf.created = False
                pf.failures.append(f"job creation failed: {exc}")
                pf.log("job-create-failed", pf.failures[-1])
        else:
            pf.failures = []
            for name in CHECKS:
                check = pf.checks[name]
                if check.status != "ok":
                    info = CHECK_INFO[name]
                    pf.failures.append(f"{info['leg']}/{name}: {check.detail or 'failed'}")
            if ok and not within:
                pf.failures.append(
                    f"all checks passed only after the {pf.timeout:g}s deadline"
                )
            pf.log(
                "verdict",
                "preflight failed; this submission does not create a job ("
                + "; ".join(pf.failures)
                + ")",
            )
        self._cleanup_probe_files(pf)
        # The producer/sidecar may still be starting a probe step it claimed a
        # moment before the verdict; remove the files again a little later.
        pf.cleanup_at = time.monotonic() + 2.0
        self._wake_workers()

    def _cleanup_probe_files(self, pf: Preflight) -> None:
        """Remove the probe artifacts; they never join the delivered file set."""
        from pathlib import Path

        for path_str in (pf.source_path, pf.staging_path):
            path = Path(path_str)
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass
            if not pf.created:
                # A failed submission leaves no half-made job directories.
                try:
                    path.parent.rmdir()
                except OSError:
                    pass
        if not pf.created:
            for parent in (
                self.store.runs_dir / pf.run_id,
                self.store.uploads_dir / pf.run_id,
            ):
                try:
                    parent.rmdir()
                except OSError:
                    pass
