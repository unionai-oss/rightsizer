"""Native dstack metrics & run history importer (launchers.md §2.3).

Uses ``memory_working_set_bytes`` (``censor="exact"``, ``resolution_s=10.0``,
``trust="verified"``) and classifies OOM from exit codes ``-9`` / ``137`` / ``-1``
plus termination reason or working-set proximity (>= 90% of requested memory).
"""

from __future__ import annotations

import datetime as _dt
import json
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

GIB = 1 << 30
DECISION_ENV = "RIGHTSIZER_DECISION"


def _sanitize_seg(raw: str, fallback: str) -> str:
    clean = "".join(c if (c.isalnum() or c in "._@+=,-") else "-" for c in raw.strip())[:120]
    return fallback if clean in ("", ".", "..") else clean


def _sanitize_suffix(raw: str, fallback: str = "run") -> str:
    parts = []
    for seg in raw.split("/"):
        clean = "".join(c for c in seg if not c.isspace() and ord(c) >= 32)
        if clean and clean not in (".", ".."):
            parts.append(clean)
    return "/".join(parts)[:500] if parts else fallback


def _extract_decision_id(env: Any, fallback: Any) -> Optional[str]:
    raw: Any = None
    if isinstance(env, Mapping):
        raw = env.get(DECISION_ENV)
    elif isinstance(env, (list, tuple)):
        for item in env:
            if isinstance(item, str) and item.startswith(f"{DECISION_ENV}="):
                raw = item.split("=", 1)[1]
                break
    if not raw:
        raw = fallback
    if not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s:
        return None
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, Mapping) and obj.get("decision_id"):
                return str(obj["decision_id"])
        except Exception:
            return None
    return s


def classify_dstack_termination(
    *,
    status: str = "",
    exit_code: Optional[int] = None,
    termination_reason: Optional[str] = None,
    working_set_bytes: Optional[float] = None,
    requested_mem_bytes: Optional[float] = None,
) -> Tuple[str, str]:
    """Map dstack job termination + working set to ``(RunStatus, Confidence)``."""
    st = status.strip().lower()
    reason = (termination_reason or "").lower()
    if st in ("done", "succeeded", "completed"):
        return ("succeeded", "observed")
    if "cuda out of memory" in reason or "gpu_oom" in reason:
        return ("gpu_oom", "observed")
    if "oom" in reason or "out of memory" in reason:
        return ("oom_killed", "observed")
    # Exit codes -9, 137, -1 combined with high working-set usage indicate OOM (launchers.md §2.3).
    if exit_code in (-9, 137, -1):
        if working_set_bytes is not None and requested_mem_bytes and requested_mem_bytes > 0:
            if working_set_bytes >= 0.90 * requested_mem_bytes:
                return ("oom_killed", "observed")
        if exit_code in (-9, 137):
            return ("oom_killed", "inferred")
    if "timeout" in reason or "max_duration" in reason:
        return ("timeout", "observed")
    if "interrupted" in reason or "preempt" in reason or "spot" in reason:
        return ("preempted", "observed")
    if st in ("aborted", "terminated", "stopped"):
        return ("unknown", "inferred")
    if st == "failed":
        return ("failed", "observed")
    return ("unknown", "inferred")


def import_dstack_runs(
    runs: Iterable[Mapping[str, Any]],
    *,
    project: str = "default",
    user: str = "default",
) -> List[Dict[str, Any]]:
    """Convert dstack run payloads + 10s metrics into ``RunRecord`` dicts."""
    out: List[Dict[str, Any]] = []
    for r in runs:
        proj = str(r.get("project") or project)
        usr = str(r.get("user") or user)
        name = str(r.get("run_name") or r.get("name") or "run")
        env = r.get("env")
        decision_id = _extract_decision_id(env, r.get("decision_id"))

        req_cpu = r.get("cpu")
        req_mem_bytes: Optional[int] = None
        if r.get("memory_bytes") is not None:
            req_mem_bytes = int(r["memory_bytes"])
        elif r.get("memory_gib") is not None:
            req_mem_bytes = int(round(float(r["memory_gib"]) * GIB))

        req_dict: Dict[str, Any] = {}
        if req_cpu is not None:
            req_dict["cpu"] = int(round(float(req_cpu) * 1000))
        if req_mem_bytes is not None:
            req_dict["memory"] = req_mem_bytes
        if r.get("gpu") is not None:
            from ._plugin import _parse_dstack_gpu

            gpu_spec, _ = _parse_dstack_gpu(r.get("gpu"))
            if gpu_spec is not None:
                req_dict["gpu"] = gpu_spec

        ws_peak = r.get("memory_working_set_bytes")
        status, confidence = classify_dstack_termination(
            status=str(r.get("status") or ""),
            exit_code=r.get("exit_code"),
            termination_reason=r.get("termination_reason"),
            working_set_bytes=float(ws_peak) if ws_peak is not None else None,
            requested_mem_bytes=float(req_mem_bytes) if req_mem_bytes is not None else None,
        )

        mem_peak = (
            {"value": float(ws_peak), "censor": "exact", "resolution_s": float(r.get("resolution_s", 10.0))}
            if ws_peak is not None
            else None
        )
        cpu_mean = (
            {"value": float(r["cpu_mean"]), "censor": "exact", "resolution_s": float(r.get("resolution_s", 10.0))}
            if r.get("cpu_mean") is not None
            else None
        )
        gpu_mem = (
            {"value": float(r["gpu_memory_peak_bytes"]), "censor": "exact", "resolution_s": float(r.get("resolution_s", 10.0))}
            if r.get("gpu_memory_peak_bytes") is not None
            else None
        )

        started = r.get("started_at")
        if isinstance(started, _dt.datetime):
            dt = started if started.tzinfo else started.replace(tzinfo=_dt.timezone.utc)
            started_s = dt.astimezone(_dt.timezone.utc).isoformat().replace("+00:00", "Z")
        elif isinstance(started, str) and started:
            started_s = started
        else:
            started_s = _dt.datetime.now(tz=_dt.timezone.utc).isoformat().replace("+00:00", "Z")
        dur = max(0.0, float(r["duration_s"])) if r.get("duration_s") is not None else None
        out.append(
            {
                "v": 1,
                "key": f"dstack://{_sanitize_seg(proj, 'default')}/{_sanitize_seg(usr, 'default')}/{_sanitize_suffix(name, 'run')}",
                "invocation_id": str(r.get("id") or r.get("job_id") or f"{name}-{len(out)}"),
                "attempt": int(r.get("attempt") or 1),
                "decision_id": decision_id,
                "started_at": started_s,
                "requested": {"requests": req_dict, "limits": {}} if req_dict else None,
                "status": status,
                "status_confidence": confidence,
                "memory_peak": mem_peak,
                "cpu_mean": cpu_mean,
                "gpu_memory_peak": gpu_mem,
                "duration_s": dur,
                "source": {"kind": "importer", "platform": "dstack"},
                "trust": "verified",
            }
        )
    return out
