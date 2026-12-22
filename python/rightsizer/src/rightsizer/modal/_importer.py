"""Modal history importer and importer-lag tracker (modal.md §5)."""

from __future__ import annotations

import datetime as _dt
from typing import Any, Dict, Iterable, List, Mapping, Optional

from rightsizer._managed import MIB, extract_decision_id, ingest_records

from ._catalog import modal_key, parse_modal_gpu

_LAST_IMPORT_AT: Optional[_dt.datetime] = None


def get_last_import_at() -> Optional[_dt.datetime]:
    return _LAST_IMPORT_AT


def set_last_import_at(ts: Optional[_dt.datetime]) -> None:
    global _LAST_IMPORT_AT
    _LAST_IMPORT_AT = ts


def _classify_modal_status(raw: str, exit_code: Optional[int], reason: Optional[str]) -> str:
    st = raw.strip().lower()
    hay = (reason or "").lower()
    if st in ("success", "succeeded", "completed"):
        return "succeeded"
    if "cuda out of memory" in hay:
        return "gpu_oom"
    if exit_code == 137 or "oom" in hay or "out of memory" in hay:
        return "oom_killed"
    if "timeout" in hay or st == "timeout":
        return "timeout"
    if "preempt" in hay:
        return "preempted"
    if st in ("failed", "error", "failure"):
        return "failed"
    return "unknown"


def import_modal_runs(
    runs: Iterable[Mapping[str, Any]],
    *,
    workspace: str = "default",
    environment: str = "main",
) -> List[Dict[str, Any]]:
    """Convert Modal task/billing records into ``RunRecord`` dicts."""
    out: List[Dict[str, Any]] = []
    for r in runs:
        app_name = str(r.get("app_name") or r.get("app") or "app")
        fn_name = str(r.get("function_name") or r.get("function") or "fn")
        req_dict: Dict[str, Any] = {}
        if r.get("cpu") is not None:
            cpu_raw = r["cpu"]
            if isinstance(cpu_raw, (list, tuple)):
                if cpu_raw:
                    req_dict["cpu"] = int(round(float(cpu_raw[0]) * 1000))
            else:
                req_dict["cpu"] = int(round(float(cpu_raw) * 1000))
        if r.get("memory_mib") is not None:
            req_dict["memory"] = int(r["memory_mib"]) * MIB
        elif r.get("memory") is not None:
            mem_raw = r["memory"]
            if isinstance(mem_raw, (list, tuple)):
                if mem_raw:
                    req_dict["memory"] = int(mem_raw[0]) * MIB
            else:
                req_dict["memory"] = int(mem_raw) * MIB
        accel, gcnt, _ = parse_modal_gpu(r.get("gpu"))
        if accel and gcnt > 0:
            req_dict["gpu"] = {"accel": accel, "count": gcnt}

        status = _classify_modal_status(str(r.get("status") or ""), r.get("exit_code"), r.get("reason"))
        mem_peak: Optional[Dict[str, Any]] = None
        if r.get("memory_peak_bytes") is not None:
            mem_peak = {"value": float(r["memory_peak_bytes"]), "censor": "exact", "resolution_s": float(r.get("resolution_s", 1.0))}
        elif r.get("memory_peak_mib") is not None:
            mem_peak = {"value": float(r["memory_peak_mib"]) * MIB, "censor": "exact", "resolution_s": float(r.get("resolution_s", 1.0))}

        cpu_mean = {"value": float(r["cpu_mean"]), "censor": "exact", "resolution_s": float(r.get("resolution_s", 1.0))} if r.get("cpu_mean") is not None else None
        gpu_mem = (
            {"value": float(r["gpu_memory_peak_bytes"]), "censor": "exact", "resolution_s": float(r.get("resolution_s", 1.0))}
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
                "key": modal_key(workspace, environment, app_name, fn_name),
                "invocation_id": str(r.get("task_id") or r.get("id") or f"{app_name}-{fn_name}-{len(out)}"),
                "attempt": int(r.get("attempt") or 1),
                "decision_id": extract_decision_id(r.get("decision_id")),
                "started_at": started_s,
                "requested": {"requests": req_dict, "limits": {}} if req_dict else None,
                "status": status,
                "status_confidence": "observed",
                "memory_peak": mem_peak,
                "cpu_mean": cpu_mean,
                "gpu_memory_peak": gpu_mem,
                "duration_s": dur,
                "source": {"kind": "importer", "platform": "modal"},
                "trust": "verified",
            }
        )
    if out:
        set_last_import_at(_dt.datetime.now(tz=_dt.timezone.utc))
    return out


def import_modal(
    runs: Optional[Iterable[Mapping[str, Any]]] = None,
    *,
    workspace: str = "default",
    environment: str = "main",
    engine: Any = None,
    store_uri: Optional[str] = None,
) -> Dict[str, int]:
    """Import Modal runs into the rightsizer history store."""
    recs = import_modal_runs(runs or (), workspace=workspace, environment=environment)
    return ingest_records(recs, engine=engine, store_uri=store_uri)
