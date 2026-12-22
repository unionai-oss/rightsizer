"""Databricks outcome classifier, system-table importer, and Spark advisories (managed-ml.md §4).

System tables:
- ``system.compute.node_timeline`` (1-minute rows: ``cpu_user_percent``, ``cpu_system_percent``,
  ``mem_used_percent``, ``mem_swap_percent``, ``start_time``, ``end_time``, ``driver``, ``cluster_id``)
- ``system.compute.node_types`` (``node_type``, ``core_count``, ``memory_mb``, ``gpu_count``)
- ``system.lakeflow.job_run_timeline`` (run status, ``result_state``, ``termination_code``)

Per managed-ml.md §4 and SPEC §5.7, ``mem_used_percent`` includes JVM/OS page cache
(``AtMost``) AND is a 1-minute sample of undocumented kind (``AtLeast``) → **conflicting
bounds** ⇒ ``memory_peak = None`` (single-node memory sizing relies on self-report via
``python -m rightsizer.run -- CMD``). ``mem_used_percent`` still powers multi-node Spark
advisories (e.g. mean ``mem_used_percent < 30%`` over the last 5 runs).
"""

from __future__ import annotations

import datetime as _dt
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    extract_decision_id,
    find_shape,
    ingest_records,
    merge_catalog,
    parse_since,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.databricks._catalog import databricks_catalog
from rightsizer_runtime.wire import (
    Censor,
    Confidence,
    Measurement,
    OutcomeSource,
    ResourceSpec,
    RunRecord,
    RunStatus,
    Trust,
    utcnow,
)

NODE_TIMELINE_RESOLUTION_S = 60.0

_OOM_RE = re.compile(
    r"driver_out_of_memory|executor_out_of_memory|outofmemoryerror|out[- ]of[- ]memory|\boom\b|driver_not_responding",
    re.IGNORECASE,
)
_CUDA_OOM_RE = re.compile(r"cuda\s+out\s+of\s+memory|gpu\s+oom|cublas_status_alloc_failed", re.IGNORECASE)
_PREEMPT_RE = re.compile(r"spot|preempt|instance_pool_terminated|cloud_provider_shutdown", re.IGNORECASE)
_TIMEOUT_RE = re.compile(r"timedout|timed_out|timeout|max_run_time", re.IGNORECASE)


def classify_databricks_status(
    result_state: Optional[str],
    state_message: Optional[str] = None,
    termination_code: Optional[str] = None,
) -> Tuple[RunStatus, Confidence]:
    """Classify a Databricks job run terminal state (managed-ml.md §4)."""
    rs = (result_state or "").upper()
    msg = f"{state_message or ''} {termination_code or ''}"
    if rs == "SUCCESS":
        return RunStatus.SUCCEEDED, Confidence.OBSERVED
    if rs in ("CANCELED", "CANCELLED", "SKIPPED"):
        return RunStatus.UNKNOWN, Confidence.OBSERVED
    if rs == "TIMEDOUT" or _TIMEOUT_RE.search(msg):
        return RunStatus.TIMEOUT, Confidence.OBSERVED
    if _CUDA_OOM_RE.search(msg):
        return RunStatus.GPU_OOM, Confidence.INFERRED
    if _OOM_RE.search(msg):
        return RunStatus.OOM_KILLED, Confidence.INFERRED
    if _PREEMPT_RE.search(msg):
        return RunStatus.PREEMPTED, Confidence.INFERRED
    if rs in ("FAILED", "INTERNAL_ERROR", "MAXIMUM_CONCURRENT_RUNS_REACHED"):
        return RunStatus.FAILED, Confidence.OBSERVED
    return RunStatus.UNKNOWN, Confidence.INFERRED


def _parse_ts(val: Any) -> _dt.datetime:
    if isinstance(val, _dt.datetime):
        return val if val.tzinfo else val.replace(tzinfo=_dt.timezone.utc)
    if isinstance(val, (int, float)):
        # Epoch ms or s
        secs = val / 1000.0 if val > 1e11 else float(val)
        return _dt.datetime.fromtimestamp(secs, tz=_dt.timezone.utc)
    if isinstance(val, str) and val:
        s = val[:-1] + "+00:00" if val.endswith("Z") else val
        dt = _dt.datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=_dt.timezone.utc)
    return utcnow()


def spark_advisories(
    run_mem_means_pct: Sequence[float],
    *,
    min_runs: int = 5,
    low_mem_threshold_pct: float = 30.0,
) -> List[Dict[str, Any]]:
    """Emit multi-node Spark advisories from ``system.compute.node_timeline`` (managed-ml.md §4).

    Flags clusters whose mean ``mem_used_percent`` stayed below 30% across the
    last ``min_runs`` runs.
    """
    recent = [float(x) for x in run_mem_means_pct[-min_runs:] if x is not None]
    if len(recent) < min_runs:
        return []
    avg = sum(recent) / len(recent)
    if avg < low_mem_threshold_pct:
        return [
            {
                "kind": "spark_underutilized_memory",
                "severity": "info",
                "mean_mem_used_percent": round(avg, 2),
                "runs_evaluated": len(recent),
                "message": (
                    f"Spark cluster mean mem_used_percent was {avg:.1f}% over the last {len(recent)} runs "
                    f"(< {low_mem_threshold_pct:.0f}%); consider fewer workers or a smaller node_type_id."
                ),
            }
        ]
    return []


def record_from_databricks_run(
    run: Mapping[str, Any],
    *,
    workspace: str,
    run_as: str = "default",
    node_timeline_rows: Optional[Sequence[Mapping[str, Any]]] = None,
    cloud: Optional[str] = None,
    catalog: Optional[Sequence[Mapping[str, Any]]] = None,
) -> RunRecord:
    """Convert a Databricks job run + ``system.compute.node_timeline`` rows into a ``RunRecord``.

    Per managed-ml.md §4 and SPEC §5.7, ``mem_used_percent`` has conflicting
    bounds (host-level including OS page cache + unverified sample kind), so
    ``memory_peak`` is always ``None`` here; CPU utilization is emitted with
    ``Censor.AT_LEAST`` and ``resolution_s = 60.0``.
    """
    cat = list(catalog) if catalog is not None else databricks_catalog(cloud)
    cluster = run.get("new_cluster") or run.get("cluster_spec", {}).get("new_cluster") or {}
    node_type = str(run.get("node_type_id") or cluster.get("node_type_id") or "")
    shape = find_shape(cat, node_type) if node_type else None

    job_name = str(run.get("job_name") or run.get("run_name") or run.get("job_id") or "job")
    task_key = run.get("task_key")
    tenant = f"{sanitize_segment(workspace)}/{sanitize_segment(run_as)}"
    suffix_raw = f"job/{job_name}/{task_key}" if task_key else f"job/{job_name}"
    key = f"databricks://{tenant}/{sanitize_suffix(suffix_raw, 'job')}"

    state = run.get("state") if isinstance(run.get("state"), Mapping) else {}
    res_state = run.get("result_state") or state.get("result_state")
    state_msg = run.get("state_message") or state.get("state_message")
    term_code = run.get("termination_code")
    status, conf = classify_databricks_status(res_state, state_msg, term_code)

    start_ts = _parse_ts(run.get("start_time") or run.get("period_start_time"))
    end_raw = run.get("end_time") or run.get("period_end_time")
    duration_s = max(0.0, (_parse_ts(end_raw) - start_ts).total_seconds()) if end_raw is not None else None

    cpu_mean: Optional[Measurement] = None
    cpu_peak: Optional[Measurement] = None
    if node_timeline_rows and shape is not None:
        cpu_fracs: List[float] = []
        for row in node_timeline_rows:
            u = row.get("cpu_user_percent")
            s = row.get("cpu_system_percent")
            if u is None and s is None:
                continue
            pct = float(u or 0.0) + float(s or 0.0)
            cpu_fracs.append(max(0.0, min(1.0, pct / 100.0)))
        if cpu_fracs:
            vcpus = float(shape["cpu"]) / 1000.0
            cpu_mean = Measurement((sum(cpu_fracs) / len(cpu_fracs)) * vcpus, Censor.AT_LEAST, NODE_TIMELINE_RESOLUTION_S)
            cpu_peak = Measurement(max(cpu_fracs) * vcpus, Censor.AT_LEAST, NODE_TIMELINE_RESOLUTION_S)

    requested = ResourceSpec.from_dict(shape_to_prior_dict(shape)) if shape is not None else None
    inv_id = str(run.get("run_id") or f"{job_name}-{int(start_ts.timestamp())}")
    spark_env = cluster.get("spark_env_vars") if isinstance(cluster, Mapping) else None
    decision_id = (
        extract_decision_id(spark_env.get("RIGHTSIZER_DECISION"))
        if isinstance(spark_env, Mapping)
        else extract_decision_id(run.get("decision_id"))
    )

    return RunRecord(
        key=key,
        invocation_id=inv_id,
        attempt=int(run.get("attempt_number") or 0) + 1,
        decision_id=decision_id,
        started_at=start_ts,
        requested=requested,
        status=status,
        status_confidence=conf,
        memory_peak=None,  # SPEC §5.7: mem_used_percent has conflicting bounds -> rely on rightsizer.run self-report
        cpu_mean=cpu_mean,
        cpu_peak_window=cpu_peak,
        duration_s=duration_s,
        source=OutcomeSource.importer("databricks"),
        trust=Trust.VERIFIED,
    )


def import_databricks_runs(
    *,
    warehouse_id: Optional[str] = None,
    workspace: Optional[str] = None,
    run_as: str = "default",
    cloud: Optional[str] = None,
    since: str = "30d",
    engine: Any = None,
    store_uri: Optional[str] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
) -> Dict[str, int]:
    """Import completed Databricks job runs via ``databricks-sdk`` (and system tables when ``warehouse_id`` is set)."""
    try:
        from databricks.sdk import WorkspaceClient  # type: ignore[import-untyped]
    except ImportError as e:
        raise RuntimeError(
            "Databricks live import requires databricks-sdk: pip install 'rightsizer[databricks]'"
        ) from e

    w = WorkspaceClient()
    cutoff = utcnow() - parse_since(since)
    cutoff_ms = int(cutoff.timestamp() * 1000)
    cat = merge_catalog(databricks_catalog(cloud), extra_shapes or ())
    ws = workspace or (w.config.host or "default").replace("https://", "").replace("http://", "").strip("/") or "default"

    timeline_by_cluster: Dict[str, List[Dict[str, Any]]] = {}
    if warehouse_id:
        sql = (
            "SELECT cluster_id, cpu_user_percent, cpu_system_percent, mem_used_percent, start_time, end_time "
            "FROM system.compute.node_timeline "
            f"WHERE start_time >= TIMESTAMP '{cutoff.strftime('%Y-%m-%d %H:%M:%S')}'"
        )
        try:
            res = w.statement_execution.execute_statement(warehouse_id=warehouse_id, statement=sql, wait_timeout="30s")
            cols = [c.name for c in (res.manifest.schema.columns or [])] if res.manifest and res.manifest.schema else []
            for arr in (res.result.data_array or []) if res.result else []:
                row = dict(zip(cols, arr))
                cid = str(row.get("cluster_id") or "")
                if cid:
                    timeline_by_cluster.setdefault(cid, []).append(row)
        except Exception:
            pass

    records: List[RunRecord] = []
    for run in w.jobs.list_runs(completed_only=True, start_time_from=cutoff_ms):
        rdict = run.as_dict() if hasattr(run, "as_dict") else {}
        tasks = rdict.get("tasks")
        if isinstance(tasks, list) and tasks:
            for t in tasks:
                if not isinstance(t, Mapping):
                    continue
                merged = dict(rdict)
                merged.update(t)
                cid = (merged.get("cluster_instance") or {}).get("cluster_id") or ""
                records.append(
                    record_from_databricks_run(
                        merged,
                        workspace=ws,
                        run_as=run_as,
                        node_timeline_rows=timeline_by_cluster.get(str(cid)),
                        cloud=cloud,
                        catalog=cat,
                    )
                )
        else:
            cid = (rdict.get("cluster_instance") or {}).get("cluster_id") or ""
            records.append(
                record_from_databricks_run(
                    rdict,
                    workspace=ws,
                    run_as=run_as,
                    node_timeline_rows=timeline_by_cluster.get(str(cid)),
                    cloud=cloud,
                    catalog=cat,
                )
            )
    return ingest_records(records, engine=engine, store_uri=store_uri)
