"""Azure Machine Learning outcome classifier and Azure Monitor importer (managed-ml.md §3.3).

Azure Monitor ``Microsoft.MachineLearningServices/workspaces`` metrics at ``PT1M``:
- ``GpuMemoryUtilizationMegabytes`` split by ``DeviceId`` → busiest device's max,
  ``Censor.AT_LEAST`` with ``resolution_s = 60.0`` (unverified sample kind).
- ``CpuMemoryUtilizationMegabytes`` is node-level (includes non-job processes = ``AtMost``)
  AND has an unverified sample kind (``AtLeast``) → **conflicting bounds** ⇒
  ``memory_peak = None`` per SPEC §5.7 unless explicitly marked container-scoped
  (fast path: ``python -m rightsizer.run -- CMD``).
"""

from __future__ import annotations

import datetime as _dt
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    MIB,
    extract_decision_id,
    find_shape,
    ingest_records,
    merge_catalog,
    parse_since,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.azureml._catalog import azureml_catalog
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

AZURE_MONITOR_RESOLUTION_S = 60.0

_OOM_RE = re.compile(r"out[- ]of[- ]memory|\boomkilled\b|\boom\b|exit\s+code[:\s]*137|\bkilled\b", re.IGNORECASE)
_CUDA_OOM_RE = re.compile(r"cuda\s+out\s+of\s+memory|cublas_status_alloc_failed|gpu\s+oom", re.IGNORECASE)
_PREEMPT_RE = re.compile(r"preempt|low[- ]priority|spot\s+eviction", re.IGNORECASE)
_TIMEOUT_RE = re.compile(r"timed?\s*out|max\s+run\s+duration|timeout", re.IGNORECASE)


def classify_azureml_status(
    status: str,
    error_message: Optional[str] = None,
    exit_code: Optional[int] = None,
) -> Tuple[RunStatus, Confidence]:
    """Classify an Azure ML job terminal status (managed-ml.md §3.3)."""
    st = (status or "").strip().lower()
    msg = error_message or ""
    if st in ("completed", "succeeded"):
        return RunStatus.SUCCEEDED, Confidence.OBSERVED
    if st in ("canceled", "cancelled", "cancelrequested"):
        return RunStatus.UNKNOWN, Confidence.OBSERVED
    if _TIMEOUT_RE.search(msg):
        return RunStatus.TIMEOUT, Confidence.INFERRED
    if _CUDA_OOM_RE.search(msg):
        return RunStatus.GPU_OOM, Confidence.INFERRED
    if exit_code == 137 or _OOM_RE.search(msg):
        return RunStatus.OOM_KILLED, Confidence.INFERRED
    if _PREEMPT_RE.search(msg):
        return RunStatus.PREEMPTED, Confidence.INFERRED
    if st == "failed":
        return RunStatus.FAILED, Confidence.OBSERVED
    return RunStatus.UNKNOWN, Confidence.INFERRED


def _parse_ts(val: Any) -> _dt.datetime:
    if isinstance(val, _dt.datetime):
        return val if val.tzinfo else val.replace(tzinfo=_dt.timezone.utc)
    if isinstance(val, str) and val:
        s = val[:-1] + "+00:00" if val.endswith("Z") else val
        dt = _dt.datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=_dt.timezone.utc)
    return utcnow()


def record_from_azureml_job(
    job: Mapping[str, Any],
    *,
    subscription: str,
    workspace: str,
    principal: str = "default",
    cpu_mem_mb_samples: Optional[Sequence[float]] = None,
    cpu_mem_container_scoped: bool = False,
    cpu_util_pct_samples: Optional[Sequence[float]] = None,
    gpu_mem_mb_by_device: Optional[Mapping[str, Sequence[float]]] = None,
    gpu_util_pct_by_device: Optional[Mapping[str, Sequence[float]]] = None,
    catalog: Optional[Sequence[Mapping[str, Any]]] = None,
) -> RunRecord:
    """Convert an Azure ML job dict + Azure Monitor PT1M series into a ``RunRecord``.

    Per managed-ml.md §3.3 and SPEC §5.7, ``CpuMemoryUtilizationMegabytes`` is
    node-level and has an unverified sample kind (conflicting ``AtMost`` +
    ``AtLeast`` bounds), so ``memory_peak`` is omitted (``None``) unless
    ``cpu_mem_container_scoped=True`` is explicitly asserted by the caller.
    """
    cat = list(catalog) if catalog is not None else azureml_catalog()
    resources = job.get("resources") or {}
    instance_type = resources.get("instance_type") if isinstance(resources, Mapping) else None
    shape = find_shape(cat, str(instance_type)) if instance_type else None

    job_type = str(job.get("type") or "command")
    exp = str(job.get("experiment_name") or job.get("display_name") or job.get("name") or "job")
    tenant = f"{sanitize_segment(subscription)}/{sanitize_segment(workspace)}/{sanitize_segment(principal)}"
    suffix = sanitize_suffix(f"{job_type}/{exp}", "command")
    key = f"azure://{tenant}/{suffix}"

    err = job.get("error")
    err_msg = err.get("message") if isinstance(err, Mapping) else (str(err) if err else None)
    status, conf = classify_azureml_status(str(job.get("status") or ""), err_msg, job.get("exit_code"))

    start_ts = _parse_ts(job.get("start_time") or job.get("creation_time"))
    end_raw = job.get("end_time")
    duration_s = max(0.0, (_parse_ts(end_raw) - start_ts).total_seconds()) if end_raw is not None else None

    # SPEC §5.7: conflicting bounds -> None unless container-scoped.
    mem_peak: Optional[Measurement] = None
    if cpu_mem_container_scoped and cpu_mem_mb_samples:
        vals = [float(v) for v in cpu_mem_mb_samples if v is not None]
        if vals:
            mem_peak = Measurement(max(vals) * MIB, Censor.AT_LEAST, AZURE_MONITOR_RESOLUTION_S)

    cpu_mean: Optional[Measurement] = None
    cpu_peak: Optional[Measurement] = None
    if cpu_util_pct_samples and shape is not None:
        vals = [float(v) for v in cpu_util_pct_samples if v is not None]
        if vals:
            scale = 1.0 if max(vals) <= 1.0 else 0.01
            fracs = [max(0.0, min(1.0, v * scale)) for v in vals]
            vcpus = float(shape["cpu"]) / 1000.0
            cpu_mean = Measurement((sum(fracs) / len(fracs)) * vcpus, Censor.AT_LEAST, AZURE_MONITOR_RESOLUTION_S)
            cpu_peak = Measurement(max(fracs) * vcpus, Censor.AT_LEAST, AZURE_MONITOR_RESOLUTION_S)

    # GpuMemoryUtilizationMegabytes split by DeviceId -> busiest device max, AtLeast.
    gpu_mem_peak: Optional[Measurement] = None
    if gpu_mem_mb_by_device:
        device_peaks = [
            max(float(v) for v in series if v is not None)
            for series in gpu_mem_mb_by_device.values()
            if any(v is not None for v in series)
        ]
        if device_peaks:
            gpu_mem_peak = Measurement(max(device_peaks) * MIB, Censor.AT_LEAST, AZURE_MONITOR_RESOLUTION_S)

    gpu_util_mean: Optional[float] = None
    if gpu_util_pct_by_device:
        all_vals = [float(v) for series in gpu_util_pct_by_device.values() for v in series if v is not None]
        if all_vals:
            scale = 1.0 if max(all_vals) <= 1.0 else 0.01
            gpu_util_mean = max(0.0, min(1.0, (sum(all_vals) / len(all_vals)) * scale))

    requested = ResourceSpec.from_dict(shape_to_prior_dict(shape)) if shape is not None else None
    inv_id = str(job.get("name") or exp)
    env_vars = job.get("environment_variables")
    decision_id = (
        extract_decision_id(env_vars.get("RIGHTSIZER_DECISION"))
        if isinstance(env_vars, Mapping)
        else extract_decision_id(job.get("decision_id"))
    )

    return RunRecord(
        key=key,
        invocation_id=inv_id,
        attempt=1,
        decision_id=decision_id,
        started_at=start_ts,
        requested=requested,
        status=status,
        status_confidence=conf,
        memory_peak=mem_peak,
        cpu_mean=cpu_mean,
        cpu_peak_window=cpu_peak,
        gpu_memory_peak=gpu_mem_peak,
        gpu_util_mean=gpu_util_mean,
        duration_s=duration_s,
        source=OutcomeSource.importer("azure"),
        trust=Trust.VERIFIED,
    )


def _open_azure_metrics_client(cred: Any, ml: Any, workspace: str, location: Optional[str]) -> Tuple[str, Any, Any]:
    """Open Azure Monitor metrics client, preferring ``azure-monitor-querymetrics`` (>=1.0)
    with fallback to legacy ``azure-monitor-query`` (<2.0)."""
    try:
        from azure.monitor.querymetrics import MetricAggregationType, MetricsClient  # type: ignore[import-untyped]

        loc = location
        if not loc:
            try:
                loc = getattr(ml.workspaces.get(workspace), "location", None)
            except Exception:
                loc = None
        endpoint = f"https://{(loc or 'eastus').replace(' ', '').lower()}.metrics.monitor.azure.com"
        return "querymetrics", MetricsClient(endpoint, cred), MetricAggregationType
    except ImportError:
        pass
    try:
        from azure.monitor.query import MetricAggregationType, MetricsQueryClient  # type: ignore[import-untyped]

        return "legacy", MetricsQueryClient(cred), MetricAggregationType
    except ImportError as e:
        raise RuntimeError(
            "Azure ML live import requires azure-monitor-querymetrics>=1.0 (or legacy azure-monitor-query<2): "
            "pip install 'rightsizer[azureml]'"
        ) from e


def _query_azure_metrics(
    client_kind: str,
    mon: Any,
    agg_enum: Any,
    ws_uri: str,
    metric_names: Sequence[str],
    timespan: Tuple[_dt.datetime, _dt.datetime],
    odata_filter: str,
) -> List[Any]:
    if client_kind == "querymetrics":
        results = mon.query_resources(
            resource_ids=[ws_uri],
            metric_namespace="Microsoft.MachineLearningServices/workspaces",
            metric_names=list(metric_names),
            timespan=timespan,
            granularity=_dt.timedelta(minutes=1),
            aggregations=[agg_enum.MAXIMUM],
            filter=odata_filter,
        )
        metrics: List[Any] = []
        for res in results or ():
            metrics.extend(getattr(res, "metrics", ()) or ())
        return metrics
    resp = mon.query_resource(
        ws_uri,
        metric_names=list(metric_names),
        timespan=timespan,
        granularity=_dt.timedelta(minutes=1),
        aggregations=[agg_enum.MAXIMUM],
        filter=odata_filter,
    )
    return list(getattr(resp, "metrics", ()) or ())


def import_azureml_jobs(
    *,
    subscription: str,
    resource_group: str,
    workspace: str,
    location: Optional[str] = None,
    since: str = "30d",
    principal: str = "default",
    engine: Any = None,
    store_uri: Optional[str] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
) -> Dict[str, int]:
    """Import completed Azure ML jobs + Azure Monitor PT1M metrics into history."""
    try:
        from azure.ai.ml import MLClient  # type: ignore[import-untyped]
        from azure.identity import DefaultAzureCredential  # type: ignore[import-untyped]
    except ImportError as e:
        raise RuntimeError(
            "Azure ML live import requires azure-ai-ml, azure-identity, and azure-monitor-querymetrics: "
            "pip install 'rightsizer[azureml]'"
        ) from e

    cred = DefaultAzureCredential()
    ml = MLClient(cred, subscription, resource_group, workspace)
    client_kind, mon, agg_enum = _open_azure_metrics_client(cred, ml, workspace, location)
    ws_uri = (
        f"/subscriptions/{subscription}/resourceGroups/{resource_group}"
        f"/providers/Microsoft.MachineLearningServices/workspaces/{workspace}"
    )

    cutoff = utcnow() - parse_since(since)
    cat = merge_catalog(azureml_catalog(), extra_shapes or ())
    records: List[RunRecord] = []

    for job in ml.jobs.list():
        status_str = getattr(job, "status", "") or ""
        if status_str.lower() in ("queued", "starting", "preparing", "running", "notstarted"):
            continue
        ctx = getattr(job, "creation_context", None)
        start_ts = _parse_ts(getattr(ctx, "created_at", None))
        if start_ts < cutoff:
            continue
        end_ts = _parse_ts(getattr(ctx, "last_modified_at", None)) if getattr(ctx, "last_modified_at", None) else utcnow()
        timespan = (start_ts - _dt.timedelta(minutes=1), end_ts + _dt.timedelta(minutes=2))

        gpu_mem: Dict[str, List[float]] = {}
        gpu_util: Dict[str, List[float]] = {}
        cpu_util: List[float] = []
        # Query GPU metrics (which have DeviceId dimension) separately from CpuUtilization
        # (which does not have DeviceId, avoiding 400 BadRequest from Azure Monitor).
        try:
            for metric in _query_azure_metrics(
                client_kind,
                mon,
                agg_enum,
                ws_uri,
                ["GpuMemoryUtilizationMegabytes", "GpuUtilization"],
                timespan,
                f"RunId eq '{job.name}' and DeviceId eq '*'",
            ):
                series_list = getattr(metric, "time_series", None)
                if series_list is None:
                    series_list = getattr(metric, "timeseries", ()) or ()
                for ts in series_list:
                    md = getattr(ts, "metadata_values", None)
                    dev = md.get("deviceid", "0") if isinstance(md, Mapping) else "0"
                    vals = [p.maximum for p in (getattr(ts, "data", ()) or ()) if p.maximum is not None]
                    if metric.name == "GpuMemoryUtilizationMegabytes":
                        gpu_mem.setdefault(dev, []).extend(vals)
                    elif metric.name == "GpuUtilization":
                        gpu_util.setdefault(dev, []).extend(vals)
        except Exception:
            pass
        try:
            for metric in _query_azure_metrics(
                client_kind,
                mon,
                agg_enum,
                ws_uri,
                ["CpuUtilization"],
                timespan,
                f"RunId eq '{job.name}'",
            ):
                series_list = getattr(metric, "time_series", None)
                if series_list is None:
                    series_list = getattr(metric, "timeseries", ()) or ()
                for ts in series_list:
                    vals = [p.maximum for p in (getattr(ts, "data", ()) or ()) if p.maximum is not None]
                    cpu_util.extend(vals)
        except Exception:
            pass

        res = getattr(job, "resources", None)
        props = getattr(job, "properties", None)
        err_obj = getattr(job, "error", None)
        if err_obj is None and isinstance(props, Mapping):
            err_obj = props.get("error") or props.get("Error")
        exit_code = getattr(job, "exit_code", None)
        if exit_code is None and isinstance(props, Mapping) and props.get("exitCode") is not None:
            try:
                exit_code = int(props["exitCode"])
            except (TypeError, ValueError):
                exit_code = None
        job_dict = {
            "name": getattr(job, "name", "job"),
            "type": getattr(job, "type", "command"),
            "experiment_name": getattr(job, "experiment_name", None),
            "display_name": getattr(job, "display_name", None),
            "status": status_str,
            "error": err_obj,
            "exit_code": exit_code,
            "environment_variables": getattr(job, "environment_variables", None),
            "start_time": start_ts,
            "end_time": end_ts,
            "resources": {
                "instance_type": getattr(res, "instance_type", None) if res else None,
                "instance_count": getattr(res, "instance_count", 1) if res else 1,
            },
        }
        records.append(
            record_from_azureml_job(
                job_dict,
                subscription=subscription,
                workspace=workspace,
                principal=principal,
                cpu_util_pct_samples=cpu_util or None,
                gpu_mem_mb_by_device=gpu_mem or None,
                gpu_util_pct_by_device=gpu_util or None,
                catalog=cat,
            )
        )

    return ingest_records(records, engine=engine, store_uri=store_uri)
