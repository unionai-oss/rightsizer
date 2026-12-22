"""Vertex AI outcome classifier and Cloud Monitoring importer (managed-ml.md §1.4).

Cloud Monitoring ``ml.googleapis.com/training/...`` metrics are sampled at 60 s
and do not document whether utilization is an instantaneous sample or a window
maximum, so imported memory peaks are censored ``AtLeast`` with
``resolution_s = 60.0`` (SPEC §5.7).
"""

from __future__ import annotations

import datetime as _dt
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    GIB,
    extract_decision_id,
    ingest_records,
    merge_catalog,
    parse_since,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.vertex._catalog import resolve_machine_spec, vertex_catalog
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

CLOUD_MONITORING_RESOLUTION_S = 60.0

_OOM_RE = re.compile(r"out[- ]of[- ]memory|\boom\b|exit\s+code[:\s]*137|signal\s*9|sigkill", re.IGNORECASE)
_CUDA_OOM_RE = re.compile(r"cuda\s+out\s+of\s+memory|cublas_status_alloc_failed|gpu\s+oom", re.IGNORECASE)
_PREEMPT_RE = re.compile(r"preempt|spot\s+vm\s+was\s+terminated|host\s+maintenance", re.IGNORECASE)
_TIMEOUT_RE = re.compile(r"deadline\s+exceeded|timed?\s*out|max\s+running\s+time", re.IGNORECASE)


def classify_vertex_status(
    state: str,
    error_message: Optional[str] = None,
    exit_code: Optional[int] = None,
) -> Tuple[RunStatus, Confidence]:
    """Classify a Vertex AI CustomJob terminal state (managed-ml.md §1.4)."""
    st = (state or "").upper()
    msg = error_message or ""
    if st in ("JOB_STATE_SUCCEEDED", "SUCCEEDED"):
        return RunStatus.SUCCEEDED, Confidence.OBSERVED
    if st in ("JOB_STATE_CANCELLED", "JOB_STATE_CANCELLING", "CANCELLED"):
        return RunStatus.UNKNOWN, Confidence.OBSERVED
    if st in ("JOB_STATE_EXPIRED", "EXPIRED") or _TIMEOUT_RE.search(msg):
        return RunStatus.TIMEOUT, Confidence.OBSERVED
    if _CUDA_OOM_RE.search(msg):
        return RunStatus.GPU_OOM, Confidence.INFERRED
    if exit_code == 137 or _OOM_RE.search(msg):
        return RunStatus.OOM_KILLED, Confidence.INFERRED
    if _PREEMPT_RE.search(msg):
        return RunStatus.PREEMPTED, Confidence.INFERRED
    if st in ("JOB_STATE_FAILED", "FAILED"):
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


def record_from_vertex_job(
    job: Mapping[str, Any],
    *,
    project: str,
    principal: str = "default",
    pool_index: int = 0,
    memory_util_samples: Optional[Sequence[float]] = None,
    cpu_util_samples: Optional[Sequence[float]] = None,
    gpu_mem_util_samples: Optional[Sequence[float]] = None,
    gpu_util_samples: Optional[Sequence[float]] = None,
    catalog: Optional[Sequence[Mapping[str, Any]]] = None,
) -> RunRecord:
    """Convert a Vertex AI CustomJob dict + Cloud Monitoring utilization series into a ``RunRecord``.

    Utilization samples are percentages in ``[0, 100]`` (or fractions in ``[0, 1]`` if
    all samples are ``<= 1.0``). Cloud Monitoring's sample kind is undocumented, so
    memory/GPU memory peaks are emitted as ``Censor.AT_LEAST`` with
    ``resolution_s = 60.0`` (managed-ml.md §1.4).
    """
    cat = list(catalog) if catalog is not None else vertex_catalog()
    job_spec = job.get("job_spec") or job.get("jobSpec") or {}
    pools = job_spec.get("worker_pool_specs") or job_spec.get("workerPoolSpecs") or []
    pool = pools[pool_index] if pool_index < len(pools) else {}
    ms = pool.get("machine_spec") or pool.get("machineSpec") or {}

    machine_type = str(ms.get("machine_type") or ms.get("machineType") or "n1-standard-4")
    accel_type = ms.get("accelerator_type") or ms.get("acceleratorType")
    accel_count = ms.get("accelerator_count") or ms.get("acceleratorCount")
    shape = resolve_machine_spec(cat, machine_type, accel_type, accel_count)

    display_name = str(job.get("display_name") or job.get("displayName") or "custom-job")
    tenant = f"{sanitize_segment(project)}/{sanitize_segment(principal)}"
    suffix = (
        sanitize_suffix(f"custom-job/{display_name}", "custom-job")
        if len(pools) <= 1
        else sanitize_suffix(f"custom-job/{display_name}/pool-{pool_index}", "custom-job")
    )
    key = f"gcp://{tenant}/{suffix}"

    state = str(job.get("state") or "")
    err = job.get("error")
    err_msg = err.get("message") if isinstance(err, Mapping) else (str(err) if err else None)
    status, conf = classify_vertex_status(state, err_msg, job.get("exit_code"))

    start_ts = _parse_ts(job.get("start_time") or job.get("startTime") or job.get("create_time") or job.get("createTime"))
    end_raw = job.get("end_time") or job.get("endTime")
    duration_s: Optional[float] = None
    if end_raw is not None:
        end_ts = _parse_ts(end_raw)
        duration_s = max(0.0, (end_ts - start_ts).total_seconds())

    def _fracs(samples: Optional[Sequence[float]]) -> List[float]:
        if not samples:
            return []
        vals = [float(x) for x in samples if x is not None]
        if not vals:
            return []
        # Cloud Monitoring utilization metrics are 0..100 percent; accept 0..1 if already normalized.
        scale = 1.0 if max(vals) <= 1.0 else 0.01
        return [max(0.0, min(1.0, v * scale)) for v in vals]

    mem_peak: Optional[Measurement] = None
    m_fracs = _fracs(memory_util_samples)
    if m_fracs and shape is not None:
        peak_bytes = max(m_fracs) * float(shape["memory"])
        mem_peak = Measurement(peak_bytes, Censor.AT_LEAST, CLOUD_MONITORING_RESOLUTION_S)

    cpu_mean: Optional[Measurement] = None
    cpu_peak: Optional[Measurement] = None
    c_fracs = _fracs(cpu_util_samples)
    if c_fracs and shape is not None:
        vcpus = float(shape["cpu"]) / 1000.0
        cpu_mean = Measurement((sum(c_fracs) / len(c_fracs)) * vcpus, Censor.AT_LEAST, CLOUD_MONITORING_RESOLUTION_S)
        cpu_peak = Measurement(max(c_fracs) * vcpus, Censor.AT_LEAST, CLOUD_MONITORING_RESOLUTION_S)

    gpu_mem_peak: Optional[Measurement] = None
    gm_fracs = _fracs(gpu_mem_util_samples)
    if gm_fracs and shape is not None and shape.get("gpu"):
        # Per-GPU memory from canonical accelerator id suffix (e.g. A100-80G -> 80 GiB).
        accel_id = str(shape["gpu"]["accel"])
        vram_gib = _vram_gib_for_accel(accel_id)
        if vram_gib > 0:
            gpu_mem_peak = Measurement(max(gm_fracs) * vram_gib * GIB, Censor.AT_LEAST, CLOUD_MONITORING_RESOLUTION_S)

    gpu_util_mean: Optional[float] = None
    gu_fracs = _fracs(gpu_util_samples)
    if gu_fracs:
        gpu_util_mean = sum(gu_fracs) / len(gu_fracs)

    requested = ResourceSpec.from_dict(shape_to_prior_dict(shape)) if shape is not None else None
    inv_id = str(job.get("name") or display_name).rsplit("/", 1)[-1]
    decision_id: Optional[str] = extract_decision_id(job.get("decision_id"))
    if decision_id is None:
        for spec_key in ("container_spec", "containerSpec", "python_package_spec", "pythonPackageSpec"):
            sp = pool.get(spec_key)
            if isinstance(sp, Mapping):
                for entry in sp.get("env") or ():
                    if isinstance(entry, Mapping) and entry.get("name") == "RIGHTSIZER_DECISION":
                        decision_id = extract_decision_id(entry.get("value"))
                        if decision_id:
                            break
            if decision_id:
                break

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
        source=OutcomeSource.importer("gcp"),
        trust=Trust.VERIFIED,
    )


def _vram_gib_for_accel(accel: str) -> float:
    m = re.search(r"-(\d+)G$", accel, re.IGNORECASE)
    return float(m.group(1)) if m else 0.0


def import_vertex_jobs(
    *,
    project: str,
    location: str = "us-central1",
    since: str = "30d",
    principal: str = "default",
    engine: Any = None,
    store_uri: Optional[str] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
) -> Dict[str, int]:
    """Import completed Vertex AI CustomJobs + Cloud Monitoring metrics into history."""
    try:
        from google.cloud import aiplatform_v1, monitoring_v3  # type: ignore[import-untyped]
    except ImportError as e:
        raise RuntimeError(
            "Vertex AI live import requires google-cloud-aiplatform and google-cloud-monitoring: "
            "pip install 'rightsizer[vertex]'"
        ) from e

    window = parse_since(since)
    cutoff = utcnow() - window
    cat = merge_catalog(vertex_catalog(), extra_shapes or ())

    job_client = aiplatform_v1.JobServiceClient(client_options={"api_endpoint": f"{location}-aiplatform.googleapis.com"})
    mon_client = monitoring_v3.MetricServiceClient()
    parent = f"projects/{project}/locations/{location}"

    records: List[RunRecord] = []
    for job in job_client.list_custom_jobs(parent=parent):
        start_ts = _parse_ts(job.start_time or job.create_time)
        if start_ts < cutoff:
            continue
        state_name = job.state.name if hasattr(job.state, "name") else str(job.state)
        if state_name in ("JOB_STATE_QUEUED", "JOB_STATE_PENDING", "JOB_STATE_RUNNING"):
            continue
        job_id = job.name.rsplit("/", 1)[-1]
        end_ts = _parse_ts(job.end_time) if job.end_time else utcnow()
        interval = monitoring_v3.TimeInterval(
            start_time=start_ts - _dt.timedelta(minutes=1),
            end_time=end_ts + _dt.timedelta(minutes=2),
        )

        def _query(metric: str) -> List[float]:
            flt = f'metric.type = "{metric}" AND resource.type = "cloudml_job" AND resource.labels.job_id = "{job_id}"'
            vals: List[float] = []
            try:
                for ts in mon_client.list_time_series(
                    request={
                        "name": f"projects/{project}",
                        "filter": flt,
                        "interval": interval,
                        "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
                    }
                ):
                    for pt in ts.points:
                        v = pt.value.double_value or float(pt.value.int64_value)
                        vals.append(v)
            except Exception:
                pass
            return vals

        pools = [
            {
                "replica_count": p.replica_count,
                "machine_spec": {
                    "machine_type": p.machine_spec.machine_type,
                    "accelerator_type": p.machine_spec.accelerator_type.name if p.machine_spec.accelerator_type else None,
                    "accelerator_count": p.machine_spec.accelerator_count,
                },
            }
            for p in job.job_spec.worker_pool_specs
        ]
        job_dict = {
            "name": job.name,
            "display_name": job.display_name,
            "state": state_name,
            "error": {"message": job.error.message} if job.error and job.error.message else None,
            "start_time": start_ts,
            "end_time": end_ts,
            "job_spec": {"worker_pool_specs": pools},
        }
        mem_s = _query("ml.googleapis.com/training/memory/utilization")
        cpu_s = _query("ml.googleapis.com/training/cpu/utilization")
        gmem_s = _query("ml.googleapis.com/training/accelerator/memory/utilization")
        gutil_s = _query("ml.googleapis.com/training/accelerator/utilization")
        for idx in range(max(1, len(pools))):
            records.append(
                record_from_vertex_job(
                    job_dict,
                    project=project,
                    principal=principal,
                    pool_index=idx,
                    memory_util_samples=mem_s,
                    cpu_util_samples=cpu_s,
                    gpu_mem_util_samples=gmem_s,
                    gpu_util_samples=gutil_s,
                    catalog=cat,
                )
            )

    return ingest_records(records, engine=engine, store_uri=store_uri)
