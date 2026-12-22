"""AWS SageMaker & AWS Batch history importers (aws.md §3.3, §4.4).

Converts completed SageMaker Training/Processing/Transform jobs and AWS Batch
jobs (paired with CloudWatch 60-second metrics) into rightsizer ``RunRecord``
dicts ready for ``Engine.import_runs`` / ``RunRecordWriter``.
"""

from __future__ import annotations

import datetime as _dt
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from rightsizer._managed import GIB, MIB, extract_decision_id, find_shape, ingest_records, parse_since, shape_to_prior_dict
from rightsizer_runtime.env import DECISION_ENV

from ._catalog import sagemaker_catalog
from ._patterns import batch_key, classify_failure, sagemaker_key

_VRAM_GIB_BY_ACCEL: Dict[str, float] = {
    "T4-16G": 16.0,
    "L4-24G": 24.0,
    "A10G-24G": 24.0,
    "L40S-48G": 48.0,
    "A100-40G": 40.0,
    "A100-80G": 80.0,
    "H100-80G": 80.0,
    "H200-141G": 141.0,
    "B200-180G": 180.0,
}


def _vram_bytes_for_shape(sh: Mapping[str, Any]) -> Optional[float]:
    gpu = sh.get("gpu")
    if not isinstance(gpu, Mapping):
        return None
    accel = str(gpu.get("accel") or "")
    gib = _VRAM_GIB_BY_ACCEL.get(accel)
    return float(gib * GIB) if gib is not None else None


def _iso_utc(val: Any) -> str:
    if isinstance(val, _dt.datetime):
        dt = val if val.tzinfo else val.replace(tzinfo=_dt.timezone.utc)
        return dt.astimezone(_dt.timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(val, (int, float)):
        # AWS Batch timestamps are milliseconds since epoch when > 1e11.
        sec = val / 1000.0 if val > 1e11 else float(val)
        return _dt.datetime.fromtimestamp(sec, tz=_dt.timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(val, str) and val:
        return val
    return _dt.datetime.now(tz=_dt.timezone.utc).isoformat().replace("+00:00", "Z")


def _duration_s(start: Any, end: Any) -> Optional[float]:
    if start is None or end is None:
        return None
    if isinstance(start, _dt.datetime) and isinstance(end, _dt.datetime):
        return max(0.0, (end - start).total_seconds())
    if isinstance(start, (int, float)) and isinstance(end, (int, float)):
        diff = float(end) - float(start)
        return max(0.0, diff / 1000.0 if start > 1e11 else diff)
    return None


def import_sagemaker_jobs(
    jobs: Iterable[Mapping[str, Any]],
    *,
    metrics_by_job: Optional[Mapping[str, Mapping[str, Any]]] = None,
    account: str = "default",
    role: str = "default",
    catalog: Optional[Sequence[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Convert SageMaker describe-job payloads + CloudWatch metrics to ``RunRecord`` dicts."""
    cat = list(catalog) if catalog is not None else sagemaker_catalog()
    metrics_map = metrics_by_job or {}
    out: List[Dict[str, Any]] = []

    for job in jobs:
        if "TrainingJobName" in job:
            kind = "training"
            name = str(job["TrainingJobName"])
            rc = job.get("ResourceConfig") or {}
            raw_status = str(job.get("TrainingJobStatus") or "")
            start = job.get("TrainingStartTime") or job.get("CreationTime")
            end = job.get("TrainingEndTime") or job.get("LastModifiedTime")
        elif "ProcessingJobName" in job:
            kind = "processing"
            name = str(job["ProcessingJobName"])
            rc = (job.get("ProcessingResources") or {}).get("ClusterConfig") or {}
            raw_status = str(job.get("ProcessingJobStatus") or "")
            start = job.get("ProcessingStartTime") or job.get("CreationTime")
            end = job.get("ProcessingEndTime") or job.get("LastModifiedTime")
        elif "TransformJobName" in job:
            kind = "transform"
            name = str(job["TransformJobName"])
            rc = job.get("TransformResources") or {}
            raw_status = str(job.get("TransformJobStatus") or "")
            start = job.get("TransformStartTime") or job.get("CreationTime")
            end = job.get("TransformEndTime") or job.get("LastModifiedTime")
        else:
            continue

        it = rc.get("InstanceType")
        sh = find_shape(cat, it) if isinstance(it, str) else None
        requested = shape_to_prior_dict(sh) if sh is not None else None
        status, confidence = classify_failure(
            status=raw_status,
            failure_reason=job.get("FailureReason"),
            exit_code=job.get("ExitCode"),
        )
        env = job.get("Environment") or {}
        decision_id = extract_decision_id(env.get(DECISION_ENV)) if isinstance(env, Mapping) else None

        m = metrics_map.get(name) or {}
        mem_peak: Optional[Dict[str, Any]] = None
        if "memory_peak_bytes" in m and m["memory_peak_bytes"] is not None:
            mem_peak = {"value": float(m["memory_peak_bytes"]), "censor": "exact", "resolution_s": float(m.get("resolution_s", 60.0))}
        elif "MemoryUtilization" in m and m["MemoryUtilization"] is not None and sh is not None:
            # CloudWatch SageMaker MemoryUtilization is percentage (0..100) of host RAM (aws.md §3.3).
            pct = float(m["MemoryUtilization"]) / 100.0
            mem_peak = {"value": float(sh["memory"]) * pct, "censor": "exact", "resolution_s": 60.0}

        cpu_mean: Optional[Dict[str, Any]] = None
        if "CPUUtilization" in m and m["CPUUtilization"] is not None:
            # SageMaker CPUUtilization is sum across vCPUs (0..100 * vcpus); 100% == 1 core.
            cpu_mean = {"value": float(m["CPUUtilization"]) / 100.0, "censor": "exact", "resolution_s": 60.0}

        gpu_mem: Optional[Dict[str, Any]] = None
        if "gpu_memory_peak_bytes" in m and m["gpu_memory_peak_bytes"] is not None:
            gpu_mem = {"value": float(m["gpu_memory_peak_bytes"]), "censor": "exact", "resolution_s": 60.0}
        elif "GPUMemoryUtilization" in m and m["GPUMemoryUtilization"] is not None and sh is not None and sh.get("gpu"):
            vram = m.get("gpu_vram_bytes")
            if vram is None:
                vram = _vram_bytes_for_shape(sh)
            if vram is not None:
                gpu_mem = {"value": float(vram) * (float(m["GPUMemoryUtilization"]) / 100.0), "censor": "exact", "resolution_s": 60.0}

        gpu_util: Optional[float] = None
        if "GPUUtilization" in m and m["GPUUtilization"] is not None:
            gpu_util = max(0.0, min(1.0, float(m["GPUUtilization"]) / 100.0))

        rec: Dict[str, Any] = {
            "v": 1,
            "key": sagemaker_key(account, role, kind, name, tags=job.get("Tags")),
            "invocation_id": job.get("TrainingJobArn") or job.get("ProcessingJobArn") or job.get("TransformJobArn") or name,
            "attempt": int(job.get("Attempt") or 1),
            "decision_id": decision_id,
            "started_at": _iso_utc(start),
            "requested": requested,
            "status": status,
            "status_confidence": confidence,
            "memory_peak": mem_peak,
            "cpu_mean": cpu_mean,
            "gpu_memory_peak": gpu_mem,
            "gpu_util_mean": gpu_util,
            "duration_s": _duration_s(start, end),
            "source": {"kind": "importer", "platform": "aws"},
            "trust": "verified",
        }
        out.append(rec)
    return out


def import_batch_jobs(
    jobs: Iterable[Mapping[str, Any]],
    *,
    metrics_by_job: Optional[Mapping[str, Mapping[str, Any]]] = None,
    account: str = "default",
    role: str = "default",
) -> List[Dict[str, Any]]:
    """Convert AWS Batch describe-jobs payloads + CloudWatch metrics to ``RunRecord`` dicts."""
    metrics_map = metrics_by_job or {}
    out: List[Dict[str, Any]] = []

    for job in jobs:
        # Skip SageMaker payloads when mixed in `--service all --from-json`.
        if any(k in job for k in ("TrainingJobName", "ProcessingJobName", "TransformJobName")):
            continue
        if not any(k in job for k in ("jobId", "jobName", "container")):
            continue
        job_id = str(job.get("jobId") or job.get("jobName") or "")
        job_name = str(job.get("jobName") or job_id or "batch-job")
        container = job.get("container") or {}

        cpu_m: Optional[int] = None
        mem_bytes: Optional[int] = None
        gpu_cnt: Optional[int] = None
        if container.get("vcpus") is not None:
            try:
                cpu_m = int(round(float(container["vcpus"]) * 1000))
            except (TypeError, ValueError):
                pass
        if container.get("memory") is not None:
            try:
                mem_bytes = int(container["memory"]) * MIB
            except (TypeError, ValueError):
                pass
        for rr in container.get("resourceRequirements", ()) or ():
            if not isinstance(rr, Mapping):
                continue
            val = rr.get("value")
            if val is None:
                continue
            try:
                if rr.get("type") == "VCPU":
                    cpu_m = int(round(float(val) * 1000))
                elif rr.get("type") == "MEMORY":
                    mem_bytes = int(val) * MIB
                elif rr.get("type") == "GPU" and int(val) > 0:
                    gpu_cnt = int(val)
            except (TypeError, ValueError):
                pass

        req_dict: Dict[str, Any] = {}
        if cpu_m is not None:
            req_dict["cpu"] = cpu_m
        if mem_bytes is not None:
            req_dict["memory"] = mem_bytes
        if gpu_cnt is not None and gpu_cnt > 0:
            req_dict["gpu"] = {"accel": "unknown-gpu", "count": gpu_cnt}

        decision_id: Optional[str] = None
        for env in container.get("environment", ()) or ():
            if isinstance(env, Mapping) and env.get("name") == DECISION_ENV:
                decision_id = extract_decision_id(env.get("value"))

        status, confidence = classify_failure(
            status=str(job.get("status") or ""),
            status_reason=job.get("statusReason") or container.get("reason"),
            exit_code=container.get("exitCode"),
        )
        m = metrics_map.get(job_id) or metrics_map.get(job_name) or {}
        mem_peak: Optional[Dict[str, Any]] = None
        if m.get("memory_peak_bytes") is not None:
            mem_peak = {"value": float(m["memory_peak_bytes"]), "censor": "exact", "resolution_s": float(m.get("resolution_s", 60.0))}
        elif m.get("MemoryUtilized") is not None:
            mem_peak = {"value": float(m["MemoryUtilized"]) * MIB, "censor": "exact", "resolution_s": 60.0}

        cpu_mean: Optional[Dict[str, Any]] = None
        if m.get("cpu_mean_cores") is not None:
            cpu_mean = {"value": float(m["cpu_mean_cores"]), "censor": "exact", "resolution_s": 60.0}

        attempts = job.get("attempts") or []
        attempt_num = max(1, len(attempts)) if isinstance(attempts, list) and attempts else int(job.get("attempt") or 1)

        out.append(
            {
                "v": 1,
                "key": batch_key(account, role, job_name, job_definition=job.get("jobDefinition")),
                "invocation_id": job.get("jobArn") or job_id,
                "attempt": attempt_num,
                "decision_id": decision_id,
                "started_at": _iso_utc(job.get("startedAt") or job.get("createdAt")),
                "requested": {"requests": req_dict, "limits": {}} if req_dict else None,
                "status": status,
                "status_confidence": confidence,
                "memory_peak": mem_peak,
                "cpu_mean": cpu_mean,
                "duration_s": _duration_s(job.get("startedAt"), job.get("stoppedAt")),
                "source": {"kind": "importer", "platform": "aws"},
                "trust": "verified",
            }
        )
    return out


def import_sagemaker(
    *,
    since: str = "30d",
    region: Optional[str] = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    engine: Any = None,
    store_uri: Optional[str] = None,
    sm_client: Any = None,
    cw_client: Any = None,
) -> Dict[str, int]:
    """Live boto3 importer for AWS SageMaker jobs + CloudWatch metrics."""
    if sm_client is None:
        from rightsizer._deps import require_extra

        boto3 = require_extra("boto3", "aws", feature="AWS SageMaker live import", error_cls=RuntimeError)

        sm_client = boto3.client("sagemaker", region_name=region)
        cw_client = cw_client or boto3.client("cloudwatch", region_name=region)
        if not account:
            try:
                account = boto3.client("sts", region_name=region).get_caller_identity()["Account"]
            except Exception:
                account = "default"
    cutoff = _dt.datetime.now(tz=_dt.timezone.utc) - parse_since(since)
    jobs: List[Dict[str, Any]] = []
    for list_fn, sum_key, desc_fn, name_key in (
        (sm_client.list_training_jobs, "TrainingJobSummaries", sm_client.describe_training_job, "TrainingJobName"),
        (sm_client.list_processing_jobs, "ProcessingJobSummaries", sm_client.describe_processing_job, "ProcessingJobName"),
        (sm_client.list_transform_jobs, "TransformJobSummaries", sm_client.describe_transform_job, "TransformJobName"),
    ):
        token: Optional[str] = None
        while True:
            kwargs: Dict[str, Any] = {"CreationTimeAfter": cutoff}
            if token:
                kwargs["NextToken"] = token
            page = list_fn(**kwargs)
            for summary in page.get(sum_key) or []:
                jobs.append(desc_fn(**{name_key: summary[name_key]}))
            token = page.get("NextToken")
            if not token:
                break

    metrics_by_job: Dict[str, Dict[str, Any]] = {}
    if cw_client is not None:
        for j in jobs:
            if "TrainingJobName" in j:
                jname = j["TrainingJobName"]
                ns = "/aws/sagemaker/TrainingJobs"
            elif "ProcessingJobName" in j:
                jname = j["ProcessingJobName"]
                ns = "/aws/sagemaker/ProcessingJobs"
            elif "TransformJobName" in j:
                jname = j["TransformJobName"]
                ns = "/aws/sagemaker/TransformJobs"
            else:
                continue
            start = j.get("TrainingStartTime") or j.get("ProcessingStartTime") or j.get("TransformStartTime") or cutoff
            end = j.get("TrainingEndTime") or j.get("ProcessingEndTime") or j.get("TransformEndTime") or _dt.datetime.now(tz=_dt.timezone.utc)
            jm: Dict[str, Any] = {}
            for mname, stat in (("MemoryUtilization", "Maximum"), ("CPUUtilization", "Average"), ("GPUMemoryUtilization", "Maximum"), ("GPUUtilization", "Average")):
                try:
                    res = cw_client.get_metric_statistics(
                        Namespace=ns,
                        MetricName=mname,
                        Dimensions=[{"Name": "Host", "Value": f"{jname}/algo-1"}],
                        StartTime=start,
                        EndTime=end,
                        Period=60,
                        Statistics=[stat],
                    )
                    pts = [p[stat] for p in (res.get("Datapoints") or []) if stat in p]
                    if pts:
                        jm[mname] = max(pts) if stat == "Maximum" else sum(pts) / len(pts)
                except Exception:
                    pass
            if jm:
                metrics_by_job[jname] = jm

    records = import_sagemaker_jobs(jobs, metrics_by_job=metrics_by_job, account=account or "default", role=role or "default")
    return ingest_records(records, engine=engine, store_uri=store_uri)


def import_batch(
    *,
    since: str = "30d",
    queues: Sequence[str] = (),
    region: Optional[str] = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    engine: Any = None,
    store_uri: Optional[str] = None,
    batch_client: Any = None,
) -> Dict[str, int]:
    """Live boto3 importer for AWS Batch jobs."""
    if batch_client is None:
        from rightsizer._deps import require_extra

        boto3 = require_extra("boto3", "aws", feature="AWS Batch live import", error_cls=RuntimeError)

        batch_client = boto3.client("batch", region_name=region)
        if not account:
            try:
                account = boto3.client("sts", region_name=region).get_caller_identity()["Account"]
            except Exception:
                account = "default"
    q_list = list(queues)
    if not q_list:
        q_token: Optional[str] = None
        while True:
            q_kwargs: Dict[str, Any] = {"nextToken": q_token} if q_token else {}
            q_page = batch_client.describe_job_queues(**q_kwargs)
            q_list.extend(q["jobQueueName"] for q in (q_page.get("jobQueues") or []))
            q_token = q_page.get("nextToken")
            if not q_token:
                break

    cutoff_ms = int((_dt.datetime.now(tz=_dt.timezone.utc) - parse_since(since)).timestamp() * 1000)
    job_ids: List[str] = []
    for q in q_list:
        for st in ("SUCCEEDED", "FAILED"):
            j_token: Optional[str] = None
            while True:
                j_kwargs: Dict[str, Any] = {"jobQueue": q, "jobStatus": st}
                if j_token:
                    j_kwargs["nextToken"] = j_token
                j_page = batch_client.list_jobs(**j_kwargs)
                for s in j_page.get("jobSummaryList") or []:
                    if int(s.get("createdAt") or 0) >= cutoff_ms:
                        job_ids.append(s["jobId"])
                j_token = j_page.get("nextToken")
                if not j_token:
                    break

    jobs: List[Dict[str, Any]] = []
    for i in range(0, len(job_ids), 100):
        jobs.extend(batch_client.describe_jobs(jobs=job_ids[i : i + 100]).get("jobs") or [])

    records = import_batch_jobs(jobs, account=account or "default", role=role or "default")
    return ingest_records(records, engine=engine, store_uri=store_uri)
