"""Caller-owned retry ladder for AWS SageMaker AI (aws.md §3.4).

SageMaker training jobs have no native per-attempt size escalation. When the
caller passes ``wait=True``, ``rs.aws.sagemaker.run`` keeps the original request
in memory only (never touches S3 or disk), preserves ``CheckpointConfig.S3Uri``,
and on OOM / GpuOom resubmits ``<base>-rs<k>`` under ``AttemptContext`` so the
decision engine escalates up the catalog ladder. Non-OOM failures stop
immediately without retrying. Each completed attempt's outcome is recorded in
the engine so history is updated and ladder leases are closed cleanly.
"""

from __future__ import annotations

import copy
import datetime as _dt
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

from rightsizer_runtime import AttemptContext
from rightsizer_runtime.env import DECISION_ENV
from rightsizer_runtime.wire import new_ulid

from ._hook import size_sagemaker_params
from ._patterns import classify_failure, strip_sdk_job_suffix


def _default_poll(client: Any, operation: str, job_name: str, poll_interval_s: float) -> Dict[str, Any]:
    while True:
        if operation == "CreateTrainingJob":
            desc = client.describe_training_job(TrainingJobName=job_name)
            st = desc.get("TrainingJobStatus", "")
            terminal = ("Completed", "Failed", "Stopped")
        elif operation == "CreateProcessingJob":
            desc = client.describe_processing_job(ProcessingJobName=job_name)
            st = desc.get("ProcessingJobStatus", "")
            terminal = ("Completed", "Failed", "Stopped")
        else:
            desc = client.describe_transform_job(TransformJobName=job_name)
            st = desc.get("TransformJobStatus", "")
            terminal = ("Completed", "Failed", "Stopped")
        if st in terminal:
            return desc
        time.sleep(poll_interval_s)


def _record_outcome(
    engine: Any,
    decision: Optional[Mapping[str, Any]],
    invocation_id: str,
    attempt: int,
    status: str,
    confidence: str,
) -> None:
    if not decision or not decision.get("key"):
        return
    try:
        eng = engine
        if eng is None:
            from rightsizer import default_engine

            eng = default_engine()
        if not hasattr(eng, "outcome"):
            return
        rec: Dict[str, Any] = {
            "v": 1,
            "key": decision["key"],
            "invocation_id": invocation_id,
            "attempt": attempt,
            "decision_id": decision.get("decision_id") or decision.get("id"),
            "started_at": _dt.datetime.now(tz=_dt.timezone.utc).isoformat().replace("+00:00", "Z"),
            "requested": decision.get("applied"),
            "status": status,
            "status_confidence": confidence,
            "source": {"kind": "importer", "platform": "aws"},
            "trust": "authenticated",
        }
        eng.outcome(rec)
    except Exception:
        pass  # S1: never fail caller on outcome recording.


def run(
    params: Mapping[str, Any],
    *,
    operation: str = "CreateTrainingJob",
    client: Any = None,
    submit_fn: Optional[Callable[[Dict[str, Any]], Any]] = None,
    poll_fn: Optional[Callable[[str, Any], Mapping[str, Any]]] = None,
    wait: bool = False,
    max_attempts: int = 3,
    poll_interval_s: float = 15.0,
    engine: Any = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    families: Sequence[str] = (),
    allowed_instance_types: Optional[Sequence[str]] = None,
    mode: Optional[str] = None,
) -> Dict[str, Any]:
    """Submit a SageMaker job with optional caller-owned OOM retry ladder (aws.md §3.4).

    Parameters are kept in memory only (never serialized to disk or S3).
    ``CheckpointConfig.S3Uri`` is preserved across attempts.
    """
    name_field = {
        "CreateTrainingJob": "TrainingJobName",
        "CreateProcessingJob": "ProcessingJobName",
        "CreateTransformJob": "TransformJobName",
    }.get(operation, "TrainingJobName")

    original = copy.deepcopy(dict(params))
    base_job_name = str(original.get(name_field) or "sagemaker-job")
    stable_base = strip_sdk_job_suffix(base_job_name)
    # Preserve checkpoint config verbatim across ladder attempts.
    checkpoint_cfg = copy.deepcopy(original.get("CheckpointConfig"))

    if submit_fn is None:
        if client is None:
            from rightsizer._deps import require_extra

            boto3 = require_extra("boto3", "aws", feature="AWS SageMaker run", error_cls=RuntimeError)
            client = boto3.client("sagemaker")
        method_map = {
            "CreateTrainingJob": "create_training_job",
            "CreateProcessingJob": "create_processing_job",
            "CreateTransformJob": "create_transform_job",
        }
        if operation not in method_map:
            raise ValueError(f"unsupported SageMaker operation {operation!r}")
        method_name = method_map[operation]
        submit_fn = lambda p: getattr(client, method_name)(**p)  # noqa: E731

    attempts_log: List[Dict[str, Any]] = []
    limit = max(1, int(max_attempts)) if wait else 1
    invocation_id = f"{stable_base}-{new_ulid()}"

    for k in range(1, limit + 1):
        req_params = copy.deepcopy(original)
        # Strip any stale decision marker so each attempt gets a fresh decision.
        if isinstance(req_params.get("Environment"), dict):
            req_params["Environment"].pop(DECISION_ENV, None)
        if k > 1:
            suffix = f"-rs{k}"
            # Strip SDK timestamp before truncating so attempt >= 2 resolves the same WorkloadKey!
            req_params[name_field] = f"{stable_base[: 63 - len(suffix)]}{suffix}"
        if checkpoint_cfg is not None:
            req_params["CheckpointConfig"] = copy.deepcopy(checkpoint_cfg)

        ctx = AttemptContext(invocation_id=invocation_id, attempt=k, max_attempts=limit)
        sized, decisions = size_sagemaker_params(
            operation,
            req_params,
            engine=engine,
            account=account,
            role=role,
            families=families,
            allowed_instance_types=allowed_instance_types,
            mode=mode,
            attempt=ctx,
        )
        submit_resp = submit_fn(sized)
        job_name = str(sized.get(name_field) or base_job_name)
        decision = decisions[0] if decisions else None
        entry: Dict[str, Any] = {
            "attempt": k,
            "job_name": job_name,
            "instance_type": (sized.get("ResourceConfig") or (sized.get("ProcessingResources") or {}).get("ClusterConfig") or sized.get("TransformResources") or {}).get("InstanceType"),
            "decision": decision,
            "response": submit_resp,
        }
        attempts_log.append(entry)

        if not wait:
            return {"status": "submitted", "job_name": job_name, "attempts": attempts_log}

        if poll_fn is not None:
            desc = dict(poll_fn(job_name, submit_resp))
        else:
            desc = _default_poll(client, operation, job_name, poll_interval_s)

        raw_status = str(
            desc.get("TrainingJobStatus")
            or desc.get("ProcessingJobStatus")
            or desc.get("TransformJobStatus")
            or desc.get("Status")
            or ""
        )
        run_status, conf = classify_failure(
            status=raw_status,
            failure_reason=desc.get("FailureReason"),
            exit_code=desc.get("ExitCode"),
        )
        entry["terminal_status"] = run_status
        entry["description"] = desc
        _record_outcome(engine, decision, invocation_id, k, run_status, conf)

        if run_status == "succeeded":
            return {"status": "succeeded", "job_name": job_name, "attempts": attempts_log}
        if run_status in ("oom_killed", "gpu_oom") and k < limit:
            continue
        # Non-OOM failure (or exhausted ladder): stop immediately without retrying.
        return {"status": run_status, "job_name": job_name, "attempts": attempts_log, "base_name": stable_base}

    return {"status": "failed", "job_name": base_job_name, "attempts": attempts_log}
