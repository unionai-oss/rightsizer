"""Caller-owned retry ladder for AWS Batch (aws.md §4.3).

``rs.aws.batch.submit(..., wait=True)`` (and ``rsz aws batch submit --wait``)
submits an AWS Batch job, polls until completion, and on OOM (``ExitCode=137``
or ``OutOfMemoryError``) resubmits ``<jobName>-rs<k>`` under ``AttemptContext``
so the decision engine escalates memory/CPU. Non-OOM failures stop immediately.
Each completed attempt's outcome is recorded in the engine so history is updated
and ladder leases are closed cleanly.
"""

from __future__ import annotations

import copy
import datetime as _dt
import time
from typing import Any, Callable, Dict, List, Mapping, Optional

from rightsizer_runtime import AttemptContext
from rightsizer_runtime.env import DECISION_ENV
from rightsizer_runtime.wire import new_ulid

from ._hook import size_batch_params
from ._patterns import classify_failure


def _default_poll(client: Any, job_id: str, poll_interval_s: float) -> Dict[str, Any]:
    while True:
        resp = client.describe_jobs(jobs=[job_id])
        jobs = resp.get("jobs") or []
        if not jobs:
            return {"status": "FAILED", "statusReason": "job not found"}
        job = jobs[0]
        if job.get("status") in ("SUCCEEDED", "FAILED"):
            return job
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


def submit(
    params: Mapping[str, Any],
    *,
    client: Any = None,
    submit_fn: Optional[Callable[[Dict[str, Any]], Mapping[str, Any]]] = None,
    poll_fn: Optional[Callable[[str, Mapping[str, Any]], Mapping[str, Any]]] = None,
    wait: bool = False,
    max_attempts: int = 3,
    poll_interval_s: float = 10.0,
    engine: Any = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    platform_type: Optional[str] = None,
    mode: Optional[str] = None,
) -> Dict[str, Any]:
    """Submit an AWS Batch job with optional caller-owned OOM retry ladder (aws.md §4.3)."""
    original = copy.deepcopy(dict(params))
    base_name = str(original.get("jobName") or "batch-job")

    if submit_fn is None:
        if client is None:
            from rightsizer._deps import require_extra

            boto3 = require_extra("boto3", "aws", feature="AWS Batch submit", error_cls=RuntimeError)
            client = boto3.client("batch")
        submit_fn = lambda p: client.submit_job(**p)  # noqa: E731

    attempts_log: List[Dict[str, Any]] = []
    limit = max(1, int(max_attempts)) if wait else 1
    invocation_id = f"{base_name}-{new_ulid()}"

    for k in range(1, limit + 1):
        req_params = copy.deepcopy(original)
        co = req_params.get("containerOverrides")
        if isinstance(co, dict) and isinstance(co.get("environment"), list):
            co["environment"] = [e for e in co["environment"] if not (isinstance(e, Mapping) and e.get("name") == DECISION_ENV)]
        eks_ov = req_params.get("eksPropertiesOverride") or req_params.get("eksProperties")
        if isinstance(eks_ov, dict):
            pod = eks_ov.get("podProperties")
            if isinstance(pod, dict) and isinstance(pod.get("containers"), list):
                for c in pod["containers"]:
                    if isinstance(c, dict) and isinstance(c.get("env"), list):
                        c["env"] = [e for e in c["env"] if not (isinstance(e, Mapping) and e.get("name") == DECISION_ENV)]
        if k > 1:
            req_params["jobName"] = f"{base_name}-rs{k}"

        ctx = AttemptContext(invocation_id=invocation_id, attempt=k, max_attempts=limit)
        sized, decisions = size_batch_params(
            "SubmitJob",
            req_params,
            engine=engine,
            account=account,
            role=role,
            platform_type=platform_type,
            mode=mode,
            attempt=ctx,
        )
        submit_resp = dict(submit_fn(sized))
        job_name = str(sized.get("jobName") or base_name)
        job_id = str(submit_resp.get("jobId") or job_name)
        decision = decisions[0] if decisions else None
        entry: Dict[str, Any] = {
            "attempt": k,
            "job_name": job_name,
            "job_id": job_id,
            "resource_requirements": (sized.get("containerOverrides") or {}).get("resourceRequirements"),
            "decision": decision,
            "response": submit_resp,
        }
        attempts_log.append(entry)

        if not wait:
            return {"status": "submitted", "job_id": job_id, "attempts": attempts_log}

        if poll_fn is not None:
            desc = dict(poll_fn(job_id, submit_resp))
        else:
            desc = _default_poll(client, job_id, poll_interval_s)

        container = desc.get("container") or {}
        run_status, conf = classify_failure(
            status=str(desc.get("status") or ""),
            status_reason=desc.get("statusReason") or container.get("reason"),
            exit_code=container.get("exitCode"),
        )
        entry["terminal_status"] = run_status
        entry["description"] = desc
        _record_outcome(engine, decision, invocation_id, k, run_status, conf)

        if run_status == "succeeded":
            return {"status": "succeeded", "job_id": job_id, "attempts": attempts_log}
        if run_status in ("oom_killed", "gpu_oom") and k < limit:
            continue
        return {"status": run_status, "job_id": job_id, "attempts": attempts_log}

    return {"status": "failed", "job_id": base_name, "attempts": attempts_log}
