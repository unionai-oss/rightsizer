"""AWS SageMaker & Batch naming, keys, and failure classification patterns (aws.md §3.3, §3.4, §4.4)."""

from __future__ import annotations

import re
from typing import Any, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import sanitize_segment, sanitize_suffix

# SageMaker SDK appends `-YYYY-MM-DD-HH-MM-SS-mmm`.
_SDK_TS_RE = re.compile(r"-\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}-\d{3}$")
# Rightsizer ladder suffix `-rs<k>`.
_LADDER_RE = re.compile(r"-rs\d+$")

_GPU_OOM_PATTERNS = (
    "cuda out of memory",
    "cuda error: out of memory",
    "cublas_status_alloc_failed",
    "outofmemoryerror: cuda",
    "torch.cuda.outofmemoryerror",
    "nccl out of memory",
)
_OOM_PATTERNS = (
    "outofmemoryerror",
    "out of memory",
    "oomkilled",
    "cannot allocate memory",
    "memoryerror",
    "killed by sigkill",
    "sigkill",
    "exit code 137",
    "exitcode 137",
)
_QUOTA_PATTERNS = (
    "resourcelimitexceeded",
    "capacityerror",
    "insufficientinstancecapacity",
)
_TIMEOUT_PATTERNS = (
    "maxruntimeexceeded",
    "maxwaittimeexceeded",
    "attemptdurationseconds",
    "timed out",
)
_SPOT_PATTERNS = (
    "spotinterrupted",
    "spot instance",
    "ec2 spot",
    "preempted",
    "interrupted by aws",
)


def strip_sdk_job_suffix(name: str) -> str:
    """Strip ladder suffix ``-rs<k>`` first, then SageMaker SDK timestamp suffix, normalizing ``_`` -> ``-``."""
    base = _LADDER_RE.sub("", name)
    base = _SDK_TS_RE.sub("", base)
    return base.replace("_", "-")


def tag_value(tags: Optional[Sequence[Mapping[str, Any]]], key: str) -> Optional[str]:
    if not tags:
        return None
    for t in tags:
        if t.get("Key") == key or t.get("key") == key:
            v = t.get("Value") if "Value" in t else t.get("value")
            if isinstance(v, str) and v:
                return v
    return None


def sagemaker_key(
    account: str,
    role: str,
    job_kind: str,
    job_name: str,
    *,
    tags: Optional[Sequence[Mapping[str, Any]]] = None,
) -> str:
    """Build ``aws://{account}/{role}/{job_kind}/{base}`` WorkloadKey."""
    override = tag_value(tags, "rightsizer:key")
    base = override or strip_sdk_job_suffix(job_name)
    acc = sanitize_segment(account, "default")
    r = sanitize_segment(role, "default")
    suffix = sanitize_suffix(f"{job_kind}/{base}", f"{job_kind}/job")
    return f"aws://{acc}/{r}/{suffix}"


def batch_key(
    account: str,
    role: str,
    job_name: str,
    *,
    job_definition: Optional[str] = None,
) -> str:
    """Build ``aws://{account}/{role}/batch/{base}`` WorkloadKey."""
    raw = job_name or (job_definition.split("/")[-1].split(":")[0] if job_definition else "job")
    base = strip_sdk_job_suffix(raw)
    acc = sanitize_segment(account, "default")
    r = sanitize_segment(role, "default")
    suffix = sanitize_suffix(f"batch/{base}", "batch/job")
    return f"aws://{acc}/{r}/{suffix}"


def classify_failure(
    *,
    status: str = "",
    failure_reason: Optional[str] = None,
    status_reason: Optional[str] = None,
    exit_code: Optional[int] = None,
) -> Tuple[str, str]:
    """Map AWS SageMaker / Batch terminal state to ``(RunStatus, Confidence)``.

    Returns ``(status_str, confidence_str)`` using wire names:
    ``succeeded``, ``oom_killed``, ``gpu_oom``, ``timeout``, ``preempted``, ``failed``, ``unknown``.
    """
    st = status.strip().lower()
    if st in ("completed", "succeeded"):
        return ("succeeded", "observed")

    hay = " ".join(p for p in (failure_reason, status_reason) if p).lower()

    if any(p in hay for p in _GPU_OOM_PATTERNS):
        return ("gpu_oom", "observed")
    if exit_code == 137 or any(p in hay for p in _OOM_PATTERNS):
        # Exit code 137 without explicit OOM text is inferred unless reason mentions OOM.
        conf = "observed" if any(p in hay for p in _OOM_PATTERNS) else "inferred"
        return ("oom_killed", conf)
    if any(p in hay for p in _TIMEOUT_PATTERNS):
        return ("timeout", "observed")
    if any(p in hay for p in _SPOT_PATTERNS):
        return ("preempted", "observed")
    if any(p in hay for p in _QUOTA_PATTERNS):
        return ("failed", "observed")
    if st in ("stopped", "cancelled", "canceled"):
        return ("unknown", "inferred")
    if st == "failed":
        return ("failed", "observed")
    return ("unknown", "inferred")
