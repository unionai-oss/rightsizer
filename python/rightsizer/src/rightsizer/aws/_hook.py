"""Botocore ``before-parameter-build`` hook for AWS SageMaker AI & AWS Batch (aws.md §2).

Hooks all seven submission APIs without requiring code changes to boto3 or
SageMaker SDK v2/v3 call sites:
- ``sagemaker``: ``CreateTrainingJob``, ``CreateProcessingJob``,
  ``CreateTransformJob``, ``CreatePipeline``, ``UpdatePipeline``
- ``batch``: ``SubmitJob``, ``SubmitServiceJob``

Key guarantees:
- **S1 inertness**: every hook body is wrapped in an exception guard; invalid
  mutated parameters fail ``botocore.validate.validate_parameters`` and revert
  to the original parameters.
- **Idempotency**: ``RIGHTSIZER_DECISION`` in environment skips re-sizing.
  ``RIGHTSIZER_DECIDED`` in process env (from Metaflow/Airflow) skips mutation
  and stamps only the marker.
- **Tagging off by default** (``tag = "off"``); ``"auto"`` probes
  ``iam:SimulatePrincipalPolicy`` once per process; never tags ``UpdatePipeline``.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import re
import sys
import threading
import warnings
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    CONTROL_FLOW,
    MIB,
    decision_env_payload,
    find_shape,
    is_reduction,
    parse_k8s_cpu,
    parse_k8s_memory,
    platform_config,
    shape_to_prior_dict,
)
from rightsizer_runtime.env import DECISION_ENV, current_attempt

from ._catalog import (
    aws_batch_ec2_catalog,
    aws_fargate_combos,
    bytes_to_mib_ceil,
    filter_sagemaker_catalog,
    format_vcpu,
    is_legal_fargate_combo,
    sagemaker_catalog,
)
from ._patterns import batch_key, sagemaker_key

log = logging.getLogger("rightsizer.aws")

SAGEMAKER_OPERATIONS = (
    "CreateTrainingJob",
    "CreateProcessingJob",
    "CreateTransformJob",
    "CreatePipeline",
    "UpdatePipeline",
)
BATCH_OPERATIONS = (
    "SubmitJob",
    "SubmitServiceJob",
)

_INSTALLED_LOCK = threading.Lock()
_INSTALLED_LOCK_STATE: Dict[str, Any] = {
    "installed": False,
    "orig_create_client": None,
    "config": {},
    "tag_allowed_cache": None,
}
_STS_ASSUMED_ROLE_RE = re.compile(r"^arn:(aws[^:]*):sts::(\d+):assumed-role/([^/]+)/.+$")


def _env_decided_id() -> Optional[str]:
    v = os.environ.get("RIGHTSIZER_DECIDED")
    return v if v else None


def _sm_has_marker(params: Mapping[str, Any]) -> bool:
    env = params.get("Environment")
    return isinstance(env, Mapping) and bool(env.get(DECISION_ENV))


def _sm_set_marker(params: Dict[str, Any], value: str, *, job_kind: str = "training", compact_id: Optional[str] = None) -> None:
    env = params.get("Environment")
    # Never mutate a SageMaker Pipeline parameter reference (e.g. {"Get": "Parameters.Env"}).
    if _is_pipeline_param_ref(env):
        return
    if env is None:
        env = {}
        params["Environment"] = env
    if isinstance(env, dict):
        # CreateProcessingJob enforces a 256-char max length on Environment values.
        val = compact_id if (job_kind == "processing" and len(value) > 256 and compact_id) else value
        env[DECISION_ENV] = val


def _batch_has_marker(params: Mapping[str, Any]) -> bool:
    for container_key in ("containerOverrides", "containerProperties"):
        c = params.get(container_key)
        if isinstance(c, Mapping):
            for e in c.get("environment", ()) or ():
                if isinstance(e, Mapping) and e.get("name") == DECISION_ENV and e.get("value"):
                    return True
    for eks_key in ("eksPropertiesOverride", "eksProperties"):
        eks = params.get(eks_key)
        if isinstance(eks, Mapping):
            pod = eks.get("podProperties")
            if isinstance(pod, Mapping):
                for c in pod.get("containers", ()) or ():
                    if isinstance(c, Mapping):
                        for e in c.get("env", ()) or ():
                            if isinstance(e, Mapping) and e.get("name") == DECISION_ENV and e.get("value"):
                                return True
    node_ov = params.get("nodeOverrides")
    if isinstance(node_ov, Mapping):
        for nr in node_ov.get("nodePropertyOverrides", ()) or ():
            co = nr.get("containerOverrides") if isinstance(nr, Mapping) else None
            if isinstance(co, Mapping):
                for e in co.get("environment", ()) or ():
                    if isinstance(e, Mapping) and e.get("name") == DECISION_ENV and e.get("value"):
                        return True
    return False


def _batch_set_marker(params: Dict[str, Any], marker_val: str, *, is_eks: bool = False) -> None:
    if is_eks:
        eks = params.get("eksPropertiesOverride") or params.get("eksProperties")
        if isinstance(eks, dict):
            pod = eks.get("podProperties")
            if isinstance(pod, dict):
                containers = pod.get("containers")
                if isinstance(containers, list) and containers and isinstance(containers[0], dict):
                    env_list = containers[0].setdefault("env", [])
                    if isinstance(env_list, list):
                        for item in env_list:
                            if isinstance(item, dict) and item.get("name") == DECISION_ENV:
                                item["value"] = marker_val
                                return
                        env_list.append({"name": DECISION_ENV, "value": marker_val})
        return
    co = params.setdefault("containerOverrides", {})
    if isinstance(co, dict):
        env_list = co.setdefault("environment", [])
        if isinstance(env_list, list):
            for item in env_list:
                if isinstance(item, dict) and item.get("name") == DECISION_ENV:
                    item["value"] = marker_val
                    return
            env_list.append({"name": DECISION_ENV, "value": marker_val})


def _is_pipeline_param_ref(val: Any) -> bool:
    return isinstance(val, Mapping) and ("Get" in val or "Std:Join" in val)


def _decide_with_engine(
    engine: Any,
    ctx: Any,
    *,
    attempt: Any = None,
    mode: Optional[str] = None,
    state: Optional[Dict[str, Any]] = None,
    constraints: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    if engine is None:
        from rightsizer import default_engine

        engine = default_engine()
    d = engine.decide(ctx, attempt=attempt, mode=mode, state=state, constraints=constraints)
    out = d.to_dict() if hasattr(d, "to_dict") else dict(d)
    if "id" in out and "decision_id" not in out:
        out["decision_id"] = out["id"]
    return out


def _apply_sagemaker_tags(params: Dict[str, Any], operation: str, decision_id: str, tag_mode: str, *, iam_client: Any = None) -> None:
    """Attach rightsizer tags when permitted. Never tags ``UpdatePipeline`` (aws.md §2.2)."""
    if operation == "UpdatePipeline" or tag_mode == "off":
        return
    if tag_mode == "auto":
        allowed = _INSTALLED_LOCK_STATE.get("tag_allowed_cache")
        if allowed is None:
            allowed = _probe_iam_add_tags(iam_client)
            _INSTALLED_LOCK_STATE["tag_allowed_cache"] = allowed
        if not allowed:
            return
    tags = params.setdefault("Tags", [])
    if isinstance(tags, list):
        existing = {t.get("Key") for t in tags if isinstance(t, Mapping)}
        if "rightsizer:decision-id" not in existing:
            tags.append({"Key": "rightsizer:decision-id", "Value": decision_id})


def _probe_iam_add_tags(iam_client: Any = None) -> bool:
    try:
        if iam_client is None:
            import boto3  # type: ignore[import-untyped]
            from botocore.config import Config as BotoConfig  # type: ignore[import-untyped]

            bcfg = BotoConfig(connect_timeout=1, read_timeout=1, retries={"max_attempts": 1})
            sts = boto3.client("sts", config=bcfg)
            arn = str(sts.get_caller_identity()["Arn"])
            # Convert STS assumed-role ARN to IAM role ARN for SimulatePrincipalPolicy.
            m = _STS_ASSUMED_ROLE_RE.match(arn)
            if m:
                arn = f"arn:{m.group(1)}:iam::{m.group(2)}:role/{m.group(3)}"
            iam_client = boto3.client("iam", config=bcfg)
        else:
            arn = getattr(iam_client, "principal_arn", "arn:aws:iam::000000000000:role/default")
        resp = iam_client.simulate_principal_policy(PolicySourceArn=arn, ActionNames=["sagemaker:AddTags"])
        results = resp.get("EvaluationResults", [])
        return bool(results and all(r.get("EvalDecision") == "allowed" for r in results))
    except Exception:
        return False


def _safe_int(val: Any, default: int) -> int:
    if val is None or _is_pipeline_param_ref(val):
        return default
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _size_sm_job_dict(
    doc: Dict[str, Any],
    job_kind: str,
    *,
    engine: Any,
    account: str,
    role: str,
    families: Sequence[str],
    allowed_instance_types: Optional[Sequence[str]],
    catalog: Sequence[Dict[str, Any]],
    mode: Optional[str],
    attempt: Any = None,
    deploy_time: bool = False,
    reconcile: bool = False,
    name_override: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Size a single SageMaker job dict in-place; returns the decision dict or None."""
    from rightsizer import Context

    if _sm_has_marker(doc):
        return None
    decided_ext = _env_decided_id()
    if decided_ext:
        _sm_set_marker(doc, decided_ext)
        return {"decision_id": decided_ext, "skipped": "already_decided_env"}

    if job_kind == "training":
        rc = doc.get("ResourceConfig")
        raw_name = name_override or doc.get("TrainingJobName") or "training-job"
    elif job_kind == "processing":
        rc = (doc.get("ProcessingResources") or {}).get("ClusterConfig")
        raw_name = name_override or doc.get("ProcessingJobName") or "processing-job"
    elif job_kind == "transform":
        rc = doc.get("TransformResources")
        raw_name = name_override or doc.get("TransformJobName") or "transform-job"
    else:
        return None

    if not isinstance(rc, dict):
        return None

    # Heterogeneous clusters (InstanceGroups) held in v1 (aws.md §3.1).
    if rc.get("InstanceGroups"):
        return None

    it_raw = rc.get("InstanceType")
    if _is_pipeline_param_ref(it_raw):
        return None
    if not isinstance(it_raw, str) or not it_raw:
        return None

    prior_shape = find_shape(catalog, it_raw)
    if prior_shape is None:
        return None

    count = _safe_int(rc.get("InstanceCount"), 1)
    keep_alive = _safe_int(rc.get("KeepAlivePeriodInSeconds"), 0)
    training_plan = rc.get("TrainingPlanArn")
    has_prefs = bool(rc.get("InstancePreferences"))

    held: List[Dict[str, Any]] = []
    if count > 1 and job_kind != "transform":
        for ax in ("memory", "cpu", "gpu_type"):
            held.append({"axis": ax, "reason": "distributed", "detail": f"InstanceCount={count} > 1"})
    if keep_alive > 0:
        for ax in ("memory", "cpu", "gpu_type"):
            held.append({"axis": ax, "reason": "platform", "detail": "KeepAlivePeriodInSeconds > 0 (warm pool)"})
    if training_plan:
        for ax in ("memory", "cpu", "gpu_type"):
            held.append({"axis": ax, "reason": "platform", "detail": "TrainingPlanArn set"})
    if has_prefs:
        for ax in ("memory", "cpu", "gpu_type"):
            held.append({"axis": ax, "reason": "platform", "detail": "InstancePreferences list held in v1"})

    spot = bool(doc.get("EnableManagedSpotTraining"))
    usage = "spot" if spot else job_kind
    key = sagemaker_key(account, role, job_kind, raw_name, tags=doc.get("Tags"))
    filtered = filter_sagemaker_catalog(catalog, it_raw, families=families, allowed=allowed_instance_types)

    prior_spec = shape_to_prior_dict(prior_shape)
    eff_attempt = attempt if attempt is not None else current_attempt()
    retry_cfg: Dict[str, Any] = {"same_size": 0}
    if eff_attempt is not None and eff_attempt.max_attempts and eff_attempt.max_attempts > 1:
        retry_cfg["ladder"] = {
            "memory_factor": 2.0,
            "max_steps": max(1, int(eff_attempt.max_attempts) - 1),
            "driver": "caller",
        }

    platform_ref: Dict[str, Any] = {
        "kind": "aws",
        "memory_enforced": True,
        "retry": retry_cfg,
        "cpu_window_s": 60,
    }
    walltime = (doc.get("StoppingCondition") or {}).get("MaxRuntimeInSeconds")
    if walltime is not None and not _is_pipeline_param_ref(walltime):
        try:
            platform_ref["walltime_s"] = int(walltime)
        except (TypeError, ValueError):
            pass

    ctx = Context(
        key=key,
        unit=job_kind,
        prior=prior_spec,
        platform=platform_ref,
        manifest={
            "distributed": count > 1 and job_kind != "transform",
            "extra": {
                "job_kind": {"kind": "str", "value": job_kind},
                "instance_type": {"kind": "str", "value": it_raw},
                "usage": {"kind": "str", "value": usage},
            },
        },
    )
    state: Dict[str, Any] = {
        "request_model": {"kind": "catalog", "shapes": filtered},
        "price": {"kind": "instance", "usage": usage},
        "cpu_granularity": 1000,
    }
    constraints: Dict[str, Any] = {"held": held} if held else {}
    decision = _decide_with_engine(engine, ctx, attempt=eff_attempt, mode=mode, state=state, constraints=constraints)
    d_mode = str(decision.get("mode", "recommend")).lower()
    new_shape_name = decision.get("shape")

    marker = decision_env_payload(decision, fallback_key=key)
    if marker:
        _sm_set_marker(doc, marker, job_kind=job_kind, compact_id=str(decision.get("decision_id") or decision.get("id") or ""))

    if d_mode == "enforce" and new_shape_name and new_shape_name != it_raw and not held:
        new_shape = find_shape(filtered, new_shape_name)
        if new_shape is not None:
            reduced = is_reduction(prior_spec["requests"], shape_to_prior_dict(new_shape)["requests"])
            if not deploy_time or reconcile or not reduced:
                rc["InstanceType"] = new_shape_name
    return decision


def size_sagemaker_params(
    operation: str,
    params: Dict[str, Any],
    *,
    engine: Any = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    families: Sequence[str] = (),
    allowed_instance_types: Optional[Sequence[str]] = None,
    tag: Optional[str] = None,
    mode: Optional[str] = None,
    attempt: Any = None,
    reconcile: bool = False,
    iam_client: Any = None,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Return ``(mutated_params, decisions)`` for a SageMaker API call."""
    out = copy.deepcopy(params)
    aws_cfg = platform_config(engine, "aws")
    eff_account = account or aws_cfg.get("account") or "default"
    eff_role = role or aws_cfg.get("role") or "default"
    sm_cfg = aws_cfg.get("sagemaker") if isinstance(aws_cfg.get("sagemaker"), Mapping) else {}
    eff_families = list(families) if families else list(sm_cfg.get("families") or ())
    eff_allowed = allowed_instance_types if allowed_instance_types is not None else aws_cfg.get("allowed_instance_types")
    eff_tag = tag if tag is not None else str(aws_cfg.get("tag") or "off")
    catalog = sagemaker_catalog()
    decisions: List[Dict[str, Any]] = []

    if operation in ("CreatePipeline", "UpdatePipeline"):
        # PipelineDefinitionS3Location is recommend-only in v1 (aws.md §3.5).
        if "PipelineDefinition" not in out:
            return out, decisions
        raw_def = out["PipelineDefinition"]
        was_str = isinstance(raw_def, str)
        pdef = json.loads(raw_def) if was_str else copy.deepcopy(raw_def)
        pname = out.get("PipelineName") or "pipeline"
        step_map = {"Training": "training", "Processing": "processing", "Transform": "transform"}
        for step in pdef.get("Steps", []) or []:
            stype = step.get("Type")
            if stype not in step_map:
                continue
            args = step.get("Arguments")
            if not isinstance(args, dict):
                continue
            sname = step.get("Name") or "step"
            d = _size_sm_job_dict(
                args,
                step_map[stype],
                engine=engine,
                account=eff_account,
                role=eff_role,
                families=eff_families,
                allowed_instance_types=eff_allowed,
                catalog=catalog,
                mode=mode,
                attempt=attempt,
                deploy_time=True,
                reconcile=reconcile,
                name_override=f"{pname}/{sname}",
            )
            if d is not None:
                decisions.append(d)
        out["PipelineDefinition"] = json.dumps(pdef) if was_str else pdef
        if decisions and decisions[0].get("decision_id"):
            _apply_sagemaker_tags(out, operation, decisions[0]["decision_id"], eff_tag, iam_client=iam_client)
        return out, decisions

    kind_map = {
        "CreateTrainingJob": "training",
        "CreateProcessingJob": "processing",
        "CreateTransformJob": "transform",
    }
    job_kind = kind_map.get(operation)
    if job_kind is None:
        return out, decisions

    d = _size_sm_job_dict(
        out,
        job_kind,
        engine=engine,
        account=eff_account,
        role=eff_role,
        families=eff_families,
        allowed_instance_types=eff_allowed,
        catalog=catalog,
        mode=mode,
        attempt=attempt,
    )
    if d is not None:
        decisions.append(d)
        if d.get("decision_id"):
            _apply_sagemaker_tags(out, operation, d["decision_id"], eff_tag, iam_client=iam_client)
    return out, decisions


def _parse_batch_reqs(container: Optional[Mapping[str, Any]]) -> Tuple[Optional[int], Optional[int], Optional[int]]:
    if not isinstance(container, Mapping):
        return None, None, None
    cpu = int(round(float(container["vcpus"]) * 1000)) if "vcpus" in container and container["vcpus"] is not None else None
    mem = int(container["memory"]) * MIB if "memory" in container and container["memory"] is not None else None
    gpu: Optional[int] = None
    for rr in container.get("resourceRequirements", ()) or ():
        if not isinstance(rr, Mapping):
            continue
        t = rr.get("type")
        v = str(rr.get("value", ""))
        try:
            if t == "VCPU":
                cpu = int(round(float(v) * 1000))
            elif t == "MEMORY":
                mem = int(v) * MIB
            elif t == "GPU" and int(v) > 0:
                gpu = int(v)
        except ValueError:
            pass
    return cpu, mem, gpu


def _linux_min_mem_mib(container: Optional[Mapping[str, Any]]) -> int:
    if not isinstance(container, Mapping):
        return 0
    lp = container.get("linuxParameters")
    if not isinstance(lp, Mapping):
        return 0
    shm = int(lp.get("sharedMemorySize") or 0)
    tmpfs = sum(int(t.get("size") or 0) for t in (lp.get("tmpfs") or ()) if isinstance(t, Mapping))
    return max(shm, tmpfs)


def _batch_oom_retries(params: Mapping[str, Any]) -> int:
    rs = params.get("retryStrategy")
    if not isinstance(rs, Mapping):
        return 0
    attempts = int(rs.get("attempts") or 1)
    if attempts <= 1:
        return 0
    for rule in rs.get("evaluateOnExit", ()) or ():
        if isinstance(rule, Mapping):
            act = str(rule.get("action", "")).upper()
            reason = str(rule.get("onReason", "")).lower()
            if act == "EXIT" and "outofmemoryerror" in reason:
                return 0
    return attempts - 1


def size_batch_params(
    operation: str,
    params: Dict[str, Any],
    *,
    engine: Any = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    platform_type: Optional[str] = None,
    mode: Optional[str] = None,
    attempt: Any = None,
    families: Sequence[str] = (),
    allowed_instance_types: Optional[Sequence[str]] = None,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Return ``(mutated_params, decisions)`` for AWS Batch ``SubmitJob`` or ``SubmitServiceJob``."""
    out = copy.deepcopy(params)
    aws_cfg = platform_config(engine, "aws")
    eff_account = account or aws_cfg.get("account") or "default"
    eff_role = role or aws_cfg.get("role") or "default"

    # SubmitServiceJob carries a SageMaker CreateTrainingJob JSON string in serviceRequestPayload (aws.md §2.1).
    if operation == "SubmitServiceJob":
        svc_type = out.get("serviceJobType")
        if svc_type is not None and str(svc_type).upper() != "SAGEMAKER_TRAINING":
            return out, []
        payload_raw = out.get("serviceRequestPayload")
        if not isinstance(payload_raw, str):
            return out, []
        inner = json.loads(payload_raw)
        mutated_inner, decs = size_sagemaker_params(
            "CreateTrainingJob",
            inner,
            engine=engine,
            account=eff_account,
            role=eff_role,
            families=families,
            allowed_instance_types=allowed_instance_types,
            mode=mode,
            attempt=attempt,
        )
        out["serviceRequestPayload"] = json.dumps(mutated_inner)
        return out, decs

    if operation != "SubmitJob":
        return out, []

    is_eks = "eksPropertiesOverride" in out or "eksProperties" in out
    if _batch_has_marker(out):
        return out, []
    decided_ext = _env_decided_id()
    if decided_ext:
        _batch_set_marker(out, decided_ext, is_eks=is_eks)
        return out, [{"decision_id": decided_ext, "skipped": "already_decided_env"}]

    # Detect platform type: EKS / FARGATE / EC2.
    if is_eks:
        pt = "EKS"
    elif any(str(c).upper() == "FARGATE" for c in (out.get("platformCapabilities") or ())):
        pt = "FARGATE"
    elif out.get("platformType"):
        pt = str(out["platformType"]).upper()
    else:
        pt = (platform_type or aws_cfg.get("platform_type") or "EC2").upper()

    eks_c: Optional[Dict[str, Any]] = None
    if is_eks:
        eks_root = out.get("eksPropertiesOverride") or out.get("eksProperties")
        if isinstance(eks_root, dict):
            pod = eks_root.get("podProperties")
            if isinstance(pod, dict) and isinstance(pod.get("containers"), list) and pod["containers"]:
                if isinstance(pod["containers"][0], dict):
                    eks_c = pod["containers"][0]

    if eks_c is not None:
        eres = eks_c.get("resources") or {}
        ereqs = eres.get("requests") or {}
        elims = eres.get("limits") or {}
        cpu = parse_k8s_cpu(ereqs.get("cpu") or elims.get("cpu"))
        mem = parse_k8s_memory(ereqs.get("memory") or elims.get("memory"))
        raw_gpu = elims.get("nvidia.com/gpu") or ereqs.get("nvidia.com/gpu")
        gpu = int(raw_gpu) if raw_gpu is not None and str(raw_gpu).isdigit() and int(raw_gpu) > 0 else None
        base_c = ov_c = None
    else:
        base_c = out.get("containerProperties")
        ov_c = out.get("containerOverrides")
        b_cpu, b_mem, b_gpu = _parse_batch_reqs(base_c)
        o_cpu, o_mem, o_gpu = _parse_batch_reqs(ov_c)
        cpu = o_cpu if o_cpu is not None else b_cpu
        mem = o_mem if o_mem is not None else b_mem
        gpu = o_gpu if o_gpu is not None else b_gpu
        # SubmitJob without containerProperties/containerOverrides has unknown platform (could be EKS/Fargate).
        if cpu is None and mem is None and base_c is None and ov_c is None:
            return out, []

    key = batch_key(eff_account, eff_role, out.get("jobName") or "", job_definition=out.get("jobDefinition"))
    min_linux = max(_linux_min_mem_mib(base_c), _linux_min_mem_mib(ov_c))
    constraints: Dict[str, Any] = {}
    if min_linux > 0:
        constraints["floor"] = {"memory": (min_linux + 1) * MIB}
    if pt == "FARGATE" and gpu:
        constraints["held"] = [{"axis": "gpu_type", "reason": "platform", "detail": "Fargate has no GPU"}]

    from rightsizer import Context

    if pt == "FARGATE":
        state: Dict[str, Any] = {
            "request_model": {"kind": "combos", "combos": aws_fargate_combos()},
            "price": {"kind": "linear", "rates": {"cpu_core_hr": 0.04048, "mem_gib_hr": 0.004445, "gpu_hr": {}}},
        }
    else:
        ec2 = aws_batch_ec2_catalog()
        shapes = [
            {
                "name": s["name"],
                "cpu": s["cpu"],
                "memory": s["memory"] - s["reserved"],
                "gpu": s.get("gpu"),
                "price_per_hour": s["price"]["standard"],
            }
            for s in ec2
        ]
        state = {"shapes": shapes, "request_model": {"kind": "free"}, "price": {"kind": "packed"}}
        if pt == "EKS":
            state["cpu_granularity"] = 250

    prior_req: Dict[str, Any] = {}
    if cpu is not None:
        prior_req["cpu"] = cpu
    if mem is not None:
        prior_req["memory"] = mem
    if gpu is not None and gpu > 0:
        prior_req["gpu"] = {"accel": "unknown-gpu", "count": gpu}

    eff_attempt = attempt if attempt is not None else current_attempt()
    retry_cfg: Dict[str, Any] = {"same_size": _batch_oom_retries(out)}
    if eff_attempt is not None and eff_attempt.max_attempts and eff_attempt.max_attempts > 1:
        retry_cfg["ladder"] = {
            "memory_factor": 2.0,
            "max_steps": max(1, int(eff_attempt.max_attempts) - 1),
            "driver": "caller",
        }

    array_size = int((out.get("arrayProperties") or {}).get("size") or 0)
    platform_ref: Dict[str, Any] = {
        "kind": "aws-batch",
        "memory_enforced": True,
        "retry": retry_cfg,
        "cpu_window_s": 60,
    }
    walltime = (out.get("timeout") or {}).get("attemptDurationSeconds")
    if walltime is not None:
        platform_ref["walltime_s"] = int(walltime)

    ctx = Context(
        key=key,
        unit="eks.containers[0]" if eks_c is not None else "containerOverrides",
        group=f"batch-array/{out.get('jobName', 'job')}" if array_size > 1 else None,
        prior={"requests": prior_req, "limits": {}},
        platform=platform_ref,
        manifest={"extra": {"platform_type": {"kind": "str", "value": pt}}},
    )

    decision = _decide_with_engine(engine, ctx, attempt=eff_attempt, mode=mode, state=state, constraints=constraints)
    d_mode = str(decision.get("mode", "recommend")).lower()
    marker = decision_env_payload(decision, fallback_key=key)
    if marker:
        _batch_set_marker(out, marker, is_eks=is_eks)

    if d_mode == "enforce":
        applied_req = (decision.get("applied") or {}).get("requests") or {}
        new_cpu = applied_req.get("cpu")
        new_mem = applied_req.get("memory")
        new_mem_mib = bytes_to_mib_ceil(new_mem) if new_mem is not None else None
        if new_mem_mib is not None and min_linux > 0 and new_mem_mib <= min_linux:
            return out, [decision]
        if pt == "FARGATE" and new_cpu is not None and new_mem_mib is not None:
            if not is_legal_fargate_combo(new_cpu / 1000.0, new_mem_mib):
                return out, [decision]
        if pt == "EKS" and new_cpu is not None and int(new_cpu) % 250 != 0:
            new_cpu = ((int(new_cpu) + 249) // 250) * 250

        if eks_c is not None:
            if new_cpu is not None or new_mem_mib is not None:
                eres = eks_c.setdefault("resources", {})
                ereqs = eres.setdefault("requests", {})
                elims = eres.setdefault("limits", {})
                if new_cpu is not None:
                    c_str = format_vcpu(int(new_cpu))
                    ereqs["cpu"] = c_str
                    if "cpu" in elims:
                        cur_l = parse_k8s_cpu(elims["cpu"])
                        if cur_l is not None and cur_l < int(new_cpu):
                            elims["cpu"] = c_str
                if new_mem_mib is not None:
                    m_str = f"{new_mem_mib}Mi"
                    ereqs["memory"] = m_str
                    elims["memory"] = m_str
        elif new_cpu is not None or new_mem_mib is not None:
            co = out.setdefault("containerOverrides", {})
            rr = [r for r in (co.get("resourceRequirements") or []) if r.get("type") not in ("VCPU", "MEMORY")]
            if new_cpu is not None:
                rr.append({"type": "VCPU", "value": format_vcpu(int(new_cpu))})
            if new_mem_mib is not None:
                rr.append({"type": "MEMORY", "value": str(new_mem_mib)})
            co["resourceRequirements"] = rr
            # Drop legacy vcpus/memory keys if resourceRequirements is set.
            co.pop("vcpus", None)
            co.pop("memory", None)

    return out, [decision]


def _validate_with_botocore(params: Dict[str, Any], model: Any) -> bool:
    """Validate mutated params using botocore's parameter validator if available (aws.md §2.1)."""
    if model is None or getattr(model, "input_shape", None) is None:
        return True
    try:
        from botocore.validate import validate_parameters  # type: ignore[import-untyped]

        validate_parameters(params, model.input_shape)
        return True
    except Exception as exc:
        log.warning("rightsizer.aws: botocore parameter validation rejected edit (%s); reverting (S1)", exc)
        return False


def _make_handler(service: str, operation: str, cfg: Mapping[str, Any]) -> Callable[..., None]:
    def _handler(params: Dict[str, Any], model: Any = None, **kwargs: Any) -> None:
        original: Optional[Dict[str, Any]] = None
        try:
            original = copy.deepcopy(params)
            if service == "sagemaker":
                mutated, _ = size_sagemaker_params(
                    operation,
                    params,
                    engine=cfg.get("engine"),
                    account=cfg.get("account"),
                    role=cfg.get("role"),
                    families=cfg.get("families") or (),
                    allowed_instance_types=cfg.get("allowed_instance_types"),
                    tag=cfg.get("tag"),
                    mode=cfg.get("mode"),
                    reconcile=bool(cfg.get("reconcile", False)),
                )
            else:
                mutated, _ = size_batch_params(
                    operation,
                    params,
                    engine=cfg.get("engine"),
                    account=cfg.get("account"),
                    role=cfg.get("role"),
                    platform_type=cfg.get("platform_type"),
                    mode=cfg.get("mode"),
                    families=cfg.get("families") or (),
                    allowed_instance_types=cfg.get("allowed_instance_types"),
                )
            if mutated != original:
                if _validate_with_botocore(mutated, model):
                    params.clear()
                    params.update(mutated)
        except CONTROL_FLOW:
            raise
        except BaseException as exc:
            # S1: never raise into user submission code; restore original params if copied.
            log.debug("rightsizer.aws: hook error on %s.%s (%s); keeping original params", service, operation, exc)
            if original is not None:
                params.clear()
                params.update(original)

    return _handler


def attach_client(client: Any, service: str, **cfg: Any) -> None:
    """Attach rightsizer ``before-parameter-build`` hooks to an existing botocore/boto3 client."""
    events = getattr(getattr(client, "meta", None), "events", None)
    if events is None:
        return
    ops = SAGEMAKER_OPERATIONS if service == "sagemaker" else BATCH_OPERATIONS if service == "batch" else ()
    for op in ops:
        event_name = f"before-parameter-build.{service}.{op}"
        unique_id = f"rightsizer-aws-{service}-{op}"
        events.register(event_name, _make_handler(service, op, cfg), unique_id=unique_id)


def _check_sagemaker_v3_cache_warning() -> None:
    """Warn if SageMaker SDK v3 already cached clients before ``install()`` (aws.md §2.3)."""
    mod = sys.modules.get("sagemaker.core.utils.utils")
    if mod is None:
        return
    cache = getattr(mod, "_client_cache", None) or getattr(mod, "_CLIENT_CACHE", None)
    if isinstance(cache, Mapping) and len(cache) > 0:
        warnings.warn(
            "rightsizer.aws.install() was called after sagemaker.core.utils.utils already cached clients; "
            "call rs.aws.install() before importing sagemaker or set RIGHTSIZER_AWS_INSTALL=1.",
            RuntimeWarning,
            stacklevel=3,
        )


def install(
    session: Any = None,
    *,
    engine: Any = None,
    account: Optional[str] = None,
    role: Optional[str] = None,
    families: Sequence[str] = (),
    allowed_instance_types: Optional[Sequence[str]] = None,
    tag: str = "off",
    mode: Optional[str] = None,
    platform_type: Optional[str] = None,
    reconcile: bool = False,
) -> bool:
    """Install the rightsizer AWS botocore ``before-parameter-build`` hook (idempotent, aws.md §2.3).

    If ``session`` is provided (e.g. a ``botocore.session.Session`` or duck-typed session),
    registers directly on its event emitter. Otherwise wraps
    ``botocore.session.Session.create_client`` globally so every new ``sagemaker`` and
    ``batch`` client receives the hook.
    """
    _check_sagemaker_v3_cache_warning()
    aws_cfg = platform_config(engine, "aws")
    sm_cfg = aws_cfg.get("sagemaker") if isinstance(aws_cfg.get("sagemaker"), Mapping) else {}
    cfg = {
        "engine": engine,
        "account": account or aws_cfg.get("account") or os.environ.get("AWS_ACCOUNT_ID") or "default",
        "role": role or aws_cfg.get("role") or os.environ.get("AWS_ROLE_NAME") or "default",
        "families": list(families) if families else list(sm_cfg.get("families") or ()),
        "allowed_instance_types": (
            list(allowed_instance_types)
            if allowed_instance_types is not None
            else aws_cfg.get("allowed_instance_types")
        ),
        "tag": tag if tag != "off" else str(aws_cfg.get("tag") or "off"),
        "mode": mode,
        "platform_type": platform_type or aws_cfg.get("platform_type"),
        "reconcile": reconcile,
    }
    with _INSTALLED_LOCK:
        _INSTALLED_LOCK_STATE["config"] = cfg

        if session is not None:
            events = getattr(session, "events", None) or getattr(getattr(session, "_session", None), "events", None)
            if events is not None:
                for op in SAGEMAKER_OPERATIONS:
                    events.register(
                        f"before-parameter-build.sagemaker.{op}",
                        _make_handler("sagemaker", op, cfg),
                        unique_id=f"rightsizer-aws-sagemaker-{op}",
                    )
                for op in BATCH_OPERATIONS:
                    events.register(
                        f"before-parameter-build.batch.{op}",
                        _make_handler("batch", op, cfg),
                        unique_id=f"rightsizer-aws-batch-{op}",
                    )
                return True
            return False

        try:
            import botocore.session  # type: ignore[import-untyped]
        except ImportError:
            log.debug("rightsizer.aws.install: botocore is not installed; hook inactive")
            return False

        if _INSTALLED_LOCK_STATE["installed"]:
            return True

        orig = botocore.session.Session.create_client

        def _wrapped_create_client(self: Any, service_name: str, *args: Any, **kwargs: Any) -> Any:
            client = orig(self, service_name, *args, **kwargs)
            if service_name in ("sagemaker", "batch"):
                with _INSTALLED_LOCK:
                    cur_cfg = dict(_INSTALLED_LOCK_STATE["config"])
                attach_client(client, service_name, **cur_cfg)
            return client

        _INSTALLED_LOCK_STATE["orig_create_client"] = orig
        _INSTALLED_LOCK_STATE["installed"] = True
        botocore.session.Session.create_client = _wrapped_create_client  # type: ignore[method-assign]
        return True


def uninstall() -> bool:
    """Restore ``botocore.session.Session.create_client`` if wrapped by ``install()``."""
    with _INSTALLED_LOCK:
        if not _INSTALLED_LOCK_STATE["installed"]:
            return False
        orig = _INSTALLED_LOCK_STATE["orig_create_client"]
        try:
            import botocore.session  # type: ignore[import-untyped]

            if orig is not None:
                botocore.session.Session.create_client = orig  # type: ignore[method-assign]
        except ImportError:
            pass
        _INSTALLED_LOCK_STATE["installed"] = False
        _INSTALLED_LOCK_STATE["orig_create_client"] = None
        _INSTALLED_LOCK_STATE["tag_allowed_cache"] = None
        return True
