"""Azure Machine Learning SDK wrapper: ``rs.azureml.sized(ml_client)`` (managed-ml.md §3).

Wraps ``azure.ai.ml.MLClient`` so ``client.jobs.create_or_update(job)`` sizes
Command, Pipeline, and Parallel jobs before submitting them.

S1: any rightsizer error is logged and the job is submitted untouched.
"""

from __future__ import annotations

import copy
import logging
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    decision_env_payload,
    filter_catalog,
    find_shape,
    merge_catalog,
    platform_config,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.azureml._catalog import azureml_catalog
from rightsizer_runtime.wire import Mode

log = logging.getLogger("rightsizer.azureml")


def _usage_from_tier(tier: Optional[str]) -> str:
    if (tier or "").lower() in ("spot", "lowpriority"):
        return "spot"
    return "standard"


def _get_attr_or_key(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _set_attr_or_key(obj: Any, key: str, value: Any) -> None:
    if isinstance(obj, dict):
        obj[key] = value
    else:
        setattr(obj, key, value)


def size_job(
    job: Any,
    *,
    subscription: str = "default",
    workspace: str = "default",
    principal: str = "default",
    engine: Any = None,
    mode: Optional[Any] = None,
    families: Optional[Sequence[str]] = None,
    allowed_instance_types: Optional[Sequence[str]] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
    self_report: bool = False,
    store_uri: Optional[str] = None,
    mutate: bool = False,
) -> Tuple[Any, List[Any]]:
    """Size an Azure ML Command / Pipeline / Parallel job (dict or SDK object).

    Returns ``(sized_job, decisions)``.
    """
    from rightsizer import Context, default_engine

    eng = engine if engine is not None else default_engine()
    target = job if mutate else copy.deepcopy(job)
    catalog = merge_catalog(azureml_catalog(), extra_shapes or ())
    tenant = f"{sanitize_segment(subscription)}/{sanitize_segment(workspace)}/{sanitize_segment(principal)}"

    job_type = str(_get_attr_or_key(target, "type") or "command")
    exp = str(
        _get_attr_or_key(target, "experiment_name")
        or _get_attr_or_key(target, "display_name")
        or _get_attr_or_key(target, "name")
        or "job"
    )

    jobs_map = _get_attr_or_key(target, "jobs")
    if job_type == "pipeline" or isinstance(jobs_map, Mapping):
        units_iter = [(f"jobs.{step}.resources", sanitize_suffix(f"pipeline/{exp}/{step}", "pipeline"), step_obj) for step, step_obj in (jobs_map or {}).items()]
    else:
        units_iter = [("resources", sanitize_suffix(f"{job_type}/{exp}", "command"), target)]

    decisions: List[Any] = []
    for unit_id, suffix, obj in units_iter:
        env_vars = _get_attr_or_key(obj, "environment_variables")
        if isinstance(env_vars, Mapping) and "RIGHTSIZER_DECISION" in env_vars:
            continue

        resources = _get_attr_or_key(obj, "resources")
        instance_type = _get_attr_or_key(resources, "instance_type") if resources is not None else None
        instance_count = int(_get_attr_or_key(resources, "instance_count", 1) or 1) if resources is not None else 1
        qs = _get_attr_or_key(obj, "queue_settings")
        tier = _get_attr_or_key(qs, "job_tier", "Standard") if qs is not None else "Standard"
        rs_cfg = _get_attr_or_key(obj, "retry_settings")
        max_retries = int(_get_attr_or_key(rs_cfg, "max_retries", 0) or 0) if rs_cfg is not None else 0

        distributed = instance_count > 1
        held: List[Dict[str, Any]] = []
        if distributed:
            for ax in ("memory", "cpu", "gpu_type"):
                held.append({"axis": ax, "reason": "distributed", "detail": "instance_count > 1: distributed job held in v1"})

        defaulted: List[str] = []
        if instance_type:
            sh = find_shape(catalog, str(instance_type))
            if sh is not None:
                prior_dict = shape_to_prior_dict(sh)
            else:
                prior_dict = {"requests": {}, "limits": {}}
                for ax in ("memory", "cpu"):
                    held.append({"axis": ax, "reason": "platform", "detail": f"instance_type {instance_type!r} not in catalog"})
        else:
            prior_dict = {"requests": {}, "limits": {}}
            defaulted = ["memory", "cpu"]

        filtered = filter_catalog(catalog, str(instance_type) if instance_type else None, families=families, allowed=allowed_instance_types)
        key = f"azure://{tenant}/{suffix}"
        platform_ref = {
            "kind": "azure",
            "cpu_window_s": 60,
            "memory_enforced": True,
            "retry": {"same_size": max_retries},
        }
        ctx = Context(
            key=key,
            unit=unit_id,
            prior=prior_dict,
            defaulted=defaulted,
            platform=platform_ref,
            manifest={"distributed": distributed},
        )
        state = {
            "request_model": {"kind": "catalog", "shapes": filtered},
            "price": {"kind": "instance", "usage": _usage_from_tier(str(tier))},
            "cpu_granularity": 1000,
        }
        constraints: Dict[str, Any] = {"held": held} if held else {}
        decision = eng.decide(ctx, mode=mode, state=state, constraints=constraints)
        decisions.append(decision)

        if decision.mode is Mode.ENFORCE and decision.shape and decision.shape != instance_type:
            if resources is None:
                if not isinstance(obj, Mapping):
                    try:
                        from azure.ai.ml.entities import JobResourceConfiguration  # type: ignore[import-untyped]

                        resources = JobResourceConfiguration(instance_type=decision.shape, instance_count=instance_count)
                    except Exception:
                        resources = {"instance_type": decision.shape, "instance_count": instance_count}
                else:
                    resources = {"instance_type": decision.shape, "instance_count": instance_count}
                _set_attr_or_key(obj, "resources", resources)
            else:
                _set_attr_or_key(resources, "instance_type", decision.shape)

        marker = decision_env_payload(decision.to_dict(), fallback_key=key)
        if marker or store_uri:
            new_env = dict(env_vars) if isinstance(env_vars, Mapping) else {}
            if marker:
                new_env["RIGHTSIZER_DECISION"] = marker
            if store_uri:
                new_env["RIGHTSIZER__HISTORY__URI"] = store_uri
            _set_attr_or_key(obj, "environment_variables", new_env)

        if self_report:
            cmd = _get_attr_or_key(obj, "command")
            if isinstance(cmd, str) and cmd.strip() and "rightsizer.run" not in cmd:
                _set_attr_or_key(obj, "command", f"python -m rightsizer.run -- {cmd}")

    return target, decisions


class _SizedJobsOps:
    def __init__(self, jobs_ops: Any, parent: "SizedMLClient") -> None:
        self._jobs = jobs_ops
        self._parent = parent

    def create_or_update(self, job: Any, *args: Any, **kwargs: Any) -> Any:
        sized_job = job
        try:
            sized_job, decisions = size_job(
                job,
                subscription=self._parent._subscription,
                workspace=self._parent._workspace,
                principal=self._parent._principal,
                engine=self._parent._engine,
                mode=self._parent._mode,
                families=self._parent._families,
                allowed_instance_types=self._parent._allowed_instance_types,
                extra_shapes=self._parent._extra_shapes,
                self_report=self._parent._self_report,
                store_uri=self._parent._store_uri,
            )
            self._parent.last_decisions = decisions
        except Exception as e:
            # S1: never block submission.
            log.warning("rightsizer.azureml: sizing failed; submitting with prior (%s)", e)
        return self._jobs.create_or_update(sized_job, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._jobs, name)


class SizedMLClient:
    """Transparent wrapper around ``azure.ai.ml.MLClient`` (managed-ml.md §3)."""

    def __init__(
        self,
        ml_client: Any,
        *,
        engine: Any = None,
        subscription: Optional[str] = None,
        workspace: Optional[str] = None,
        principal: Optional[str] = None,
        mode: Optional[Any] = None,
        families: Optional[Sequence[str]] = None,
        allowed_instance_types: Optional[Sequence[str]] = None,
        extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
        self_report: bool = False,
        store_uri: Optional[str] = None,
    ) -> None:
        self._client = ml_client
        self._engine = engine
        acfg = platform_config(engine, "azureml")
        self._subscription = subscription or getattr(ml_client, "subscription_id", None) or acfg.get("subscription") or "default"
        self._workspace = workspace or getattr(ml_client, "workspace_name", None) or acfg.get("workspace") or "default"
        self._principal = principal or acfg.get("principal") or "default"
        self._mode = mode
        self._families = families if families is not None else acfg.get("families")
        self._allowed_instance_types = allowed_instance_types if allowed_instance_types is not None else acfg.get("allowed_instance_types")
        self._extra_shapes = extra_shapes
        self._self_report = self_report
        self._store_uri = store_uri
        self.last_decisions: List[Any] = []
        self.jobs = _SizedJobsOps(ml_client.jobs, self)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def sized(ml_client: Any, **kwargs: Any) -> SizedMLClient:
    """Wrap an Azure ML ``MLClient`` so ``client.jobs.create_or_update(...)`` sizes jobs."""
    return SizedMLClient(ml_client, **kwargs)
