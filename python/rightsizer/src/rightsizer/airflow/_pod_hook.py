"""Airflow ``pod_mutation_hook`` for KubernetesPodOperator and KubernetesExecutor (orchestrators.md §3).

Airflow's ``pod_mutation_hook`` is fail-closed: any unhandled exception aborts
pod creation. The entire hook is wrapped in an S1 exception guard and a
``decide_budget_ms`` (default 500ms) wallclock guard.

Key spec invariants:
- Sets ``rightsizer.io/decision-id`` annotation; skips if already present.
- Reads worker-side ``AttemptContext`` (set by ``RightsizerTaskListener``) so
  KPO tasks get ladder escalation on retry.
- Scheduler-side KubernetesExecutor pods (where ``max_tries`` is unknown and
  ``current_attempt()`` is ``None``) NEVER claim a ladder.
- Dynamically mapped tasks (``map_index >= 0``) share a single group decision
  per ``(run_id, dag_id, task_id)`` (orchestrators.md §3.3).
- Preserves Burstable ``limits.memory`` ratios (using ``applied.limits`` from
  the core decision) and never injects a raw ``dict`` onto a ``V1Container``
  expecting ``V1ResourceRequirements``.
"""

from __future__ import annotations

import copy
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from typing import Any, Dict, Mapping, Optional, Tuple

from rightsizer._managed import (
    CONTROL_FLOW,
    GIB,
    MIB,
    decision_env_payload,
    platform_config,
    sanitize_segment,
    sanitize_suffix,
)
from rightsizer_runtime.env import DECISION_ENV, current_attempt

log = logging.getLogger("rightsizer.airflow")

DECISION_ANNOTATION = "rightsizer.io/decision-id"
DEFAULT_DECIDE_BUDGET_MS = 500
MAX_MAPPED_GROUP_CACHE = 4096

# Bounded, thread-safe LRU cache for dynamically mapped tasks keyed by (run_id, dag_id, task_id).
_MAPPED_CACHE_LOCK = threading.Lock()
_MAPPED_GROUP_CACHE: "OrderedDict[Tuple[str, str, str], Dict[str, Any]]" = OrderedDict()

_QTY_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]*)\s*$")


def clear_mapped_group_cache() -> None:
    with _MAPPED_CACHE_LOCK:
        _MAPPED_GROUP_CACHE.clear()


def airflow_key(deployment: str, dag_id: str, task_id: str) -> str:
    """Build ``airflow://{deployment}/{dag_id}/{task_id}`` (1-segment tenant)."""
    dep = sanitize_segment(deployment, "default")
    suffix = sanitize_suffix(f"{dag_id}/{task_id}", "dag/task")
    return f"airflow://{dep}/{suffix}"


def parse_k8s_cpu(raw: Any) -> Optional[int]:
    """Parse Kubernetes CPU quantity (e.g. ``'500m'``, ``'2'``, ``1.5``) -> millicores."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return int(round(float(raw) * 1000))
    m = _QTY_RE.match(str(raw))
    if not m:
        return None
    val, unit = float(m.group(1)), m.group(2)
    if unit == "m":
        return int(round(val))
    if unit == "":
        return int(round(val * 1000))
    return None


def parse_k8s_memory(raw: Any) -> Optional[int]:
    """Parse Kubernetes memory quantity (e.g. ``'4Gi'``, ``'512Mi'``, ``'4G'``) -> bytes."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return int(raw)
    m = _QTY_RE.match(str(raw))
    if not m:
        return None
    val, unit = float(m.group(1)), m.group(2)
    mult = {
        "": 1,
        "Ki": 1024,
        "Mi": MIB,
        "Gi": GIB,
        "Ti": 1 << 40,
        "K": 1000,
        "k": 1000,
        "M": 1000**2,
        "G": 1000**3,
        "T": 1000**4,
    }.get(unit)
    return int(round(val * mult)) if mult is not None else None


def format_k8s_cpu(milli: int) -> str:
    if milli % 1000 == 0:
        return str(milli // 1000)
    return f"{milli}m"


def format_k8s_memory(mem_bytes: int) -> str:
    mib = max(1, (int(mem_bytes) + MIB - 1) // MIB)
    return f"{mib}Mi"


def _get_field(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _set_field(obj: Any, key: str, value: Any) -> None:
    if isinstance(obj, dict):
        obj[key] = value
    else:
        setattr(obj, key, value)


def _primary_container(pod: Any) -> Any:
    spec = _get_field(pod, "spec")
    containers = _get_field(spec, "containers") if spec is not None else None
    if not containers:
        return None
    for c in containers:
        if _get_field(c, "name") == "base":
            return c
    return containers[0]


def _make_resource_requirements(container: Any) -> Any:
    """Create a compatible resource-requirements object matching ``container``'s type."""
    if isinstance(container, dict):
        return {"requests": {}, "limits": {}}
    try:
        from kubernetes.client import models as k8s_models  # type: ignore[import-not-found]

        return k8s_models.V1ResourceRequirements(requests={}, limits={})
    except Exception:
        return {"requests": {}, "limits": {}}


def _set_container_env(container: Any, name: str, value: str) -> None:
    env_list = _get_field(container, "env")
    if env_list is None:
        env_list = []
        _set_field(container, "env", env_list)
    if isinstance(env_list, list):
        for item in env_list:
            if _get_field(item, "name") == name:
                _set_field(item, "value", value)
                return
        if env_list and not isinstance(env_list[0], Mapping):
            cls = type(env_list[0])
            try:
                env_list.append(cls(name=name, value=value))
                return
            except Exception:
                pass
        if not isinstance(container, Mapping):
            try:
                from kubernetes.client import models as k8s_models  # type: ignore[import-not-found]

                env_list.append(k8s_models.V1EnvVar(name=name, value=value))
                return
            except Exception:
                pass
        env_list.append({"name": name, "value": value})


def _apply_decision_to_pod(
    pod: Any,
    container: Any,
    decision: Mapping[str, Any],
    fallback_key: str,
    prior_mem: Optional[int],
    prior_lim_mem: Optional[int],
) -> None:
    meta = _get_field(pod, "metadata")
    if meta is None:
        return
    anns = _get_field(meta, "annotations")
    if anns is None:
        anns = {}
        _set_field(meta, "annotations", anns)

    d_mode = str(decision.get("mode", "recommend")).lower()
    d_id = str(decision.get("decision_id") or decision.get("id") or "")
    marker = decision_env_payload(decision, fallback_key=fallback_key)
    if d_id and d_mode != "off":
        anns[DECISION_ANNOTATION] = d_id
    if marker:
        _set_container_env(container, DECISION_ENV, marker)

    if d_mode != "enforce":
        return

    applied = decision.get("applied") or {}
    applied_req = applied.get("requests") or {}
    applied_lim = applied.get("limits") or {}
    new_cpu = applied_req.get("cpu")
    new_mem = applied_req.get("memory")
    if new_cpu is None and new_mem is None:
        return

    res = _get_field(container, "resources")
    if res is None:
        res = _make_resource_requirements(container)
        _set_field(container, "resources", res)

    reqs = _get_field(res, "requests")
    if reqs is None:
        reqs = {}
        _set_field(res, "requests", reqs)
    lims = _get_field(res, "limits")
    if lims is None:
        lims = {}
        _set_field(res, "limits", lims)

    if new_cpu is not None:
        reqs["cpu"] = format_k8s_cpu(int(new_cpu))
        if "cpu" in lims:
            new_lim_cpu = applied_lim.get("cpu")
            if new_lim_cpu is not None:
                lims["cpu"] = format_k8s_cpu(max(int(new_cpu), int(new_lim_cpu)))
            else:
                cur_lim = parse_k8s_cpu(lims["cpu"])
                if cur_lim is not None and cur_lim < int(new_cpu):
                    lims["cpu"] = format_k8s_cpu(int(new_cpu))

    if new_mem is not None:
        reqs["memory"] = format_k8s_memory(int(new_mem))
        # Preserve Burstable limit ratio from core `applied.limits.memory`; never add a new limit (S2).
        if prior_lim_mem is not None or "memory" in lims:
            new_lim_mem = applied_lim.get("memory")
            if new_lim_mem is not None:
                lims["memory"] = format_k8s_memory(max(int(new_mem), int(new_lim_mem)))
            elif prior_mem is not None and prior_lim_mem is not None and prior_lim_mem > prior_mem > 0:
                scaled = int(round(int(new_mem) * (prior_lim_mem / float(prior_mem))))
                lims["memory"] = format_k8s_memory(max(int(new_mem), scaled))
            else:
                lims["memory"] = format_k8s_memory(int(new_mem))


def pod_mutation_hook(
    pod: Any,
    *,
    engine: Any = None,
    deployment: Optional[str] = None,
    mode: Optional[str] = None,
    decide_budget_ms: Optional[int] = None,
) -> Any:
    """Airflow ``pod_mutation_hook(pod)`` (orchestrators.md §3.1).

    Mutates ``pod`` in-place and returns it. Never raises (S1 fail-open).
    """
    t0 = time.monotonic()
    try:
        meta = _get_field(pod, "metadata")
        if meta is None:
            return pod
        anns = _get_field(meta, "annotations") or {}
        if isinstance(anns, Mapping) and anns.get(DECISION_ANNOTATION):
            return pod

        container = _primary_container(pod)
        if container is None:
            return pod

        labels = _get_field(meta, "labels") or {}
        dag_id = str(labels.get("dag_id") or labels.get("airflow.apache.org/dag_id") or "dag")
        task_id = str(labels.get("task_id") or labels.get("airflow.apache.org/task_id") or _get_field(meta, "name") or "task")
        run_id = str(labels.get("run_id") or labels.get("airflow.apache.org/run_id") or "")
        map_index_raw = labels.get("map_index")
        try:
            map_index = int(map_index_raw) if map_index_raw is not None else -1
        except (TypeError, ValueError):
            map_index = -1

        res = _get_field(container, "resources")
        reqs = _get_field(res, "requests") or {} if res is not None else {}
        lims = _get_field(res, "limits") or {} if res is not None else {}
        prior_cpu = parse_k8s_cpu(reqs.get("cpu")) if isinstance(reqs, Mapping) else None
        prior_mem = parse_k8s_memory(reqs.get("memory")) if isinstance(reqs, Mapping) else None
        prior_lim_cpu = parse_k8s_cpu(lims.get("cpu")) if isinstance(lims, Mapping) else None
        prior_lim_mem = parse_k8s_memory(lims.get("memory")) if isinstance(lims, Mapping) else None
        raw_gpu = (lims.get("nvidia.com/gpu") if isinstance(lims, Mapping) else None) or (
            reqs.get("nvidia.com/gpu") if isinstance(reqs, Mapping) else None
        )
        prior_gpu_cnt = int(raw_gpu) if raw_gpu is not None and str(raw_gpu).isdigit() and int(raw_gpu) > 0 else None

        from rightsizer import Context, default_engine

        eng = engine if engine is not None else default_engine()
        acfg = platform_config(eng, "airflow")
        dep = deployment or acfg.get("deployment") or os.environ.get("AIRFLOW_DEPLOYMENT") or "default"
        eff_budget_ms = int(decide_budget_ms if decide_budget_ms is not None else (acfg.get("decide_budget_ms") or DEFAULT_DECIDE_BUDGET_MS))
        key = airflow_key(str(dep), dag_id, task_id)

        # Dynamically mapped tasks share one group decision per (run_id, dag_id, task_id) (orchestrators.md §3.3).
        group_id: Optional[str] = None
        cache_key: Optional[Tuple[str, str, str]] = None
        if map_index >= 0 and run_id:
            group_id = f"{run_id}/{dag_id}/{task_id}"
            cache_key = (run_id, dag_id, task_id)
            with _MAPPED_CACHE_LOCK:
                cached = _MAPPED_GROUP_CACHE.get(cache_key)
                if cached is not None:
                    _MAPPED_GROUP_CACHE.move_to_end(cache_key)
            if cached is not None:
                _apply_decision_to_pod(pod, container, cached, key, prior_mem, prior_lim_mem)
                return pod

        # Worker-side KPO tasks have AttemptContext set by RightsizerTaskListener.
        # Scheduler-side KubernetesExecutor pods have current_attempt() == None and NEVER claim a ladder.
        attempt = current_attempt()
        if attempt is not None and attempt.max_attempts and attempt.max_attempts > 1:
            retry_cfg: Dict[str, Any] = {
                "same_size": 0,
                "ladder": {
                    "memory_factor": 2.0,
                    "max_steps": max(1, int(attempt.max_attempts) - 1),
                    "driver": "orchestrator",
                },
            }
        else:
            retry_cfg = {"same_size": 0}

        prior_req: Dict[str, Any] = {}
        prior_lim: Dict[str, Any] = {}
        if prior_cpu is not None:
            prior_req["cpu"] = prior_cpu
        if prior_mem is not None:
            prior_req["memory"] = prior_mem
        if prior_gpu_cnt is not None:
            prior_req["gpu"] = {"accel": "unknown-gpu", "count": prior_gpu_cnt}
        if prior_lim_cpu is not None:
            prior_lim["cpu"] = prior_lim_cpu
        if prior_lim_mem is not None:
            prior_lim["memory"] = prior_lim_mem

        constraints: Dict[str, Any] = {}
        # S4: without live node shapes, cap initial-attempt increases at the prior (escalation attempts climb freely).
        if (attempt is None or attempt.attempt <= 1) and prior_req:
            ceil: Dict[str, Any] = {}
            if "cpu" in prior_req:
                ceil["cpu"] = prior_req["cpu"]
            if "memory" in prior_req:
                ceil["memory"] = prior_req["memory"]
            if ceil:
                constraints["ceiling"] = ceil
                constraints["ceiling_reason"] = "no_platform_state"

        ctx = Context(
            key=key,
            unit=str(_get_field(container, "name") or "base"),
            group=group_id,
            prior={"requests": prior_req, "limits": prior_lim},
            platform={
                "kind": "airflow",
                "memory_enforced": prior_lim_mem is not None,
                "retry": retry_cfg,
                "cpu_window_s": 60,
            },
            manifest={
                "extra": {
                    "dag_id": {"kind": "str", "value": dag_id},
                    "task_id": {"kind": "str", "value": task_id},
                    "map_index": {"kind": "int", "value": map_index},
                }
            },
        )
        state = {"request_model": {"kind": "free"}, "price": {"kind": "packed"}}

        d_obj = eng.decide(ctx, attempt=attempt, mode=mode, state=state, constraints=constraints, budget_ms=eff_budget_ms)
        decision = d_obj.to_dict() if hasattr(d_obj, "to_dict") else dict(d_obj)
        if "id" in decision and "decision_id" not in decision:
            decision["decision_id"] = decision["id"]

        elapsed_ms = (time.monotonic() - t0) * 1000.0
        if elapsed_ms > eff_budget_ms:
            log.warning("rightsizer.airflow: pod_mutation_hook took %.1fms > budget %dms; keeping original pod (S1)", elapsed_ms, eff_budget_ms)
            return pod

        if cache_key is not None:
            with _MAPPED_CACHE_LOCK:
                _MAPPED_GROUP_CACHE[cache_key] = copy.deepcopy(decision)
                _MAPPED_GROUP_CACHE.move_to_end(cache_key)
                while len(_MAPPED_GROUP_CACHE) > MAX_MAPPED_GROUP_CACHE:
                    _MAPPED_GROUP_CACHE.popitem(last=False)

        _apply_decision_to_pod(pod, container, decision, key, prior_mem, prior_lim_mem)
        return pod
    except CONTROL_FLOW:
        raise
    except BaseException as exc:
        # S1: pod_mutation_hook is fail-closed in Airflow; NEVER propagate exceptions.
        log.debug("rightsizer.airflow: pod_mutation_hook S1 fallback (%s)", exc)
        return pod
