"""Vertex AI SDK wrapper: ``rs.gcp.vertex.sized(job)`` (managed-ml.md §1.1).

Wraps ``google.cloud.aiplatform.CustomJob`` (or any duck-typed CustomJob object
exposing ``worker_pool_specs`` / ``job_spec`` and ``run()``/``submit()``).

S1: any rightsizer error is logged and the user's job runs untouched.
"""

from __future__ import annotations

import copy
import json
import logging
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    filter_catalog,
    merge_catalog,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.vertex._catalog import resolve_machine_spec, vertex_catalog
from rightsizer_runtime.wire import Mode

log = logging.getLogger("rightsizer.vertex")


def _get(obj: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for k in keys:
        if k in obj and obj[k] is not None:
            return obj[k]
    return default


def _usage_from_strategy(strategy: Optional[str]) -> str:
    s = (strategy or "STANDARD").upper()
    if s == "SPOT":
        return "spot"
    if s == "FLEX_START":
        return "flex_start"
    return "standard"


def _has_decision_marker(pool: Mapping[str, Any]) -> bool:
    for spec_key in ("container_spec", "containerSpec", "python_package_spec", "pythonPackageSpec"):
        spec = pool.get(spec_key)
        if isinstance(spec, Mapping):
            for entry in spec.get("env") or ():
                if isinstance(entry, Mapping) and entry.get("name") == "RIGHTSIZER_DECISION":
                    return True
    return False


def _inject_env(pool: Dict[str, Any], name: str, value: str) -> None:
    for spec_key in ("container_spec", "containerSpec", "python_package_spec", "pythonPackageSpec"):
        spec = pool.get(spec_key)
        if isinstance(spec, dict):
            envs = list(spec.get("env") or [])
            envs = [e for e in envs if not (isinstance(e, Mapping) and e.get("name") == name)]
            envs.append({"name": name, "value": value})
            spec["env"] = envs
            return


def _wrap_self_report_command(pool: Dict[str, Any]) -> None:
    """Prepend ``python -m rightsizer.run --`` to a container_spec command if present."""
    for spec_key in ("container_spec", "containerSpec"):
        spec = pool.get(spec_key)
        if isinstance(spec, dict):
            cmd = spec.get("command")
            if isinstance(cmd, list) and cmd and "rightsizer.run" not in " ".join(str(c) for c in cmd):
                spec["command"] = ["python3", "-m", "rightsizer.run", "--", *cmd]
                return


def size_job_spec(
    job_spec: Mapping[str, Any],
    *,
    display_name: str = "custom-job",
    project: str = "default",
    principal: str = "default",
    engine: Any = None,
    mode: Optional[Any] = None,
    families: Optional[Sequence[str]] = None,
    allowed_machine_types: Optional[Sequence[str]] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
    self_report: bool = False,
    store_uri: Optional[str] = None,
) -> Tuple[Dict[str, Any], List[Any]]:
    """Size a Vertex AI CustomJob spec dictionary.

    Returns ``(updated_spec, decisions)``. Never mutates the input mapping.
    """
    from rightsizer import Context, default_engine

    eng = engine if engine is not None else default_engine()
    spec = copy.deepcopy(dict(job_spec))
    pools = _get(spec, "worker_pool_specs", "workerPoolSpecs")
    if not isinstance(pools, list) or not pools:
        return spec, []

    if any(isinstance(p, Mapping) and _has_decision_marker(p) for p in pools):
        return spec, []

    catalog = merge_catalog(vertex_catalog(), extra_shapes or ())
    scheduling = spec.get("scheduling") if isinstance(spec.get("scheduling"), Mapping) else {}
    strategy = _get(scheduling, "strategy", default="STANDARD")
    restart = bool(_get(scheduling, "restart_job_on_worker_restart", "restartJobOnWorkerRestart", default=False))
    tenant = f"{sanitize_segment(project)}/{sanitize_segment(principal)}"

    decisions: List[Any] = []
    for idx, pool in enumerate(pools):
        if not isinstance(pool, dict):
            continue
        ms = _get(pool, "machine_spec", "machineSpec")
        if not isinstance(ms, dict):
            continue
        mt_key = "machine_type" if "machine_type" in ms else ("machineType" if "machineType" in ms else "machine_type")
        machine_type = str(ms.get(mt_key) or "n1-standard-4")
        accel_type = _get(ms, "accelerator_type", "acceleratorType")
        accel_count = _get(ms, "accelerator_count", "acceleratorCount")
        gpu_partition = _get(ms, "gpu_partition_size", "gpuPartitionSize")
        tpu_topology = _get(ms, "tpu_topology", "tpuTopology")
        replicas = int(_get(pool, "replica_count", "replicaCount", default=1) or 1)

        if gpu_partition and int(accel_count or 1) != 1:
            log.warning("rightsizer.vertex: gpu_partition_size requires accelerator_count == 1; keeping prior")
            continue

        resolved = resolve_machine_spec(catalog, machine_type, accel_type, accel_count)
        prior_dict = shape_to_prior_dict(resolved) if resolved is not None else {"requests": {}, "limits": {}}
        distributed = idx > 0 or replicas > 1

        held: List[Dict[str, Any]] = []
        if distributed:
            for ax in ("memory", "cpu", "gpu_type"):
                held.append({"axis": ax, "reason": "distributed", "detail": "distributed worker pool: held in v1"})
        if gpu_partition:
            held.append({"axis": "gpu_type", "reason": "platform", "detail": "MIG gpu_partition_size set: GPU held"})
        if tpu_topology:
            for ax in ("memory", "cpu", "gpu_type"):
                held.append({"axis": ax, "reason": "platform", "detail": "TPU topology set: machine spec held"})
        if resolved is None:
            for ax in ("memory", "cpu"):
                held.append({"axis": ax, "reason": "platform", "detail": f"machine_type {machine_type!r} not in catalog"})

        filtered = filter_catalog(catalog, machine_type, families=families, allowed=allowed_machine_types)
        if accel_type and int(accel_count or 0) > 0 and machine_type.startswith("n1-"):
            filtered = [
                s
                for s in (
                    resolve_machine_spec(catalog, sh["name"], accel_type, int(accel_count))
                    for sh in filtered
                )
                if s is not None
            ]

        suffix = (
            sanitize_suffix(f"custom-job/{display_name}", "custom-job")
            if len(pools) == 1
            else sanitize_suffix(f"custom-job/{display_name}/pool-{idx}", "custom-job")
        )
        key = f"gcp://{tenant}/{suffix}"
        platform_ref = {
            "kind": "gcp",
            "cpu_window_s": 60,
            "memory_enforced": True,
            "retry": {"same_size": 1 if restart else 0},
        }
        ctx = Context(
            key=key,
            unit=f"worker_pool_specs[{idx}]",
            prior=prior_dict,
            platform=platform_ref,
            manifest={"distributed": distributed, "extra": {"machine_type": {"kind": "str", "value": machine_type}}},
        )
        state = {
            "request_model": {"kind": "catalog", "shapes": filtered},
            "price": {"kind": "instance", "usage": _usage_from_strategy(strategy)},
            "cpu_granularity": 1000,
        }
        constraints: Dict[str, Any] = {"held": held} if held else {}
        decision = eng.decide(ctx, mode=mode, state=state, constraints=constraints)
        decisions.append(decision)

        if decision.mode is Mode.ENFORCE and decision.shape and decision.shape != machine_type:
            ms[mt_key] = decision.shape

        marker = json.dumps(
            {
                "v": 1,
                "decision_id": decision.id,
                "key": decision.key,
                "mode": decision.mode.value,
                "applied": decision.applied.to_dict(),
                "origin_prior": decision.prior.to_dict(),
            }
        )
        _inject_env(pool, "RIGHTSIZER_DECISION", marker)
        if store_uri:
            _inject_env(pool, "RIGHTSIZER__HISTORY__URI", store_uri)
        if self_report:
            _wrap_self_report_command(pool)

    return spec, decisions


class SizedCustomJob:
    """Transparent wrapper around a Vertex AI ``CustomJob`` (managed-ml.md §1.1)."""

    def __init__(
        self,
        job: Any,
        *,
        engine: Any = None,
        project: Optional[str] = None,
        principal: Optional[str] = None,
        mode: Optional[Any] = None,
        families: Optional[Sequence[str]] = None,
        allowed_machine_types: Optional[Sequence[str]] = None,
        extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
        self_report: bool = False,
        store_uri: Optional[str] = None,
    ) -> None:
        self._job = job
        self._engine = engine
        self._project = project
        self._principal = principal
        self._mode = mode
        self._families = families
        self._allowed_machine_types = allowed_machine_types
        self._extra_shapes = extra_shapes
        self._self_report = self_report
        self._store_uri = store_uri
        self.last_decisions: List[Any] = []

    def _apply_sizing(self) -> None:
        try:
            project = self._project or getattr(self._job, "project", None) or "default"
            principal = self._principal or "default"
            display_name = getattr(self._job, "display_name", None) or "custom-job"

            # Support both SDK CustomJob (`job_spec` dict/proto or `worker_pool_specs` attr)
            # and dict-like job wrappers.
            raw_spec: Optional[Dict[str, Any]] = None
            target_attr: Optional[str] = None
            if isinstance(self._job, dict):
                raw_spec = self._job.get("job_spec") or self._job.get("jobSpec") or self._job
                target_attr = "__dict_root__"
            elif isinstance(getattr(self._job, "job_spec", None), Mapping):
                raw_spec = dict(self._job.job_spec)
                target_attr = "job_spec"
            elif isinstance(getattr(self._job, "worker_pool_specs", None), list):
                raw_spec = {"worker_pool_specs": self._job.worker_pool_specs}
                target_attr = "worker_pool_specs"
            elif hasattr(self._job, "_gca_resource"):
                # google-cloud-aiplatform CustomJob stores a proto in _gca_resource.
                res = self._job._gca_resource
                pools = []
                for p in getattr(res.job_spec, "worker_pool_specs", []):
                    ms = p.machine_spec
                    pools.append(
                        {
                            "replica_count": p.replica_count,
                            "machine_spec": {
                                "machine_type": ms.machine_type,
                                "accelerator_type": getattr(ms.accelerator_type, "name", str(ms.accelerator_type or "")),
                                "accelerator_count": ms.accelerator_count,
                            },
                        }
                    )
                raw_spec = {"worker_pool_specs": pools}
                target_attr = "_gca_resource"

            if raw_spec is None:
                return

            updated, decisions = size_job_spec(
                raw_spec,
                display_name=str(display_name),
                project=str(project),
                principal=str(principal),
                engine=self._engine,
                mode=self._mode,
                families=self._families,
                allowed_machine_types=self._allowed_machine_types,
                extra_shapes=self._extra_shapes,
                self_report=self._self_report,
                store_uri=self._store_uri,
            )
            self.last_decisions = decisions

            if target_attr == "__dict_root__":
                if "job_spec" in self._job:
                    self._job["job_spec"] = updated
                elif "jobSpec" in self._job:
                    self._job["jobSpec"] = updated
                else:
                    self._job.update(updated)
            elif target_attr == "job_spec":
                self._job.job_spec = updated
            elif target_attr == "worker_pool_specs":
                self._job.worker_pool_specs = updated.get("worker_pool_specs", self._job.worker_pool_specs)
            elif target_attr == "_gca_resource":
                res = self._job._gca_resource
                for proto_pool, upd_pool in zip(res.job_spec.worker_pool_specs, updated.get("worker_pool_specs", [])):
                    new_mt = upd_pool.get("machine_spec", {}).get("machine_type")
                    if new_mt:
                        proto_pool.machine_spec.machine_type = new_mt
        except Exception as e:
            # S1: never fail the user's job submission.
            log.warning("rightsizer.vertex: sizing failed; running with prior (%s)", e)

    def run(self, *args: Any, **kwargs: Any) -> Any:
        self._apply_sizing()
        return self._job.run(*args, **kwargs)

    def submit(self, *args: Any, **kwargs: Any) -> Any:
        self._apply_sizing()
        return self._job.submit(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._job, name)


def sized(job: Any, **kwargs: Any) -> SizedCustomJob:
    """Wrap a Vertex AI ``CustomJob`` so ``.run()`` / ``.submit()`` sizes it first."""
    return SizedCustomJob(job, **kwargs)
