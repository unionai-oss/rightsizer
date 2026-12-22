"""Metaflow ``@rightsize`` step decorator (orchestrators.md §2).

Also re-exported as ``metaflow_extensions.rightsizer.plugins.rightsize_decorator.RightsizeStepDecorator``
so Metaflow discovers ``@rightsize`` automatically (and works with
``METAFLOW_DEFAULT_DECOSPECS=rightsize``).

Key spec invariants:
- Snapshots ``@resources``, ``@kubernetes``, and ``@batch`` attributes in
  ``step_init`` and restores them at the start of EVERY ``runtime_step_cli``
  call so an S1 fallback on attempt 2 never inherits attempt 1's reduced size.
- Writes decided CPU & memory into ``@resources``, the compute decorator
  (``@kubernetes`` / ``@batch``), AND ``cli_args.command_options`` so decorator
  ordering does not matter.
- Sets ``RIGHTSIZER_DECIDED``, ``RIGHTSIZER_DECISION`` (canonical ``DecisionEnv``
  JSON), and ``RIGHTSIZER_ATTEMPT`` (canonical ``AttemptContext`` JSON) in
  ``cli_args.env``, plus ``rightsizer.io/decision-id`` annotation on
  ``@kubernetes``.
- Marks Metaflow defaults (``cpu=1``, ``memory=4096``) as ``Prior.defaulted``.
- ``@kubernetes(qos="Burstable")`` -> ``memory_enforced=False``;
  ``qos="Guaranteed"`` -> ``memory_enforced=True``.
- ``@batch(use_tmpfs=True)`` without explicit ``tmpfs_size`` holds memory reductions.
- Deploy-time compiles (``argo-workflows/step-functions/airflow create``) apply
  increases only unless ``reconcile=True`` (``rsz metaflow reconcile``).
- In-task RSS sampler in ``task_pre_step`` / ``task_finished`` persists
  ``RunRecord`` to the configured sink or history store.
"""

from __future__ import annotations

import copy
import datetime as _dt
import logging
import os
import resource
import sys
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import (
    CONTROL_FLOW,
    MIB,
    decision_env_payload,
    extract_decision_id,
    is_reduction,
    parse_bool,
    platform_config,
    sanitize_segment,
    sanitize_suffix,
)
from rightsizer_runtime.env import ATTEMPT_ENV, DECISION_ENV
from rightsizer_runtime.wire import ACCELERATORS

log = logging.getLogger("rightsizer.metaflow")

DECISION_ANNOTATION = "rightsizer.io/decision-id"
DECIDED_ENV = "RIGHTSIZER_DECIDED"
METAFLOW_DEFAULT_CPU = 1
METAFLOW_DEFAULT_MEM_MIB = 4096
_DEPLOY_SUBCOMMANDS = frozenset({"argo-workflows", "step-functions", "airflow"})
_DISTRIBUTED_DECORATORS = frozenset({"parallel", "torchrun", "mpi", "deepspeed"})

_GPU_ALIASES = {
    "T4": "T4-16G",
    "L4": "L4-24G",
    "A10G": "A10G-24G",
    "L40S": "L40S-48G",
    "A100": "A100-40G",
    "A100-40GB": "A100-40G",
    "A100-80GB": "A100-80G",
    "H100": "H100-80G",
    "H200": "H200-141G",
    "B200": "B200-180G",
}


def _normalize_gpu_accel(raw: Any) -> str:
    if not raw:
        return "unknown-gpu"
    s = str(raw).strip()
    if s in ACCELERATORS:
        return s
    up = s.upper().replace("_", "-")
    if up in ACCELERATORS:
        return up
    return _GPU_ALIASES.get(up, "unknown-gpu")


def _step_decorator_base() -> type:
    mod = sys.modules.get("metaflow.decorators")
    base = getattr(mod, "StepDecorator", None) if mod is not None else None
    return base if isinstance(base, type) else object


def metaflow_key(namespace: str, flow_name: str, step_name: str) -> str:
    """Build ``metaflow://{namespace}/{flow}/{step}`` (1-segment tenant)."""
    ns = sanitize_segment(namespace, "default")
    suffix = sanitize_suffix(f"{flow_name}/{step_name}", "flow/step")
    return f"metaflow://{ns}/{suffix}"


def _parse_int_or_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _current_rss_bytes() -> int:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(ru if sys.platform == "darwin" else ru * 1024)


class _TaskSampler:
    def __init__(self, interval_s: float = 0.5) -> None:
        self.interval_s = max(0.05, float(interval_s))
        self.peak_rss_bytes: int = 0
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _tick(self) -> None:
        rss = _current_rss_bytes()
        if rss > self.peak_rss_bytes:
            self.peak_rss_bytes = rss

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._tick()
            except Exception:
                pass
            self._stop.wait(self.interval_s)

    def start(self) -> None:
        self._tick()
        self._thread = threading.Thread(target=self._loop, name="rightsizer-metaflow-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        try:
            self._tick()
        except Exception:
            pass


class RightsizeStepDecorator(_step_decorator_base()):
    """Metaflow ``@rightsize`` step decorator (orchestrators.md §2)."""

    name = "rightsize"
    defaults: Dict[str, Any] = {
        "mode": None,
        "namespace": None,
        "reconcile": False,
        "sampler": True,
        "sampler_interval_s": 0.5,
    }

    def __init__(
        self,
        attributes: Optional[Mapping[str, Any]] = None,
        statically_defined: bool = False,
        *,
        engine: Any = None,
        sink: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        merged = dict(self.defaults)
        if attributes:
            merged.update(attributes)
        self.attributes: Dict[str, Any] = merged
        self.statically_defined = statically_defined
        self._engine = engine
        self._sink = sink
        self._flow_name: str = "flow"
        self._step_name: str = "step"
        self._decos: List[Any] = []
        self._snapshots: Dict[int, Dict[str, Any]] = {}
        self._sampler: Optional[_TaskSampler] = None
        self._task_t0: float = 0.0
        self._task_started: Optional[_dt.datetime] = None
        self._task_inv_id: Optional[str] = None
        self.last_decision: Optional[Dict[str, Any]] = None

    def __call__(self, func: Callable[..., Any]) -> Callable[..., Any]:
        """Support ``@rightsize(...)`` decoration on a Metaflow step method."""
        decos = getattr(func, "decorators", None)
        if not isinstance(decos, list):
            decos = []
            setattr(func, "decorators", decos)
        decos.append(self)
        return func

    def _find_deco(self, name: str) -> Optional[Any]:
        for d in self._decos:
            if getattr(d, "name", None) == name:
                return d
        return None

    def _compute_deco(self) -> Optional[Any]:
        for cname in ("kubernetes", "batch"):
            d = self._find_deco(cname)
            if d is not None:
                return d
        return None

    def step_init(
        self,
        flow: Any,
        graph: Any,
        step_name: str,
        decorators: Sequence[Any],
        environment: Any = None,
        flow_datastore: Any = None,
        logger: Any = None,
    ) -> None:
        """Snapshot ``@resources`` & compute decorator attributes before any attempt mutates them."""
        self._flow_name = getattr(flow, "name", None) or type(flow).__name__
        self._step_name = step_name
        self._decos = list(decorators)
        self._snapshots = {}
        for d in self._decos:
            if getattr(d, "name", None) in ("resources", "kubernetes", "batch"):
                attrs = getattr(d, "attributes", None)
                if isinstance(attrs, dict):
                    self._snapshots[id(d)] = copy.deepcopy(attrs)

    def _restore_snapshots(self) -> None:
        for d in self._decos:
            snap = self._snapshots.get(id(d))
            if snap is not None and isinstance(getattr(d, "attributes", None), dict):
                d.attributes.clear()
                d.attributes.update(copy.deepcopy(snap))

    def _detect_deploy_time(self, cli_args: Any, deploy_time: Optional[bool] = None) -> bool:
        if deploy_time is not None:
            return bool(deploy_time)
        cmds = getattr(cli_args, "commands", None) or ()
        if isinstance(cmds, (list, tuple)):
            lowered = [str(c).lower() for c in cmds]
            if any(c in _DEPLOY_SUBCOMMANDS for c in lowered) and "create" in lowered:
                return True
        return False

    def _extract_prior_and_constraints(self) -> Tuple[Dict[str, Any], List[str], List[Dict[str, Any]], Dict[str, Any], bool, str]:
        res_d = self._find_deco("resources")
        comp_d = self._compute_deco()
        res_attrs = getattr(res_d, "attributes", {}) if res_d is not None else {}
        comp_attrs = getattr(comp_d, "attributes", {}) if comp_d is not None else {}

        # Compute decorator overrides @resources; track defaulted axes.
        raw_cpu = comp_attrs.get("cpu") if comp_attrs.get("cpu") is not None else res_attrs.get("cpu")
        raw_mem = comp_attrs.get("memory") if comp_attrs.get("memory") is not None else res_attrs.get("memory")
        raw_gpu = comp_attrs.get("gpu") if comp_attrs.get("gpu") is not None else res_attrs.get("gpu")

        cpu_val = _parse_int_or_float(raw_cpu)
        mem_mib = _parse_int_or_float(raw_mem)
        gpu_cnt = int(_parse_int_or_float(raw_gpu) or 0)

        defaulted: List[str] = []
        if cpu_val is None:
            cpu_val = float(METAFLOW_DEFAULT_CPU)
            defaulted.append("cpu")
        elif cpu_val == METAFLOW_DEFAULT_CPU and not res_attrs.get("_explicit_cpu") and not comp_attrs.get("_explicit_cpu"):
            if getattr(comp_d, "defaults", {}).get("cpu") == raw_cpu or getattr(res_d, "defaults", {}).get("cpu") == raw_cpu:
                defaulted.append("cpu")

        if mem_mib is None:
            mem_mib = float(METAFLOW_DEFAULT_MEM_MIB)
            defaulted.append("memory")
        elif mem_mib == METAFLOW_DEFAULT_MEM_MIB and not res_attrs.get("_explicit_memory") and not comp_attrs.get("_explicit_memory"):
            if getattr(comp_d, "defaults", {}).get("memory") == raw_mem or getattr(res_d, "defaults", {}).get("memory") == raw_mem:
                defaulted.append("memory")

        prior_req: Dict[str, Any] = {
            "cpu": int(round(cpu_val * 1000)),
            "memory": int(round(mem_mib * MIB)),
        }
        if gpu_cnt > 0:
            gpu_type = _normalize_gpu_accel(comp_attrs.get("gpu_type") or comp_attrs.get("gpu_vendor"))
            prior_req["gpu"] = {"accel": gpu_type, "count": gpu_cnt}

        held: List[Dict[str, Any]] = []
        floor: Dict[str, Any] = {}
        memory_enforced = True
        backend = getattr(comp_d, "name", "local") if comp_d is not None else "local"

        # Distributed steps held.
        if any(getattr(d, "name", None) in _DISTRIBUTED_DECORATORS for d in self._decos):
            for ax in ("memory", "cpu", "gpu_type"):
                held.append({"axis": ax, "reason": "distributed", "detail": "distributed Metaflow step held"})

        if backend == "kubernetes":
            qos = str(comp_attrs.get("qos") or "Guaranteed").lower()
            if qos == "burstable":
                memory_enforced = False
        elif backend == "batch":
            if parse_bool(comp_attrs.get("use_tmpfs")) and not comp_attrs.get("tmpfs_size"):
                held.append(
                    {
                        "axis": "memory",
                        "reason": "platform",
                        "detail": "@batch(use_tmpfs=True) without tmpfs_size: shrinking memory shrinks /tmp (orchestrators.md §2.2)",
                    }
                )
            shm = _parse_int_or_float(comp_attrs.get("shared_memory"))
            if shm and shm > 0:
                floor["memory"] = int((shm + 1) * MIB)

        return prior_req, defaulted, held, floor, memory_enforced, backend

    def runtime_step_cli(
        self,
        cli_args: Any,
        retry_count: int,
        max_user_code_retries: int,
        ubf_context: Any = None,
        *,
        deploy_time: Optional[bool] = None,
    ) -> Optional[Dict[str, Any]]:
        """Size resources before launching a Metaflow step attempt (S1 safe)."""
        # Always restore snapshot first so S1 fallback on attempt >= 2 never inherits attempt 1's edits!
        self._restore_snapshots()

        try:
            prior_req, defaulted, held, floor, memory_enforced, backend = self._extract_prior_and_constraints()

            from rightsizer import Context, default_engine
            from rightsizer_runtime import AttemptContext

            eng = self._engine if self._engine is not None else default_engine()
            mf_cfg = platform_config(eng, "metaflow")
            ns = self.attributes.get("namespace") or mf_cfg.get("namespace") or os.environ.get("METAFLOW_NAMESPACE") or "default"
            eff_backend = backend if backend != "local" else str(mf_cfg.get("backend") or "local")
            budget_ms = int(mf_cfg["decide_budget_ms"]) if mf_cfg.get("decide_budget_ms") is not None else None
            key = metaflow_key(str(ns), self._flow_name, self._step_name)

            attempt_num = int(retry_count) + 1
            max_attempts = int(max_user_code_retries) + 1
            retry_cfg: Dict[str, Any] = {"same_size": 0}
            if max_attempts > 1:
                retry_cfg["ladder"] = {
                    "memory_factor": 2.0,
                    "max_steps": max(1, max_attempts - 1),
                    "driver": "orchestrator",
                }

            constraints: Dict[str, Any] = {}
            if held:
                constraints["held"] = held
            if floor:
                constraints["floor"] = floor

            inv_id = os.environ.get("METAFLOW_TASK_ID") or f"{self._flow_name}/{self._step_name}"
            attempt_ctx = AttemptContext(invocation_id=inv_id, attempt=attempt_num, max_attempts=max_attempts)

            ctx = Context(
                key=key,
                unit=self._step_name,
                prior={"spec": {"requests": prior_req, "limits": {}}, "defaulted": defaulted},
                platform={
                    "kind": "metaflow",
                    "memory_enforced": memory_enforced,
                    "retry": retry_cfg,
                    "cpu_window_s": 60,
                },
                manifest={"extra": {"backend": {"kind": "str", "value": eff_backend}}},
            )
            state = {"request_model": {"kind": "free"}, "price": {"kind": "packed"}}
            # S4: without node shapes, clamp increases above prior unless on a retry escalation attempt.
            if attempt_num == 1 and "ceiling" not in constraints:
                ceil: Dict[str, Any] = {}
                if "cpu" in prior_req:
                    ceil["cpu"] = prior_req["cpu"]
                if "memory" in prior_req:
                    ceil["memory"] = prior_req["memory"]
                if ceil:
                    constraints["ceiling"] = ceil
                    constraints["ceiling_reason"] = "no_platform_state"

            d_obj = eng.decide(ctx, attempt=attempt_ctx, mode=self.attributes.get("mode"), state=state, constraints=constraints, budget_ms=budget_ms)
            decision = d_obj.to_dict() if hasattr(d_obj, "to_dict") else dict(d_obj)
            if "id" in decision and "decision_id" not in decision:
                decision["decision_id"] = decision["id"]

            self.last_decision = decision
            d_id = str(decision.get("decision_id") or decision.get("id") or "")
            d_mode = str(decision.get("mode", "recommend")).lower()

            # Propagate env markers so downstream hooks (AWS botocore / K8s webhook) do not double-size.
            env_map = getattr(cli_args, "env", None)
            if isinstance(env_map, dict):
                marker = decision_env_payload(decision, fallback_key=key)
                if d_id and d_mode != "off":
                    env_map[DECIDED_ENV] = d_id
                if marker:
                    env_map[DECISION_ENV] = marker
                env_map[ATTEMPT_ENV] = attempt_ctx.to_json()

            # Stamp K8s annotation on @kubernetes decorator.
            k8s_d = self._find_deco("kubernetes")
            if k8s_d is not None and d_id and d_mode != "off" and isinstance(getattr(k8s_d, "attributes", None), dict):
                anns = dict(k8s_d.attributes.get("annotations") or {})
                anns[DECISION_ANNOTATION] = d_id
                k8s_d.attributes["annotations"] = anns

            if d_mode == "enforce":
                applied_req = (decision.get("applied") or {}).get("requests") or {}
                is_deploy = self._detect_deploy_time(cli_args, deploy_time=deploy_time)
                reconcile = parse_bool(self.attributes.get("reconcile"), False)
                reduced = is_reduction(prior_req, applied_req)
                if is_deploy and reduced and not reconcile:
                    return decision

                held_axes = {h["axis"] for h in held}
                new_cpu_val: Optional[int] = None
                new_mem_mib: Optional[int] = None
                if "cpu" not in held_axes and applied_req.get("cpu") is not None:
                    new_cpu_val = max(1, int(round(int(applied_req["cpu"]) / 1000.0)))
                if "memory" not in held_axes and applied_req.get("memory") is not None:
                    new_mem_mib = max(128, (int(applied_req["memory"]) + MIB - 1) // MIB)

                # Write to @resources, compute decorator (@kubernetes/@batch), AND cli_args.command_options
                # so decorator registration order never breaks enforcement (orchestrators.md §2.1).
                for d_name in ("resources", "kubernetes", "batch"):
                    d = self._find_deco(d_name)
                    if d is not None and isinstance(getattr(d, "attributes", None), dict):
                        if new_cpu_val is not None:
                            d.attributes["cpu"] = new_cpu_val
                        if new_mem_mib is not None:
                            d.attributes["memory"] = new_mem_mib

                cmd_opts = getattr(cli_args, "command_options", None)
                if isinstance(cmd_opts, dict) and backend in ("kubernetes", "batch"):
                    if new_cpu_val is not None:
                        cmd_opts["cpu"] = new_cpu_val
                    if new_mem_mib is not None:
                        cmd_opts["memory"] = new_mem_mib

            return decision
        except CONTROL_FLOW:
            raise
        except BaseException as exc:
            # S1: restore snapshots cleanly so Metaflow proceeds with original prior.
            log.debug("rightsizer.metaflow: S1 fallback (%s); restoring original attributes", exc)
            self._restore_snapshots()
            return None

    def task_pre_step(
        self,
        step_name: str,
        task_datastore: Any = None,
        metadata: Any = None,
        run_id: Optional[str] = None,
        task_id: Optional[str] = None,
        flow: Any = None,
        graph: Any = None,
        retry_count: int = 0,
        max_user_code_retries: int = 0,
        ubf_context: Any = None,
        inputs: Any = None,
    ) -> None:
        """Start the in-task RSS sampler before user step code runs."""
        if run_id or task_id:
            self._task_inv_id = f"{run_id}/{task_id}" if (run_id and task_id) else str(task_id or run_id)
        if not parse_bool(self.attributes.get("sampler"), True):
            return
        try:
            if flow is not None:
                self._flow_name = getattr(flow, "name", None) or type(flow).__name__
            self._step_name = step_name
            self._task_started = _dt.datetime.now(tz=_dt.timezone.utc)
            self._task_t0 = time.monotonic()
            self._sampler = _TaskSampler(interval_s=float(self.attributes.get("sampler_interval_s", 0.5)))
            self._sampler.start()
        except Exception:
            self._sampler = None

    def task_finished(
        self,
        step_name: str,
        flow: Any = None,
        graph: Any = None,
        is_task_ok: bool = True,
        retry_count: int = 0,
        max_user_code_retries: int = 0,
        **_kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Stop the in-task sampler and emit/persist a ``RunRecord``."""
        try:
            peak_rss = 0
            if self._sampler is not None:
                self._sampler.stop()
                peak_rss = self._sampler.peak_rss_bytes
                self._sampler = None
            dur = max(0.0, time.monotonic() - self._task_t0) if self._task_t0 else None
            ns = self.attributes.get("namespace") or os.environ.get("METAFLOW_NAMESPACE") or "default"
            flow_name = (getattr(flow, "name", None) or type(flow).__name__) if flow is not None else self._flow_name
            started = self._task_started or _dt.datetime.now(tz=_dt.timezone.utc)
            rec: Dict[str, Any] = {
                "v": 1,
                "key": metaflow_key(str(ns), flow_name, step_name),
                "invocation_id": self._task_inv_id or os.environ.get("METAFLOW_TASK_ID") or str(uuid.uuid4()),
                "attempt": int(retry_count) + 1,
                "decision_id": extract_decision_id(os.environ.get(DECISION_ENV)),
                "started_at": started.isoformat().replace("+00:00", "Z"),
                "status": "succeeded" if is_task_ok else "failed",
                "status_confidence": "observed",
                "memory_peak": {
                    "value": float(peak_rss),
                    "censor": "exact",
                    "resolution_s": float(self.attributes.get("sampler_interval_s", 0.5)),
                },
                "duration_s": dur,
                "source": {"kind": "self_report"},
                "trust": "unverified",
            }
            if self._sink is not None:
                self._sink(rec)
            else:
                store_uri = os.environ.get("RIGHTSIZER__HISTORY__URI") or os.environ.get("RIGHTSIZER_STORE")
                if store_uri:
                    from rightsizer_runtime.record import RunRecordWriter
                    from rightsizer_runtime.wire import RunRecord

                    w = RunRecordWriter(store_uri)
                    w.write(RunRecord.from_dict(rec, allow_unknown=True))
                    w.flush()
                elif self._engine is not None and hasattr(self._engine, "outcome"):
                    self._engine.outcome(rec)
            return rec
        except Exception:
            return None


def rightsize(fn: Optional[Callable[..., Any]] = None, **kwargs: Any) -> Any:
    """Metaflow step decorator supporting both ``@rightsize`` and ``@rightsize(...)``."""
    deco = RightsizeStepDecorator(attributes=kwargs, statically_defined=True)
    if fn is not None:
        return deco(fn)
    return deco
