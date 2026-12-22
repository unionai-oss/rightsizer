"""SkyPilot ``AdminPolicy`` plugin ``rightsizer.skypilot.Policy`` (launchers.md §1).

STRICTLY STDLIB-ONLY AT TOP LEVEL: SkyPilot imports configured admin policies
outside its own exception guard, so module import must never touch optional
dependencies or native extensions.
"""

from __future__ import annotations

import copy
import hashlib
import logging
import math
import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

log = logging.getLogger("rightsizer.skypilot")

GIB = 1 << 30
DECISION_ENV = "RIGHTSIZER_DECISION"
DECISION_ANNOTATION = "rightsizer.io/decision-id"
DEFAULT_DECIDE_BUDGET_MS = 1000
OUTCOME_BACKENDS = frozenset({"kubernetes", "k8s", "slurm"})
_CONTROL_FLOW = (KeyboardInterrupt, SystemExit, GeneratorExit)

_ACCEL_MAP = {
    "T4": "T4-16G",
    "T4-16G": "T4-16G",
    "L4": "L4-24G",
    "L4-24G": "L4-24G",
    "A10G": "A10G-24G",
    "A10G-24G": "A10G-24G",
    "L40S": "L40S-48G",
    "L40S-48G": "L40S-48G",
    "A100": "A100-40G",
    "A100-40GB": "A100-40G",
    "A100-40G": "A100-40G",
    "A100-80GB": "A100-80G",
    "A100-80G": "A100-80G",
    "H100": "H100-80G",
    "H100-80GB": "H100-80G",
    "H100-80G": "H100-80G",
    "H200": "H200-141G",
    "H200-141G": "H200-141G",
    "B200": "B200-180G",
    "B200-180G": "B200-180G",
}


def _sky_admin_policy_base() -> type:
    """Subclass ``sky.AdminPolicy`` iff ``sky`` is already loaded in ``sys.modules``."""
    sky_mod = sys.modules.get("sky")
    base = getattr(sky_mod, "AdminPolicy", None) if sky_mod is not None else None
    return base if isinstance(base, type) else object


@dataclass
class MutatedUserRequest:
    """Fallback return container matching ``sky.MutatedUserRequest`` when ``sky`` is absent."""

    task: Any
    skypilot_config: Any


def _wrap_mutated(task: Any, skypilot_config: Any) -> Any:
    sky_mod = sys.modules.get("sky")
    cls = getattr(sky_mod, "MutatedUserRequest", None) if sky_mod is not None else None
    if cls is not None:
        return cls(task=task, skypilot_config=skypilot_config)
    return MutatedUserRequest(task=task, skypilot_config=skypilot_config)


def _builtin_catalog() -> List[Dict[str, Any]]:
    def _sh(name: str, vcpus: int, mem_gib: int, fam: str, price: float, gpu: Optional[Tuple[str, int]] = None) -> Dict[str, Any]:
        mem = mem_gib * GIB
        res = min(int(round(mem * 0.05)), 4 * GIB)
        d: Dict[str, Any] = {
            "name": name,
            "cpu": vcpus * 1000,
            "memory": mem,
            "reserved": res,
            "family": fam,
            "price": {"standard": price, "spot": round(price * 0.35, 4)},
        }
        if gpu is not None:
            d["gpu"] = {"accel": gpu[0], "count": gpu[1]}
        return d

    return [
        _sh("cpu-2x8", 2, 8, "cpu", 0.096),
        _sh("cpu-4x16", 4, 16, "cpu", 0.192),
        _sh("cpu-8x32", 8, 32, "cpu", 0.384),
        _sh("cpu-16x64", 16, 64, "cpu", 0.768),
        _sh("cpu-32x128", 32, 128, "cpu", 1.536),
        _sh("cpu-64x256", 64, 256, "cpu", 3.072),
        _sh("gpu-t4-1", 4, 16, "t4", 0.526, ("T4-16G", 1)),
        _sh("gpu-l4-1", 8, 32, "l4", 0.805, ("L4-24G", 1)),
        _sh("gpu-a10g-1", 4, 16, "a10g", 1.006, ("A10G-24G", 1)),
        _sh("gpu-a10g-1-lg", 16, 64, "a10g", 1.624, ("A10G-24G", 1)),
        _sh("gpu-a100-1", 12, 85, "a100", 3.670, ("A100-40G", 1)),
        _sh("gpu-a100-80g-1", 12, 170, "a100-80g", 4.100, ("A100-80G", 1)),
        _sh("gpu-h100-1", 26, 200, "h100", 8.500, ("H100-80G", 1)),
    ]


def parse_sky_scalar(val: Any) -> Tuple[Optional[float], bool]:
    """Parse SkyPilot scalar like ``'8+'``, ``'32'``, ``8`` -> ``(number, has_plus)``."""
    if val is None or isinstance(val, bool):
        return None, False
    if isinstance(val, (int, float)):
        v = float(val)
        return (v, False) if (math.isfinite(v) and v > 0.0) else (None, False)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None, False
        plus = s.endswith("+")
        core = s[:-1].strip() if plus else s
        try:
            v = float(core)
            return (v, plus) if (math.isfinite(v) and v > 0.0) else (None, False)
        except ValueError:
            return None, False
    return None, False


def format_sky_scalar(val: float, plus: bool) -> Any:
    """Format a SkyPilot resource scalar preserving ``+`` vs exact form (launchers.md §1.2)."""
    if abs(val - round(val)) < 1e-6:
        s = str(int(round(val)))
    else:
        s = f"{val:.2f}".rstrip("0").rstrip(".")
    if plus:
        return f"{s}+"
    return int(round(val)) if abs(val - round(val)) < 1e-6 else float(s)


def _parse_sky_accelerators(val: Any) -> Tuple[Optional[Dict[str, Any]], bool]:
    """Parse SkyPilot ``resources.accelerators`` -> ``(gpu_dict, is_multi_candidate)``."""
    if val is None:
        return None, False
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None, False
        if ":" in s:
            raw_name, raw_cnt = s.split(":", 1)
            cnt = int(raw_cnt.strip()) if raw_cnt.strip().isdigit() and int(raw_cnt.strip()) > 0 else 1
        else:
            raw_name, cnt = s, 1
        key = raw_name.strip().upper().replace("_", "-")
        return {"accel": _ACCEL_MAP.get(key, "unknown-gpu"), "count": cnt}, False
    if isinstance(val, Mapping):
        if not val:
            return None, False
        multi = len(val) > 1
        first_k, first_v = next(iter(val.items()))
        key = str(first_k).strip().upper().replace("_", "-")
        try:
            cnt = max(1, int(first_v))
        except (TypeError, ValueError):
            cnt = 1
        return {"accel": _ACCEL_MAP.get(key, "unknown-gpu"), "count": cnt}, multi
    if isinstance(val, (list, tuple, set)):
        items = list(val)
        if not items:
            return None, False
        gpu, _ = _parse_sky_accelerators(items[0])
        return gpu, len(items) > 1
    return None, False


def _sanitize_seg(raw: str, fallback: str) -> str:
    clean = "".join(c if (c.isalnum() or c in "._@+=,-") else "-" for c in raw.strip())[:120]
    return fallback if clean in ("", ".", "..") else clean


def _sanitize_suffix(raw: str, fallback: str = "task") -> str:
    parts = []
    for seg in raw.split("/"):
        clean = "".join(c for c in seg if not c.isspace() and ord(c) >= 32)
        if clean and clean not in (".", ".."):
            parts.append(clean)
    return "/".join(parts)[:500] if parts else fallback


def _task_name(task: Any) -> str:
    name = getattr(task, "name", None)
    if isinstance(name, str) and name.strip():
        return _sanitize_suffix(name.strip(), "task")
    # Match Rust `skypilot.rs::digest_setup_run`: sha256(setup.strip() + "\0" + run.strip())[:12]
    setup_cmd = getattr(task, "setup", None) or ""
    run_cmd = getattr(task, "run", None) or ""
    h = hashlib.sha256()
    h.update(str(setup_cmd).strip().encode("utf-8"))
    h.update(b"\0")
    h.update(str(run_cmd).strip().encode("utf-8"))
    return f"task-{h.hexdigest()[:12]}"


def _extract_envs(task: Any) -> Dict[str, str]:
    envs = getattr(task, "envs", None)
    if isinstance(envs, Mapping):
        return {str(k): str(v) for k, v in envs.items()}
    return {}


def _set_task_env(task: Any, key: str, value: str) -> None:
    if hasattr(task, "update_envs") and callable(task.update_envs):
        task.update_envs({key: value})
        return
    envs = getattr(task, "envs", None)
    if isinstance(envs, dict):
        envs[key] = value
    else:
        setattr(task, "envs", {key: value})


def _set_k8s_annotation(skypilot_config: Any, decision_id: str) -> Any:
    """Insert ONLY ``rightsizer.io/decision-id`` into ``kubernetes.pod_config.metadata.annotations``."""
    if skypilot_config is None:
        return skypilot_config
    if hasattr(skypilot_config, "get_nested") and hasattr(skypilot_config, "set_nested"):
        pod_cfg = copy.deepcopy(skypilot_config.get_nested(("kubernetes", "pod_config"), default_value={}) or {})
        meta = pod_cfg.setdefault("metadata", {})
        ann = meta.setdefault("annotations", {})
        ann[DECISION_ANNOTATION] = decision_id
        skypilot_config.set_nested(("kubernetes", "pod_config"), pod_cfg)
        return skypilot_config
    if isinstance(skypilot_config, dict):
        k8s = skypilot_config.setdefault("kubernetes", {})
        pod_cfg = k8s.setdefault("pod_config", {})
        meta = pod_cfg.setdefault("metadata", {})
        ann = meta.setdefault("annotations", {})
        ann[DECISION_ANNOTATION] = decision_id
    return skypilot_config


def _candidate_backends(res: Any) -> List[str]:
    """Identify candidate backends from a SkyPilot Resources object."""
    clouds: List[str] = []
    if res is None:
        return clouds
    cloud = getattr(res, "cloud", None)
    if cloud is not None:
        clouds.append(str(cloud).strip().lower())
    infra = getattr(res, "infra", None)
    if infra is not None:
        infra_cloud = getattr(infra, "cloud", None)
        if infra_cloud is not None:
            clouds.append(str(infra_cloud).strip().lower())
        else:
            clouds.append(str(infra).split("/", 1)[0].strip().lower())
    any_of = getattr(res, "any_of", None) or ()
    for item in any_of:
        c = getattr(item, "cloud", None)
        if c is not None:
            clouds.append(str(c).strip().lower())
    return clouds


def _all_backends_have_outcome_path(backends: Sequence[str], extra_enforce_backends: Sequence[str]) -> bool:
    """Enforce reductions only if every candidate backend has an outcome path (launchers.md §1.3)."""
    if not backends:
        return False
    allowed = set(OUTCOME_BACKENDS) | {b.strip().lower() for b in extra_enforce_backends}
    return all(b in allowed for b in backends)


def _is_feasible(
    catalog: Sequence[Mapping[str, Any]],
    req_cpu_m: Optional[int],
    req_mem_bytes: Optional[int],
    req_gpu: Optional[Mapping[str, Any]] = None,
) -> bool:
    for sh in catalog:
        usable = int(sh["memory"]) - int(sh.get("reserved", 0))
        if req_cpu_m is not None and int(sh["cpu"]) < req_cpu_m:
            continue
        if req_mem_bytes is not None and usable < req_mem_bytes:
            continue
        if req_gpu is not None:
            sg = sh.get("gpu")
            if not isinstance(sg, Mapping):
                continue
            if req_gpu.get("accel") == "unknown-gpu":
                if int(sg.get("count") or 0) < int(req_gpu.get("count") or 1):
                    continue
            elif sg.get("accel") != req_gpu.get("accel") or int(sg.get("count") or 0) != int(req_gpu.get("count") or 1):
                continue
        return True
    return False


class Policy(_sky_admin_policy_base()):
    """SkyPilot ``AdminPolicy`` implementation (``rightsizer.skypilot.Policy``).

    Configure in ``~/.sky/config.yaml``::

        admin_policy: rightsizer.skypilot.Policy
    """

    engine: Any = None
    workspace: Optional[str] = None
    user: Optional[str] = None
    decide_budget_ms: Optional[int] = None
    enforce_backends: Sequence[str] = ()
    catalog: Optional[Sequence[Dict[str, Any]]] = None
    mode: Optional[str] = None

    @classmethod
    def validate_and_mutate(cls, user_request: Any) -> Any:
        """Mutate ``user_request.task`` and ``user_request.skypilot_config`` under S1 guard."""
        task = getattr(user_request, "task", None)
        sky_cfg = getattr(user_request, "skypilot_config", None)
        if task is None:
            return _wrap_mutated(task, sky_cfg)

        orig_task = task
        orig_cfg = sky_cfg
        t0 = time.monotonic()

        try:
            try:
                orig_task = copy.deepcopy(task)
            except Exception:
                orig_task = task
            try:
                orig_cfg = copy.deepcopy(sky_cfg)
            except Exception:
                orig_cfg = sky_cfg

            # 1. Idempotency: already decided -> no-op.
            envs = _extract_envs(task)
            if envs.get(DECISION_ENV):
                return _wrap_mutated(task, sky_cfg)

            # 2. Client-side requests are strictly recommend-only (launchers.md §1.1).
            at_client = bool(getattr(user_request, "at_client_side", False))

            # 3. Extract resources from task; hold multi-candidate resource sets (any_of / ordered).
            raw_res = getattr(task, "resources", None)
            multi_resources = False
            if isinstance(raw_res, (set, list, tuple)):
                items = list(raw_res)
                multi_resources = len(items) > 1
                res = items[0] if items else None
            else:
                res = raw_res
            if res is None:
                return _wrap_mutated(task, sky_cfg)
            if getattr(res, "any_of", None) or getattr(res, "ordered", None):
                multi_resources = True

            cpus_raw = getattr(res, "cpus", None)
            mem_raw = getattr(res, "memory", None)
            cpus_val, cpus_plus = parse_sky_scalar(cpus_raw)
            mem_val, mem_plus = parse_sky_scalar(mem_raw)
            gpu_val, multi_gpu = _parse_sky_accelerators(getattr(res, "accelerators", None))
            num_nodes = int(getattr(task, "num_nodes", 1) or 1)
            distributed = num_nodes > 1

            from rightsizer import Context, default_engine
            from rightsizer._managed import decision_env_payload, platform_config

            eng = cls.engine if cls.engine is not None else default_engine()
            scfg = platform_config(eng, "skypilot")
            budget_ms = int(cls.decide_budget_ms if cls.decide_budget_ms is not None else (scfg.get("decide_budget_ms") or DEFAULT_DECIDE_BUDGET_MS))
            enforce_backends = list(cls.enforce_backends) if cls.enforce_backends else list(scfg.get("enforce_backends") or ())

            catalog = list(cls.catalog) if cls.catalog is not None else _builtin_catalog()
            ws = cls.workspace or scfg.get("workspace") or getattr(user_request, "workspace", None) or os.environ.get("SKYPILOT_WORKSPACE") or "default"
            req_user = getattr(user_request, "user", None)
            if req_user is not None and not isinstance(req_user, str):
                req_user = getattr(req_user, "name", None) or getattr(req_user, "id", None) or str(req_user)
            usr = cls.user or scfg.get("user") or req_user or os.environ.get("USER") or "default"
            key = f"sky://{_sanitize_seg(str(ws), 'default')}/{_sanitize_seg(str(usr), 'default')}/{_task_name(task)}"

            prior_req: Dict[str, Any] = {}
            if cpus_val is not None:
                prior_req["cpu"] = int(round(cpus_val * 1000))
            if mem_val is not None:
                prior_req["memory"] = int(round(mem_val * GIB))
            if gpu_val is not None:
                prior_req["gpu"] = gpu_val

            held = []
            if distributed:
                for ax in ("gpu_type", "memory", "cpu"):
                    held.append({"axis": ax, "reason": "distributed", "detail": f"num_nodes={num_nodes} > 1"})
            if multi_resources:
                for ax in ("memory", "cpu", "gpu_type"):
                    held.append({"axis": ax, "reason": "platform", "detail": "multi-candidate resources / any_of / ordered held in v1"})
            if multi_gpu:
                held.append({"axis": "gpu_type", "reason": "platform", "detail": "multi-candidate accelerators held in v1"})

            restarts = int(getattr(res, "max_restarts_on_errors", 0) or 0)
            eff_mode: Optional[str] = "recommend" if at_client else cls.mode

            ctx = Context(
                key=key,
                unit="resources",
                prior={"requests": prior_req, "limits": {}},
                platform={
                    "kind": "skypilot",
                    "memory_enforced": True,
                    "retry": {"same_size": restarts},
                    "cpu_window_s": 60,
                },
                manifest={
                    "distributed": distributed,
                    "extra": {
                        "cpus_plus": {"kind": "bool", "value": cpus_plus},
                        "mem_plus": {"kind": "bool", "value": mem_plus},
                    },
                },
            )
            state = {
                "request_model": {"kind": "snap", "shapes": catalog, "exact": True, "instance_bounded": True},
                "price": {"kind": "instance", "usage": "standard"},
            }
            constraints: Dict[str, Any] = {"held": held} if held else {}

            d_obj = eng.decide(ctx, mode=eff_mode, state=state, constraints=constraints, budget_ms=budget_ms)
            decision = d_obj.to_dict() if hasattr(d_obj, "to_dict") else dict(d_obj)
            if "id" in decision and "decision_id" not in decision:
                decision["decision_id"] = decision["id"]

            # Enforce decide_budget_ms wallclock guard (S1).
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            if elapsed_ms > budget_ms:
                log.warning("rightsizer.skypilot: decide took %.1fms > budget %dms; reverting (S1)", elapsed_ms, budget_ms)
                return _wrap_mutated(orig_task, orig_cfg)

            d_id = str(decision.get("decision_id") or decision.get("id") or "")
            d_mode = str(decision.get("mode", "recommend")).lower()

            if at_client:
                return _wrap_mutated(orig_task, orig_cfg)

            marker = decision_env_payload(decision, fallback_key=key)
            if marker:
                _set_task_env(task, DECISION_ENV, marker)
            if d_id and d_mode != "off":
                sky_cfg = _set_k8s_annotation(sky_cfg, d_id)

            if d_mode == "enforce" and not held:
                applied_req = (decision.get("applied") or {}).get("requests") or {}
                new_cpu_m = applied_req.get("cpu")
                new_mem_b = applied_req.get("memory")

                # Check if this is a reduction and whether all candidate backends have an outcome path.
                is_red = (
                    (prior_req.get("memory") is not None and new_mem_b is not None and int(new_mem_b) < int(prior_req["memory"]))
                    or (prior_req.get("cpu") is not None and new_cpu_m is not None and int(new_cpu_m) < int(prior_req["cpu"]))
                )
                backends = _candidate_backends(res)
                if is_red and not _all_backends_have_outcome_path(backends, enforce_backends):
                    return _wrap_mutated(task, sky_cfg)

                # Validate feasibility against catalog (S2).
                if not _is_feasible(
                    catalog,
                    int(new_cpu_m) if new_cpu_m is not None else None,
                    int(new_mem_b) if new_mem_b is not None else None,
                    gpu_val,
                ):
                    log.warning("rightsizer.skypilot: proposed size has no feasible catalog match; keeping original (S2)")
                    return _wrap_mutated(orig_task, orig_cfg)

                # Apply while preserving '+' vs exact form (launchers.md §1.2).
                updates: Dict[str, Any] = {}
                if new_cpu_m is not None and cpus_raw is not None:
                    updates["cpus"] = format_sky_scalar(int(new_cpu_m) / 1000.0, cpus_plus)
                if new_mem_b is not None and mem_raw is not None:
                    new_gib = max(1, (int(new_mem_b) + GIB - 1) // GIB)
                    updates["memory"] = format_sky_scalar(float(new_gib), mem_plus)

                if updates:
                    if hasattr(res, "copy") and callable(res.copy) and hasattr(task, "set_resources"):
                        task.set_resources(res.copy(**updates))
                    else:
                        for k, v in updates.items():
                            setattr(res, k, v)

            return _wrap_mutated(task, sky_cfg)
        except _CONTROL_FLOW:
            raise
        except BaseException as exc:
            # S1: NEVER raise UserRequestRejectedByPolicy or any other error.
            log.debug("rightsizer.skypilot: S1 fallback (%s); returning original request", exc)
            return _wrap_mutated(orig_task, orig_cfg)
