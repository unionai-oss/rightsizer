"""dstack server ``Plugin`` and ``ApplyPolicy`` (launchers.md §2).

STRICTLY STDLIB-ONLY AT TOP LEVEL: registered via ``dstack.plugins`` entry point
(``rightsizer = "rightsizer.dstack:Plugin"``) so ``dstack server`` discovers
``Plugin.get_apply_policies()`` and invokes ``ApplyPolicy.on_run_apply`` safely.

Key spec invariants:
- Never raises ``ValueError`` or any exception out of ``on_run_apply`` (S1).
- Memoizes the statistical estimate by spec digest for ``plan_memo_ttl_s``
  (default 600s = 10 min) so plan and apply phases see identical sizing while
  still re-evaluating live mode, circuit breakers, and ``mode_ceiling`` on apply.
- Writes the range minimum and preserves / clamps against the user's range
  maximum (S4), preserving units (``MB``/``MiB``/``GB``/``TB``).
- Validates catalog feasibility (S2).
- Idempotent via ``RIGHTSIZER_DECISION`` in ``spec.configuration.env``.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import math
import sys
import threading
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

log = logging.getLogger("rightsizer.dstack")

GIB = 1 << 30
DECISION_ENV = "RIGHTSIZER_DECISION"
DEFAULT_MEMO_TTL_S = 600.0
MAX_MEMO_ENTRIES = 2048
_CONTROL_FLOW = (KeyboardInterrupt, SystemExit, GeneratorExit)
_MODE_RANK = {"off": 0, "observe": 1, "recommend": 2, "enforce": 3}

_GPU_MAP = {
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


def _dstack_plugin_base() -> type:
    mod = sys.modules.get("dstack.plugins")
    base = getattr(mod, "Plugin", None) if mod is not None else None
    return base if isinstance(base, type) else object


def _dstack_apply_policy_base() -> type:
    mod = sys.modules.get("dstack.plugins")
    base = getattr(mod, "ApplyPolicy", None) if mod is not None else None
    return base if isinstance(base, type) else object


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
        _sh("gpu-a100-1", 12, 85, "a100", 3.670, ("A100-40G", 1)),
        _sh("gpu-h100-1", 26, 200, "h100", 8.500, ("H100-80G", 1)),
    ]


def _sanitize_seg(raw: str, fallback: str) -> str:
    clean = "".join(c if (c.isalnum() or c in "._@+=,-") else "-" for c in raw.strip())[:120]
    return fallback if clean in ("", ".", "..") else clean


def _sanitize_suffix(raw: str, fallback: str = "run") -> str:
    parts = []
    for seg in raw.split("/"):
        clean = "".join(c for c in seg if not c.isspace() and ord(c) >= 32)
        if clean and clean not in (".", ".."):
            parts.append(clean)
    return "/".join(parts)[:500] if parts else fallback


def _parse_num_and_unit(s: str) -> Tuple[Optional[float], str]:
    t = s.strip()
    if not t:
        return None, ""
    i = 0
    while i < len(t) and (t[i].isdigit() or t[i] == "."):
        i += 1
    if i == 0:
        return None, ""
    try:
        val = float(t[:i])
    except ValueError:
        return None, ""
    if not (math.isfinite(val) and val > 0.0):
        return None, ""
    return val, t[i:].strip()


def _to_gib(val: float, unit: str) -> float:
    u = unit.upper()
    if u in ("MB", "MIB"):
        return val / 1024.0
    if u in ("TB", "TIB"):
        return val * 1024.0
    return val


def _from_gib(gib: float, unit: str) -> float:
    u = unit.upper()
    if u in ("MB", "MIB"):
        return gib * 1024.0
    if u in ("TB", "TIB"):
        return gib / 1024.0
    return gib


def _read_range(obj: Any) -> Tuple[Optional[float], Optional[float], bool]:
    """Read a dstack ``Range`` object, dict, string ``'4..16'``, or scalar -> ``(min_gib_or_cpu, max_gib_or_cpu, is_range)``."""
    if obj is None or isinstance(obj, bool):
        return None, None, False
    if isinstance(obj, (int, float)):
        v = float(obj)
        return (v, v, False) if (math.isfinite(v) and v > 0.0) else (None, None, False)
    if isinstance(obj, str):
        s = obj.strip()
        if ".." in s:
            lo_s, hi_s = s.split("..", 1)
            lo_v, lo_u = _parse_num_and_unit(lo_s)
            hi_v, hi_u = _parse_num_and_unit(hi_s)
            min_u = lo_u or hi_u
            max_u = hi_u or lo_u
            lo = _to_gib(lo_v, min_u) if lo_v is not None else None
            hi = _to_gib(hi_v, max_u) if hi_v is not None else None
            return lo, hi, True
        v, u = _parse_num_and_unit(s)
        if v is None:
            return None, None, False
        g = _to_gib(v, u)
        return g, g, False
    if isinstance(obj, Mapping):
        lo = obj.get("min")
        hi = obj.get("max")
        lo_f = float(lo) if lo is not None and math.isfinite(float(lo)) and float(lo) > 0 else None
        hi_f = float(hi) if hi is not None and math.isfinite(float(hi)) and float(hi) > 0 else None
        return lo_f, hi_f, True
    lo = getattr(obj, "min", None)
    hi = getattr(obj, "max", None)
    lo_f = float(lo) if lo is not None and math.isfinite(float(lo)) and float(lo) > 0 else None
    hi_f = float(hi) if hi is not None and math.isfinite(float(hi)) and float(hi) > 0 else None
    return lo_f, hi_f, True


def _parse_dstack_gpu(raw: Any) -> Tuple[Optional[Dict[str, Any]], bool]:
    """Parse dstack GPU spec -> ``(gpu_dict, is_multi_or_range)``."""
    if raw is None or raw is False:
        return None, False
    if isinstance(raw, int) and raw > 0:
        return {"accel": "unknown-gpu", "count": raw}, False
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None, False
        if s.isdigit() and int(s) > 0:
            return {"accel": "unknown-gpu", "count": int(s)}, False
        parts = [p.strip() for p in s.split(":") if p.strip()]
        name = parts[0]
        cnt = 1
        mem_suf = ""
        is_range = "," in name
        if is_range:
            name = name.split(",", 1)[0].strip()
        for p in parts[1:]:
            if ".." in p:
                is_range = True
            lo = p.split("..", 1)[0].strip()
            if lo.isdigit() and int(lo) > 0:
                cnt = int(lo)
            elif p.upper().endswith("GB"):
                mem_suf = p
        key = (f"{name}-{mem_suf}" if mem_suf else name).upper().replace("_", "-")
        return {"accel": _GPU_MAP.get(key, "unknown-gpu"), "count": cnt}, is_range
    if isinstance(raw, Mapping):
        raw_name = raw.get("name")
        multi = False
        if isinstance(raw_name, (list, tuple)):
            multi = len(raw_name) > 1
            raw_name = raw_name[0] if raw_name else None
        raw_cnt = raw.get("count")
        if isinstance(raw_cnt, Mapping):
            if raw_cnt.get("min") != raw_cnt.get("max"):
                multi = True
            raw_cnt = raw_cnt.get("min")
        cnt = int(raw_cnt) if raw_cnt is not None and int(raw_cnt) > 0 else 1
        if not raw_name and raw.get("count") is None:
            return None, False
        key = str(raw_name or "").upper().replace("_", "-")
        return {"accel": _GPU_MAP.get(key, "unknown-gpu"), "count": cnt}, multi
    raw_name = getattr(raw, "name", None)
    multi = False
    if isinstance(raw_name, (list, tuple)):
        multi = len(raw_name) > 1
        raw_name = raw_name[0] if raw_name else None
    raw_cnt = getattr(raw, "count", None)
    if raw_cnt is not None and not isinstance(raw_cnt, int):
        if getattr(raw_cnt, "min", None) != getattr(raw_cnt, "max", None):
            multi = True
        raw_cnt = getattr(raw_cnt, "min", None)
    if not raw_name and raw_cnt is None:
        return None, False
    cnt = int(raw_cnt) if raw_cnt is not None and int(raw_cnt) > 0 else 1
    key = str(raw_name or "").upper().replace("_", "-")
    return {"accel": _GPU_MAP.get(key, "unknown-gpu"), "count": cnt}, multi


def _fmt_num(v: float) -> str:
    return str(int(round(v))) if abs(v - round(v)) < 1e-6 else f"{v:.2f}".rstrip("0").rstrip(".")


def _write_range_min(obj: Any, new_min: float, max_val: Optional[float], *, is_mem: bool = False) -> Any:
    """Write ``new_min`` into a dstack Range/dict/string while clamping to ``max_val`` (S4) and preserving units."""
    clamped = min(new_min, max_val) if max_val is not None else new_min
    if isinstance(obj, (int, float)):
        return int(round(clamped)) if abs(clamped - round(clamped)) < 1e-6 else clamped
    if isinstance(obj, str):
        if ".." in obj:
            lo_s, hi_s = obj.split("..", 1)
            _, lo_u = _parse_num_and_unit(lo_s)
            hi_v, hi_u = _parse_num_and_unit(hi_s)
            min_u = lo_u or hi_u
            max_u = hi_u or lo_u
            min_disp = _from_gib(clamped, min_u) if is_mem and min_u else clamped
            if hi_v is not None:
                return f"{_fmt_num(min_disp)}{min_u}..{_fmt_num(hi_v)}{max_u}"
            if max_val is not None:
                max_disp = _from_gib(max_val, max_u) if is_mem and max_u else max_val
                return f"{_fmt_num(min_disp)}{min_u}..{_fmt_num(max_disp)}{max_u}"
            return f"{_fmt_num(min_disp)}{min_u}.."
        _, u = _parse_num_and_unit(obj)
        disp = _from_gib(clamped, u) if is_mem and u else clamped
        return f"{_fmt_num(disp)}{u}"
    if isinstance(obj, dict):
        out = dict(obj)
        out["min"] = int(round(clamped)) if not is_mem and abs(clamped - round(clamped)) < 1e-6 else clamped
        if max_val is not None:
            out["max"] = obj.get("max", max_val)
        return out
    try:
        val_to_set: Any = int(round(clamped)) if not is_mem and abs(clamped - round(clamped)) < 1e-6 else clamped
        setattr(obj, "min", val_to_set)
    except Exception:
        pass
    return obj


def _get_env_marker(cfg: Any) -> Optional[str]:
    env = getattr(cfg, "env", None) if not isinstance(cfg, Mapping) else cfg.get("env")
    if isinstance(env, Mapping):
        v = env.get(DECISION_ENV)
        return str(v) if v else None
    if isinstance(env, (list, tuple)):
        for item in env:
            if isinstance(item, str) and item.startswith(f"{DECISION_ENV}="):
                val = item.split("=", 1)[1]
                return val if val else None
    if hasattr(env, "as_dict") and callable(env.as_dict):
        v = env.as_dict().get(DECISION_ENV)
        return str(v) if v else None
    return None


def _set_env_marker(cfg: Any, marker: str) -> None:
    env = getattr(cfg, "env", None) if not isinstance(cfg, Mapping) else cfg.get("env")
    if isinstance(env, dict):
        env[DECISION_ENV] = marker
    elif isinstance(env, list):
        env.append(f"{DECISION_ENV}={marker}")
    elif hasattr(env, "__setitem__"):
        env[DECISION_ENV] = marker
    elif isinstance(cfg, dict):
        cfg["env"] = {DECISION_ENV: marker}
    else:
        try:
            setattr(cfg, "env", {DECISION_ENV: marker})
        except Exception:
            pass


def _spec_digest(
    user: str,
    project: str,
    cfg: Any,
    cpu_r: Tuple[Optional[float], Optional[float], bool],
    mem_r: Tuple[Optional[float], Optional[float], bool],
    gpu_val: Optional[Dict[str, Any]],
    nodes: int,
) -> str:
    name = (cfg.get("name") if isinstance(cfg, Mapping) else getattr(cfg, "name", None)) or ""
    cmds = (cfg.get("commands") if isinstance(cfg, Mapping) else getattr(cfg, "commands", None)) or ()
    payload = json.dumps(
        {"u": user, "p": project, "n": name, "c": list(cmds), "cpu": cpu_r[:2], "mem": mem_r[:2], "gpu": gpu_val, "nodes": nodes},
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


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


class ApplyPolicy(_dstack_apply_policy_base()):
    """dstack ``ApplyPolicy`` server policy (launchers.md §2.1)."""

    def __init__(
        self,
        *,
        engine: Any = None,
        catalog: Optional[Sequence[Dict[str, Any]]] = None,
        plan_memo_ttl_s: float = DEFAULT_MEMO_TTL_S,
        mode: Optional[str] = None,
        mode_ceiling_fn: Optional[Any] = None,
    ) -> None:
        self._engine = engine
        self._catalog = list(catalog) if catalog is not None else _builtin_catalog()
        self._memo_ttl_s = float(plan_memo_ttl_s)
        self._mode = mode
        self._mode_ceiling_fn = mode_ceiling_fn
        self._lock = threading.Lock()
        # digest -> (timestamp, cached_decision_dict)
        self._memo: Dict[str, Tuple[float, Dict[str, Any]]] = {}

    def _effective_mode(
        self,
        decided_mode: str,
        *,
        mode_override: Optional[str] = None,
        eng: Any = None,
        key: Optional[str] = None,
    ) -> str:
        """Re-evaluate mode ceiling & live breakers (never upgrading a demoted engine decision)."""
        candidates = [decided_mode or "recommend"]
        if self._mode:
            candidates.append(self._mode)
        if mode_override:
            candidates.append(mode_override)
        # Never upgrade above the strictest mode among decision, configured mode, and override.
        m = min((str(c).lower() for c in candidates), key=lambda x: _MODE_RANK.get(x, 2))
        if self._mode_ceiling_fn is not None:
            try:
                ceil = str(self._mode_ceiling_fn()).lower()
                if _MODE_RANK.get(ceil, 2) < _MODE_RANK.get(m, 2):
                    m = ceil
            except Exception:
                return "recommend"
        # Check live engine control ceiling and circuit breakers on memo hit.
        if eng is not None and m == "enforce":
            try:
                if hasattr(eng, "control"):
                    ctrl = eng.control()
                    if isinstance(ctrl, Mapping) and ctrl.get("mode_ceiling"):
                        c = str(ctrl["mode_ceiling"]).lower()
                        if _MODE_RANK.get(c, 2) < _MODE_RANK.get(m, 2):
                            m = c
                if m == "enforce" and hasattr(eng, "breaker_status"):
                    bstat = eng.breaker_status()
                    if isinstance(bstat, Sequence):
                        for b in bstat:
                            if not isinstance(b, Mapping):
                                continue
                            scope = b.get("scope")
                            if scope == "fleet" or (isinstance(scope, Mapping) and (scope.get("kind") == "fleet" or scope.get("key") == key)):
                                m = "recommend"
                                break
            except Exception:
                return "recommend"
        return m

    def on_run_apply(self, user: str, project: str, spec: Any, *, now: Optional[float] = None, mode_override: Optional[str] = None) -> Any:
        """dstack ``ApplyPolicy.on_run_apply(user, project, spec)`` hook (S1 safe)."""
        original = spec
        try:
            original = copy.deepcopy(spec)
            cfg = spec.get("configuration") if isinstance(spec, Mapping) else getattr(spec, "configuration", None)
            if cfg is None:
                return spec

            # Idempotency check.
            if _get_env_marker(cfg):
                return spec

            res = cfg.get("resources") if isinstance(cfg, Mapping) else getattr(cfg, "resources", None)
            if res is None:
                return spec

            nodes = int((cfg.get("nodes") if isinstance(cfg, Mapping) else getattr(cfg, "nodes", 1)) or 1)
            replicas_raw = cfg.get("replicas") if isinstance(cfg, Mapping) else getattr(cfg, "replicas", None)
            rep_lo, rep_hi, _ = _read_range(replicas_raw)
            replicated = (rep_lo is not None and rep_lo > 1) or (rep_hi is not None and rep_hi > 1)
            distributed = nodes > 1 or replicated

            cpu_raw = res.get("cpu") if isinstance(res, Mapping) else getattr(res, "cpu", None)
            mem_raw = res.get("memory") if isinstance(res, Mapping) else getattr(res, "memory", None)
            gpu_raw = res.get("gpu") if isinstance(res, Mapping) else getattr(res, "gpu", None)
            cpu_r = _read_range(cpu_raw)
            mem_r = _read_range(mem_raw)
            gpu_val, gpu_multi = _parse_dstack_gpu(gpu_raw)

            from rightsizer import Context, default_engine
            from rightsizer._managed import decision_env_payload, platform_config

            eng = self._engine if self._engine is not None else default_engine()
            dcfg = platform_config(eng, "dstack")
            eff_project = str(project or dcfg.get("project") or "default")
            eff_user = str(user or dcfg.get("user") or "default")
            budget_ms = int(dcfg["decide_budget_ms"]) if dcfg.get("decide_budget_ms") is not None else None

            digest = _spec_digest(eff_user, eff_project, cfg, cpu_r, mem_r, gpu_val, nodes)
            raw_name = (cfg.get("name") if isinstance(cfg, Mapping) else getattr(cfg, "name", None)) or f"run-{digest[:12]}"
            key = f"dstack://{_sanitize_seg(eff_project, 'default')}/{_sanitize_seg(eff_user, 'default')}/{_sanitize_suffix(str(raw_name), 'run')}"
            ts = time.time() if now is None else float(now)

            with self._lock:
                for k in [dk for dk, (t, _) in self._memo.items() if ts - t > self._memo_ttl_s]:
                    del self._memo[k]
                cached = self._memo.get(digest)

            if cached is not None:
                decision = copy.deepcopy(cached[1])
            else:
                prior_req: Dict[str, Any] = {}
                if cpu_r[0] is not None:
                    prior_req["cpu"] = int(round(cpu_r[0] * 1000))
                if mem_r[0] is not None:
                    prior_req["memory"] = int(round(mem_r[0] * GIB))
                if gpu_val is not None:
                    prior_req["gpu"] = gpu_val

                constraints: Dict[str, Any] = {}
                held = []
                if distributed:
                    for ax in ("gpu_type", "memory", "cpu"):
                        held.append({"axis": ax, "reason": "distributed", "detail": f"nodes={nodes} > 1 or replicated service"})
                if gpu_multi:
                    for ax in ("gpu_type", "gpu_count"):
                        held.append({"axis": ax, "reason": "platform", "detail": "multi-GPU / range GPU spec held in v1"})
                if held:
                    constraints["held"] = held
                ceiling: Dict[str, Any] = {}
                if cpu_r[2] and cpu_r[1] is not None:
                    ceiling["cpu"] = int(round(cpu_r[1] * 1000))
                if mem_r[2] and mem_r[1] is not None:
                    ceiling["memory"] = int(round(mem_r[1] * GIB))
                if ceiling:
                    constraints["ceiling"] = ceiling

                ctx = Context(
                    key=key,
                    unit="resources",
                    prior={"requests": prior_req, "limits": {}},
                    platform={
                        "kind": "dstack",
                        "memory_enforced": True,
                        "retry": {"same_size": 0},
                        "cpu_window_s": 60,
                    },
                    manifest={"distributed": distributed},
                )
                state = {
                    "request_model": {"kind": "snap", "shapes": self._catalog, "exact": True, "instance_bounded": True},
                    "price": {"kind": "instance", "usage": "standard"},
                }

                d_obj = eng.decide(ctx, mode=mode_override or self._mode, state=state, constraints=constraints, budget_ms=budget_ms)
                decision = d_obj.to_dict() if hasattr(d_obj, "to_dict") else dict(d_obj)
                if "id" in decision and "decision_id" not in decision:
                    decision["decision_id"] = decision["id"]

                with self._lock:
                    if len(self._memo) >= MAX_MEMO_ENTRIES:
                        oldest = min(self._memo.items(), key=lambda kv: kv[1][0])[0]
                        del self._memo[oldest]
                    self._memo[digest] = (ts, copy.deepcopy(decision))

            eff_mode = self._effective_mode(
                str(decision.get("mode", "recommend")),
                mode_override=mode_override,
                eng=eng if cached is not None else None,
                key=key,
            )

            eff_decision = dict(decision)
            eff_decision["mode"] = eff_mode
            marker = decision_env_payload(eff_decision, fallback_key=key)
            if marker:
                _set_env_marker(cfg, marker)

            if eff_mode == "enforce" and not distributed:
                applied_req = (decision.get("applied") or {}).get("requests") or {}
                new_cpu_m = applied_req.get("cpu")
                new_mem_b = applied_req.get("memory")

                # Clamp to user's range maximum (S4).
                if new_cpu_m is not None and cpu_r[2] and cpu_r[1] is not None:
                    new_cpu_m = min(int(new_cpu_m), int(round(cpu_r[1] * 1000)))
                if new_mem_b is not None and mem_r[2] and mem_r[1] is not None:
                    new_mem_b = min(int(new_mem_b), int(round(mem_r[1] * GIB)))

                # Validate feasibility (S2).
                if not _is_feasible(
                    self._catalog,
                    int(new_cpu_m) if new_cpu_m is not None else None,
                    int(new_mem_b) if new_mem_b is not None else None,
                    gpu_val,
                ):
                    log.warning("rightsizer.dstack: mutated resources have no feasible offer; reverting (S2)")
                    return original

                if new_cpu_m is not None and cpu_raw is not None:
                    mut_cpu = _write_range_min(cpu_raw, int(new_cpu_m) / 1000.0, cpu_r[1] if cpu_r[2] else None, is_mem=False)
                    if isinstance(res, dict):
                        res["cpu"] = mut_cpu
                    else:
                        setattr(res, "cpu", mut_cpu)

                if new_mem_b is not None and mem_raw is not None:
                    # Preserve sub-GiB precision for MB/MiB specs instead of inflating < 1 GiB to 1 GiB.
                    if isinstance(mem_raw, str) and ("MB" in mem_raw.upper() or "MIB" in mem_raw.upper()):
                        new_gib_f = max(1.0 / 1024.0, float(int(new_mem_b)) / float(GIB))
                    else:
                        new_gib_f = float(max(1, (int(new_mem_b) + GIB - 1) // GIB))
                    mut_mem = _write_range_min(mem_raw, new_gib_f, mem_r[1] if mem_r[2] else None, is_mem=True)
                    if isinstance(res, dict):
                        res["memory"] = mut_mem
                    else:
                        setattr(res, "memory", mut_mem)

            return spec
        except _CONTROL_FLOW:
            raise
        except BaseException as exc:
            # S1: NEVER raise ValueError or any error out of on_run_apply.
            log.debug("rightsizer.dstack: S1 fallback (%s); returning original spec", exc)
            return original


class Plugin(_dstack_plugin_base()):
    """dstack ``Plugin`` entry point exposing :class:`ApplyPolicy` via ``get_apply_policies``."""

    def get_apply_policies(self) -> List[ApplyPolicy]:
        return [ApplyPolicy()]
