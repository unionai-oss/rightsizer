"""Modal ``rs.modal.sized(fn_or_cls)`` proxy using ``with_options`` (modal.md §2–§3).

Key spec invariants:
- Coarse shape rounding (powers of 2 for CPU and memory) + rolling 24h
  ``max_variants`` cap (snap up beyond cap) to keep container pools warm.
- ``PriceModel::UsageFloor`` billing model.
- ``memory_enforced = True`` for BOTH ``int`` and ``(request, limit)`` tuple
  forms, preserving the base form when calling ``with_options``.
- GPU fallback list held unless ``allow_fallback_collapse=True``; never removes
  a GPU from a GPU function.
- Never passes ``ephemeral_disk``, ``secrets``, or ``volumes`` to ``with_options``.
- Concurrent (``allow_concurrent_inputs > 1`` / ``max_inputs > 1``) and batched
  (``modal.batched``) functions pass through unchanged.
- Enforces reductions only when importer lag <= ``import_max_lag_s`` (default 30m).
- No caller-owned retry ladder in v1.
- S1 inertness: any sizing or ``with_options`` error runs the original handle.
"""

from __future__ import annotations

import datetime as _dt
import inspect
import logging
from typing import Any, Dict, Mapping, Optional, Tuple

from rightsizer._managed import CONTROL_FLOW, MIB, is_reduction, platform_config

from ._catalog import (
    DEFAULT_VARIANT_TRACKER,
    MODAL_RATES,
    VariantTracker,
    format_modal_gpu,
    modal_key,
    parse_modal_gpu,
    round_coarse_cpu,
    round_coarse_memory_mib,
)
from ._importer import get_last_import_at

log = logging.getLogger("rightsizer.modal")

# Options we are strictly forbidden from forwarding to with_options (modal.md §2.2).
_FORBIDDEN_WITH_OPTIONS = frozenset({"ephemeral_disk", "secrets", "volumes"})


def _extract_modal_spec(target: Any) -> Dict[str, Any]:
    """Read resource spec & concurrency metadata from a Modal Function / Cls / mock."""
    spec = (
        getattr(target, "_rightsizer_spec", None)
        or getattr(target, "spec", None)
        or getattr(target, "_spec", None)
        or getattr(target, "_function_spec", None)
        or {}
    )
    if not isinstance(spec, Mapping):
        spec = {
            "cpu": getattr(spec, "cpu", None),
            "memory": getattr(spec, "memory", None),
            "gpu": getattr(spec, "gpu", None),
            "allow_concurrent_inputs": getattr(spec, "allow_concurrent_inputs", None),
            "max_inputs": getattr(spec, "max_inputs", None) or getattr(spec, "max_concurrent_inputs", None),
            "is_batched": getattr(spec, "is_batched", False) or bool(getattr(spec, "batch_max_size", None)),
        }
    out = dict(spec)
    for attr in ("cpu", "memory", "gpu", "allow_concurrent_inputs", "max_inputs", "is_batched"):
        if out.get(attr) is None and hasattr(target, attr):
            val = getattr(target, attr)
            if not callable(val):
                out[attr] = val
    return out


def _is_concurrent_or_batched(target: Any, spec: Mapping[str, Any]) -> bool:
    if spec.get("is_batched") or getattr(target, "_is_batched", False) or getattr(target, "max_batch_size", None):
        return True
    for key in ("allow_concurrent_inputs", "max_inputs"):
        val = spec.get(key)
        if isinstance(val, int) and val > 1:
            return True
    return False


def _parse_memory_spec(raw: Any) -> Tuple[Optional[int], Optional[int], bool]:
    """Return ``(request_mib, limit_mib, is_tuple_form)``."""
    if raw is None:
        return None, None, False
    if isinstance(raw, (tuple, list)) and len(raw) == 2:
        return int(raw[0]), int(raw[1]), True
    return int(raw), int(raw), False


def _parse_cpu_spec(raw: Any) -> Tuple[Optional[float], Optional[float], bool]:
    if raw is None:
        return None, None, False
    if isinstance(raw, (tuple, list)) and len(raw) == 2:
        return float(raw[0]), float(raw[1]), True
    return float(raw), float(raw), False


def _decide_with_engine(
    engine: Any,
    ctx: Any,
    *,
    mode: Optional[str] = None,
    state: Optional[Dict[str, Any]] = None,
    constraints: Optional[Dict[str, Any]] = None,
    budget_ms: Optional[int] = None,
) -> Dict[str, Any]:
    if engine is None:
        from rightsizer import default_engine

        engine = default_engine()
    kwargs: Dict[str, Any] = {"mode": mode, "state": state, "constraints": constraints}
    if budget_ms is not None:
        kwargs["budget_ms"] = budget_ms
    d = engine.decide(ctx, **kwargs)
    out = d.to_dict() if hasattr(d, "to_dict") else dict(d)
    if "id" in out and "decision_id" not in out:
        out["decision_id"] = out["id"]
    return out


class SizedProxy:
    """Proxy returned by ``rs.modal.sized(fn_or_cls)`` (modal.md §2.1)."""

    def __init__(
        self,
        target: Any,
        *,
        engine: Any = None,
        workspace: Optional[str] = None,
        environment: Optional[str] = None,
        app_name: Optional[str] = None,
        fn_name: Optional[str] = None,
        mode: Optional[str] = None,
        max_variants: Optional[int] = None,
        variant_tracker: Optional[VariantTracker] = None,
        allow_fallback_collapse: Optional[bool] = None,
        import_max_lag_s: Optional[float] = None,
        last_import_at: Optional[_dt.datetime] = None,
    ) -> None:
        mcfg = platform_config(engine, "modal")
        eff_max_variants = int(max_variants if max_variants is not None else (mcfg.get("max_variants") or 4))
        cfg_lag = mcfg.get("import_max_lag")
        if import_max_lag_s is not None:
            eff_lag_s = float(import_max_lag_s)
        elif isinstance(cfg_lag, (int, float)):
            eff_lag_s = float(cfg_lag)
        elif isinstance(cfg_lag, Mapping) and "secs" in cfg_lag:
            eff_lag_s = float(cfg_lag["secs"])
        else:
            eff_lag_s = 1800.0
        self._target = target
        self._engine = engine
        self._workspace = workspace or str(mcfg.get("workspace") or "default")
        self._environment = environment or str(mcfg.get("environment") or "main")
        self._app_name = app_name or getattr(getattr(target, "app", None), "name", None) or getattr(target, "app_name", None) or "app"
        self._fn_name = fn_name or getattr(target, "name", None) or getattr(target, "__name__", None) or type(target).__name__
        self._mode = mode
        self._max_variants = eff_max_variants
        self._tracker = variant_tracker if variant_tracker is not None else (
            DEFAULT_VARIANT_TRACKER if eff_max_variants == 4 else VariantTracker(max_variants=eff_max_variants)
        )
        self._allow_fallback_collapse = bool(
            allow_fallback_collapse if allow_fallback_collapse is not None else mcfg.get("allow_fallback_collapse", False)
        )
        self._import_max_lag_s = eff_lag_s
        self._decide_budget_ms: Optional[int] = int(mcfg["decide_budget_ms"]) if mcfg.get("decide_budget_ms") is not None else None
        self._last_import_at = last_import_at
        self.last_decision: Optional[Dict[str, Any]] = None
        self.last_options: Optional[Dict[str, Any]] = None

    @property
    def key(self) -> str:
        return modal_key(self._workspace, self._environment, self._app_name, self._fn_name)

    def _importer_lag_exceeded(self) -> bool:
        ts = self._last_import_at if self._last_import_at is not None else get_last_import_at()
        if ts is None:
            return False
        now = _dt.datetime.now(tz=_dt.timezone.utc)
        ref = ts if ts.tzinfo else ts.replace(tzinfo=_dt.timezone.utc)
        return (now - ref).total_seconds() > self._import_max_lag_s

    def resolve(self) -> Any:
        """Compute sizing decision and return ``target.with_options(...)`` or original ``target``."""
        try:
            return self._resolve_inner()
        except CONTROL_FLOW:
            raise
        except BaseException as exc:
            log.debug("rightsizer.modal: S1 fallback (%s); using original handle", exc)
            return self._target

    def _resolve_inner(self) -> Any:
        from rightsizer import Context

        spec = _extract_modal_spec(self._target)
        # Concurrent or batched functions pass through unchanged (modal.md §2.3).
        if _is_concurrent_or_batched(self._target, spec):
            self.last_options = {}
            return self._target

        cpu_req, cpu_lim, cpu_is_tuple = _parse_cpu_spec(spec.get("cpu"))
        mem_req_mib, mem_lim_mib, mem_is_tuple = _parse_memory_spec(spec.get("memory"))
        gpu_accel, gpu_count, gpu_is_fallback = parse_modal_gpu(spec.get("gpu"))

        prior_req: Dict[str, Any] = {}
        prior_lim: Dict[str, Any] = {}
        if cpu_req is not None:
            prior_req["cpu"] = int(round(cpu_req * 1000))
        if cpu_lim is not None and cpu_is_tuple:
            prior_lim["cpu"] = int(round(cpu_lim * 1000))
        if mem_req_mib is not None:
            prior_req["memory"] = mem_req_mib * MIB
        if mem_lim_mib is not None and mem_is_tuple:
            prior_lim["memory"] = mem_lim_mib * MIB
        if gpu_accel is not None and gpu_count > 0:
            prior_req["gpu"] = {"accel": gpu_accel, "count": gpu_count}

        held = []
        if gpu_is_fallback and not self._allow_fallback_collapse:
            held.append({"axis": "gpu_type", "reason": "platform", "detail": "Modal GPU fallback list held unless allow_fallback_collapse=True"})

        ctx = Context(
            key=self.key,
            unit="function",
            prior={"requests": prior_req, "limits": prior_lim},
            platform={
                "kind": "modal",
                "memory_enforced": True,  # Both int and (req, limit) forms are memory-enforced (modal.md §2.2).
                "retry": {"same_size": 0},
                "cpu_window_s": 60,
            },
            manifest={
                "extra": {
                    "mem_is_tuple": {"kind": "bool", "value": mem_is_tuple},
                    "gpu_fallback_list": {"kind": "bool", "value": gpu_is_fallback},
                }
            },
        )
        state = {
            "request_model": {"kind": "free"},
            "price": {"kind": "usage_floor", "rates": MODAL_RATES},
        }
        constraints: Dict[str, Any] = {"held": held} if held else {}

        decision = _decide_with_engine(
            self._engine,
            ctx,
            mode=self._mode,
            state=state,
            constraints=constraints,
            budget_ms=self._decide_budget_ms,
        )
        self.last_decision = decision

        if str(decision.get("mode", "recommend")).lower() != "enforce":
            self.last_options = {}
            return self._target

        applied_req = (decision.get("applied") or {}).get("requests") or {}
        if self._importer_lag_exceeded() and is_reduction(prior_req, applied_req):
            # Importer lag exceeds threshold: hold reductions, allow increases (modal.md §5).
            self.last_options = {}
            return self._target

        # Coarse grid rounding (modal.md §3.2).
        raw_cpu = (applied_req.get("cpu") or prior_req.get("cpu") or 1000) / 1000.0
        raw_mem_mib = (applied_req.get("memory") or prior_req.get("memory") or (1024 * MIB)) / float(MIB)
        new_cpu = round_coarse_cpu(raw_cpu)
        new_mem_mib = round_coarse_memory_mib(raw_mem_mib)

        # Never remove GPU from a GPU function (modal.md §3.1).
        new_gpu_str: Optional[str] = None
        if gpu_accel is not None and gpu_count > 0:
            app_gpu = applied_req.get("gpu")
            if isinstance(app_gpu, Mapping) and app_gpu.get("accel") and not (gpu_is_fallback and not self._allow_fallback_collapse):
                new_gpu_str = format_modal_gpu(str(app_gpu["accel"]), int(app_gpu.get("count") or gpu_count))
            else:
                new_gpu_str = format_modal_gpu(gpu_accel, gpu_count)

        # Enforce max_variants per 24h (snap up to an existing variant if at cap).
        selected = self._tracker.select(self.key, (new_cpu, new_mem_mib, new_gpu_str))
        if selected is None:
            self.last_options = {}
            return self._target
        sel_cpu, sel_mem_mib, sel_gpu = selected

        # Build with_options kwargs preserving base form (never passing forbidden keys).
        opts: Dict[str, Any] = {}
        if cpu_is_tuple and cpu_lim is not None:
            opts["cpu"] = (sel_cpu, max(sel_cpu, cpu_lim))
        elif cpu_req is not None or applied_req.get("cpu") is not None:
            opts["cpu"] = sel_cpu

        if mem_is_tuple and mem_lim_mib is not None:
            opts["memory"] = (sel_mem_mib, max(sel_mem_mib, mem_lim_mib))
        elif mem_req_mib is not None or applied_req.get("memory") is not None:
            opts["memory"] = sel_mem_mib

        if sel_gpu is not None and not (gpu_is_fallback and not self._allow_fallback_collapse):
            opts["gpu"] = sel_gpu

        # Defensive strip of forbidden keys (modal.md §2.2).
        for bad in _FORBIDDEN_WITH_OPTIONS:
            opts.pop(bad, None)

        self.last_options = dict(opts)
        if not opts or not hasattr(self._target, "with_options"):
            return self._target
        return self._target.with_options(**opts)

    @property
    def remote(self) -> Any:
        return _ModalMethodProxy(self, "remote")

    @property
    def map(self) -> Any:
        return _ModalMethodProxy(self, "map")

    @property
    def starmap(self) -> Any:
        return _ModalMethodProxy(self, "starmap")

    @property
    def spawn(self) -> Any:
        return _ModalMethodProxy(self, "spawn")

    @property
    def remote_gen(self) -> Any:
        return _ModalMethodProxy(self, "remote_gen")

    def local(self, *args: Any, **kwargs: Any) -> Any:
        return self._target.local(*args, **kwargs)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        # Support Modal Cls instantiation: sized(MyCls)(*init_args) -> resolved instance.
        return self.resolve()(*args, **kwargs)

    def with_options(self, **kwargs: Any) -> SizedProxy:
        return SizedProxy(
            self._target.with_options(**kwargs),
            engine=self._engine,
            workspace=self._workspace,
            environment=self._environment,
            app_name=self._app_name,
            fn_name=self._fn_name,
            mode=self._mode,
            max_variants=self._max_variants,
            variant_tracker=self._tracker,
            allow_fallback_collapse=self._allow_fallback_collapse,
            import_max_lag_s=self._import_max_lag_s,
            last_import_at=self._last_import_at,
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)


_ASYNC_GEN_METHODS = frozenset({"map", "starmap", "remote_gen"})


class _ModalMethodProxy:
    """Callable forwarding ``fn.<method>(...)`` and async ``fn.<method>.aio(...)``.

    Preserves Modal's distinction between coroutine methods (``remote.aio``,
    ``spawn.aio``) and async-generator methods (``map.aio``, ``starmap.aio``,
    ``remote_gen.aio``).
    """

    def __init__(self, proxy: SizedProxy, method_name: str) -> None:
        self._proxy = proxy
        self._method_name = method_name

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return getattr(self._proxy.resolve(), self._method_name)(*args, **kwargs)

    def aio(self, *args: Any, **kwargs: Any) -> Any:
        target_method = getattr(self._proxy.resolve(), self._method_name)
        aio_fn = target_method.aio
        if self._method_name in _ASYNC_GEN_METHODS or inspect.isasyncgenfunction(aio_fn):
            async def _aiter() -> Any:
                res = aio_fn(*args, **kwargs)
                if inspect.isawaitable(res):
                    res = await res
                async for item in res:
                    yield item

            return _aiter()

        async def _acall() -> Any:
            return await aio_fn(*args, **kwargs)

        return _acall()


def sized(
    fn_or_cls: Any,
    *,
    engine: Any = None,
    workspace: Optional[str] = None,
    environment: Optional[str] = None,
    app_name: Optional[str] = None,
    fn_name: Optional[str] = None,
    mode: Optional[str] = None,
    max_variants: Optional[int] = None,
    variant_tracker: Optional[VariantTracker] = None,
    allow_fallback_collapse: Optional[bool] = None,
    import_max_lag_s: Optional[float] = None,
    last_import_at: Optional[_dt.datetime] = None,
) -> SizedProxy:
    """Wrap a Modal ``Function`` or ``Cls`` in a right-sizing proxy (modal.md §2.1)."""
    return SizedProxy(
        fn_or_cls,
        engine=engine,
        workspace=workspace,
        environment=environment,
        app_name=app_name,
        fn_name=fn_name,
        mode=mode,
        max_variants=max_variants,
        variant_tracker=variant_tracker,
        allow_fallback_collapse=allow_fallback_collapse,
        import_max_lag_s=import_max_lag_s,
        last_import_at=last_import_at,
    )
