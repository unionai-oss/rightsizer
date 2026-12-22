"""In-container Modal sampler ``@rs.modal.measure`` (modal.md §4).

Samples process RSS (0.5s default) and optional NVML GPU memory peak during
sync or async function execution and emits a ``RunRecord`` on completion or
failure. Never propagates sampler or sink errors into user code (S1).
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import functools
import inspect
import os
import resource
import sys
import threading
import time
import uuid
from typing import Any, Callable, Dict, Optional

from rightsizer._managed import extract_decision_id
from rightsizer_runtime.env import DECISION_ENV

from ._catalog import modal_key

_NVML_LOCK = threading.Lock()
_NVML_READY: Optional[bool] = None
_NVML_MOD: Any = None


def _current_rss_bytes() -> int:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes; Linux reports KiB.
    return int(ru if sys.platform == "darwin" else ru * 1024)


def _current_nvml_vram_bytes() -> Optional[int]:
    global _NVML_READY, _NVML_MOD
    with _NVML_LOCK:
        if _NVML_READY is False:
            return None
        if _NVML_READY is None:
            try:
                import pynvml  # type: ignore[import-untyped]

                pynvml.nvmlInit()
                _NVML_MOD = pynvml
                _NVML_READY = True
            except Exception:
                _NVML_READY = False
                return None
        pynvml = _NVML_MOD
    try:
        count = pynvml.nvmlDeviceGetCount()
        peak = 0
        for i in range(count):
            h = pynvml.nvmlDeviceGetHandleByIndex(i)
            info = pynvml.nvmlDeviceGetMemoryInfo(h)
            peak = max(peak, int(info.used))
        return peak
    except Exception:
        return None


class _Sampler:
    def __init__(self, interval_s: float = 0.5) -> None:
        self.interval_s = max(0.05, float(interval_s))
        self.peak_rss_bytes: int = 0
        self.peak_gpu_bytes: Optional[int] = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _sample_once(self) -> None:
        rss = _current_rss_bytes()
        if rss > self.peak_rss_bytes:
            self.peak_rss_bytes = rss
        vram = _current_nvml_vram_bytes()
        if vram is not None:
            self.peak_gpu_bytes = max(self.peak_gpu_bytes or 0, vram)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._sample_once()
            except Exception:
                pass
            self._stop.wait(self.interval_s)

    def start(self) -> None:
        self._sample_once()
        self._thread = threading.Thread(target=self._loop, name="rightsizer-modal-sampler", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        try:
            self._sample_once()
        except Exception:
            pass


def _finalize_record(
    sampler: _Sampler,
    wk: str,
    started: _dt.datetime,
    t0: float,
    status: str,
    interval_s: float,
    sink: Optional[Callable[[Dict[str, Any]], None]],
    store_uri: Optional[str],
) -> None:
    try:
        sampler.stop()
        dur = max(0.0, time.monotonic() - t0)
        rec: Dict[str, Any] = {
            "v": 1,
            "key": wk,
            "invocation_id": os.environ.get("MODAL_TASK_ID") or str(uuid.uuid4()),
            "attempt": 1,
            "decision_id": extract_decision_id(os.environ.get(DECISION_ENV)),
            "started_at": started.isoformat().replace("+00:00", "Z"),
            "status": status,
            "status_confidence": "observed",
            "memory_peak": {
                "value": float(sampler.peak_rss_bytes),
                "censor": "exact",
                "resolution_s": float(interval_s),
            },
            "gpu_memory_peak": (
                {"value": float(sampler.peak_gpu_bytes), "censor": "exact", "resolution_s": float(interval_s)}
                if sampler.peak_gpu_bytes is not None
                else None
            ),
            "duration_s": dur,
            "source": {"kind": "self_report"},
            "trust": "unverified",
        }
        if sink is not None:
            sink(rec)
        elif store_uri:
            from rightsizer_runtime.record import RunRecordWriter
            from rightsizer_runtime.wire import RunRecord

            w = RunRecordWriter(store_uri)
            w.write(RunRecord.from_dict(rec, allow_unknown=True))
            w.flush()
    except Exception:
        pass  # S1: never raise from measurement finalizer.


def _classify_exc(exc: BaseException) -> str:
    if isinstance(exc, asyncio.CancelledError):
        return "unknown"
    if isinstance(exc, MemoryError):
        return "oom_killed"
    msg = str(exc).lower()
    if any(tok in msg for tok in ("cuda out of memory", "gpu oom", "cublas_status_alloc_failed", "nccl out of memory")) or (
        "outofmemoryerror" in msg and ("cuda" in msg or "gpu" in msg)
    ):
        return "gpu_oom"
    if "outofmemoryerror" in msg or "out of memory" in msg:
        return "oom_killed"
    return "failed"


def measure(
    fn: Optional[Callable[..., Any]] = None,
    *,
    key: Optional[str] = None,
    workspace: str = "default",
    environment: str = "main",
    app_name: str = "app",
    interval_s: float = 0.5,
    sink: Optional[Callable[[Dict[str, Any]], None]] = None,
    store_uri: Optional[str] = None,
) -> Any:
    """Decorator that samples RSS + NVML at ``interval_s`` (default 0.5s) inside a Modal container."""

    def _decorate(func: Callable[..., Any]) -> Callable[..., Any]:
        wk = key or modal_key(workspace, environment, app_name, getattr(func, "__name__", "fn"))

        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def _async_wrapped(*args: Any, **kwargs: Any) -> Any:
                sampler = _Sampler(interval_s=interval_s)
                started = _dt.datetime.now(tz=_dt.timezone.utc)
                t0 = time.monotonic()
                status = "succeeded"
                try:
                    sampler.start()
                except Exception:
                    pass
                try:
                    return await func(*args, **kwargs)
                except asyncio.CancelledError:
                    status = "unknown"
                    raise
                except Exception as exc:
                    status = _classify_exc(exc)
                    raise
                finally:
                    _finalize_record(sampler, wk, started, t0, status, interval_s, sink, store_uri)

            return _async_wrapped

        @functools.wraps(func)
        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            sampler = _Sampler(interval_s=interval_s)
            started = _dt.datetime.now(tz=_dt.timezone.utc)
            t0 = time.monotonic()
            status = "succeeded"
            try:
                sampler.start()
            except Exception:
                pass
            try:
                return func(*args, **kwargs)
            except Exception as exc:
                status = _classify_exc(exc)
                raise
            finally:
                _finalize_record(sampler, wk, started, t0, status, interval_s, sink, store_uri)

        return _wrapped

    if fn is not None:
        return _decorate(fn)
    return _decorate
