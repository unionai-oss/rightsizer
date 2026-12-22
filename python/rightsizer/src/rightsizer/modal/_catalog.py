"""Modal resource grid, coarse shape rounding, variant budget, and pricing (modal.md §3)."""

from __future__ import annotations

import threading
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import GIB, MIB, sanitize_segment, sanitize_suffix

# Modal usage-floor reference rates (USD/hr, modal.md §3.1).
MODAL_RATES: Dict[str, Any] = {
    "cpu_core_hr": 0.04716,  # ~$0.0000131 / core-sec
    "mem_gib_hr": 0.00800,   # ~$0.00000222 / GiB-sec
    "gpu_hr": {
        "T4-16G": 0.59,
        "L4-24G": 0.80,
        "A10G-24G": 1.10,
        "L40S-48G": 1.95,
        "A100-40G": 2.10,
        "A100-80G": 2.50,
        "H100-80G": 3.95,
        "H200-141G": 4.54,
        "B200-180G": 6.25,
    },
}

# Coarse powers-of-two CPU & memory grids to limit Modal container-pool fragmentation (modal.md §3.2).
COARSE_CPU_CORES: Tuple[float, ...] = (0.125, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0)
COARSE_MEM_MIB: Tuple[int, ...] = (256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072, 262144)

# Modal GPU name normalization (Modal SDK -> rightsizer canonical accel names).
_GPU_TO_CANON = {
    "T4": "T4-16G",
    "T4-16G": "T4-16G",
    "L4": "L4-24G",
    "L4-24G": "L4-24G",
    "A10": "A10G-24G",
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
    "H100-80G": "H100-80G",
    "H200": "H200-141G",
    "H200-141G": "H200-141G",
    "B200": "B200-180G",
    "B200-180G": "B200-180G",
}
_CANON_TO_MODAL = {
    "T4-16G": "T4",
    "L4-24G": "L4",
    "A10G-24G": "A10G",
    "L40S-48G": "L40S",
    "A100-40G": "A100-40GB",
    "A100-80G": "A100-80GB",
    "H100-80G": "H100",
    "H200-141G": "H200",
    "B200-180G": "B200",
}


def round_coarse_cpu(cores: float) -> float:
    """Round ``cores`` up to the next power-of-2 coarse Modal CPU cell."""
    for c in COARSE_CPU_CORES:
        if cores <= c + 1e-9:
            return c
    return COARSE_CPU_CORES[-1]


def round_coarse_memory_mib(mem_mib: float) -> int:
    """Round ``mem_mib`` up to the next power-of-2 coarse Modal memory cell."""
    for m in COARSE_MEM_MIB:
        if mem_mib <= m:
            return m
    return COARSE_MEM_MIB[-1]


def parse_modal_gpu(gpu: Any) -> Tuple[Optional[str], int, bool]:
    """Parse Modal ``gpu`` spec -> ``(canonical_accel, count, is_fallback_list)``."""
    if gpu is None or gpu is False:
        return None, 0, False
    if isinstance(gpu, (list, tuple)):
        if not gpu:
            return None, 0, False
        accel, cnt, _ = parse_modal_gpu(gpu[0])
        return accel, cnt, len(gpu) > 1
    if isinstance(gpu, str):
        parts = gpu.split(":")
        # Modal 1.x exact-GPU syntax appends '!' (e.g. "H100!" to disable H200 auto-upgrade).
        name = parts[0].strip().rstrip("!").upper()
        count_part = parts[1].strip().rstrip("!") if len(parts) > 1 else ""
        count = int(count_part) if count_part.isdigit() and int(count_part) > 0 else 1
        return _GPU_TO_CANON.get(name, "unknown-gpu"), count, False
    # Handle modal.gpu.* object duck-typing
    cls_name = type(gpu).__name__.upper()
    count = int(getattr(gpu, "count", 1) or 1)
    size = getattr(gpu, "size", None)
    if cls_name == "A100" and size:
        key = f"A100-{str(size).upper()}"
    else:
        key = cls_name
    return _GPU_TO_CANON.get(key, "unknown-gpu"), count, False


def format_modal_gpu(accel: str, count: int) -> str:
    base = _CANON_TO_MODAL.get(accel, accel)
    return base if count <= 1 else f"{base}:{count}"


def modal_key(workspace: str, environment: str, app_name: str, fn_name: str) -> str:
    """Build ``modal://{workspace}/{environment}/{app}/{fn}`` WorkloadKey."""
    ws = sanitize_segment(workspace, "default")
    env = sanitize_segment(environment, "main")
    suffix = sanitize_suffix(f"{app_name}/{fn_name}", "app/fn")
    return f"modal://{ws}/{env}/{suffix}"


class VariantTracker:
    """Enforce ``max_variants`` distinct ``with_options`` shapes per key per 24h (modal.md §3.2).

    When a proposed variant would exceed ``max_variants`` within the rolling
    24-hour window, snaps UP to the smallest existing variant in the window
    whose ``(cpu, memory_mib)`` covers the proposed shape (matching GPU), or
    returns ``None`` to signal falling back to prior.
    """

    def __init__(self, max_variants: int = 4, window_s: float = 86400.0) -> None:
        self.max_variants = max(1, int(max_variants))
        self.window_s = float(window_s)
        self._lock = threading.Lock()
        self._seen: Dict[str, Dict[Tuple[float, int, Optional[str]], float]] = {}

    def select(
        self,
        key: str,
        candidate: Tuple[float, int, Optional[str]],
        *,
        now: Optional[float] = None,
    ) -> Optional[Tuple[float, int, Optional[str]]]:
        ts = time.time() if now is None else float(now)
        cutoff = ts - self.window_s
        with self._lock:
            bucket = self._seen.setdefault(key, {})
            # Prune expired variants.
            for k in [v for v, t in bucket.items() if t < cutoff]:
                del bucket[k]

            if candidate in bucket:
                bucket[candidate] = ts
                return candidate
            if len(bucket) < self.max_variants:
                bucket[candidate] = ts
                return candidate

            # At variant cap: snap up to smallest existing variant >= candidate with same GPU.
            c_cpu, c_mem, c_gpu = candidate
            covering = [
                v for v in bucket
                if v[2] == c_gpu and v[0] >= c_cpu - 1e-9 and v[1] >= c_mem
            ]
            if covering:
                chosen = min(covering, key=lambda v: (v[1], v[0]))
                bucket[chosen] = ts
                return chosen
            return None

    def count(self, key: str, *, now: Optional[float] = None) -> int:
        ts = time.time() if now is None else float(now)
        cutoff = ts - self.window_s
        with self._lock:
            return sum(1 for t in self._seen.get(key, {}).values() if t >= cutoff)

    def clear(self) -> None:
        with self._lock:
            self._seen.clear()


DEFAULT_VARIANT_TRACKER = VariantTracker(max_variants=4)
