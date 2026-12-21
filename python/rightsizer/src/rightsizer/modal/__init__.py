"""Modal integration (modal.md).

Stdlib-only at import time; ``modal`` is never imported unless invoked on a
live Modal object.
"""

from __future__ import annotations

from ._catalog import (
    COARSE_CPU_CORES,
    COARSE_MEM_MIB,
    DEFAULT_VARIANT_TRACKER,
    MODAL_RATES,
    VariantTracker,
    format_modal_gpu,
    modal_key,
    parse_modal_gpu,
    round_coarse_cpu,
    round_coarse_memory_mib,
)
from ._importer import get_last_import_at, import_modal, import_modal_runs, set_last_import_at
from ._measure import measure
from ._sdk import SizedProxy, sized

__all__ = [
    "COARSE_CPU_CORES",
    "COARSE_MEM_MIB",
    "DEFAULT_VARIANT_TRACKER",
    "MODAL_RATES",
    "SizedProxy",
    "VariantTracker",
    "format_modal_gpu",
    "get_last_import_at",
    "import_modal",
    "import_modal_runs",
    "measure",
    "modal_key",
    "parse_modal_gpu",
    "round_coarse_cpu",
    "round_coarse_memory_mib",
    "set_last_import_at",
    "sized",
]
