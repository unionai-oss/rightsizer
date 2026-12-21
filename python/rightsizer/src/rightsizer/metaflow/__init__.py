"""Metaflow integration (orchestrators.md §2).

Stdlib-only at import time; ``metaflow`` is never imported directly.
"""

from __future__ import annotations

from ._decorator import (
    DECIDED_ENV,
    DECISION_ANNOTATION,
    METAFLOW_DEFAULT_CPU,
    METAFLOW_DEFAULT_MEM_MIB,
    RightsizeStepDecorator,
    metaflow_key,
    rightsize,
)

__all__ = [
    "DECIDED_ENV",
    "DECISION_ANNOTATION",
    "METAFLOW_DEFAULT_CPU",
    "METAFLOW_DEFAULT_MEM_MIB",
    "RightsizeStepDecorator",
    "metaflow_key",
    "rightsize",
]
