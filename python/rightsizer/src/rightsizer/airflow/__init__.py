"""Apache Airflow integration (orchestrators.md §3).

Lazy-exports ``RightsizerAirflowPlugin`` and ``RightsizerTaskListener`` so
importing ``pod_mutation_hook`` from ``airflow_local_settings.py`` during early
Airflow startup does not prematurely instantiate listener decorators before
``airflow.listeners`` and ``airflow.plugins_manager`` are ready.

Usage in ``airflow_local_settings.py``::

    from rightsizer.airflow import pod_mutation_hook
"""

from __future__ import annotations

from typing import Any

from ._pod_hook import (
    DECISION_ANNOTATION,
    DEFAULT_DECIDE_BUDGET_MS,
    airflow_key,
    clear_mapped_group_cache,
    format_k8s_cpu,
    format_k8s_memory,
    parse_k8s_cpu,
    parse_k8s_memory,
    pod_mutation_hook,
)

__all__ = [
    "DECISION_ANNOTATION",
    "DEFAULT_DECIDE_BUDGET_MS",
    "RightsizerAirflowPlugin",
    "RightsizerTaskListener",
    "airflow_key",
    "clear_mapped_group_cache",
    "format_k8s_cpu",
    "format_k8s_memory",
    "parse_k8s_cpu",
    "parse_k8s_memory",
    "pod_mutation_hook",
]


def __getattr__(name: str) -> Any:
    if name in ("RightsizerAirflowPlugin", "RightsizerTaskListener"):
        from . import _listener

        return getattr(_listener, name)
    raise AttributeError(f"module 'rightsizer.airflow' has no attribute {name!r}")
