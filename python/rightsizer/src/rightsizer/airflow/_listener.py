"""Airflow worker listener plugin setting ``AttemptContext`` for retry ladders (orchestrators.md §3.2).

Registered under entry point group ``airflow.plugins`` as
``rightsizer = "rightsizer.airflow._listener:RightsizerAirflowPlugin"``.
When a TaskInstance starts running on an Airflow worker, ``on_task_instance_running``
populates ``rightsizer_runtime.env.set_attempt_context`` with:
- ``invocation_id = "{dag_id}/{task_id}/{run_id}/{map_index}"``
- ``attempt = task_instance.try_number``
- ``max_attempts = max(try_number, (task_instance.max_tries or 0) + 1)``

so downstream hooks (``pod_mutation_hook`` for KubernetesPodOperator, and the
AWS botocore hook for ``SageMakerTrainingOperator`` / ``BatchOperator``) know
the exact retry ladder state. Cleans up ``AttemptContext`` on task completion
or failure so subsequent tasks in the same worker process never inherit stale state.
"""

from __future__ import annotations

import logging
from typing import Any

from rightsizer_runtime import AttemptContext
from rightsizer_runtime.env import set_attempt_context

log = logging.getLogger("rightsizer.airflow")

try:
    from airflow.listeners import hookimpl as _airflow_hookimpl  # type: ignore[import-not-found]
except ImportError:
    _airflow_hookimpl = None  # type: ignore[assignment]

try:
    from airflow.plugins_manager import AirflowPlugin as _AirflowPluginBase  # type: ignore[import-not-found]
except ImportError:
    _AirflowPluginBase = object  # type: ignore[assignment,misc]


def _hookimpl(fn: Any = None, *, optionalhook: bool = False) -> Any:
    """Apply ``airflow.listeners.hookimpl`` when Airflow is installed."""
    def _decorate(func: Any) -> Any:
        if not callable(_airflow_hookimpl):
            return func
        if optionalhook:
            try:
                return _airflow_hookimpl(optionalhook=True)(func)
            except TypeError:
                return _airflow_hookimpl(func)
        return _airflow_hookimpl(func)

    return _decorate(fn) if fn is not None else _decorate


class RightsizerTaskListener:
    """Airflow TaskInstance lifecycle listener propagating ``AttemptContext``.

    Hook signatures intentionally omit ``session`` (removed in Airflow 3.0) and
    ``error`` (added in Airflow 2.10/3.0) so ``pluggy`` validates them cleanly
    across Apache Airflow 2.8–2.10 and Airflow 3.x (both ORM ``TaskInstance``
    and Task SDK ``RuntimeTaskInstance``).
    """

    @_hookimpl
    def on_task_instance_running(
        self,
        previous_state: Any,
        task_instance: Any,
    ) -> None:
        try:
            try_number = int(getattr(task_instance, "try_number", 1) or 1)
            max_tries = int(getattr(task_instance, "max_tries", 0) or 0)
            max_attempts = max(try_number, max_tries + 1)
            dag_id = str(getattr(task_instance, "dag_id", None) or "dag")
            task_id = str(getattr(task_instance, "task_id", None) or "task")
            run_id = str(getattr(task_instance, "run_id", None) or "run")
            map_index = getattr(task_instance, "map_index", -1)
            inv_id = f"{dag_id}/{task_id}/{run_id}/{map_index}"
            ctx = AttemptContext(
                invocation_id=inv_id,
                attempt=try_number,
                max_attempts=max_attempts,
            )
            set_attempt_context(ctx)
        except Exception as exc:
            log.debug("rightsizer.airflow: listener on_task_instance_running error (%s)", exc)

    @_hookimpl
    def on_task_instance_success(
        self,
        previous_state: Any,
        task_instance: Any,
    ) -> None:
        try:
            set_attempt_context(None)
        except Exception:
            pass

    @_hookimpl
    def on_task_instance_failed(
        self,
        previous_state: Any,
        task_instance: Any,
    ) -> None:
        try:
            set_attempt_context(None)
        except Exception:
            pass

    @_hookimpl(optionalhook=True)
    def on_task_instance_skipped(
        self,
        previous_state: Any,
        task_instance: Any,
    ) -> None:
        try:
            set_attempt_context(None)
        except Exception:
            pass


class RightsizerAirflowPlugin(_AirflowPluginBase):
    """Airflow plugin discovered via ``airflow.plugins`` entry point."""

    name = "rightsizer"
    listeners = [RightsizerTaskListener()]
