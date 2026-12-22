"""Unit tests for the ``metaflow-rightsizer`` extension package."""

from __future__ import annotations

import inspect
import sys
import tomllib
from pathlib import Path

EXT_ROOT = Path(__file__).resolve().parents[1]
EXT_SRC = EXT_ROOT / "src"


def _with_ext_src():
    if str(EXT_SRC) not in sys.path:
        sys.path.insert(0, str(EXT_SRC))


def test_namespace_package_has_no_init_py():
    """Metaflow requires ``metaflow_extensions`` to remain an implicit namespace package."""
    assert not (EXT_SRC / "metaflow_extensions" / "__init__.py").exists()


def test_pyproject_declares_rightsizer_and_metaflow_min_version():
    data = tomllib.loads((EXT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    deps = data["project"]["dependencies"]
    assert any(d.startswith("rightsizer==") for d in deps)
    assert any(d.startswith("metaflow>=2.12") for d in deps)


def test_mfextinit_and_decorator_reexport():
    _with_ext_src()
    import metaflow_extensions.rightsizer.plugins.mfextinit_rightsizer as mfext
    import metaflow_extensions.rightsizer.plugins.rightsize_decorator as rdeco
    from rightsizer.metaflow._decorator import RightsizeStepDecorator

    assert ("rightsize", ".rightsize_decorator.RightsizeStepDecorator") in mfext.STEP_DECORATORS_DESC
    assert rdeco.RightsizeStepDecorator is RightsizeStepDecorator


def test_step_decorator_hook_signatures_match_metaflow():
    """Verify exact Metaflow StepDecorator hook parameter names for compatibility."""
    _with_ext_src()
    from metaflow_extensions.rightsizer.plugins.rightsize_decorator import RightsizeStepDecorator

    step_init_params = list(inspect.signature(RightsizeStepDecorator.step_init).parameters)
    assert step_init_params[:5] == ["self", "flow", "graph", "step_name", "decorators"]

    rt_params = list(inspect.signature(RightsizeStepDecorator.runtime_step_cli).parameters)
    assert rt_params[:5] == ["self", "cli_args", "retry_count", "max_user_code_retries", "ubf_context"]

    pre_params = list(inspect.signature(RightsizeStepDecorator.task_pre_step).parameters)
    assert pre_params[:12] == [
        "self",
        "step_name",
        "task_datastore",
        "metadata",
        "run_id",
        "task_id",
        "flow",
        "graph",
        "retry_count",
        "max_user_code_retries",
        "ubf_context",
        "inputs",
    ]

    fin_params = list(inspect.signature(RightsizeStepDecorator.task_finished).parameters)
    assert fin_params[:7] == ["self", "step_name", "flow", "graph", "is_task_ok", "retry_count", "max_user_code_retries"]
