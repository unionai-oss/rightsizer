"""Optional dependency registry, version checks, and install-hint helpers.

Strictly stdlib-only so ``import rightsizer`` (and every stdlib-only platform
adapter) never loads third-party packages or native extensions at import time.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import re
from typing import Any, Dict, List, Optional, Tuple

# Minimum (inclusive) and optional exclusive upper-bound versions for each
# distribution used by rightsizer's optional extras. Kept in sync with
# ``python/rightsizer/pyproject.toml`` (verified by tests/core/test_deps.py).
EXTRA_DEPS: Dict[str, Tuple[Tuple[str, str, Optional[str]], ...]] = {
    "flyte": (("flyte", "2.13.0", "3.0.0"),),
    "ray": (("ray", "2.60.0", "3.0.0"),),
    "vertex": (
        ("google-cloud-aiplatform", "1.60.0", "3.0.0"),
        ("google-cloud-monitoring", "2.20.0", "3.0.0"),
    ),
    "gcp": (
        ("google-cloud-aiplatform", "1.60.0", "3.0.0"),
        ("google-cloud-monitoring", "2.20.0", "3.0.0"),
    ),
    "azureml": (
        ("azure-ai-ml", "1.18.0", "2.0.0"),
        ("azure-identity", "1.16.0", "2.0.0"),
        ("azure-monitor-querymetrics", "1.0.0", "2.0.0"),
    ),
    "databricks": (
        ("databricks-sdk", "0.30.0", "1.0.0"),
        ("pyyaml", "6.0.0", "7.0.0"),
    ),
    "aws": (
        ("boto3", "1.39.16", "2.0.0"),
        ("botocore", "1.39.16", "2.0.0"),
    ),
    "modal": (("modal", "1.0.0", "2.0.0"),),
    "skypilot": (("skypilot", "0.8.0", "1.0.0"),),
    "dstack": (("dstack", "0.19.0", "1.0.0"),),
    "metaflow": (("metaflow", "2.12.0", "3.0.0"),),
    "airflow": (("apache-airflow", "2.8.0", "4.0.0"),),
    "fsspec": (("fsspec", "2023.1.0", None),),
    "nvml": (("nvidia-ml-py", "12.0.0", None),),
    "yaml": (("pyyaml", "6.0.0", "7.0.0"),),
    "serve": (
        ("numpy", "1.26.0", "3.0.0"),
        ("safetensors", "0.6.0", "1.0.0"),
        ("huggingface_hub", "1.1.0", "3.0.0"),
        ("tokenizers", "0.22.0", "1.0.0"),
        ("jinja2", "3.1.0", "4.0.0"),
    ),
    "torch": (
        ("numpy", "1.26.0", "3.0.0"),
        ("safetensors", "0.6.0", "1.0.0"),
        ("huggingface_hub", "1.1.0", "3.0.0"),
        ("tokenizers", "0.22.0", "1.0.0"),
        ("jinja2", "3.1.0", "4.0.0"),
        ("torch", "2.4.0", "3.0.0"),
        ("transformers", "4.51.0", "6.0.0"),
        ("peft", "0.15.0", "1.0.0"),
    ),
    "trees": (
        ("numpy", "1.26.0", "3.0.0"),
        ("scikit-learn", "1.5.0", "2.0.0"),
        ("skops", "0.13.0", "1.0.0"),
        ("huggingface_hub", "1.1.0", "3.0.0"),
    ),
    "export": (
        ("numpy", "1.26.0", "3.0.0"),
        ("scikit-learn", "1.5.0", "2.0.0"),
    ),
    "export-lightgbm": (
        ("numpy", "1.26.0", "3.0.0"),
        ("scikit-learn", "1.5.0", "2.0.0"),
        ("lightgbm", "4.0.0", "5.0.0"),
    ),
}

_VER_RE = re.compile(r"^(\d+(?:\.\d+)*)")


def parse_version(raw: str) -> Tuple[int, ...]:
    """Parse the numeric release segment of a PEP 440 version into an int tuple."""
    m = _VER_RE.match(raw.strip())
    if not m:
        return (0,)
    parts = [int(p) for p in m.group(1).split(".")]
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)


def version_satisfies(installed: str, min_version: str, max_exclusive: Optional[str] = None) -> bool:
    """True if ``installed`` is ``>= min_version`` and (if set) ``< max_exclusive``."""
    v = parse_version(installed)
    if v < parse_version(min_version):
        return False
    if max_exclusive is not None and v >= parse_version(max_exclusive):
        return False
    return True


def package_version(dist_name: str) -> Optional[str]:
    """Return the installed version of ``dist_name``, or ``None`` if absent."""
    try:
        return importlib.metadata.version(dist_name)
    except importlib.metadata.PackageNotFoundError:
        return None


def install_hint(extra: str) -> str:
    return f"pip install 'rightsizer[{extra}]'"


def require_extra(
    module_name: str,
    extra: str,
    *,
    package: Optional[str] = None,
    feature: Optional[str] = None,
    error_cls: type[Exception] = ImportError,
) -> Any:
    """Import ``module_name`` or raise ``error_cls`` with a clear ``rightsizer[<extra>]`` hint."""
    try:
        return importlib.import_module(module_name)
    except ImportError as exc:
        pkg = package or module_name.split(".", 1)[0]
        what = feature or f"rightsizer[{extra}]"
        raise error_cls(
            f"{what} requires {pkg}: install it with {install_hint(extra)}"
        ) from exc


def check_extra(extra: str) -> Dict[str, Any]:
    """Check whether all packages for ``extra`` are installed and within version bounds."""
    if extra not in EXTRA_DEPS:
        raise KeyError(f"unknown extra {extra!r}; known extras: {', '.join(sorted(EXTRA_DEPS))}")
    installed: Dict[str, Optional[str]] = {}
    missing: List[str] = []
    incompatible: List[str] = []
    for dist, min_v, max_v in EXTRA_DEPS[extra]:
        ver = package_version(dist)
        installed[dist] = ver
        if ver is None:
            missing.append(dist)
        elif not version_satisfies(ver, min_v, max_v):
            bound = f">={min_v},<{max_v}" if max_v else f">={min_v}"
            incompatible.append(f"{dist}=={ver} (expected {bound})")
    return {
        "extra": extra,
        "ok": not missing and not incompatible,
        "missing": missing,
        "incompatible": incompatible,
        "installed": installed,
        "install": install_hint(extra),
    }


__all__ = [
    "EXTRA_DEPS",
    "check_extra",
    "install_hint",
    "package_version",
    "parse_version",
    "require_extra",
    "version_satisfies",
]
