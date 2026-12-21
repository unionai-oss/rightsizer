"""Metaflow extension entrypoint registering ``@rightsize`` (orchestrators.md §2.1)."""

from __future__ import annotations

STEP_DECORATORS_DESC = [
    ("rightsize", ".rightsize_decorator.RightsizeStepDecorator"),
]
