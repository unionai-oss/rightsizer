"""SkyPilot integration (launchers.md §1).

STRICTLY STDLIB-ONLY AT TOP LEVEL: importing ``rightsizer.skypilot`` never
imports ``sky``, ``rightsizer._core``, or any third-party package.
"""

from __future__ import annotations

from ._policy import (
    DECISION_ANNOTATION,
    DECISION_ENV,
    MutatedUserRequest,
    Policy,
    format_sky_scalar,
    parse_sky_scalar,
)

__all__ = [
    "DECISION_ANNOTATION",
    "DECISION_ENV",
    "MutatedUserRequest",
    "Policy",
    "format_sky_scalar",
    "parse_sky_scalar",
]
