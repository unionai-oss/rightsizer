"""dstack integration (launchers.md §2).

STRICTLY STDLIB-ONLY AT TOP LEVEL: importing ``rightsizer.dstack`` never
imports ``dstack``, ``rightsizer._core``, or any third-party package.
"""

from __future__ import annotations

from ._importer import classify_dstack_termination, import_dstack_runs
from ._plugin import ApplyPolicy, DECISION_ENV, Plugin

__all__ = [
    "ApplyPolicy",
    "DECISION_ENV",
    "Plugin",
    "classify_dstack_termination",
    "import_dstack_runs",
]
