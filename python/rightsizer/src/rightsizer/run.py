"""Self-report command wrapper: ``python -m rightsizer.run -- CMD`` (managed-ml.md §0.4).

Delegates directly to :mod:`rightsizer_runtime.run` without importing the
native engine or any cloud SDK.
"""

from __future__ import annotations

from rightsizer_runtime.run import (
    DEFAULT_INTERVAL_S,
    classify_exit_code,
    infer_key_from_env,
    infer_store_from_env,
    main,
    run_command,
)

__all__ = [
    "DEFAULT_INTERVAL_S",
    "classify_exit_code",
    "infer_key_from_env",
    "infer_store_from_env",
    "main",
    "run_command",
]

if __name__ == "__main__":
    raise SystemExit(main())
