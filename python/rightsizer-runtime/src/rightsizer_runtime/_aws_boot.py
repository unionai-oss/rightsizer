"""Opt-in AWS botocore hook autoload triggered by ``RIGHTSIZER_AWS_INSTALL=1`` (aws.md §2.3).

Invoked from ``rightsizer_aws_autoload.pth`` at interpreter startup ONLY when
``RIGHTSIZER_AWS_INSTALL=1`` (or legacy alias ``RIGHTSIZER_AWS_AUTOLOAD=1``).
Never raises on import or install failure (S1).
"""

from __future__ import annotations

import os

_CONTROL_FLOW = (KeyboardInterrupt, SystemExit, GeneratorExit)


def maybe_install() -> bool:
    """Install the rightsizer AWS botocore hook if ``RIGHTSIZER_AWS_INSTALL=1``."""
    if os.environ.get("RIGHTSIZER_AWS_INSTALL") != "1" and os.environ.get("RIGHTSIZER_AWS_AUTOLOAD") != "1":
        return False
    try:
        from rightsizer.aws import install  # type: ignore[import-not-found]

        install()
        return True
    except _CONTROL_FLOW:
        raise
    except BaseException:
        # S1: never break interpreter startup if rightsizer or botocore is absent or panics.
        return False
