"""Tests for opt-in AWS botocore autoload (.pth / _aws_boot, aws.md §2.3)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from rightsizer_runtime import _aws_boot


def test_aws_boot_noop_when_env_unset(monkeypatch):
    monkeypatch.delenv("RIGHTSIZER_AWS_INSTALL", raising=False)
    assert _aws_boot.maybe_install() is False


def test_pth_line_is_valid_and_inert_without_env():
    pth = Path(__file__).resolve().parents[1] / "src" / "rightsizer_aws_autoload.pth"
    line = pth.read_text(encoding="utf-8").strip()
    assert line.startswith("import "), "site.py only executes .pth lines starting with 'import '"
    env = dict(os.environ)
    env.pop("RIGHTSIZER_AWS_INSTALL", None)
    # Must NOT import rightsizer_runtime, rightsizer, or botocore when env var is unset.
    code = (
        f"{line}\n"
        "import sys\n"
        "assert 'rightsizer_runtime' not in sys.modules\n"
        "assert 'rightsizer' not in sys.modules\n"
        "assert 'botocore' not in sys.modules\n"
    )
    res = subprocess.run([sys.executable, "-S", "-c", code], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
