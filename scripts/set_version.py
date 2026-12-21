#!/usr/bin/env python3
"""Read, check and bump the release version: one version for every artifact.

The Cargo workspace (``[workspace.package].version`` in ``Cargo.toml``) is the
source of truth. Every other copy follows it:

* ``[workspace.dependencies]`` pins each workspace crate exactly
  (``rightsizer-core = { path = …, version = "=X.Y.Z" }``), so the crates on
  crates.io always resolve to the same release;
* the ``rightsizer`` and ``rightsizer-cli`` PyPI packages read the version through
  maturin (``dynamic = ["version"]``); ``rightsizer`` pins
  ``rightsizer-runtime==X.Y.Z`` and ``rightsizer-cli==X.Y.Z`` (PEP 440 spelling);
* ``rightsizer-runtime`` and ``metaflow-rightsizer`` (hatchling) carry static
  versions, and ``metaflow-rightsizer`` pins ``rightsizer==X.Y.Z``;
* ``rightsizer`` and ``rightsizer-runtime`` define ``__version__`` (the Flyte
  integration pins ``rightsizer==__version__`` into task images);
* the Helm chart's ``version`` and ``appVersion`` (the image tag it deploys).

Usage:
    python scripts/set_version.py --print           # print the current version
    python scripts/set_version.py --check [vX.Y.Z]  # fail unless every copy agrees
                                                    # (and matches the tag, if given)
    python scripts/set_version.py X.Y.Z             # bump every copy, refresh Cargo.lock

Pre-releases use Cargo spelling (``0.2.0-rc.1``); the Python copies get the PEP 440
spelling (``0.2.0rc1``), which is also what maturin writes into the wheels.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python < 3.11
    sys.exit("error: scripts/set_version.py needs Python 3.11+ (tomllib)")

ROOT = Path(__file__).resolve().parent.parent
WORKSPACE = ROOT / "Cargo.toml"
PY_RIGHTSIZER = ROOT / "python" / "rightsizer" / "pyproject.toml"
PY_RUNTIME = ROOT / "python" / "rightsizer-runtime" / "pyproject.toml"
PY_METAFLOW = ROOT / "python" / "metaflow-rightsizer" / "pyproject.toml"
PY_CLI = ROOT / "packaging" / "rightsizer-cli" / "pyproject.toml"
INIT_FILES = [
    ROOT / "python" / "rightsizer" / "src" / "rightsizer" / "__init__.py",
    ROOT / "python" / "rightsizer-runtime" / "src" / "rightsizer_runtime" / "__init__.py",
]
CHART = ROOT / "deploy" / "helm" / "rightsizer" / "Chart.yaml"

SEMVER = re.compile(r"^(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.(\d+))?$")
PEP440_PRE = {"alpha": "a", "beta": "b", "rc": "rc"}

# `version = "…"` inside the [workspace.package] table only.
WORKSPACE_VERSION = re.compile(r'(\[workspace\.package\][^\[]*?^version\s*=\s*")([^"]+)(")', re.MULTILINE | re.DOTALL)
# `rightsizer-xxx = { path = "crates/…", version = "=…" … }` in [workspace.dependencies].
CRATE_PIN = re.compile(r'(^rightsizer-[a-z0-9-]+\s*=\s*\{\s*path\s*=\s*"crates/[^"]+",\s*version\s*=\s*"=?)([^"]+)(")', re.MULTILINE)
# `version = "…"` in a pyproject's [project] table.
PROJECT_VERSION = re.compile(r'(\[project\][^\[]*?^version\s*=\s*")([^"]+)(")', re.MULTILINE | re.DOTALL)
# `"rightsizer==…"`, `"rightsizer-runtime==…"`, `"rightsizer-runtime[fsspec]==…"`, `"rightsizer-cli==…"`.
SIBLING_PIN = re.compile(r'("rightsizer(?:-(?:runtime|cli))?(?:\[[^\]]*\])?==)([^"]+)(")')
DUNDER_VERSION = re.compile(r'(^__version__\s*=\s*")([^"]+)(")', re.MULTILINE)
CHART_VERSION = re.compile(r"(^version:\s*)(\S+)()", re.MULTILINE)
CHART_APP_VERSION = re.compile(r'(^appVersion:\s*")([^"]+)(")', re.MULTILINE)


def rel(path: Path) -> str:
    return str(path.relative_to(ROOT))


def pep440(version: str) -> str:
    """Cargo semver -> PEP 440 (0.2.0-rc.1 -> 0.2.0rc1)."""
    match = SEMVER.match(version)
    if not match:
        sys.exit(f"error: {version!r} is not a supported version (X.Y.Z, or X.Y.Z-rc.N / -beta.N / -alpha.N)")
    release, pre, number = match.groups()
    return f"{release}{PEP440_PRE[pre]}{number}" if pre else release


def current() -> str:
    return tomllib.loads(WORKSPACE.read_text())["workspace"]["package"]["version"]


def check(tag: str | None) -> int:
    version = current()
    py_version = pep440(version)
    errors: list[str] = []

    workspace = tomllib.loads(WORKSPACE.read_text())
    for name, dep in workspace["workspace"]["dependencies"].items():
        if isinstance(dep, dict) and str(dep.get("path", "")).startswith("crates/"):
            if dep.get("version") != f"={version}":
                errors.append(f"Cargo.toml: {name} version {dep.get('version')!r} != '={version}'")

    for path in (PY_RIGHTSIZER, PY_CLI):
        project = tomllib.loads(path.read_text())["project"]
        if "version" not in project.get("dynamic", []):
            errors.append(f'{rel(path)}: expected dynamic = ["version"], found static {project.get("version")!r}')

    for path in (PY_RUNTIME, PY_METAFLOW):
        ver = tomllib.loads(path.read_text())["project"]["version"]
        if ver != py_version:
            errors.append(f"{rel(path)}: version {ver!r} != {py_version!r}")

    pins = SIBLING_PIN.findall(PY_RIGHTSIZER.read_text())
    if len(pins) < 3:
        errors.append(f"{rel(PY_RIGHTSIZER)}: expected rightsizer-runtime, rightsizer-runtime[fsspec] and rightsizer-cli pins, found {len(pins)}")
    for prefix, pinned, _ in pins:
        if pinned != py_version:
            errors.append(f"{rel(PY_RIGHTSIZER)}: {prefix}{pinned} != {py_version!r}")

    mf_pins = SIBLING_PIN.findall(PY_METAFLOW.read_text())
    if not mf_pins:
        errors.append(f"{rel(PY_METAFLOW)}: expected rightsizer=={py_version} pin")
    for prefix, pinned, _ in mf_pins:
        if pinned != py_version:
            errors.append(f"{rel(PY_METAFLOW)}: {prefix}{pinned} != {py_version!r}")

    for path in INIT_FILES:
        found = DUNDER_VERSION.search(path.read_text())
        if not found or found.group(2) != py_version:
            errors.append(f"{rel(path)}: __version__ {found.group(2) if found else None!r} != {py_version!r}")

    chart = CHART.read_text()
    for pattern, label in ((CHART_VERSION, "version"), (CHART_APP_VERSION, "appVersion")):
        found = pattern.search(chart)
        if not found or found.group(2) != version:
            errors.append(f"{rel(CHART)}: {label} {found.group(2) if found else None!r} != {version!r}")

    if tag is not None and tag.removeprefix("v") != version:
        errors.append(f"tag {tag!r} does not match version {version!r}; run scripts/set_version.py {tag.removeprefix('v')} and re-tag")

    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    if not errors:
        print(version)
    return 1 if errors else 0


def substitute(path: Path, pattern: re.Pattern[str], value: str, *, every: bool = False) -> None:
    """Replace the first match (or every match) of `pattern`'s middle group with `value`."""
    text, n = pattern.subn(rf"\g<1>{value}\g<3>", path.read_text(), count=0 if every else 1)
    if n == 0:
        sys.exit(f"error: could not find the version field to update in {rel(path)}")
    path.write_text(text)


def bump(version: str) -> int:
    py_version = pep440(version)  # validates the format
    substitute(WORKSPACE, WORKSPACE_VERSION, version)
    substitute(WORKSPACE, CRATE_PIN, version, every=True)
    substitute(PY_RUNTIME, PROJECT_VERSION, py_version)
    substitute(PY_METAFLOW, PROJECT_VERSION, py_version)
    substitute(PY_RIGHTSIZER, SIBLING_PIN, py_version, every=True)
    substitute(PY_METAFLOW, SIBLING_PIN, py_version, every=True)
    for path in INIT_FILES:
        substitute(path, DUNDER_VERSION, py_version)
    substitute(CHART, CHART_VERSION, version)
    substitute(CHART, CHART_APP_VERSION, version)
    # Refresh the workspace members' entries in Cargo.lock without touching other deps.
    subprocess.run(["cargo", "update", "--workspace", "--offline"], cwd=ROOT, check=False)
    return check(None)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("version", nargs="?", help="new version to write, e.g. 0.2.0 or 0.2.0-rc.1")
    group.add_argument("--print", action="store_true", help="print the current version")
    group.add_argument("--check", nargs="?", const="", metavar="TAG", help="verify every copy agrees (and matches TAG)")
    args = parser.parse_args()

    if args.print:
        print(current())
        return 0
    if args.check is not None:
        return check(args.check or None)
    return bump(args.version)


if __name__ == "__main__":
    sys.exit(main())
