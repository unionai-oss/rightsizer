#!/usr/bin/env python3
"""Publish the workspace crates to crates.io, idempotently and in dependency order.

`cargo publish --workspace` stops at the first crate that already exists, and
crates.io rate-limits *new* crates (a small burst, then one every few minutes),
so a first release of nine crates, or a re-run after a partial failure, would
need hand-holding. This script:

* orders the publishable workspace members topologically (`cargo metadata`);
* skips any `name@version` already on crates.io, so re-running a tag finishes
  what a failed run started;
* retries a publish that hits the rate limit (HTTP 429), waiting between tries.

Usage:
    python scripts/publish_crates.py --dry-run   # list the plan, `cargo publish --dry-run` the first crate
    python scripts/publish_crates.py             # publish (needs CARGO_REGISTRY_TOKEN or trusted publishing)

`cargo publish --workspace --dry-run --locked` (in the packaging workflow) is the
full pre-flight: it packages and builds every crate against the others' packaged
sources. This script only publishes.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
USER_AGENT = "rightsizer-release (https://github.com/unionai-oss/rightsizer)"
RETRIES = 8
RETRY_WAIT_S = 11 * 60  # crates.io refills the new-crate bucket every ~10 minutes


def publishable() -> list[tuple[str, str]]:
    """(name, version) of every publishable workspace member, dependencies first."""
    meta = json.loads(subprocess.check_output(["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"], cwd=ROOT))
    members = {p["name"]: p for p in meta["packages"] if p["id"] in meta["workspace_members"]}
    # `publish = false` -> [], otherwise null (any registry) or a list of registries.
    members = {n: p for n, p in members.items() if p.get("publish") is None or "crates-io" in p["publish"]}

    order: list[str] = []
    seen: set[str] = set()

    def visit(name: str, stack: tuple[str, ...] = ()) -> None:
        if name in seen:
            return
        if name in stack:
            sys.exit(f"error: dependency cycle: {' -> '.join(stack + (name,))}")
        for dep in members[name]["dependencies"]:
            if dep["name"] in members and dep["kind"] != "dev":
                visit(dep["name"], stack + (name,))
        seen.add(name)
        order.append(name)

    for name in sorted(members):
        visit(name)
    return [(n, members[n]["version"]) for n in order]


def on_crates_io(name: str, version: str) -> bool:
    request = urllib.request.Request(f"https://crates.io/api/v1/crates/{name}/{version}", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=30):
            return True
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return False
        raise


def publish(name: str, dry_run: bool) -> None:
    cmd = ["cargo", "publish", "--locked", "-p", name] + (["--dry-run"] if dry_run else [])
    for attempt in range(1, RETRIES + 1):
        print(f"$ {' '.join(cmd)}", flush=True)
        proc = subprocess.run(cmd, cwd=ROOT, stderr=subprocess.PIPE, text=True)
        sys.stderr.write(proc.stderr)
        if proc.returncode == 0:
            return
        rate_limited = "429" in proc.stderr or "rate limit" in proc.stderr.lower()
        if not rate_limited or attempt == RETRIES:
            sys.exit(f"error: cargo publish -p {name} failed")
        print(f"::warning::crates.io rate limit on {name}; retry {attempt}/{RETRIES - 1} in {RETRY_WAIT_S // 60} min", flush=True)
        time.sleep(RETRY_WAIT_S)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="print the plan; `cargo publish --dry-run` only the first pending crate")
    args = parser.parse_args()

    plan = publishable()
    pending = []
    for name, version in plan:
        done = on_crates_io(name, version)
        print(f"{'skip (published)' if done else 'publish':>17}  {name}@{version}")
        if not done:
            pending.append(name)

    if args.dry_run:
        # Later crates depend on unpublished earlier ones, so only the first can be
        # dry-run on its own; `cargo publish --workspace --dry-run` covers the rest.
        if pending:
            publish(pending[0], dry_run=True)
        return 0
    for name in pending:
        publish(name, dry_run=False)
    print("all crates published")
    return 0


if __name__ == "__main__":
    sys.exit(main())
