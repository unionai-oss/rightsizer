"""CLI for ``rsz skypilot ...`` and ``rsz history import skypilot ...``."""

from __future__ import annotations

import argparse
import json
import sys
from typing import List, Optional

from ._policy import _builtin_catalog


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer skypilot", description="SkyPilot rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("catalog", help="Print the built-in SkyPilot snap catalog")
    sub.add_parser("config-snippet", help="Print ~/.sky/config.yaml snippet enabling rightsizer.skypilot.Policy")
    p_imp = sub.add_parser("import", help="SkyPilot outcome ingestion guidance")
    p_imp.add_argument("--since", default="30d")

    args = parser.parse_args(argv)
    if args.cmd == "catalog":
        print(json.dumps(_builtin_catalog(), indent=2))
        return 0
    if args.cmd == "config-snippet":
        print("admin_policy: rightsizer.skypilot.Policy")
        return 0
    if args.cmd == "import":
        print(
            json.dumps(
                {
                    "status": "info",
                    "message": "SkyPilot jobs on Kubernetes/Slurm emit outcomes through the Kubernetes or Slurm importers; "
                    "for cloud VMs, wrap commands with `python -m rightsizer.run -- ...`.",
                }
            )
        )
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
