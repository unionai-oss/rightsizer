"""CLI for ``rsz modal ...`` and ``rsz history import modal ...``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from rightsizer._managed import ingest_records

from ._catalog import COARSE_CPU_CORES, COARSE_MEM_MIB, MODAL_RATES
from ._importer import import_modal_runs


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer modal", description="Modal rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import Modal run records from exported JSON")
    p_imp.add_argument("--from-json", required=True, help="JSON file of Modal run records")
    p_imp.add_argument("--since", default=None, help="Optional lookback window (accepted for CLI consistency)")
    p_imp.add_argument("--workspace", default="default")
    p_imp.add_argument("--environment", default="main")
    p_imp.add_argument("--store", default=None)

    sub.add_parser("rates", aliases=["grid"], help="Print Modal UsageFloor rates and coarse grid")

    args = parser.parse_args(argv)
    if args.cmd in ("rates", "grid"):
        print(json.dumps({"rates": MODAL_RATES, "coarse_cpu": COARSE_CPU_CORES, "coarse_mem_mib": COARSE_MEM_MIB}, indent=2))
        return 0
    if args.cmd == "import":
        raw = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
        runs = raw if isinstance(raw, list) else raw.get("runs", [])
        recs = import_modal_runs(runs, workspace=args.workspace, environment=args.environment)
        print(json.dumps(ingest_records(recs, store_uri=args.store)))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
