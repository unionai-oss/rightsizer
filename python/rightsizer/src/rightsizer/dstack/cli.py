"""CLI for ``rsz dstack ...`` and ``rsz history import dstack ...``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from ._importer import import_dstack_runs
from ._plugin import _builtin_catalog


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer dstack", description="dstack rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import dstack run records from JSON")
    p_imp.add_argument("--from-json", required=True, help="JSON file of dstack run records")
    p_imp.add_argument("--since", default=None, help="Optional lookback window (accepted for CLI consistency)")
    p_imp.add_argument("--project", default="default")
    p_imp.add_argument("--user", default="default")
    p_imp.add_argument("--store", default=None)

    sub.add_parser("catalog", help="Print built-in dstack offer catalog")

    args = parser.parse_args(argv)
    if args.cmd == "catalog":
        print(json.dumps(_builtin_catalog(), indent=2))
        return 0
    if args.cmd == "import":
        from rightsizer._managed import ingest_records

        raw = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
        runs = raw if isinstance(raw, list) else raw.get("runs", [])
        recs = import_dstack_runs(runs, project=args.project, user=args.user)
        print(json.dumps(ingest_records(recs, store_uri=args.store)))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
