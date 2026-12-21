"""CLI for ``rsz metaflow ...`` and ``rsz history import metaflow ...``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from rightsizer._managed import ingest_records


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer metaflow", description="Metaflow rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_rec = sub.add_parser("reconcile", help="Print Metaflow deploy command flags enabling reductions on deploy-time templates")
    p_rec.add_argument("flow", help="Path to Metaflow flow Python file")
    p_rec.add_argument("--orchestrator", choices=("argo-workflows", "step-functions", "airflow"), default="argo-workflows")

    p_imp = sub.add_parser("import", help="Import Metaflow RunRecords from JSONL/JSON")
    p_imp.add_argument("--from-json", required=True, help="JSON file of Metaflow run records")
    p_imp.add_argument("--since", default=None, help="Optional lookback window (accepted for CLI consistency)")
    p_imp.add_argument("--store", default=None)

    args = parser.parse_args(argv)
    if args.cmd == "reconcile":
        print(
            json.dumps(
                {
                    "flow": args.flow,
                    "orchestrator": args.orchestrator,
                    "env": {"METAFLOW_DEFAULT_DECOSPECS": "rightsize:reconcile=True"},
                    "command": ["python", args.flow, args.orchestrator, "create"],
                },
                indent=2,
            )
        )
        return 0
    if args.cmd == "import":
        raw = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
        recs = raw if isinstance(raw, list) else raw.get("records", [])
        print(json.dumps(ingest_records(recs, store_uri=args.store)))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
