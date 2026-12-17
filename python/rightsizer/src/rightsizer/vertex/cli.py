"""CLI for ``rsz vertex ...`` and ``python -m rightsizer.vertex.cli``."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import List, Optional

from rightsizer.vertex._catalog import vertex_catalog
from rightsizer.vertex._importer import import_vertex_jobs


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rsz vertex", description="Google Vertex AI integration for rightsizer")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import Vertex AI CustomJob history and Cloud Monitoring metrics")
    p_imp.add_argument("--project", required=True, help="GCP project id")
    p_imp.add_argument("--location", default="us-central1", help="Vertex AI location (default: us-central1)")
    p_imp.add_argument("--since", default="30d", help="Lookback window (default: 30d)")
    p_imp.add_argument("--principal", default="default", help="Principal segment for workload keys")
    p_imp.add_argument("--store", default=os.environ.get("RIGHTSIZER__HISTORY__URI"), help="History store URI")

    p_cat = sub.add_parser("catalog", help="Print the built-in Vertex AI machine catalog as JSON")
    p_cat.add_argument("--family", help="Filter to a single machine family (e.g. n2-standard, g2-standard)")

    args = parser.parse_args(argv)
    if args.cmd == "catalog":
        shapes = vertex_catalog()
        if args.family:
            shapes = [s for s in shapes if s["family"] == args.family]
        print(json.dumps(shapes, indent=2))
        return 0
    if args.cmd == "import":
        stats = import_vertex_jobs(
            project=args.project,
            location=args.location,
            since=args.since,
            principal=args.principal,
            store_uri=args.store,
        )
        print(json.dumps(stats))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
