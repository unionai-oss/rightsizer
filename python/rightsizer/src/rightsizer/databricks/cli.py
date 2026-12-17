"""CLI for ``rsz databricks ...`` and ``python -m rightsizer.databricks.cli``."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import List, Optional

from rightsizer.databricks._catalog import databricks_catalog
from rightsizer.databricks._importer import import_databricks_runs
from rightsizer.databricks._policy import ClusterPolicy
from rightsizer.databricks._sdk import apply_bundle_text


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rsz databricks", description="Databricks integration for rightsizer")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import Databricks job runs and system.compute.node_timeline metrics")
    p_imp.add_argument("--workspace", default="default", help="Workspace id segment")
    p_imp.add_argument("--run-as", default="default", help="run_as principal segment")
    p_imp.add_argument("--cloud", choices=["aws", "azure", "gcp"], help="Underlying cloud")
    p_imp.add_argument("--warehouse-id", help="SQL warehouse id for system.compute.node_timeline queries")
    p_imp.add_argument("--since", default="30d", help="Lookback window (default: 30d)")
    p_imp.add_argument("--store", default=os.environ.get("RIGHTSIZER__HISTORY__URI"), help="History store URI")

    p_cat = sub.add_parser("catalog", help="Print the built-in Databricks node-type catalog as JSON")
    p_cat.add_argument("--cloud", choices=["aws", "azure", "gcp"], help="Underlying cloud")
    p_cat.add_argument("--family", help="Filter to a single instance family (e.g. m5, g5, Dv5)")

    p_bun = sub.add_parser("bundle", help="Size a Databricks Asset Bundle YAML/JSON file")
    p_bun.add_argument("file", help="Path to databricks.yml or Jobs API JSON")
    p_bun.add_argument("--workspace", default="default")
    p_bun.add_argument("--run-as", default="default")
    p_bun.add_argument("--cloud", choices=["aws", "azure", "gcp"])
    p_bun.add_argument("--policy-file", help="Path to Databricks cluster policy JSON")
    p_bun.add_argument("--reconcile", action="store_true", help="Also apply memory/CPU reductions")
    p_bun.add_argument("--out", "-f", help="Write rewritten bundle to this file instead of stdout")

    args = parser.parse_args(argv)
    if args.cmd == "catalog":
        shapes = databricks_catalog(args.cloud)
        if args.family:
            shapes = [s for s in shapes if s["family"] == args.family]
        print(json.dumps(shapes, indent=2))
        return 0
    if args.cmd == "import":
        stats = import_databricks_runs(
            warehouse_id=args.warehouse_id,
            workspace=args.workspace,
            run_as=args.run_as,
            cloud=args.cloud,
            since=args.since,
            store_uri=args.store,
        )
        print(json.dumps(stats))
        return 0
    if args.cmd == "bundle":
        text = Path(args.file).read_text(encoding="utf-8")
        policy = ClusterPolicy.from_json(Path(args.policy_file).read_text(encoding="utf-8")) if args.policy_file else None
        rewritten, _ = apply_bundle_text(
            text,
            workspace=args.workspace,
            run_as=args.run_as,
            cloud=args.cloud,
            cluster_policy=policy,
            reconcile=args.reconcile,
        )
        if args.out:
            Path(args.out).write_text(rewritten, encoding="utf-8")
        else:
            sys.stdout.write(rewritten)
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
