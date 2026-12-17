"""CLI for ``rsz azureml ...`` and ``python -m rightsizer.azureml.cli``."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import List, Optional

from rightsizer.azureml._catalog import azureml_catalog, refresh_prices_from_retail_api
from rightsizer.azureml._importer import import_azureml_jobs


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rsz azureml", description="Azure Machine Learning integration for rightsizer")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import Azure ML job history and Azure Monitor metrics")
    p_imp.add_argument("--subscription", required=True, help="Azure subscription id")
    p_imp.add_argument("--resource-group", required=True, help="Azure resource group")
    p_imp.add_argument("--workspace", required=True, help="Azure ML workspace name")
    p_imp.add_argument("--since", default="30d", help="Lookback window (default: 30d)")
    p_imp.add_argument("--principal", default="default", help="Principal segment for workload keys")
    p_imp.add_argument("--store", default=os.environ.get("RIGHTSIZER__HISTORY__URI"), help="History store URI")

    p_cat = sub.add_parser("catalog", help="Print or refresh the Azure ML VM catalog as JSON")
    p_cat.add_argument("--family", help="Filter to a single VM family (e.g. Dv5, NCasT4_v3)")
    p_cat.add_argument("--refresh-region", help="Query Azure Retail Prices API for this region (e.g. eastus)")

    args = parser.parse_args(argv)
    if args.cmd == "catalog":
        shapes = refresh_prices_from_retail_api(args.refresh_region) if args.refresh_region else azureml_catalog()
        if args.family:
            shapes = [s for s in shapes if s["family"] == args.family]
        print(json.dumps(shapes, indent=2))
        return 0
    if args.cmd == "import":
        stats = import_azureml_jobs(
            subscription=args.subscription,
            resource_group=args.resource_group,
            workspace=args.workspace,
            since=args.since,
            principal=args.principal,
            store_uri=args.store,
        )
        print(json.dumps(stats))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
