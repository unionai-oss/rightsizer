"""CLI for ``rsz aws ...`` and ``rsz history import aws|sagemaker|aws-batch ...``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from rightsizer._managed import ingest_records

from ._catalog import aws_batch_ec2_catalog, aws_fargate_combos, sagemaker_catalog
from ._importer import import_batch, import_batch_jobs, import_sagemaker, import_sagemaker_jobs
from .batch import submit as submit_batch


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer aws", description="AWS SageMaker AI & AWS Batch rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_imp = sub.add_parser("import", help="Import SageMaker and/or AWS Batch run history")
    p_imp.add_argument("--service", choices=("all", "sagemaker", "batch"), default="all")
    p_imp.add_argument("--since", default="30d")
    p_imp.add_argument("--region", default=None)
    p_imp.add_argument("--account", default=None)
    p_imp.add_argument("--role", default="default")
    p_imp.add_argument("--queue", action="append", default=[])
    p_imp.add_argument("--from-json", default=None, help="Offline JSON file containing job descriptions")
    p_imp.add_argument("--store", default=None)

    p_cat = sub.add_parser("catalog", help="Print AWS SageMaker, Batch EC2, or Fargate catalogs as JSON")
    p_cat.add_argument("--service", choices=("sagemaker", "batch", "ec2", "fargate"), default="sagemaker")

    p_batch = sub.add_parser("batch", help="AWS Batch commands")
    bsub = p_batch.add_subparsers(dest="batch_cmd", required=True)
    p_sub = bsub.add_parser("submit", help="Submit an AWS Batch job with optional OOM retry ladder")
    p_sub.add_argument("file", help="Path to SubmitJob JSON file")
    p_sub.add_argument("--wait", action="store_true", help="Wait and escalate on OOM")
    p_sub.add_argument("--max-attempts", type=int, default=3)
    p_sub.add_argument("--account", default="default")
    p_sub.add_argument("--role", default="default")

    args = parser.parse_args(argv)

    if args.cmd == "catalog":
        if args.service == "sagemaker":
            data = sagemaker_catalog()
        elif args.service in ("batch", "ec2"):
            data = aws_batch_ec2_catalog()
        else:
            data = aws_fargate_combos()
        print(json.dumps(data, indent=2))
        return 0

    if args.cmd == "import":
        if args.from_json:
            raw = json.loads(Path(args.from_json).read_text(encoding="utf-8"))
            jobs = raw if isinstance(raw, list) else raw.get("jobs", [])
            metrics = raw.get("metrics") if isinstance(raw, dict) else None
            recs = []
            if args.service in ("all", "sagemaker"):
                recs.extend(import_sagemaker_jobs(jobs, metrics_by_job=metrics, account=args.account or "default", role=args.role))
            if args.service in ("all", "batch"):
                recs.extend(import_batch_jobs(jobs, metrics_by_job=metrics, account=args.account or "default", role=args.role))
            summary = ingest_records(recs, store_uri=args.store)
            print(json.dumps(summary))
            return 0
        out = {}
        if args.service in ("all", "sagemaker"):
            out["sagemaker"] = import_sagemaker(since=args.since, region=args.region, account=args.account, role=args.role, store_uri=args.store)
        if args.service in ("all", "batch"):
            out["batch"] = import_batch(since=args.since, queues=args.queue, region=args.region, account=args.account, role=args.role, store_uri=args.store)
        print(json.dumps(out))
        return 0

    if args.cmd == "batch" and args.batch_cmd == "submit":
        params = json.loads(Path(args.file).read_text(encoding="utf-8"))
        res = submit_batch(params, wait=args.wait, max_attempts=args.max_attempts, account=args.account, role=args.role)
        print(json.dumps(res, default=str))
        return 0 if res.get("status") in ("submitted", "succeeded") else 1

    return 2


if __name__ == "__main__":
    sys.exit(main())
