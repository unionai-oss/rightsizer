"""CLI for ``rsz airflow ...`` and ``rsz history import airflow ...``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from rightsizer._managed import ingest_records


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="rightsizer airflow", description="Apache Airflow rightsizer CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("check", help="Print Airflow local_settings.py and plugin setup snippet")

    p_imp = sub.add_parser("import", help="Import Airflow RunRecords from JSON")
    p_imp.add_argument("--from-json", required=True)
    p_imp.add_argument("--since", default=None, help="Optional lookback window (accepted for CLI consistency)")
    p_imp.add_argument("--store", default=None)

    args = parser.parse_args(argv)
    if args.cmd == "check":
        print(
            json.dumps(
                {
                    "local_settings_snippet": "from rightsizer.airflow import pod_mutation_hook",
                    "plugin_entry_point": "airflow.plugins: rightsizer = rightsizer.airflow._listener:RightsizerAirflowPlugin",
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
