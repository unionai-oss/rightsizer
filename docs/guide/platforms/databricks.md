# Databricks

`rightsizer` supports catalog-based sizing, manifest rewriting, fleet audits,
an SDK wrapper, a `system.compute.node_timeline` importer, and self-report
measurement for **Databricks**. Details:
[the managed ML spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/managed-ml.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p databricks` and `rsz audit`)
is built into `rsz` (no Python required). The SDK wrapper, live catalog
refresh, and history importer live in the optional `databricks` extra:

```bash
uv add 'rightsizer[databricks]'
```

`import rightsizer` does not import the Databricks SDK eagerly.

## Configuration

```toml
[databricks]
workspace = "adb-1234567890.12.azuredatabricks.net"
host = "https://adb-1234567890.12.azuredatabricks.net"
cloud = "aws"                     # aws | azure | gcp
run_as = "ml-svc"
# warehouse_id = "0123456789abcdef"
# families = ["m5", "g5"]
# allowed_node_types = ["m5.xlarge", "m5.2xlarge"]
```

## Manifest CLI (`rsz`)

`rsz` handles Databricks Asset Bundle YAML and Jobs API JSON offline using
built-in catalogs (plus optional refreshed catalogs):

```bash
rsz recommend -p databricks databricks.yml
rsz explain -p databricks databricks.yml
rsz apply -p databricks --diff databricks.yml
rsz apply -p databricks --reconcile databricks.yml
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

Run a fleet audit over imported history:

```bash
rsz audit databricks --since 30d -o json
```

## Python SDK wrapper

The wrapper obeys S1 (any rightsizer failure logs a warning and submits the
job untouched) and injects `RIGHTSIZER_DECISION` for decision-to-outcome
joining:

```python
from databricks.sdk import WorkspaceClient
import rightsizer as rs

w = rs.databricks.sized(WorkspaceClient(), cloud="aws")
w.jobs.submit(run_name="embed", tasks=[...])
```

## Self-report measurement (`python -m rightsizer.run`)

Databricks `system.compute.node_timeline` polls at 60 s intervals, and
node-level memory metrics mix container usage with OS page cache (conflicting
bounds under SPEC §5.7, so the importer emits `memory_peak = None`).

To collect exact container/process memory peaks from inside a job, prefix the
job command with the self-report runner:

```bash
python -m rightsizer.run -- python train.py --epochs 10
```

It samples cgroup / process RSS and NVML, detects OOM/GPU-OOM, writes a
`RunRecord` shard to `RIGHTSIZER__HISTORY__URI`, and exits with the child
command's exact exit code (never failing the job if rightsizer errors).

## History importer and platform subcommands

```bash
# Backfill run records (idempotent via Engine.import_runs)
rsz history import databricks --since 30d

# Inspect or refresh catalogs and rewrite bundles
rsz databricks catalog --cloud aws --family m5
rsz databricks bundle databricks.yml [--reconcile]   # or: rsz apply -p databricks --diff databricks.yml
```

## Rules and caveats

- Single-node and GPU job clusters are sized in v1; multi-node Spark clusters
  are held (advisories only, including underutilized memory advisories).
- Serverless jobs without `hardware_accelerator` are skipped cleanly.
- Cluster policies (`allowlist`, `fixed`, `forbidden`, `regex`, `range`) filter
  candidate shapes and validate recommendations before apply.
