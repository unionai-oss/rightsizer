# Vertex AI

`rightsizer` supports catalog-based sizing, manifest rewriting, fleet audits,
an SDK wrapper, a Cloud Monitoring importer, and self-report measurement for
**Google Vertex AI**. Details:
[the managed ML spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/managed-ml.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p vertex` and `rsz audit`) is
built into `rsz` (no Python required). The SDK wrapper, live catalog refresh,
and history importer live in the optional `vertex` extra (alias `gcp`):

```bash
uv add 'rightsizer[vertex]'       # or 'rightsizer[gcp]'
```

`import rightsizer` does not import the Google Cloud SDK eagerly.

## Configuration

```toml
[vertex]
project = "acme-ml"
location = "us-central1"
principal = "trainer-sa"
# families = ["n2-standard", "g2-standard"]
# allowed_machine_types = ["n2-standard-4", "n2-standard-8"]
# catalog_path = "vertex-catalog.json"
# shapes = [{ name = "...", cpu = 4000, memory = 17179869184, ... }]
```

## Manifest CLI (`rsz`)

`rsz` handles CustomJob YAML/JSON, KFP v2 pipeline JSON, and
BatchPredictionJob specs offline using built-in catalogs (plus optional
`shapes` / refreshed catalogs):

```bash
rsz recommend -p vertex custom-job.yaml
rsz explain -p vertex custom-job.yaml
rsz apply -p vertex --diff custom-job.yaml
rsz apply -p vertex --reconcile custom-job.yaml
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

Run a fleet audit over imported history:

```bash
rsz audit vertex --since 30d -o json
```

## Python SDK wrapper

The wrapper obeys S1 (any rightsizer failure logs a warning and submits the
job untouched) and injects `RIGHTSIZER_DECISION` for decision-to-outcome
joining:

```python
from google.cloud import aiplatform
import rightsizer as rs

job = aiplatform.CustomJob(display_name="embed-train", worker_pool_specs=[...])
rs.gcp.vertex.sized(job, project="acme-ml", self_report=True).run(sync=True)
```

## Self-report measurement (`python -m rightsizer.run`)

Cloud Monitoring polls at 60 s intervals. To collect exact container/process
memory peaks from inside a Vertex AI job, pass `self_report=True` to
`rs.gcp.vertex.sized(...)` or prefix the job command with the self-report
runner:

```bash
python -m rightsizer.run -- python train.py --epochs 10
```

It samples cgroup / process RSS and NVML, detects OOM/GPU-OOM, writes a
`RunRecord` shard to `RIGHTSIZER__HISTORY__URI`, and exits with the child
command's exact exit code (never failing the job if rightsizer errors).

## History importer and catalog

```bash
# Backfill run records (idempotent via Engine.import_runs)
rsz history import vertex --project acme-ml --location us-central1 --since 30d

# Inspect or refresh the machine catalog
rsz vertex catalog --family g2-standard
```

## Rules and caveats

- CustomJob multi-pool/multi-replica jobs are held as distributed in v1.
- `gpu_partition_size` (MIG) holds GPU changes and validates
  `accelerator_count == 1`.
- KFP v2 compiled pipelines use inexact `cpu_limit` / `memory_limit` snapping
  (recommend-only in v1) with an advisory when a shape is snapped up.
