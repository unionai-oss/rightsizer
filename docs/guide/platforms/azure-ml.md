# Azure ML

`rightsizer` supports catalog-based sizing, manifest rewriting, fleet audits,
an SDK wrapper, an Azure Monitor importer, and self-report measurement for
**Azure Machine Learning**. Details:
[the managed ML spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/managed-ml.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p azureml` and `rsz audit`) is
built into `rsz` (no Python required). The SDK wrapper, live catalog refresh,
and history importer live in the optional `azureml` extra:

```bash
uv add 'rightsizer[azureml]'
```

`import rightsizer` does not import the Azure ML SDK eagerly.

## Configuration

```toml
[azureml]
subscription = "00000000-0000-0000-0000-000000000000"
resource_group = "ml-rg"
workspace = "ml-prod"
principal = "default"
# families = ["Standard_D_v5", "Standard_NC_A100_v4"]
# allowed_instance_types = ["Standard_D4s_v5", "Standard_D8s_v5"]
```

## Manifest CLI (`rsz`)

`rsz` handles Command, Pipeline, Parallel, Kubernetes `InstanceType`, and
Serverless specs offline using built-in catalogs (plus optional refreshed
catalogs):

```bash
rsz recommend -p azureml train.yml
rsz explain -p azureml train.yml
rsz apply -p azureml --diff train.yml
rsz apply -p azureml --reconcile train.yml
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

Run a fleet audit over imported history:

```bash
rsz audit azureml --since 30d -o json
```

## Python SDK wrapper

The wrapper obeys S1 (any rightsizer failure logs a warning and submits the
job untouched) and injects `RIGHTSIZER_DECISION` for decision-to-outcome
joining:

```python
from azure.ai.ml import MLClient
import rightsizer as rs

ml = rs.azureml.sized(MLClient(...), self_report=True)
ml.jobs.create_or_update(command_job)
```

## Self-report measurement (`python -m rightsizer.run`)

Azure Monitor polls at 60 s intervals, and node-level memory metrics mix
container usage with OS page cache (conflicting bounds under SPEC §5.7, so the
importer emits `memory_peak = None`).

To collect exact container/process memory peaks from inside an Azure ML job,
pass `self_report=True` to `rs.azureml.sized(...)` or prefix the job command
with the self-report runner:

```bash
python -m rightsizer.run -- python train.py --epochs 10
```

It samples cgroup / process RSS and NVML, detects OOM/GPU-OOM, writes a
`RunRecord` shard to `RIGHTSIZER__HISTORY__URI`, and exits with the child
command's exact exit code (never failing the job if rightsizer errors).

## History importer and catalog

```bash
# Backfill run records (idempotent via Engine.import_runs)
rsz history import azureml --subscription SUB --resource-group RG --workspace WS --since 30d

# Inspect or refresh the instance catalog
rsz azureml catalog --family Standard_D_v5
```

## Rules and caveats

- Command, Pipeline, and Parallel jobs are sized per step;
  `instance_count > 1` is held as distributed.
- Kubernetes `InstanceType` CRs can be converted into catalog shapes via
  `rs.azureml.shape_from_k8s_instance_type(...)`.
- Azure Monitor `CpuMemoryUtilizationMegabytes` emits `memory_peak = None`
  (use `python -m rightsizer.run` or `self_report=True` for memory sizing).
