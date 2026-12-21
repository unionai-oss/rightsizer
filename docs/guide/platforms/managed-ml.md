
# Managed ML (Vertex AI, Azure ML, Databricks)

`rightsizer` supports catalog-based sizing, manifest rewriting, fleet audits,
SDK wrappers, outcome importers, and self-report measurement for **Google
Vertex AI**, **Azure Machine Learning**, and **Databricks**. Details:
[the managed ML spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/managed-ml.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p vertex|azureml|databricks` and
`rsz audit`) is built into `rsz` (no Python required). SDK wrappers, live
catalog refresh, and history importers live in optional Python extras:

```bash
uv add 'rightsizer[vertex]'       # or 'rightsizer[gcp]'
uv add 'rightsizer[azureml]'
uv add 'rightsizer[databricks]'
```

`import rightsizer` imports none of the cloud SDKs eagerly.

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

[azureml]
subscription = "00000000-0000-0000-0000-000000000000"
resource_group = "ml-rg"
workspace = "ml-prod"
principal = "default"
# families = ["Standard_D_v5", "Standard_NC_A100_v4"]
# allowed_instance_types = ["Standard_D4s_v5", "Standard_D8s_v5"]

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

`rsz` handles specs offline using built-in catalogs (plus optional
`shapes` / refreshed catalogs):

```bash
# Vertex AI (CustomJob YAML/JSON, KFP v2 pipeline JSON, BatchPredictionJob)
rsz recommend -p vertex custom-job.yaml
rsz explain -p vertex custom-job.yaml
rsz apply -p vertex --diff custom-job.yaml
rsz apply -p vertex --reconcile custom-job.yaml

# Azure ML (Command, Pipeline, Parallel, Kubernetes InstanceType, Serverless)
rsz recommend -p azureml train.yml
rsz apply -p azureml --diff train.yml

# Databricks (Asset Bundle YAML, Jobs API JSON)
rsz recommend -p databricks databricks.yml
rsz apply -p databricks --diff databricks.yml
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

Run a fleet audit over imported history for a platform:

```bash
rsz audit vertex --since 30d -o json
```

## Python SDK wrappers

All three wrappers obey S1 (any rightsizer failure logs a warning and submits
the job untouched) and inject `RIGHTSIZER_DECISION` for decision-to-outcome
joining:

=== "Vertex AI"

    ```python
    from google.cloud import aiplatform
    import rightsizer as rs

    job = aiplatform.CustomJob(display_name="embed-train", worker_pool_specs=[...])
    rs.gcp.vertex.sized(job, project="acme-ml", self_report=True).run(sync=True)
    ```

=== "Azure ML"

    ```python
    from azure.ai.ml import MLClient
    import rightsizer as rs

    ml = rs.azureml.sized(MLClient(...), self_report=True)
    ml.jobs.create_or_update(command_job)
    ```

=== "Databricks"

    ```python
    from databricks.sdk import WorkspaceClient
    import rightsizer as rs

    w = rs.databricks.sized(WorkspaceClient(), cloud="aws")
    w.jobs.submit(run_name="embed", tasks=[...])
    ```

## Self-report measurement (`python -m rightsizer.run`)

Cloud Monitoring, Azure Monitor, and Databricks `system.compute.node_timeline`
poll at 60 s intervals — and on Azure ML and Databricks, node-level memory
metrics mix container usage with OS page cache (conflicting bounds under SPEC
§5.7, so importers emit `memory_peak = None`).

To collect exact container/process memory peaks from inside any managed ML job,
prefix the job command with the self-report runner (or pass `self_report=True`
to the Vertex/Azure ML SDK wrappers):

```bash
python -m rightsizer.run -- python train.py --epochs 10
```

It samples cgroup / process RSS and NVML, detects OOM/GPU-OOM, writes a
`RunRecord` shard to `RIGHTSIZER__HISTORY__URI`, and exits with the child
command's exact exit code (never failing the job if rightsizer errors).

## History importers and platform subcommands

```bash
# Backfill run records (idempotent via Engine.import_runs)
rsz history import vertex --project acme-ml --location us-central1 --since 30d
rsz history import azureml --subscription SUB --resource-group RG --workspace WS --since 30d
rsz history import databricks --since 30d

# Inspect or refresh catalogs and rewrite bundles
rsz vertex catalog --family g2-standard
rsz azureml catalog --family Standard_D_v5
rsz databricks catalog --cloud aws --family m5
rsz databricks bundle databricks.yml [--reconcile]   # or: rsz apply -p databricks --diff databricks.yml
```

## Platform rules and caveats

- **Vertex AI:** CustomJob multi-pool/multi-replica jobs are held as
  distributed in v1; `gpu_partition_size` (MIG) holds GPU changes and validates
  `accelerator_count == 1`; KFP v2 compiled pipelines use inexact `cpu_limit` /
  `memory_limit` snapping (recommend-only in v1) with an advisory when a shape
  is snapped up.
- **Azure ML:** Command, Pipeline, and Parallel jobs are sized per step;
  `instance_count > 1` is held as distributed; Kubernetes `InstanceType` CRs
  can be converted into catalog shapes via
  `rs.azureml.shape_from_k8s_instance_type(...)`; Azure Monitor
  `CpuMemoryUtilizationMegabytes` emits `memory_peak = None` (use
  `python -m rightsizer.run` for memory sizing).
- **Databricks:** Single-node and GPU job clusters are sized in v1; multi-node
  Spark clusters are held (advisories only, including underutilized memory
  advisories); serverless jobs without `hardware_accelerator` are skipped
  cleanly; cluster policies (`allowlist`, `fixed`, `forbidden`, `regex`,
  `range`) filter candidate shapes and validate recommendations before apply.
