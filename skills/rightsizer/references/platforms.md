# Platform guides

## Kubernetes

- **CLI**: `rsz recommend|explain -p k8s FILE` on manifests (Job, CronJob, Pod,
  JobSet, PyTorchJob, TrainJob, RayJob/RayCluster, Volcano Job);
  `rsz apply` rewrites requests and signs the prior into
  `rightsizer.io/prior` (`rsz k8s restore` undoes it).
- **Webhook**: `rsz webhook serve` (admission + leader-elected watcher +
  optional Prometheus importer); `failurePolicy: Ignore`, a 1 s internal
  deadline under the 2 s webhook timeout, fail-open alerts. Helm chart:
  `deploy/helm/rightsizer` (image `ghcr.io/unionai-oss/rsz`):

  ```bash
  helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
    --set cluster=prod-us-east-1 --set history.postgres.url="$PG_URL" \
    --set watcher.prometheusUrl=http://prometheus-server.monitoring.svc
  kubectl label ns ml rightsizer.io/enabled=true               # recommend (annotations)
  kubectl label ns ml rightsizer.io/mode=enforce --overwrite   # after shadowing
  ```

  `--set nodeAgent.enabled=true` adds the cgroup v2 node agent. Rollout
  discipline: shadow → `rsz shadow` report → enforce.
- **History**: `rsz history import k8s` (Prometheus); the watcher writes
  verified records.

## Slurm

- `rsz recommend -p slurm job.sbatch` (no platform model outside the daemon).
- Cluster: `rsz slurm keygen --out /etc/slurm/rightsizer.key`, `rsz serve` on
  the login/controller host, `rsz slurm install --cluster C --cli-filter PATH
  --job-submit PATH` (Lua plugins, HMAC-signed tokens; `rotate-key
  stage|promote|retire`), `rsz slurm sbatch --watch` wrapper,
  `rsz history import slurm --since 30d` (`sacct`). Memory is not enforced
  without `ConstrainRAMSpace` → S3 applies only via evidence (b).

## Flyte v2

- `rightsizer.flyte.RightsizedEnvironment` + `@env.task`: on a cluster each
  child call is sized by its parent action and measured **in the child**
  (verified records). Store defaults to the run's raw-data path
  (`{scheme}://{bucket}/rightsizer`) or `RIGHTSIZER__HISTORY__URI`.
- Run-level policy: `rsz flyte run --mode enforce -- …`; deploy-time sizing:
  `rsz flyte deploy FILE ENV`; reconciliation: `rsz flyte reconcile`; backfill:
  `rsz history import flyte --project P --domain D --since 30d` (pass the SDK
  config as `--flyte-config`).
- Local runs (`flyte.init()`) do nothing by default;
  `RIGHTSIZER__FLYTE__OBSERVE_LOCAL=1` records observe-only child measurements
  under `flyte-local://` keys (never joined to decisions).

## Ray

- `rs.ray.remote(num_cpus=…, memory=…, key=…)`: sizing + in-task measurement
  per task; `rs.ray.rightsize` decorates existing `@ray.remote` functions;
  sized actors and `data.map_batches` supported. Jobs: `rsz ray submit --
  python job.py`. Set `RIGHTSIZER__HISTORY__URI` so workers reach the store.
  Ray's logical memory is not enforced by the platform → S3 evidence-only with
  a neighbour-risk premium; the in-task OOM path is measured.

## Managed ML (Vertex AI, Azure ML, Databricks)

- **Pure-Rust CLI** (`rsz` default `managed` feature):
  `rsz recommend|explain|apply -p vertex|azureml|databricks FILE` and
  `rsz audit PATH...`. Deploy-time `apply` defaults to increases-only minimal
  scalar diffs; pass `--reconcile` to permit reductions.
- **Vertex AI** (`pip install 'rightsizer[vertex]'` / `'rightsizer[gcp]'`):
  `rs.gcp.vertex.sized(job)` wraps `CustomJob` (S1 fail-open, injects
  `RIGHTSIZER_DECISION`); KFP v2 pipelines use inexact snap with advisory;
  MIG (`gpu_partition_size`) holds GPU and requires `accelerator_count == 1`;
  `rsz history import vertex` queries Cloud Monitoring (`AtLeast`, 60 s).
- **Azure ML** (`pip install 'rightsizer[azureml]'`):
  `rs.azureml.sized(ml_client)` wraps `MLClient.jobs.create_or_update` for
  Command, Pipeline, and Parallel jobs (`instance_count > 1` held);
  `shape_from_k8s_instance_type` maps K8s `InstanceType` CRs; Azure Monitor
  node-level `CpuMemoryUtilizationMegabytes` has conflicting bounds so the
  importer emits `memory_peak = None`.
- **Databricks** (`pip install 'rightsizer[databricks]'`):
  `rs.databricks.sized(client)` wraps `WorkspaceClient.jobs.submit`/`create`;
  v1 sizes single-node and GPU clusters only (multi-node Spark held with
  underutilization advisories; serverless without `hardware_accelerator`
  skipped); `ClusterPolicy` validates `allowlist`/`fixed`/`forbidden`/`regex`/
  `range` rules; `node_timeline` `mem_used_percent` emits `memory_peak = None`.
- **Self-report runner**: `python -m rightsizer.run -- CMD` (or
  `self_report=True` on Vertex/Azure ML wrappers) captures exact container /
  process memory and NVML peaks from inside any managed ML job.

## Plugins and the daemon

- Out-of-process plugins: an executable `rsz-plugin-<kind>` on PATH (or
  `[plugins.<kind>]` in the config) speaking JSON-RPC `rightsizer-plugin/1`
  over stdio (`extract`, `render`, `validate`; concurrency negotiated at
  handshake). `rsz plugin list`, `rsz plugin check NAME` (conformance:
  handshake, determinism, idempotence, validate, crash, timeout). Example:
  `examples/plugins/rsz-plugin-nomad-demo`.
- Shims (Lua/Go/Python) call the `rsz serve` daemon over a Unix socket
  (`SO_PEERCRED` maps callers to tenants) or HTTP: `initialize`, `decide`,
  `outcome`, `status`. End-to-end example: `tests/integration/plugin/run.sh`.
- Plugins cannot add limits, change GPU type/count or reject a submission;
  a crashed or slow plugin yields "platform unavailable" and the prior.

## Model serving (any platform)

Any platform can consume a served model through the estimator chain — see
[model-serving.md](model-serving.md) and SPEC §6.