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
  `rsz audit PLATFORM --since 30d`. Deploy-time `apply` defaults to increases-only minimal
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

## AWS (SageMaker AI & AWS Batch)

- **Pure-Rust CLI**: `rsz recommend|explain|apply -p sagemaker|aws-batch FILE`,
  `rsz audit aws|sagemaker|aws-batch --since 30d`.
- **Botocore hook & autoload** (`pip install 'rightsizer[aws]'`):
  `rs.aws.install(...)` (or `RIGHTSIZER_AWS_INSTALL=1` via
  `rightsizer_aws_autoload.pth` in `rightsizer-runtime`) registers
  `before-parameter-build` hooks on SageMaker (`CreateTrainingJob`,
  `CreateProcessingJob`, `CreateTransformJob`, `CreatePipeline`,
  `UpdatePipeline`) and AWS Batch (`SubmitJob`, `SubmitServiceJob`).
  Training/Processing `InstanceCount > 1` is held (`TransformJob` is
  data-parallel); Fargate enforces the discrete vCPU/memory table; EKS enforces
  250 m CPU steps.
- **Caller-owned OOM retry ladders**: `rs.aws.sagemaker.run(params, wait=True)`
  and `rs.aws.batch.submit(params, wait=True)` (or `rsz aws batch submit --wait`)
  resubmit `<name>-rs<k>` on OOM and record attempt outcomes.
- **History**: `rsz history import aws|sagemaker|aws-batch --since 30d` imports
  SageMaker + CloudWatch and Batch outcomes.

## Modal

- **Python SDK** (`pip install 'rightsizer[modal]'`): `rs.modal.sized(fn_or_cls)`
  wraps Modal Functions and Classes via `.with_options(...)` using
  `PriceModel::UsageFloor`, coarse power-of-2 grid rounding, a rolling 24 h
  `max_variants` cap, and importer-lag protection (no caller-owned retry ladder
  in v1). `@rs.modal.measure` samples RSS + NVML inside the container.
- **CLI**: `rsz modal rates` (alias `grid`), `rsz history import modal --from-json FILE`.

## Launchers (SkyPilot & dstack)

- **Pure-Rust CLI**: `rsz recommend|explain|apply -p skypilot|dstack FILE`,
  `rsz audit skypilot|dstack --since 30d`.
- **Python SDK** (strictly stdlib-only at top-level import):
  - **SkyPilot**: `rightsizer.skypilot.Policy` (`admin_policy: rightsizer.skypilot.Policy`
    in `~/.sky/config.yaml`) mutates `cpus` / `memory` preserving `+` vs exact
    form, holds `num_nodes > 1` and `any_of`/`ordered`, is recommend-only
    client-side, and enforces reductions only on backends with verified outcome
    paths (`kubernetes`, `slurm`, or `[skypilot] enforce_backends`).
  - **dstack**: `rightsizer.dstack:Plugin` (`dstack.plugins` entry point,
    exposing `ApplyPolicy`) mutates range minimums clamped to user maximums
    with 10-minute plan-to-apply memoization and live mode/breaker re-checks.
    `rsz history import dstack --from-json FILE` imports `memory_working_set_bytes`.

## Orchestrators (Metaflow & Apache Airflow)

- **Metaflow** (`pip install 'rightsizer[metaflow]' metaflow-rightsizer`):
  `@rightsize` step decorator (`rightsizer.metaflow.rightsize` /
  `RightsizeStepDecorator`, discovered via `mfextinit_rightsizer.py`) snapshots
  and restores `@resources`/`@kubernetes`/`@batch` per attempt, escalates on
  `@retry`, coordinates downstream hooks via `RIGHTSIZER_DECIDED` /
  `RIGHTSIZER_DECISION` / `RIGHTSIZER_ATTEMPT`, and samples process RSS in-task.
  CLI: `rsz metaflow reconcile|import`, `rsz history import metaflow --from-json FILE`.
- **Apache Airflow** (`pip install 'rightsizer[airflow]'`):
  `from rightsizer.airflow import pod_mutation_hook` in `airflow_local_settings.py`
  sizes `KubernetesPodOperator` and `KubernetesExecutor` pods (fail-open with
  500 ms budget, mapped task group caching, Burstable limit preservation);
  `RightsizerAirflowPlugin` (`airflow.plugins` entry point) runs
  `RightsizerTaskListener` to populate `AttemptContext` for worker retry ladders.
  CLI: `rsz airflow check|import`, `rsz history import airflow --from-json FILE`.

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