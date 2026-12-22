---
name: rightsizer
description: >-
  Right-size compute requests (memory, CPU, GPU) for AI workloads before they
  run, using the rightsizer (`rsz` CLI and the `rightsizer` Python SDK). Covers
  Kubernetes (manifests, Job/CronJob/PyTorchJob/TrainJob/RayJob, admission
  webhook), Slurm (sbatch), Flyte v2 (RightsizedEnvironment), Ray, Vertex AI,
  Azure ML, Databricks, AWS (SageMaker AI & Batch), Modal, SkyPilot, dstack,
  Metaflow, Apache Airflow, out-of-process plugins, and serving the RightSize
  Bench decision/quantile-tree models behind the Estimator Protocol. Use when
  the user asks how much memory/CPU/GPU a job, pod, task or workflow should
  request; wants to right-size, avoid OOMs, cut wasted reservations, set
  flyte.Resources or k8s requests; or wants to plug a trained sizing model into
  a scheduler. Trigger words: rightsizer, rsz, right-size, rightsize, resource
  tuning, sizing, OOM, requests, quotas, flyte.Resources, SageMaker, AWS Batch,
  Modal, SkyPilot, dstack, Metaflow, Airflow, Vertex AI, Azure ML, Databricks,
  Estimator Protocol, rightsize-bench.
---

# rightsizer

rightsizer recommends (and, under an explicit safety contract, enforces) the
memory / CPU / GPU requests of a submission, from the workload's **code**, its
**inputs' metadata**, its **platform** and its **run history**. It never fails a
submission: any error leaves the submission byte-identical and the prior request
in place (inertness, S1).

Two ways in:

- **`rsz`** — the CLI (Kubernetes, Slurm, Vertex AI, Azure ML, Databricks, AWS
  SageMaker & Batch, SkyPilot, dstack, daemon, history tools). Install:
  `brew install unionai-oss/tap/rightsizer`, `uv tool install rightsizer-cli`,
  or `cargo install rightsizer-cli --locked` (add `--features s3` for object
  stores, `--features remote` to call served models).
- **`rightsizer`** — the Python package (`uv add rightsizer` / `pip install rightsizer`,
  base includes SkyPilot & dstack; extras `[flyte]`, `[ray]`, `[vertex]`/`[gcp]`,
  `[azureml]`, `[databricks]`, `[aws]`, `[modal]`, `[metaflow]` +
  `metaflow-rightsizer`, `[airflow]`, `[serve]`, `[torch]`, `[trees]`), for
  Python-native platforms and the model stack.

A history store backs every surface: `file://`, `sqlite://`, `postgres://`,
`s3://`, `gs://`, `az://` (set `history.uri` in `rightsizer.toml`, `--store`, or
`RIGHTSIZER__HISTORY__URI`).

## Decide a Kubernetes manifest

```bash
rsz recommend -p k8s train.yaml        # what it would request, and why
rsz explain   -p k8s train.yaml        # distributions, cost table, holds
rsz apply --diff train.yaml            # stamp the decision into the manifest
```

`recommend` never changes the file. `apply` rewrites requests (and records the
prior in `rightsizer.io/prior` so `rsz k8s restore` can undo it); it needs a
signing key: `rsz webhook rotate-key --key-file ./signing.key` then
`RIGHTSIZER__K8S__SIGNING_KEY_FILE=$PWD/signing.key rsz apply --diff train.yaml`.

## Decide a Slurm job

```bash
rsz recommend -p slurm train.sbatch    # reads #SBATCH directives
```

## Decide from Python

```python
import rightsizer as rs

rs.configure(store="file:///tmp/rsz")   # or s3://..., postgres://...
ctx = rs.Context(
    key="k8s://dev/ml/job/etl/main",
    prior=rs.Resources(cpu=4, memory="16Gi"),
    code=rs.Code.from_source(SOURCE_TEXT),
    inputs=[rs.Input.from_uri("s3://b/events.parquet", format="parquet", bytes=2 << 30)],
)
d = rs.recommend(ctx)                   # never raises; falls back to the prior
d.recommended.requests.memory           # bytes
rs.outcome(d, status="succeeded", memory_peak=int(9.8 * 2**30), duration_s=900)
rs.flush()
```

Decisions carry `expected_cost`, `p_fail`, `held` (axes not reduced, and why),
`advisories` and human-readable `explanation` lines. Reductions below the prior
are **recommended but held** until trusted measured successes exist (S3).

## Flyte v2

```python
import flyte, rightsizer as rs, rightsizer.flyte as rf

env = rf.RightsizedEnvironment(name="etl", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def chunk(rows: int) -> int: ...

@env.task
async def main(n: int = 1000) -> int:
    return await chunk(n)
```

On a cluster each child call is sized by its parent action and measured in the
child; the store defaults to the run's raw-data path (or
`RIGHTSIZER__HISTORY__URI`). Local runs (`flyte.init()`) measure nothing unless
`RIGHTSIZER__FLYTE__OBSERVE_LOCAL=1`. Cluster tools: `rsz flyte run|deploy|reconcile`,
backfill with `rsz history import flyte --project P --domain D --since 30d`.

## Ray

```python
@rs.ray.remote(num_cpus=1, memory=2 * 2**30, key="etl-chunk")   # sizing + measurement
def etl_chunk(n_mb: int) -> int: ...
```

Jobs: `rsz ray submit -- python job.py`.

## Managed clouds, launchers & orchestrators

- **Vertex AI, Azure ML, Databricks:** `rsz recommend|apply -p vertex|azureml|databricks FILE`,
  SDK wrappers (`rs.gcp.vertex.sized`, `rs.azureml.sized`, `rs.databricks.sized`),
  and `python -m rightsizer.run -- CMD` for in-container measurement.
- **AWS (SageMaker AI & Batch):** `rsz recommend|apply -p sagemaker|aws-batch FILE`,
  botocore hook `rs.aws.install()` (or `RIGHTSIZER_AWS_INSTALL=1`), and OOM retry
  ladders `rs.aws.sagemaker.run(..., wait=True)` / `rs.aws.batch.submit(..., wait=True)`.
- **Modal:** `rs.modal.sized(fn)` proxy + `@rs.modal.measure` in-container RSS/NVML
  decorator (`rsz modal rates|import`).
- **SkyPilot & dstack:** `rsz recommend|apply -p skypilot|dstack FILE`; server plugins
  `admin_policy: rightsizer.skypilot.Policy` and `dstack.plugins -> rightsizer.dstack:Plugin`.
- **Metaflow & Apache Airflow:** Metaflow `@rightsize` step decorator
  (`rightsizer[metaflow]` + `metaflow-rightsizer`, or `METAFLOW_DEFAULT_DECOSPECS=rightsize`);
  Airflow `pod_mutation_hook` + auto-discovered `RightsizerAirflowPlugin`.

## Estimator chain and served models

Decisions come from a chain of estimators, first non-declining answer wins:
`gbt` (converted quantile trees, in-process Rust), remote models behind the
Estimator Protocol, `rules-sized`, `history-peak`, `prior`:

```toml
# rightsizer.toml
[estimator]
chain = ["decision", "gbt", "rules-sized", "history-peak", "prior"]

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"        # a served RightSize Bench model

[estimator.members.gbt]
path = "/etc/rightsizer/trees.json"     # rightsizer models convert output
```

Serve the RightSize Bench decision model (from the
[rightsize-bench-v1 HF collection](https://huggingface.co/collections/unionai/rightsize-bench-v1)):

```bash
rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b \
    --backend transformers --port 8095          # or vllm/sglang (--launch), or openai (--backend-url)
rightsizer models convert unionai/rightsize-trees --out /etc/rightsizer/trees.json
```

**Raise `policy.budget_ms`** (default 2000) when the model server is slow or
cold — the chain falls back to the prior when the budget expires, by design.

## Record what happened

Outcomes feed history, which feeds `history-peak` and the S3 evidence ladder:
`rs.outcome(...)` / `rsz outcome KEY --status succeeded --memory-peak 9.8Gi`,
imports with `rsz history import k8s|slurm|flyte|vertex|azureml|databricks|sagemaker|aws-batch|modal|dstack|metaflow|airflow`,
inspect with `rsz history show KEY`, and audit fleets with `rsz audit PLATFORM --since 30d`.

## References

- [references/cli.md](references/cli.md) — every `rsz` command, config and env vars
- [references/python-sdk.md](references/python-sdk.md) — the typed API
- [references/platforms.md](references/platforms.md) — webhook/Helm, Slurm Lua, Flyte, Ray, Managed ML, AWS, Modal, SkyPilot, dstack, Metaflow, Airflow, plugins, daemon
- [references/model-serving.md](references/model-serving.md) — backends, chains, pools, gates, trees
- [references/safety.md](references/safety.md) — the S1–S5 contract, trust, modes