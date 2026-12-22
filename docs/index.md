---
title: rightsizer
description: "Right-size AI workloads before they run: memory, CPU and GPU requests from code, input metadata, platform and history."
---

<p align="center">
  <img src="assets/logo-animated.svg" alt="rightsizer logo" width="120">
</p>

<h1 class="rz-tagline">Right-size AI workloads<br><span class="rz-grad">before they run.</span></h1>

Every submission asks for more memory, CPU and GPU than it needs — or cannot safely get.
`rightsizer` chooses the requests from the workload's **code**, its **inputs' metadata**, its
**platform** and its **run history**, and enforces them under an explicit safety contract:
never fail a submission because of rightsizer, never add a limit, reductions only with
evidence ([the contract](guide/safety.md)).
{ .rz-lead }

<div class="rz-actions" markdown>

[Get started :lucide-arrow-right:](guide/quickstart.md){ .md-button .rz-btn .rz-btn--primary }
[:fontawesome-brands-github: GitHub](https://github.com/unionai-oss/rightsizer){ .md-button .rz-btn .rz-btn--ghost }

</div>

<div class="rz-install" markdown>

=== "rsz CLI"

    ```bash
    brew install unionai-oss/tap/rightsizer   # or: uv tool install rightsizer-cli
    ```

=== "Python API"

    ```bash
    uv add rightsizer                         # or: pip install rightsizer
    ```

=== "Kubernetes webhook"

    ```bash
    helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace   # from a clone
    ```

</div>

v0.2.0 is out: prebuilt `rsz` binaries, `.deb`/`.rpm` packages, wheels on PyPI and the
`ghcr.io/unionai-oss/rsz` image. See [Installation](guide/installation.md) for the full matrix.

<div class="rz-demo">
  <img class="rz-demo__gif" src="assets/demo.gif" alt="rsz recommend on a Kubernetes Job asking for 16Gi and 4 CPUs: five recorded runs peak at 5–6Gi, and rsz then recommends 12Gi and 3 CPUs while holding the applied requests at the prior until trusted measured successes exist. The same command then reads a Slurm script with an A100 request and a Vertex AI CustomJob, where it recommends 8 of the 16 CPUs of an n1-highmem-16.">
</div>

The reduction is *recommended but held*: manual outcomes are unverified, and a reduction
needs trusted measured successes. The webhook's watcher, the Prometheus importer and the
Slurm `sacct` importer write the verified records that unlock it.

## One engine, every platform

<div class="rz-logos">
  <a class="rz-logo-card" href="guide/platforms/kubernetes/">
    <img src="assets/logos/kubernetes.svg" alt="Kubernetes">
    <span>Kubernetes</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/slurm/">
    <img src="assets/logos/slurm.svg" alt="Slurm">
    <span>Slurm</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/flyte/">
    <img src="assets/logos/flyte.svg" alt="Flyte v2">
    <span>Flyte v2</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/ray/">
    <img src="assets/logos/ray.svg" alt="Ray">
    <span>Ray</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/vertex-ai/">
    <img src="assets/logos/vertex-ai.svg" alt="Vertex AI">
    <span>Vertex AI</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/azure-ml/">
    <img src="assets/logos/azure-ml.svg" alt="Azure ML">
    <span>Azure ML</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/databricks/">
    <img src="assets/logos/databricks.svg" alt="Databricks">
    <span>Databricks</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/sagemaker/">
    <img src="assets/logos/aws.svg" alt="SageMaker AI">
    <span>SageMaker AI</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/aws-batch/">
    <img src="assets/logos/aws.svg" alt="AWS Batch">
    <span>AWS Batch</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/modal/">
    <img src="assets/logos/modal.svg" alt="Modal">
    <span>Modal</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/skypilot/">
    <img src="assets/logos/skypilot.svg" alt="SkyPilot">
    <span>SkyPilot</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/dstack/">
    <img src="assets/logos/dstack.svg" alt="dstack">
    <span>dstack</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/metaflow/">
    <img src="assets/logos/metaflow.svg" alt="Metaflow">
    <span>Metaflow</span>
  </a>
  <a class="rz-logo-card" href="guide/platforms/airflow/">
    <img src="assets/logos/airflow.svg" alt="Apache Airflow">
    <span>Airflow</span>
  </a>
  <a class="rz-logo-card" href="reference/python-sdk/">
    <img src="assets/logos/python.svg" alt="Python">
    <span>Python</span>
  </a>
</div>

| platform | entry points |
|---|---|
| [**Kubernetes**](guide/platforms/kubernetes.md) | `rsz recommend` / `explain` / `apply` on manifests (Job, CronJob, Pod, JobSet, PyTorchJob, TrainJob, RayJob/RayCluster, Volcano Job); admission webhook + leader-elected watcher; Prometheus importer; node agent; `apply --watch` OOM ladder; Helm chart |
| [**Slurm**](guide/platforms/slurm.md) | `rsz recommend -p slurm job.sbatch`; `rsz serve` daemon + `cli_filter.lua` / `job_submit.lua` with HMAC-signed tokens; `sbatch` wrapper; `sacct` importer |
| [**Flyte v2**](guide/platforms/flyte.md) | `rightsizer.flyte`: task / environment / action / run levels, child-side measurement, deploy-time sizing and `reconcile`, `rsz flyte run\|deploy\|reconcile`, history backfill |
| [**Ray**](guide/platforms/ray.md) | `rightsizer.ray`: `remote`, `rightsize`, `sized` (actors), `data.map_batches`, job submission (`rsz ray submit`), in-task measurement |
| [**Vertex AI**](guide/platforms/vertex-ai.md) | `rsz recommend` / `explain` / `apply -p vertex` (CustomJob, KFP v2, BatchPredictionJob), `rsz audit`; `rightsizer.gcp.vertex.sized(job)`; Cloud Monitoring importer; `python -m rightsizer.run` |
| [**Azure ML**](guide/platforms/azure-ml.md) | `rsz recommend` / `explain` / `apply -p azureml` (Command, Pipeline, Parallel, K8s InstanceType, Serverless); `rightsizer.azureml.sized(ml_client)`; Azure Monitor importer |
| [**Databricks**](guide/platforms/databricks.md) | `rsz recommend` / `explain` / `apply -p databricks` (Asset Bundles, Jobs API; single-node & GPU clusters, cluster policy validation); `rightsizer.databricks.sized(client)`; `system.compute.node_timeline` importer |
| [**SageMaker AI**](guide/platforms/sagemaker.md) | `rsz recommend` / `explain` / `apply -p sagemaker`, `rsz audit sagemaker`; `rightsizer.aws.install()` botocore hook (`RIGHTSIZER_AWS_INSTALL=1`), `sagemaker.run` OOM retry ladder; CloudWatch/SageMaker importer |
| [**AWS Batch**](guide/platforms/aws-batch.md) | `rsz recommend` / `explain` / `apply -p aws-batch`, `rsz audit aws-batch`; `rightsizer.aws.install()` botocore hook (`RIGHTSIZER_AWS_INSTALL=1`), `batch.submit` OOM retry ladder; CloudWatch/Batch importer |
| [**Modal**](guide/platforms/modal.md) | `rightsizer.modal.sized(fn)` `with_options` proxy (sync + `.aio`), `@rightsizer.modal.measure` RSS/NVML decorator, `UsageFloor` coarse grid & variant budget, `rsz modal rates\|import` |
| [**SkyPilot**](guide/platforms/skypilot.md) | `rsz recommend` / `explain` / `apply -p skypilot`, `rsz audit skypilot`; `rightsizer.skypilot.Policy` server-side `AdminPolicy` plugin (stdlib-only top-level import) |
| [**dstack**](guide/platforms/dstack.md) | `rsz recommend` / `explain` / `apply -p dstack`; `rightsizer.dstack.Plugin` / `ApplyPolicy` (`dstack.plugins` entry point, stdlib-only); `rsz history import dstack` |
| [**Metaflow**](guide/platforms/metaflow.md) | `@rightsize` step decorator (`rightsizer.metaflow` + `metaflow-rightsizer` extension, `METAFLOW_DEFAULT_DECOSPECS=rightsize`), in-task RSS sampling, `rsz metaflow reconcile\|import` |
| [**Apache Airflow**](guide/platforms/airflow.md) | `rightsizer.airflow.pod_mutation_hook` (fail-open K8s pod mutation) + `RightsizerAirflowPlugin` / `RightsizerTaskListener` (`airflow.plugins` entry point, worker retry ladders & dynamic task mapping) |
| [**Any Python code**](reference/python-sdk.md) | `rightsizer.recommend` / `outcome` / `decide_group`, `rightsizer.Engine`, `python -m rightsizer.run -- CMD` |
| [**Other schedulers**](guide/platforms/plugins.md) | out-of-process plugins (`rsz-plugin-<kind>`, JSON-RPC `rightsizer-plugin/1` over stdio) and shims talking to `rsz serve` over a Unix socket or HTTP |
| [**Model serving**](guide/platforms/model-serving.md) | `rightsizer serve` (Estimator Protocol v1) for [RightSize Bench](https://github.com/unionai-oss/rightsize-bench) models via vLLM, SGLang, transformers or an OpenAI-compatible endpoint; `rightsizer models convert` (trees) |

One history store for every surface: a local directory, sqlite, postgres, or an object
store (S3 and S3-compatible, GCS, Azure).

## Usage examples

=== "Kubernetes"

    ```bash
    rsz recommend -p k8s train.yaml
    rsz explain -p k8s train.yaml

    # Or size every pod at admission via the Helm chart:
    helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
      --set cluster=prod --set history.postgres.url="$PG_URL"
    kubectl label ns ml rightsizer.io/enabled=true
    ```

=== "Slurm"

    ```bash
    rsz recommend -p slurm train.sbatch
    rsz slurm sbatch --watch -- train.sbatch       # OOM escalation ladder
    rsz history import slurm --since 30d           # verified sacct backfill
    ```

=== "Flyte v2"

    ```python
    import flyte
    import rightsizer as rs

    env = rs.flyte.RightsizedEnvironment(name="train", resources=flyte.Resources(cpu=2, memory="4Gi"))

    @env.task
    async def train(n: int) -> int:
        return sum(range(n))
    ```

=== "Ray"

    ```python
    import ray
    import rightsizer as rs

    ray.init()

    @rs.ray.remote(num_cpus=1, memory=2 * 2**30, key="embed")
    def embed(n: int) -> int:
        return len(bytearray(n << 20))

    ray.get([embed.remote(64) for _ in range(4)])
    ```

=== "Vertex AI"

    ```python
    from google.cloud import aiplatform
    import rightsizer as rs

    job = aiplatform.CustomJob(display_name="embed-train", worker_pool_specs=[...])
    rs.gcp.vertex.sized(job, project="acme-ml", self_report=True).run(sync=True)
    ```

    ```bash
    rsz recommend -p vertex custom-job.yaml
    rsz apply -p vertex --diff custom-job.yaml
    rsz history import vertex --project acme-ml --location us-central1 --since 30d
    ```

=== "Azure ML"

    ```python
    from azure.ai.ml import MLClient
    import rightsizer as rs

    ml = rs.azureml.sized(MLClient(...), self_report=True)
    ml.jobs.create_or_update(command_job)
    ```

    ```bash
    rsz recommend -p azureml train.yml
    rsz apply -p azureml --diff train.yml
    rsz history import azureml --subscription SUB --resource-group RG --workspace WS --since 30d
    ```

=== "Databricks"

    ```python
    from databricks.sdk import WorkspaceClient
    import rightsizer as rs

    w = rs.databricks.sized(WorkspaceClient(), cloud="aws")
    w.jobs.submit(run_name="embed", tasks=[...])
    ```

    ```bash
    rsz recommend -p databricks databricks.yml
    rsz apply -p databricks --diff databricks.yml
    rsz history import databricks --since 30d
    ```

=== "AWS"

    ```python
    import rightsizer as rs

    rs.aws.install(account="123456789012", role="ml-role")   # or RIGHTSIZER_AWS_INSTALL=1
    rs.aws.sagemaker.run(training_params, wait=True, max_attempts=3)
    rs.aws.batch.submit(batch_params, wait=True, max_attempts=3)
    ```

    ```bash
    rsz recommend -p sagemaker training-job.json
    rsz recommend -p aws-batch job-def.json
    rsz history import sagemaker --since 30d
    rsz history import aws-batch --since 30d
    ```

=== "Modal"

    ```python
    import modal
    import rightsizer as rs

    app = modal.App("embed")

    @app.function(cpu=8.0, memory=32768)
    @rs.modal.measure(workspace="acme", environment="main", app_name="embed")
    def embed(batch):
        ...

    sized_embed = rs.modal.sized(embed, workspace="acme", environment="main")
    sized_embed.remote(items)
    ```

    ```bash
    rsz modal rates
    rsz history import modal --from-json modal-runs.json --workspace acme --environment main
    ```

=== "SkyPilot"

    ```yaml
    # ~/.sky/config.yaml
    admin_policy: rightsizer.skypilot.Policy
    ```

    ```bash
    rsz recommend -p skypilot task.yaml
    rsz apply -p skypilot --diff task.yaml
    rsz audit skypilot --since 30d
    ```

=== "dstack"

    ```bash
    # Installed automatically in dstack server via the dstack.plugins entry point
    rsz recommend -p dstack run.dstack.yml
    rsz apply -p dstack --diff run.dstack.yml
    rsz history import dstack --from-json dstack-runs.json --project mlproj --user bob
    ```

=== "Metaflow"

    ```python
    from metaflow import FlowSpec, kubernetes, resources, retry, step
    from rightsizer.metaflow import rightsize

    class TrainFlow(FlowSpec):
        @rightsize(namespace="prod")
        @retry(times=2)
        @resources(cpu=8, memory=32768)
        @kubernetes(qos="Guaranteed")
        @step
        def train(self):
            ...
    ```

=== "Airflow"

    ```python
    # airflow_local_settings.py
    from rightsizer.airflow import pod_mutation_hook  # noqa: F401
    ```

    `RightsizerAirflowPlugin` is discovered automatically via the `airflow.plugins` entry point (`rightsizer`).

=== "Python"

    ```python
    import rightsizer as rs

    rs.configure(store="file:///tmp/rsz")
    ctx = rs.Context(key="train", prior=rs.Resources(cpu=4, memory="16Gi"),
                     inputs=[rs.Input.sized("train.parquet", 1 << 30, "parquet")])
    d = rs.recommend(ctx)          # never raises; falls back to the prior
    rs.outcome(d, status="succeeded", memory_peak="5Gi", duration_s=1200)
    ```

    ```bash
    # Self-report cgroup/process memory & GPU peaks from any command:
    python -m rightsizer.run -- python train.py --epochs 10
    ```

## Start here

<div class="grid cards" markdown>

-   :lucide-download:{ .lg .middle } __Install__

    ---

    The `rsz` binary, the Python package, or the Helm chart — each platform
    installs only what it needs.

    [:octicons-arrow-right-24: Installation](guide/installation.md)

-   :lucide-rocket:{ .lg .middle } __Quickstart__

    ---

    Size a Kubernetes manifest, a Slurm job, a Python context, a Flyte task
    and a Ray function in a few minutes.

    [:octicons-arrow-right-24: Quickstart](guide/quickstart.md)

-   :lucide-book-open:{ .lg .middle } __Concepts__

    ---

    Workload keys, decisions, the estimator chain, expected cost, history and
    trust — how a recommendation is made.

    [:octicons-arrow-right-24: How it works](guide/concepts.md)

-   :lucide-shield-check:{ .lg .middle } __Safety contract__

    ---

    S1–S5: inertness, no new failure modes, recoverable reductions only,
    schedulability, attribution and breakers.

    [:octicons-arrow-right-24: The contract](guide/safety.md)

</div>

## Decisions from models

The [RightSize Bench](https://github.com/unionai-oss/rightsize-bench)
experiments decide which kind of model should do the sizing; its
[v1 collection on Hugging Face](https://huggingface.co/collections/unionai/rightsize-bench-v1)
publishes the dataset and the baseline models. Serve one behind the Estimator
Protocol and drop it into the chain:

```bash
rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b --backend vllm --launch --port 8095
```

```toml
[estimator]
chain = ["decision", "gbt", "rules-sized", "history-peak", "prior"]

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"
```

See [model serving](guide/platforms/model-serving.md) and the
[models spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/models.md).

## For agents

rightsizer ships an [agent skill](agents/skills.md) that teaches coding
agents the CLI, the SDK, the safety contract and every platform — see
[Using rightsizer with agents](agents/index.md):

```bash
npx skills add unionai-oss/rightsizer     # or: ./skills/install.sh
```

## Help build rightsizer

rightsizer is pre-1.0 and built in the open. The design lives in the repository —
the [architecture](https://github.com/unionai-oss/rightsizer/blob/main/docs/ARCHITECTURE.md)
and the [design specs](https://github.com/unionai-oss/rightsizer/tree/main/docs/spec) —
and the [Development](development.md) page covers setting up a working copy, running
every test suite, and where a contribution fits, from a doc typo to a new estimator.

## Status

Pre-1.0 (`0.2.0`; milestones M0–M3 plus managed clouds and platforms — Vertex AI,
Azure ML, Databricks, AWS SageMaker & Batch, Modal, SkyPilot, dstack, Metaflow,
and Airflow — implemented). Install `rsz` with Homebrew, uv, cargo or the
`.deb`/`.rpm` packages, and the Python package with uv or pip
([installation](guide/installation.md)). `rsz suggest` and `rsz mcp` are
specified but not implemented. The current list of limitations lives in
[IMPLEMENTATION-NOTES.md](https://github.com/unionai-oss/rightsizer/blob/main/docs/IMPLEMENTATION-NOTES.md).

## Where to next

- **New here?** Start with [Installation](guide/installation.md) and the
  [Quickstart](guide/quickstart.md).
- **Want the mental model?** Read [Concepts](guide/concepts.md) and the
  [safety contract](guide/safety.md).
- **Run it on your platform?** The [Kubernetes](guide/platforms/kubernetes.md),
  [Slurm](guide/platforms/slurm.md), [Flyte](guide/platforms/flyte.md),
  [Ray](guide/platforms/ray.md), [Vertex AI](guide/platforms/vertex-ai.md),
  [Azure ML](guide/platforms/azure-ml.md),
  [Databricks](guide/platforms/databricks.md),
  [SageMaker AI](guide/platforms/sagemaker.md),
  [AWS Batch](guide/platforms/aws-batch.md), [Modal](guide/platforms/modal.md),
  [SkyPilot](guide/platforms/skypilot.md), [dstack](guide/platforms/dstack.md),
  [Metaflow](guide/platforms/metaflow.md),
  [Apache Airflow](guide/platforms/airflow.md),
  [plugins](guide/platforms/plugins.md) and
  [model-serving](guide/platforms/model-serving.md) guides.
- **Looking something up?** The [CLI](reference/cli.md),
  [Python SDK](reference/python-sdk.md) and
  [Estimator Protocol](reference/estimator-protocol.md) references.
- **Want to contribute?** See [Development](development.md).