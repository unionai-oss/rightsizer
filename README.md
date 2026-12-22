<div align="center">

<img src="docs/assets/logo-animated.svg" alt="rightsizer logo" width="120">

# rightsizer

### Right-size AI workloads before they run.

[**Documentation**](https://unionai-oss.github.io/rightsizer/) ·
[Quickstart](https://unionai-oss.github.io/rightsizer/guide/quickstart/) ·
[CLI reference](https://unionai-oss.github.io/rightsizer/reference/cli/) ·
[Releases](https://github.com/unionai-oss/rightsizer/releases)

<img src="docs/assets/demo.gif" alt="rsz recommend on a Kubernetes Job asking for 16Gi and 4 CPUs: after five runs peak at 5–6Gi, rsz recommends 12Gi and 3 CPUs, and holds the applied requests at the prior until trusted measurements exist. The same command then reads a Slurm script with an A100 request and a Vertex AI CustomJob, where it recommends 8 of the 16 CPUs of an n1-highmem-16." width="860">

</div>

AI jobs ask for more memory, CPU and GPU than they need, or less than they can
safely get. **rightsizer** picks the requests from a workload's code, the
metadata of its inputs, its platform and its run history. It can recommend
requests, or enforce them under an explicit
[safety contract](https://unionai-oss.github.io/rightsizer/guide/safety/):

- it never fails a submission because of rightsizer, and never adds a limit;
- it reduces a request only with trusted evidence and an escalation path;
- circuit breakers trip on any failure it caused.

One engine and one history store (a local directory, sqlite, postgres, S3, GCS
or Azure) sit behind every surface, plus other schedulers through
[out-of-process plugins](https://unionai-oss.github.io/rightsizer/guide/platforms/plugins/).

## Supported platforms

<div align="center">
<table>
  <tr>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/kubernetes/">
        <img src="docs/assets/logos/kubernetes.svg" width="36" height="36" alt="Kubernetes"><br>
        <sub><b>Kubernetes</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/slurm/">
        <img src="docs/assets/logos/slurm.svg" width="36" height="36" alt="Slurm"><br>
        <sub><b>Slurm</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/flyte/">
        <img src="docs/assets/logos/flyte.svg" width="36" height="36" alt="Flyte v2"><br>
        <sub><b>Flyte v2</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/ray/">
        <img src="docs/assets/logos/ray.svg" width="36" height="36" alt="Ray"><br>
        <sub><b>Ray</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/managed-ml/">
        <img src="docs/assets/logos/vertex-ai.svg" width="36" height="36" alt="Vertex AI"><br>
        <sub><b>Vertex AI</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/managed-ml/">
        <img src="docs/assets/logos/azure-ml.svg" width="36" height="36" alt="Azure ML"><br>
        <sub><b>Azure ML</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/managed-ml/">
        <img src="docs/assets/logos/databricks.svg" width="36" height="36" alt="Databricks"><br>
        <sub><b>Databricks</b></sub>
      </a>
    </td>
  </tr>
  <tr>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/aws/">
        <img src="docs/assets/logos/aws.svg" width="36" height="36" alt="AWS"><br>
        <sub><b>AWS</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/modal/">
        <img src="docs/assets/logos/modal.svg" width="36" height="36" alt="Modal"><br>
        <sub><b>Modal</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/launchers/#skypilot">
        <img src="docs/assets/logos/skypilot.svg" width="36" height="36" alt="SkyPilot"><br>
        <sub><b>SkyPilot</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/launchers/#dstack">
        <img src="docs/assets/logos/dstack.svg" width="36" height="36" alt="dstack"><br>
        <sub><b>dstack</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/orchestrators/#metaflow">
        <img src="docs/assets/logos/metaflow.svg" width="36" height="36" alt="Metaflow"><br>
        <sub><b>Metaflow</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/guide/platforms/orchestrators/#apache-airflow">
        <img src="docs/assets/logos/airflow.svg" width="36" height="36" alt="Apache Airflow"><br>
        <sub><b>Airflow</b></sub>
      </a>
    </td>
    <td align="center" width="110">
      <a href="https://unionai-oss.github.io/rightsizer/reference/python-sdk/">
        <img src="docs/assets/logos/python.svg" width="36" height="36" alt="Python"><br>
        <sub><b>Python</b></sub>
      </a>
    </td>
  </tr>
</table>
</div>

## Install

The `rsz` CLI (Kubernetes, Slurm, Vertex AI, Azure ML, Databricks, AWS SageMaker & Batch, SkyPilot, dstack, plugins; no Python needed):

```bash
brew install unionai-oss/tap/rightsizer     # macOS / Linux
uv tool install rightsizer-cli              # or from PyPI
cargo install rightsizer-cli --locked       # or build from crates.io
```

`.deb`, `.rpm` and tarballs are attached to each
[GitHub release](https://github.com/unionai-oss/rightsizer/releases/latest).

The Python package (CPython 3.10+, Linux and macOS):

```bash
uv add rightsizer                 # or: pip install rightsizer
uv add 'rightsizer[flyte]'        # Flyte v2
uv add 'rightsizer[ray]'          # Ray
uv add 'rightsizer[vertex]'       # Vertex AI (or 'rightsizer[gcp]')
uv add 'rightsizer[azureml]'      # Azure ML
uv add 'rightsizer[databricks]'   # Databricks
uv add 'rightsizer[aws]'          # AWS SageMaker & AWS Batch
uv add 'rightsizer[modal]'        # Modal
uv add 'rightsizer[metaflow]'     # Metaflow (+ metaflow-rightsizer extension)
uv add 'rightsizer[airflow]'      # Apache Airflow
```

SkyPilot (`rs.skypilot`) and dstack (`rs.dstack`) work with base `rightsizer`
(no extra required).

The Kubernetes webhook: the Helm chart in
[`deploy/helm/rightsizer`](deploy/helm/rightsizer) (image
`ghcr.io/unionai-oss/rsz`). The
[installation guide](https://unionai-oss.github.io/rightsizer/guide/installation/)
has every option.

## Usage examples

<details open>
<summary><img src="docs/assets/logos/kubernetes.svg" width="16" height="16" alt=""> <strong>Kubernetes</strong> — CLI manifests &amp; admission webhook</summary>

```console
$ rsz recommend -p k8s train.yaml
k8s://dev/ml/job/train/main [spec.template.spec.containers[main]]  mode recommend  estimator rules-sized@1
                prior    recommended    applied
  memory         16Gi           12Gi       16Gi
  cpu               4              3          4
  expected $0.0657 per run, p_fail 0.000
  held memory: s3_not_met (no ladder; 0 of 0 measured successes fit (need 3))

$ rsz explain -p k8s train.yaml     # distributions, bounds, cost and why it held
```

To size every pod at admission, install the webhook and label a namespace:

```bash
helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
  --set cluster=prod --set history.postgres.url="$PG_URL"
kubectl label ns ml rightsizer.io/enabled=true
```

</details>

<details>
<summary><img src="docs/assets/logos/slurm.svg" width="16" height="16" alt=""> <strong>Slurm</strong> — sbatch specs, Lua plugins &amp; sacct backfill</summary>

```bash
rsz recommend -p slurm train.sbatch
rsz slurm sbatch --watch -- train.sbatch       # OOM escalation ladder
rsz history import slurm --since 30d           # verified sacct backfill
```

</details>

<details>
<summary><img src="docs/assets/logos/flyte.svg" width="16" height="16" alt=""> <strong>Flyte v2</strong> — RightsizedEnvironment &amp; child-side measurement</summary>

```python
import flyte
import rightsizer as rs

env = rs.flyte.RightsizedEnvironment(name="train", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def train(n: int) -> int:
    return sum(range(n))
```

Each task call is sized by its parent action and measured in the child (`rsz flyte run|deploy|reconcile`).

</details>

<details>
<summary><img src="docs/assets/logos/ray.svg" width="16" height="16" alt=""> <strong>Ray</strong> — remote tasks, actors &amp; Ray Data</summary>

```python
import ray
import rightsizer as rs

ray.init()

@rs.ray.remote(num_cpus=1, memory=2 * 2**30, key="embed")
def embed(n: int) -> int:
    return len(bytearray(n << 20))

ray.get([embed.remote(64) for _ in range(4)])
```

Jobs: `rsz ray submit -- python job.py`.

</details>

<details>
<summary><img src="docs/assets/logos/vertex-ai.svg" width="16" height="16" alt=""> <strong>Vertex AI</strong> — CustomJob wrapper, manifest CLI &amp; Cloud Monitoring import</summary>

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

</details>

<details>
<summary><img src="docs/assets/logos/azure-ml.svg" width="16" height="16" alt=""> <strong>Azure ML</strong> — MLClient wrapper, YAML specs &amp; Azure Monitor import</summary>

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

</details>

<details>
<summary><img src="docs/assets/logos/databricks.svg" width="16" height="16" alt=""> <strong>Databricks</strong> — WorkspaceClient wrapper, Asset Bundles &amp; cluster policies</summary>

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

</details>

<details>
<summary><img src="docs/assets/logos/aws.svg" width="16" height="16" alt=""> <strong>AWS (SageMaker AI &amp; Batch)</strong> — botocore hook, OOM retry ladders &amp; manifest CLI</summary>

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

</details>

<details>
<summary><img src="docs/assets/logos/modal.svg" width="16" height="16" alt=""> <strong>Modal</strong> — <code>with_options</code> proxy, in-container <code>@measure</code> &amp; coarse grid</summary>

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

</details>

<details>
<summary><img src="docs/assets/logos/skypilot.svg" width="16" height="16" alt=""> <strong>SkyPilot</strong> — AdminPolicy plugin &amp; YAML manifest CLI</summary>

```yaml
# ~/.sky/config.yaml
admin_policy: rightsizer.skypilot.Policy
```

```bash
rsz recommend -p skypilot task.yaml
rsz apply -p skypilot --diff task.yaml
rsz audit skypilot --since 30d
```

</details>

<details>
<summary><img src="docs/assets/logos/dstack.svg" width="16" height="16" alt=""> <strong>dstack</strong> — server plugin, <code>.dstack.yml</code> CLI &amp; metrics import</summary>

Installed automatically in `dstack server` via the `dstack.plugins` entry point (`rightsizer.dstack:Plugin`).

```bash
rsz recommend -p dstack run.dstack.yml
rsz apply -p dstack --diff run.dstack.yml
rsz history import dstack --from-json dstack-runs.json --project mlproj --user bob
```

</details>

<details>
<summary><img src="docs/assets/logos/metaflow.svg" width="16" height="16" alt=""> <strong>Metaflow</strong> — <code>@rightsize</code> step decorator &amp; <code>metaflow-rightsizer</code> extension</summary>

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

Or enable globally with `METAFLOW_DEFAULT_DECOSPECS=rightsize` after installing `metaflow-rightsizer`.

</details>

<details>
<summary><img src="docs/assets/logos/airflow.svg" width="16" height="16" alt=""> <strong>Apache Airflow</strong> — <code>pod_mutation_hook</code> &amp; <code>RightsizerTaskListener</code> plugin</summary>

```python
# airflow_local_settings.py
from rightsizer.airflow import pod_mutation_hook  # noqa: F401
```

`RightsizerAirflowPlugin` is discovered automatically via the `airflow.plugins` entry point (`rightsizer`) to track retry ladders on worker tasks.

</details>

<details>
<summary><img src="docs/assets/logos/python.svg" width="16" height="16" alt=""> <strong>Python</strong> — direct SDK &amp; self-report runner</summary>

```python
import rightsizer as rs

rs.configure(store="file:///tmp/rsz")
ctx = rs.Context(key="train", prior=rs.Resources(cpu=4, memory="16Gi"),
                 inputs=[rs.Input.sized("train.parquet", 1 << 30, "parquet")])
d = rs.recommend(ctx)          # never raises; falls back to the prior
rs.outcome(d, status="succeeded", memory_peak="5Gi", duration_s=1200)
```

Wrap any command to self-report cgroup / process memory and GPU peaks:

```bash
python -m rightsizer.run -- python train.py --epochs 10
```

</details>

More examples, covering plugins and served models, are in the
[quickstart](https://unionai-oss.github.io/rightsizer/guide/quickstart/).

## More

- [Docs](https://unionai-oss.github.io/rightsizer/): concepts, a guide per
  platform, and the CLI, SDK and protocol references.
- [Agent skill](skills/rightsizer): `npx skills add unionai-oss/rightsizer`.
- [Development](https://unionai-oss.github.io/rightsizer/development/),
  [architecture](docs/ARCHITECTURE.md), [design specs](docs/spec/SPEC.md) and
  [known limitations](docs/IMPLEMENTATION-NOTES.md#known-limitations--open-items).

rightsizer is pre-1.0. License: Apache-2.0.
