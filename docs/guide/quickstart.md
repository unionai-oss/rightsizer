
# Quickstart

Every command below was run against a local sqlite or `file://` store; the
output shown is from those runs (decision ids differ).

## Kubernetes from the CLI

```toml
# ./rightsizer.toml
[history]
uri = "sqlite:///tmp/rsz/history.db"     # or file:///…, postgres://…, s3://… (see Configuration)

[k8s]
cluster = "dev"                          # tenant prefix k8s://dev/{namespace}
```

```yaml
# train.yaml
apiVersion: batch/v1
kind: Job
metadata: {name: train, namespace: ml}
spec:
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: main
          image: ghcr.io/acme/train:1.0
          resources:
            requests: {cpu: "4", memory: 16Gi}
            limits: {memory: 32Gi}
```

```console
$ rsz recommend -p k8s train.yaml
k8s://dev/ml/job/train/main [spec.template.spec.containers[main]]  mode recommend  estimator prior@1
                prior    recommended    applied
  memory         16Gi           16Gi       16Gi
  cpu               4              4          4

$ for p in 5Gi 5.5Gi 6Gi 5.2Gi 5.8Gi; do
    rsz outcome k8s://dev/ml/job/train/main --status succeeded --memory-peak $p --duration 20m
  done
$ rsz recommend -p k8s train.yaml
k8s://dev/ml/job/train/main [spec.template.spec.containers[main]]  mode recommend  estimator rules-sized@1
                prior    recommended    applied
  memory         16Gi           12Gi       16Gi
  cpu               4              3          4
  expected $0.0657 per run, p_fail 0.000
  held memory: s3_not_met (no ladder; 0 of 0 measured successes fit (need 3))
$ rsz explain -p k8s train.yaml           # distributions, bounds, cost table, why it held
```

The reduction is recommended but held: manual outcomes are `unverified`, and a
reduction needs trusted measured successes (S3).

`rsz apply` writes the decision into the manifest (`--diff` to preview). It
signs the original requests into `rightsizer.io/prior` so `rsz k8s restore`
can undo it, so it needs a signing key:

```bash
rsz webhook rotate-key --key-file ./signing.key
RIGHTSIZER__K8S__SIGNING_KEY_FILE=$PWD/signing.key rsz apply --diff train.yaml
```

## Python

```python
import rightsizer as rs

rs.configure(store="file:///tmp/rsz-quickstart")
ctx = rs.Context(key="train", prior=rs.Resources(cpu=4, memory="16Gi"),
                 inputs=[rs.Input.sized("train.parquet", 1 << 30, "parquet")])
d = rs.recommend(ctx)                  # never raises; falls back to the prior (S1)
print(d.key, d.mode.value, d.recommended.requests.memory / 2**30, d.applied.requests.memory / 2**30)
# python://alice/train recommend 12.0 16.0
rs.outcome(d, status="succeeded", memory_peak="5Gi", duration_s=1200)
rs.flush()
```

```console
$ rsz --store file:///tmp/rsz-quickstart history show python://alice/train
STARTED                INVOCATION                   ATT STATUS        REQ mem     PEAK mem      DUR SOURCE       TRUST
2026-11-19T18:56:08Z   01M7TKSPE3S2RDZZRPHHWSDTHB     1 succeeded        16Gi        5.0Gi    1200s self_report  unverified
```

(`alice` is `RIGHTSIZER_TENANT`, else the user name.)

## Slurm

```toml
# append to ./rightsizer.toml
[slurm]
cluster = "hpc"
```

```console
$ rsz recommend -p slurm train.sbatch
slurm://hpc/none/train [job]  mode recommend  estimator prior@1
                prior    recommended    applied
  memory         64Gi           64Gi       64Gi
  cpu               8              8          8
```

On a cluster: `rsz slurm keygen`, `rsz serve` on the login/controller host,
install the Lua plugins with `rsz slurm install`, and import accounting with
`rsz history import slurm --since 30d` (see the [Slurm guide](platforms/slurm.md)).

## Flyte v2

```python
import flyte
import rightsizer as rs
import rightsizer.flyte as rf

env = rf.RightsizedEnvironment(name="train", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def train(n: int) -> int:
    return sum(range(n))

@env.task
async def main(n: int = 1000) -> int:
    return await train(n)

if __name__ == "__main__":
    flyte.init()                          # local run; flyte.init_from_config() for a cluster
    print(flyte.run(main, n=10).outputs())
```

On a cluster each child call is sized by its parent action and measured in the
child; the store defaults to `{scheme}://{bucket}/rightsizer` from the run's
raw-data path (or `RIGHTSIZER__HISTORY__URI`). See the
[Flyte guide](platforms/flyte.md).

## Ray

```python
import ray
import rightsizer as rs

ray.init()

@rs.ray.remote(num_cpus=1, memory=2 * 2**30, key="embed")   # sizing + in-task measurement
def embed(n: int) -> int:
    return len(bytearray(n << 20))

ray.get([embed.remote(64) for _ in range(4)])
```

Run with `RIGHTSIZER__HISTORY__URI=file:///…` (or an object store) and the
store gets one decision and one run record per task. Jobs: `rsz ray submit --
python job.py`.

## Managed ML (Vertex AI, Azure ML, Databricks)

=== "Vertex AI"

    ```bash
    rsz recommend -p vertex custom-job.yaml
    rsz apply -p vertex --diff custom-job.yaml
    rsz history import vertex --project acme-ml --region us-central1 --since 30d
    ```

    ```python
    from google.cloud import aiplatform
    import rightsizer as rs

    job = aiplatform.CustomJob(display_name="embed-train", worker_pool_specs=[...])
    rs.gcp.vertex.sized(job, project="acme-ml", self_report=True).run(sync=True)
    ```

=== "Azure ML"

    ```bash
    rsz recommend -p azureml train.yml
    rsz apply -p azureml --diff train.yml
    rsz history import azureml --subscription SUB --resource-group RG --workspace WS --since 30d
    ```

    ```python
    from azure.ai.ml import MLClient
    import rightsizer as rs

    ml = rs.azureml.sized(MLClient(...), self_report=True)
    ml.jobs.create_or_update(command_job)
    ```

=== "Databricks"

    ```bash
    rsz recommend -p databricks databricks.yml
    rsz apply -p databricks --diff databricks.yml
    rsz history import databricks --since 30d
    ```

    ```python
    from databricks.sdk import WorkspaceClient
    import rightsizer as rs

    w = rs.databricks.sized(WorkspaceClient(), cloud="aws")
    w.jobs.submit(run_name="embed", tasks=[...])
    ```

=== "Self-report runner"

    ```bash
    # Capture exact container/process memory & GPU peaks from inside any managed ML job:
    python -m rightsizer.run -- python train.py --epochs 10
    ```

Run `rsz audit vertex --since 30d` (or `azureml` / `databricks`) to audit imported history. See the
[Vertex AI](platforms/vertex-ai.md), [Azure ML](platforms/azure-ml.md), and
[Databricks](platforms/databricks.md) guides.

## AWS (SageMaker AI & AWS Batch)

=== "SageMaker AI"

    ```bash
    rsz recommend -p sagemaker training-job.json
    rsz apply -p sagemaker --diff training-job.json
    rsz history import sagemaker --since 30d
    ```

=== "AWS Batch"

    ```bash
    rsz recommend -p aws-batch job-def.json
    rsz apply -p aws-batch --diff job-def.json
    rsz history import aws-batch --since 30d
    ```

=== "Botocore hook & retry ladders"

    ```python
    import rightsizer as rs

    # Zero-code-change botocore hook (or set RIGHTSIZER_AWS_INSTALL=1):
    rs.aws.install(account="123456789012", role="ml-role")

    # Caller-owned OOM retry ladders:
    rs.aws.sagemaker.run(training_params, wait=True, max_attempts=3)
    rs.aws.batch.submit(batch_params, wait=True, max_attempts=3)
    ```

See the [SageMaker AI](platforms/sagemaker.md) and [AWS Batch](platforms/aws-batch.md) guides.

## Modal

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

See the [Modal guide](platforms/modal.md).

## Launchers (SkyPilot & dstack)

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
    # Server plugin auto-registered via the dstack.plugins entry point
    rsz recommend -p dstack run.dstack.yml
    rsz apply -p dstack --diff run.dstack.yml
    rsz history import dstack --from-json dstack-runs.json --project mlproj --user bob
    ```

See the [SkyPilot](platforms/skypilot.md) and [dstack](platforms/dstack.md) guides.

## Orchestrators (Metaflow & Apache Airflow)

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

    Install `metaflow-rightsizer` alongside `rightsizer[metaflow]` to use `@rightsize`
    or `METAFLOW_DEFAULT_DECOSPECS=rightsize`.

=== "Apache Airflow"

    ```python
    # airflow_local_settings.py
    from rightsizer.airflow import pod_mutation_hook  # noqa: F401
    ```

    `RightsizerAirflowPlugin` registers automatically via the `airflow.plugins` entry point.

See the [Metaflow](platforms/metaflow.md) and [Apache Airflow](platforms/airflow.md) guides.

## A served model in the chain

```bash
pip install 'rightsizer[serve]'
rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b --backend vllm --launch --port 8095
```

```toml
# rightsizer.toml: the served model at the top of the estimator chain
[estimator]
chain = ["decision", "rules-sized", "history-peak", "prior"]

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"
```

The Python engine has the Estimator Protocol client built in; `rsz` needs
`--features remote`. An unreachable or slow model falls through to the next
member (the chain above ends at the prior). Raise `policy.budget_ms` for
CPU-served models. See [model serving](platforms/model-serving.md).