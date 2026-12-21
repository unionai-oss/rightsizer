# AWS (SageMaker AI & AWS Batch)

`rightsizer` supports AWS **SageMaker AI** (Training, Processing, Transform, and
Pipelines) and **AWS Batch** (EC2, Fargate, EKS, and `SubmitServiceJob`) via
manifest CLI, a zero-code-change botocore hook, opt-in `.pth` autoloading,
caller-owned OOM retry ladders, and CloudWatch history importers. Details:
[the AWS spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/aws.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p sagemaker|aws-batch` and
`rsz audit`) is built into `rsz` (no Python required). The botocore hook,
retry ladders, and CloudWatch importers live in the `aws` extra:

```bash
uv add 'rightsizer[aws]'          # or: pip install 'rightsizer[aws]'
```

`import rightsizer` does not import `boto3` or `botocore` eagerly.

## Configuration

```toml
[aws]
account = "123456789012"
regions = ["us-east-1"]
role = "ml-role"
# tag = "off"                     # off (default) | auto
# platform_type = "EC2"           # EC2 | FARGATE | EKS
# allowed_instance_types = ["ml.g5.xlarge", "ml.g5.2xlarge"]
# catalog_path = "sagemaker-catalog.json"

[aws.sagemaker]
# families = ["ml.m5", "ml.g5"]

[aws.audit]
# cloudtrail = true               # derive Verified tenant identity from CloudTrail
```

## Manifest CLI (`rsz`)

`rsz` sizes SageMaker (`CreateTrainingJob`, `CreateProcessingJob`,
`CreateTransformJob`, SageMaker Pipelines JSON) and AWS Batch (`SubmitJob`,
`RegisterJobDefinition`, `SubmitServiceJob`) offline using built-in `ml.*`
and EC2/Fargate catalogs:

```bash
# SageMaker AI
rsz recommend -p sagemaker training-job.json
rsz explain -p sagemaker training-job.json
rsz apply -p sagemaker --diff training-job.json
rsz apply -p sagemaker --reconcile pipeline.json

# AWS Batch (EC2 packed, Fargate legal vCPU/MiB combos, EKS 250m granularity)
rsz recommend -p aws-batch job-def.json
rsz apply -p aws-batch --diff job-def.json

# Fleet audit (counterfactual replay over imported AWS history)
rsz audit aws --since 30d -o json
rsz audit sagemaker --since 30d
rsz audit aws-batch --since 30d
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

## Botocore hook & opt-in autoload

Register the `before-parameter-build` hook on all seven submission APIs
(`CreateTrainingJob`, `CreateProcessingJob`, `CreateTransformJob`,
`CreatePipeline`, `UpdatePipeline`, `SubmitJob`, `SubmitServiceJob`):

```python
import rightsizer as rs

rs.aws.install(account="123456789012", role="ml-role")
# All subsequent boto3 / SageMaker SDK v2 & v3 calls are sized automatically.
```

To enable the hook without modifying application code, set
`RIGHTSIZER_AWS_INSTALL=1` in the environment (powered by the inert `.pth`
entry in `rightsizer-runtime`; does nothing unless explicitly set to `1`).

Key hook guarantees:

- **S1 inertness:** Every mutation is validated against botocore's parameter
  schema and reverted on any error.
- **Idempotency:** `RIGHTSIZER_DECISION` in the container environment skips
  re-sizing; `RIGHTSIZER_DECIDED` (set by Metaflow/Airflow) stamps only the
  marker and never mutates resources.
- **Tagging:** Off by default (`tag = "off"`); `"auto"` probes
  `iam:SimulatePrincipalPolicy` once per process; `UpdatePipeline` is never
  tagged.

## Caller-owned retry ladders

When `wait=True`, `rs.aws.sagemaker.run` and `rs.aws.batch.submit` keep the
original request in memory, preserve `CheckpointConfig.S3Uri`, and on OOM
(`ExitCode=137` / `OutOfMemoryError` / CUDA OOM) resubmit `<name>-rs<k>` up
the escalation ladder. Non-OOM failures stop immediately:

```python
import rightsizer as rs

rs.aws.sagemaker.run(training_params, wait=True, max_attempts=3)
rs.aws.batch.submit(batch_params, wait=True, max_attempts=3)
```

## History import & platform subcommands

```bash
rsz history import sagemaker --since 30d
rsz history import aws-batch --since 30d
rsz aws catalog --service sagemaker|batch|fargate
rsz aws batch submit job.json --wait --max-attempts 3
```

## Platform rules and caveats

- **SageMaker AI:** Multi-node Training/Processing (`InstanceCount > 1`;
  `TransformJob` with `InstanceCount > 1` is data-parallel and not held),
  heterogeneous clusters (`InstanceGroups`), warm pools
  (`KeepAlivePeriodInSeconds > 0`), `TrainingPlanArn`, `InstancePreferences`,
  and parameterized pipeline steps (`{"Get": ...}`) are held in v1.
- **AWS Batch:** Fargate enforces the exact legal vCPU/MiB table;
  `linuxParameters.sharedMemorySize` and `tmpfs` set a strict memory floor
  (memory must exceed `max(shm, sum(tmpfs))`); EKS enforces 250 m CPU
  granularity; `SubmitServiceJob` unwraps and sizes the embedded
  `CreateTrainingJob` JSON payload.
