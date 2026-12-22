# AWS Batch

`rightsizer` supports **AWS Batch** (EC2, Fargate, EKS, and
`SubmitServiceJob`) via manifest CLI, a zero-code-change botocore hook, opt-in
`.pth` autoloading, caller-owned OOM retry ladders, and CloudWatch history
importers. Details:
[the AWS spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/aws.md).

## Install

Manifest sizing (`rsz recommend|explain|apply -p aws-batch` and `rsz audit`) is
built into `rsz` (no Python required). The botocore hook, retry ladder, and
CloudWatch importer live in the `aws` extra:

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
# allowed_instance_types = ["m5.xlarge", "m5.2xlarge"]

[aws.audit]
# cloudtrail = true               # derive Verified tenant identity from CloudTrail
```

## Manifest CLI (`rsz`)

`rsz` sizes `SubmitJob`, `RegisterJobDefinition`, and `SubmitServiceJob`
offline using built-in EC2/Fargate catalogs (EC2 packed, Fargate legal
vCPU/MiB combos, EKS 250m granularity):

```bash
rsz recommend -p aws-batch job-def.json
rsz explain -p aws-batch job-def.json
rsz apply -p aws-batch --diff job-def.json
rsz apply -p aws-batch --reconcile job-def.json

# Fleet audit (counterfactual replay over imported history)
rsz audit aws-batch --since 30d
rsz audit aws --since 30d -o json
```

Deploy-time `rsz apply` defaults to **increases only** (preserving comments and
formatting via minimal-diff scalar edits); pass `--reconcile` to allow
reductions once S3 evidence is met.

## Botocore hook & opt-in autoload

Register the `before-parameter-build` hook on `SubmitJob` and
`SubmitServiceJob` (along with the five [SageMaker AI](sagemaker.md)
submission APIs):

```python
import rightsizer as rs

rs.aws.install(account="123456789012", role="ml-role")
# All subsequent boto3 calls are sized automatically.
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
  `iam:SimulatePrincipalPolicy` once per process.

## Caller-owned retry ladder

When `wait=True`, `rs.aws.batch.submit` keeps the original request in memory
and on OOM (`ExitCode=137` / `OutOfMemoryError` / CUDA OOM) resubmits
`<name>-rs<k>` up the escalation ladder. Non-OOM failures stop immediately:

```python
import rightsizer as rs

rs.aws.batch.submit(batch_params, wait=True, max_attempts=3)
```

## History import & platform subcommands

```bash
rsz history import aws-batch --since 30d
rsz aws catalog --service batch|fargate
rsz aws batch submit job.json --wait --max-attempts 3
```

## Rules and caveats

- Fargate enforces the exact legal vCPU/MiB table.
- `linuxParameters.sharedMemorySize` and `tmpfs` set a strict memory floor
  (memory must exceed `max(shm, sum(tmpfs))`).
- EKS enforces 250 m CPU granularity.
- `SubmitServiceJob` unwraps and sizes the embedded `CreateTrainingJob` JSON
  payload.
