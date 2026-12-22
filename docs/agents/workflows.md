# Workflows & guardrails

Use this loop when delegating workload sizing, manifest edits, or waste audits
to a coding or operations agent.

## Recommended agent loop

Prefer read-only inspection first, then preview diffs before changing any
manifest or config.

### 1. Check effective config

```bash
rsz config show
rsz config validate        # exits 2 on invalid config
```

In CI or automated checks where silent fallback is undesirable, set
`strict = true` so configuration errors fail loudly instead of falling back
under S1.

### 2. Recommend and inspect JSON output

`recommend` never modifies files and falls back to the prior on any error:

```bash
rsz recommend -p k8s train.yaml -o json
rsz explain   -p k8s train.yaml -o json
```

Have the agent check:

- `recommended` vs `applied` vs `prior`
- `held` reasons (most commonly `s3_not_met`)
- `expected_cost`, `p_fail`, and `advisories`
- which estimator answered (`source`)

### 3. Preview diffs before applying

```bash
# Managed ML, AWS, SkyPilot, and dstack (increases only by default)
rsz apply -p vertex --diff custom-job.yaml
# Pass --reconcile only when S3 evidence permits reductions:
rsz apply -p vertex --reconcile --diff custom-job.yaml

# Kubernetes requires a signing key so `rsz k8s restore` can undo changes
rsz webhook rotate-key --key-file ./signing.key
RIGHTSIZER__K8S__SIGNING_KEY_FILE=$PWD/signing.key rsz apply --diff train.yaml
```

### 4. Audit history and safety state

```bash
rsz history show k8s://dev/ml/job/train/main
rsz audit all --since 30d -o json
rsz breaker status
rsz control mode-ceiling
```

## Guardrails: what agents should never do

These rules mirror the [safety contract](../guide/safety.md) and the skill's
[`references/safety.md`](https://github.com/unionai-oss/rightsizer/blob/main/skills/rightsizer/references/safety.md):

- **Do not bypass `held: s3_not_met`.** If rightsizer recommends a smaller
  request but holds `applied` at the prior, the agent should **not** hand-edit
  the smaller value into the manifest. Instead, report why it held and point to
  the verified measurement/importer path that supplies trusted evidence
  (Kubernetes watcher/Prometheus, Slurm `sacct`, Flyte/Ray child-side
  measurement, dstack native metrics, etc.).
- **Do not treat manual outcomes as S3 evidence.** `rsz outcome` and
  `rs.outcome()` record `self_report` / `unverified` history. They inform
  `history-peak`, but they never unlock S3 reductions.
- **Do not expect `enforce` on `sqlite://`.** A sqlite store is never treated
  as shared, so `enforce` always demotes to `recommend` on sqlite. Use a shared
  durable store (`postgres://`, `s3://`, `gs://`, or `az://`) for enforcement.
- **Do not add memory limits or drop GPUs.** Never invent a memory limit that
  did not exist, and do not change GPU count/type or QoS class unless the user
  explicitly opts in.
- **Do not reset open circuit breakers blindly.** Always inspect
  `rsz breaker status` and recent OOM/timeout outcomes before calling
  `rsz breaker reset`.
- **Do not forget `policy.budget_ms` for served models.** Cold or CPU-served
  RightSize Bench models can exceed the default budget; the chain falls back to
  the prior by design when the budget expires.

## Example prompts

Once the [agent skill](skills.md) is installed, prompts like these work well:

- *"Run `rsz recommend` and `rsz explain` on `deploy/train.yaml`, summarize the
  cost and `p_fail` change, and explain any held axes before proposing a diff."*
- *"Audit our last 30 days of SageMaker runs with `rsz audit sagemaker --since 30d -o json`
  and rank the biggest safe savings opportunities."*
- *"Why is memory held at `16Gi` for `k8s://prod/ml/job/embed/main`? Check
  history and trust levels and tell me what evidence is missing."*
- *"Wire a served `unionai/rightsize-decision-qwen3-1.7b` model into
  `rightsizer.toml` above `rules-sized`, `history-peak`, and `prior`, and make
  sure `policy.budget_ms` won't time out on cold starts."*
- *"Add `rightsizer.dstack` or `rightsizer.skypilot` offline manifest sizing to
  this repo without touching live submission behavior."*
