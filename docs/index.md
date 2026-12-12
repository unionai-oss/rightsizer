---
icon: lucide/heart-pulse
---

# rightsizer

**Right-size AI workloads before they run.** rightsizer chooses the memory,
CPU and GPU *requests* of a submission — from the workload's **code**, its
**inputs' metadata**, its **platform** and its **run history**. It recommends,
or enforces under an explicit safety contract: never fail a submission because
of rightsizer, never add a limit, reductions only with evidence, breakers that
trip on caused failures ([the safety contract](guide/safety.md)).

```console
$ rsz recommend -p k8s train.yaml
k8s://dev/ml/job/train/main [spec.template.spec.containers[main]]  mode recommend  estimator gbt@8a4a313
                prior    recommended    applied
  memory         16Gi            3Gi       16Gi
  cpu               4              1          4
  expected $0.1958 per run, p_fail 0.000
  held memory: s3_not_met (no ladder; 0 of 0 measured successes fit (need 3))
```

The reduction is *recommended but held*: manual outcomes are unverified, and a
reduction needs trusted measured successes. The webhook's watcher, the
Prometheus importer and the Slurm `sacct` importer write the verified records
that unlock it.

## What works today

| platform | entry points |
|---|---|
| **Kubernetes** | `rsz recommend` / `explain` / `apply` on manifests (Job, CronJob, Pod, JobSet, PyTorchJob, TrainJob, RayJob/RayCluster, Volcano Job); admission webhook + leader-elected watcher; Prometheus importer; node agent; `apply --watch` OOM ladder; Helm chart |
| **Slurm** | `rsz recommend -p slurm job.sbatch`; `rsz serve` daemon + `cli_filter.lua` / `job_submit.lua` with HMAC-signed tokens; `sbatch` wrapper; `sacct` importer |
| **Flyte v2** | `rightsizer.flyte`: task / environment / action / run levels, child-side measurement, deploy-time sizing and `reconcile`, `rsz flyte run\|deploy\|reconcile`, history backfill |
| **Ray** | `rightsizer.ray`: `remote`, `rightsize`, `sized` (actors), `data.map_batches`, job submission (`rsz ray submit`), in-task measurement |
| **Any Python code** | `rightsizer.recommend` / `outcome` / `decide_group`, `rightsizer.Engine` |
| **Other schedulers** | out-of-process plugins (`rsz-plugin-<kind>`, JSON-RPC `rightsizer-plugin/1` over stdio) and shims talking to `rsz serve` over a Unix socket or HTTP |
| **Model serving** | `rightsizer serve` (Estimator Protocol v1) for [RightSize Bench](https://github.com/unionai-oss/rightsize-bench) models via vLLM, SGLang, transformers or an OpenAI-compatible endpoint; `rightsizer models convert` (trees) |

One history store for every surface: a local directory, sqlite, postgres, or
an object store (S3 and S3-compatible, GCS, Azure).

## Start here

<div class="grid cards" markdown>

-   :material-download:{ .lg .middle } __Install__

    ---

    The `rsz` binary, the Python package, or the Helm chart — each platform
    installs only what it needs.

    [:octicons-arrow-right-24: Installation](guide/installation.md)

-   :material-rocket-launch:{ .lg .middle } __Quickstart__

    ---

    Size a Kubernetes manifest, a Slurm job, a Python context, a Flyte task
    and a Ray function in a few minutes.

    [:octicons-arrow-right-24: Quickstart](guide/quickstart.md)

-   :material-book-open-variant:{ .lg .middle } __Concepts__

    ---

    Workload keys, decisions, the estimator chain, expected cost, history and
    trust — how a recommendation is made.

    [:octicons-arrow-right-24: How it works](guide/concepts.md)

-   :material-shield-check:{ .lg .middle } __Safety contract__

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

See [model serving](guide/platforms/model-serving.md) and
[`docs/spec/models.md`](spec/models.md).

## For agents

rightsizer ships an [agent skill](guide/agent-skills.md) that teaches coding
agents the CLI, the SDK, the safety contract and every platform:

```bash
npx skills add unionai-oss/rightsizer     # or: ./skills/install.sh
```

## Status

Pre-1.0 (`0.1.0`; milestones M0–M3 implemented). Install `rsz` with Homebrew,
uv, cargo or the `.deb`/`.rpm` packages, and the Python package with uv or pip
([installation](guide/installation.md)). `rsz audit`, `rsz suggest`, `rsz mcp` and
the managed clouds (SageMaker, Batch, Modal, Vertex AI, Azure ML, Databricks),
SkyPilot, dstack, Metaflow, Airflow are specified but not implemented. The
current list of limitations lives in
[IMPLEMENTATION-NOTES.md](IMPLEMENTATION-NOTES.md).