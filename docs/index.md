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

v0.1.0 is out: prebuilt `rsz` binaries, `.deb`/`.rpm` packages, wheels on PyPI and the
`ghcr.io/unionai-oss/rsz` image. See [Installation](guide/installation.md) for the full matrix.

<div class="rz-demo">
  <img class="rz-demo__gif" src="assets/demo.gif" alt="rsz recommend on a Kubernetes Job asking for 16Gi and 4 CPUs: five recorded runs peak at 5–6Gi, and rsz then recommends 12Gi and 3 CPUs while holding the applied requests at the prior until trusted measured successes exist">
</div>

The reduction is *recommended but held*: manual outcomes are unverified, and a reduction
needs trusted measured successes. The webhook's watcher, the Prometheus importer and the
Slurm `sacct` importer write the verified records that unlock it.

## One engine, every platform

| platform | entry points |
|---|---|
| **Kubernetes** | `rsz recommend` / `explain` / `apply` on manifests (Job, CronJob, Pod, JobSet, PyTorchJob, TrainJob, RayJob/RayCluster, Volcano Job); admission webhook + leader-elected watcher; Prometheus importer; node agent; `apply --watch` OOM ladder; Helm chart |
| **Slurm** | `rsz recommend -p slurm job.sbatch`; `rsz serve` daemon + `cli_filter.lua` / `job_submit.lua` with HMAC-signed tokens; `sbatch` wrapper; `sacct` importer |
| **Flyte v2** | `rightsizer.flyte`: task / environment / action / run levels, child-side measurement, deploy-time sizing and `reconcile`, `rsz flyte run\|deploy\|reconcile`, history backfill |
| **Ray** | `rightsizer.ray`: `remote`, `rightsize`, `sized` (actors), `data.map_batches`, job submission (`rsz ray submit`), in-task measurement |
| **Any Python code** | `rightsizer.recommend` / `outcome` / `decide_group`, `rightsizer.Engine` |
| **Other schedulers** | out-of-process plugins (`rsz-plugin-<kind>`, JSON-RPC `rightsizer-plugin/1` over stdio) and shims talking to `rsz serve` over a Unix socket or HTTP |
| **Model serving** | `rightsizer serve` (Estimator Protocol v1) for [RightSize Bench](https://github.com/unionai-oss/rightsize-bench) models via vLLM, SGLang, transformers or an OpenAI-compatible endpoint; `rightsizer models convert` (trees) |

One history store for every surface: a local directory, sqlite, postgres, or an object
store (S3 and S3-compatible, GCS, Azure).

## Start here

<div class="grid cards" markdown>

-   :lucide-download:{ .lg .middle } __Install__

    ---

    The `rsz` binary, the Python package, or the Helm chart — each platform
    installs only what it needs.

    [:octicons-arrow-right-24: Installation](guide/installation.md)

-   :lucide-rocket-launch:{ .lg .middle } __Quickstart__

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

rightsizer ships an [agent skill](guide/agent-skills.md) that teaches coding
agents the CLI, the SDK, the safety contract and every platform:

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

Pre-1.0 (`0.1.0`; milestones M0–M3 implemented). Install `rsz` with Homebrew,
uv, cargo or the `.deb`/`.rpm` packages, and the Python package with uv or pip
([installation](guide/installation.md)). `rsz audit`, `rsz suggest`, `rsz mcp` and
the managed clouds (SageMaker, Batch, Modal, Vertex AI, Azure ML, Databricks),
SkyPilot, dstack, Metaflow, Airflow are specified but not implemented. The
current list of limitations lives in
[IMPLEMENTATION-NOTES.md](https://github.com/unionai-oss/rightsizer/blob/main/docs/IMPLEMENTATION-NOTES.md).

## Where to next

- **New here?** Start with [Installation](guide/installation.md) and the
  [Quickstart](guide/quickstart.md).
- **Want the mental model?** Read [Concepts](guide/concepts.md) and the
  [safety contract](guide/safety.md).
- **Run it on your platform?** The [Kubernetes](guide/platforms/kubernetes.md),
  [Slurm](guide/platforms/slurm.md), [Flyte](guide/platforms/flyte.md),
  [Ray](guide/platforms/ray.md), [plugins](guide/platforms/plugins.md) and
  [model-serving](guide/platforms/model-serving.md) guides.
- **Looking something up?** The [CLI](reference/cli.md),
  [Python SDK](reference/python-sdk.md) and
  [Estimator Protocol](reference/estimator-protocol.md) references.
- **Want to contribute?** See [Development](development.md).