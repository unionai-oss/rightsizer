
# Model serving

The [RightSize Bench](https://github.com/unionai-oss/rightsize-bench)
experiments decide which kind of model should do the sizing; its
[v1 collection on Hugging Face](https://huggingface.co/collections/unionai/rightsize-bench-v1)
publishes the dataset (`unionai/rightsize-bench`) and the models. rightsizer
runs them two ways. Details: [the models spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/models.md).

## Pointer decision models — served

`unionai/rightsize-decision-qwen3-1.7b` (and `-rl-…`, `-job-only`,
`-flyte-only`; seeds as branches `seed-2`, `seed-3`) is a Qwen3-1.7B torso +
LoRA + three pointer heads over the prompt's options. rightsizer serves it
behind the Estimator Protocol: it renders the context into the model's prompt,
gets hidden states from a **serving backend**, applies the heads and
calibration in NumPy, and returns per-axis cell probabilities. The engine's
expected-cost decode picks the request.

```bash
pip install 'rightsizer[serve]'          # NumPy heads; no torch

# in-process reference backend (needs rightsizer[torch]):
rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b --backend transformers --port 8095

# vLLM (OpenAI-compatible, pooling API for hidden states) — launch or attach:
rightsizer serve --model … --backend vllm --launch --port 8095
rightsizer serve --model … --backend sglang --backend-url http://gpu-box:30000

# any OpenAI-compatible chat endpoint, generative read-out (SFT models):
rightsizer serve --model Qwen/Qwen3-8B --backend openai --backend-url http://localhost:8000 --samples 8
```

`--revision k8s-2` pins the pushed release; `main` tracks `k8s-3`. Provenance
records the repo, commit sha, backend and base model. Backends answer one
question — *last-layer hidden states at a few token positions* — and are
verified against the `transformers` reference (probabilities within 1e-3
absolute in fp32).

## Quantile trees — converted, not served

`unionai/rightsize-trees` (gradient-boosted quantile trees over 209
scheduler-visible features) converts to a file the **Rust** `gbt` estimator
runs in-process — no Python at decision time:

```bash
pip install 'rightsizer[trees]'
rightsizer models convert unionai/rightsize-trees --out /etc/rightsizer/trees.json
# -> rightsizer-trees/1 (memory + cpu_mean axes) and trees.gpu.json (rightsizer-trees-gpu/1)
```

The Rust evaluator has no GPU axis yet; the GPU companion is for Python-side
`gpu_probability`. `rightsizer models merge|adapter` re-layout the LoRA for
serving frameworks; `rightsizer models prompt context.json` prints the
rendered prompt.

## Wiring them into the chain

```toml
[estimator]
chain = ["decision", "gbt", "rules-sized", "history-peak", "prior"]

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"

[estimator.members.gbt]
path = "/etc/rightsizer/trees.json"
```

An unreachable or slow model falls through to the next member (S1). The Python
engine has the Estimator Protocol client built in; `rsz` needs
`--features remote`. Pools and gates compose members — see
[configuration](../configuration.md).

## Operational notes

- **`policy.budget_ms` (default 2000) caps a decision.** CPU-served models
  (~1–2 s per prompt for 1.7B in transformers) blow the default budget on the
  first call and fall back to the prior **by design**. Raise it (60 000–
  120 000) or serve on a GPU.
- `kind = demand` (default) reads calibrated probabilities as a demand
  distribution and applies rightsizer's expected-cost decode; `kind = action`
  reproduces the benchmark's argmax rows.
- From release `k8s-3` the decision repos also ship the release's own read-out
  (`readout: "joint-emp"`, `decoder`, `joint_tables.safetensors`); rightsizer
  does not consume those tables — its `demand` decode is the read-out the
  release calls `decoded`.
- The server implements `/v1/info`, `/v1/estimate`, `/v1/estimate:batch`
  (batched into one backend call) and `/v1/health` (503 until the backend
  answers). A Flyte app template serves it on a GPU.

## The bench itself

The models are trained and scored in
[`unionai-oss/rightsize-bench`](https://github.com/unionai-oss/rightsize-bench):
12+ workload families of real task code, measured labels (the kernel's
`ru_maxrss`), arms from static requests to GBTs to LLMs to decision-head
models, scored in GiB-hours reserved to get every run to SUCCEEDED. The
research log and report pages live there; the dataset on the Hub carries every
measured run as a raw Job and as a Flyte task.