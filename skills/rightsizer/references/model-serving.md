# Model serving and the estimator chain

Models come from the [RightSize Bench](https://github.com/unionai-oss/rightsize-bench)
release, published in the
[RightSize Bench v1 collection](https://huggingface.co/collections/unionai/rightsize-bench-v1)
(`unionai/rightsize-bench` dataset; decision, RL, ablation, trees and
residual-trees models; releases tagged `k8s-2` (pushed) and `k8s-3` (`main`)).

## The two model kinds

| kind | what | how rightsizer runs it |
|---|---|---|
| **pointer decision model** (`unionai/rightsize-decision-qwen3-1.7b`, `-rl-…`, `-job-only`, `-flyte-only`) | Qwen3-1.7B torso + LoRA + three pointer heads over the prompt's options | an **Estimator Protocol server** (`rightsizer serve`): renders the context into the model's prompt, gets hidden states from a serving backend, applies heads + calibration in NumPy, returns per-axis cell probabilities. The engine's expected-cost decode (SPEC §7) picks the request |
| **quantile trees** (`unionai/rightsize-trees`) | gradient-boosted quantile trees over 209 scheduler-visible features | **converted, not served**: `rightsizer models convert` writes `rightsizer-trees/1`; the Rust `gbt` estimator runs it in-process (no Python at decision time). No GPU axis in the Rust evaluator yet (a `rightsizer-trees-gpu/1` companion ships for Python-side `gpu_probability`) |

## Serving

```bash
pip install 'rightsizer[serve]'          # NumPy heads; no torch
# in-process reference backend (transformers + peft; needs rightsizer[torch]):
rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b --backend transformers --port 8095
# vLLM (OpenAI-compatible, pooling API for hidden states) — rightsizer can launch it:
rightsizer serve --model … --backend vllm --launch --port 8095
# SGLang, or attach to a running server:
rightsizer serve --model … --backend sglang --backend-url http://gpu-box:30000
# any OpenAI-compatible chat endpoint, generative read-out (SFT models):
rightsizer serve --model Qwen/Qwen3-8B --backend openai --backend-url http://localhost:8000 --samples 8
```

Use `--revision k8s-2` to pin the pushed release; `main` tracks `k8s-3`.
Provenance records the repo, commit sha, backend and base model.

Backends answer one question — *last-layer hidden states at a few token
positions* — and are verified against the `transformers` reference (probabilities
within 1e-3 absolute in fp32). vLLM and SGLang are **not** dependencies; they
run as separate servers or launched subprocesses (`--launch`).

## Trees

```bash
pip install 'rightsizer[trees]'
rightsizer models convert unionai/rightsize-trees --out /etc/rightsizer/trees.json
# -> rightsizer-trees/1 (memory + cpu_mean axes) and trees.gpu.json (rightsizer-trees-gpu/1)
```

Wire it into the chain with `[estimator.members.gbt] path = …`. Note the
`novelty` key takes a `rightsizer-novelty/1` file (mean/scale/reference/ECDF),
**not** the GPU companion; without a novelty file the `gate` treats contexts as
novel. `rightsizer models merge|adapter` re-layout the LoRA for serving
frameworks; `rightsizer models prompt context.json` prints the rendered prompt.

## Chain wiring (rightsizer.toml)

```toml
[estimator]
chain = ["decision", "gbt", "rules-sized", "history-peak", "prior"]   # first non-declining wins

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"
# timeout_ms, token_env/token_file, client_cert/client_key/ca_cert (mTLS),
# coalesce_ms, max_batch, max_body_bytes

[estimator.members.gbt]
path = "/etc/rightsizer/trees.json"

# pools and gates (M4):
[estimator.members.pool]
op = "log-linear"                 # p ∝ Π p_i^{w_i}, renormalized per axis
members = ["gbt", "decision"]
weights = [0.7, 0.3]

[estimator.members.gate]
signal_from = "gbt"               # needs the rightsizer-novelty/1 companion
threshold = 0.95                  # an ECDF value
familiar = "pool"
novel = "rules-sized"
on_missing_signal = "novel"
```

A pool needs members with the same `kind` on the same grid after rebinning.
An unreachable or slow model falls through to the next member (S1).

## Operational notes

- **`[policy] budget_ms` (default 2000) caps a decision.** CPU-served models
  (transformers backend, ~1–2 s per prompt for 1.7B) blow the default budget on
  the first call and fall back to the prior by design. Raise it (e.g. 60000–
  120000) or serve on a GPU.
- `kind = demand` (default) reads calibrated probabilities as a demand
  distribution and applies rightsizer's expected-cost decode; `kind = action`
  reproduces the benchmark's argmax rows. `--memory-basis need` scores the
  tuner's need label instead of the demand.
- From release `k8s-3` the decision repos also ship the release's own read-out
  (`readout: "joint-emp"`, `decoder`, `joint_tables.safetensors`); rightsizer
  does not consume those tables — its `demand` decode is the read-out the
  release calls `decoded`.
- The server implements `/v1/info`, `/v1/estimate`, `/v1/estimate:batch`
  (batched into one backend call), `/v1/health` (503 until the backend
  answers). A Flyte app template serves it on a GPU.