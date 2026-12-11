---
icon: lucide/plug
---

# Estimator Protocol v1

The wire protocol between a rightsizer engine and a served model (SPEC §6.3).
Any platform can consume any conformant server: `rightsizer serve` is the
reference server, and anyone may host their own behind the same contract.

```text
GET  /v1/info             -> { protocol: "estimator/1", id, version, grids, axes, kind,
                               needs: {code, history, input_bytes}, features, novelty: {needs_code} | null, max_batch }
POST /v1/estimate         { context, axes }          -> { estimate }
POST /v1/estimate:batch   { contexts, axes }         -> { results: [ {estimate} | {error} ] }
GET  /v1/health           -> 200 | 503
```

`/v1/health` answers 503 until the backend (a serving framework, a model) is
actually answering. `/v1/info`'s `version` is the model repo's commit sha, so
provenance pins an exact release, not a moving tag.

## What the client does with every call

1. **Privacy** (SPEC §11): the context is redacted *before anything else* —
   cache keys and requests never carry what may not leave the process (source
   code by default; `send_source = true` opts in per member). Contexts go only
   to the configured URL.
2. **Exact cache** (24 h) on the redacted context.
3. **Memo** shared with the engine (workload key, unit, code digest, feature
   bucket, policy hash).
4. **Single-flight**: concurrent identical requests share one in-flight call;
   each caller still waits only for its own deadline.
5. **Retry**: one jittered retry (50–250 ms) on a `retryable` error when the
   deadline leaves room.
6. **Coalescing**: distinct requests within 20 ms go out as one
   `POST /v1/estimate:batch` of at most `max_batch`; a lone request uses
   `POST /v1/estimate`.
7. **Circuit breaker**: opens after 5 consecutive failed HTTP calls, half-opens
   after 30 s; while open, calls fail fast. Transport errors, timeouts, `429`,
   `5xx` count; `400`/`409`/`422` are deliberate answers and do not.

**Deadline.** 10 s by default; a caller budget replaces it (the engine's
`policy.budget_ms` caps the whole decision).

**Errors.** Bodies are `{error: {code, message, retryable}}`:

| status | error | retried |
|---|---|---|
| 400 | `Protocol` | no |
| 409 | `Unsupported` | no |
| 422 | `Insufficient` (the chain passes on — not a failure) | no |
| 429, 503 | `Unavailable` | unless the body says `retryable: false` |
| other | `Failed { retryable }` | if the body says so |
| transport error | `Failed { retryable: true }` | yes |
| deadline | `Timeout` | no |

**Auth.** A bearer token from an env var or a file (re-read per call, so
rotation works), and/or mTLS with a client certificate and key (PEM).

## The estimate body

An estimate carries per-axis cell distributions on `rs-grid-v1` (memory,
`cpu_mean`, `cpu_peak`, `gpu_memory`), the kind (`demand` — a distribution the
engine decodes by expected cost — or `action` — the model's own choice),
provenance (`estimator`, `version`, `grid`, `features`, `latency_ms`) and
optional need statistics. Foreign cells are rebinned conservatively onto the
grid; constraints, S3 and the platform's retry semantics apply on top.

## Servers

- `rightsizer serve` (reference; [model serving](../guide/platforms/model-serving.md)):
  pointer decision models, generative read-outs, trees are converted instead.
- `rightsizer.serve.wrap(fn)`: any Python callable `ctx -> Estimate` becomes a
  conformant server (standard library only).
- In Rust, the client is `crates/rightsizer-estimators`' `remote` module
  (`cargo install --path crates/rightsizer-cli --features remote`).