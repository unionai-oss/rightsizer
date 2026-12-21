# Modal

`rightsizer` sizes **Modal** functions and classes via a `with_options` proxy
(`rs.modal.sized`), an in-container RSS/NVML measurement decorator
(`@rs.modal.measure`), and a history importer with lag protection. Details:
[the Modal spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/modal.md).

## Install

```bash
uv add 'rightsizer[modal]'        # or: pip install 'rightsizer[modal]'
```

`import rightsizer` does not import `modal` eagerly.

## Configuration

```toml
[modal]
workspace = "acme"
environment = "main"
max_variants = 4                  # distinct with_options shapes per key / 24h
import_max_lag = "30m"            # hold reductions when importer lag > 30m
allow_fallback_collapse = false   # hold GPU fallback lists by default
```

## Sizing proxy (`rs.modal.sized`)

Wrap any Modal `Function` or `Cls` handle before calling `.remote()`,
`.map()`, `.starmap()`, or `.spawn()`:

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

Key invariants:

- **Usage-floor billing:** Uses `PriceModel::UsageFloor` (Modal bills
  `max(request, usage)` per resource-second).
- **Coarse grid + variant budget:** CPU and memory are rounded up to powers of
  two (`0.125..64` cores, `256 MiB..256 GiB`) and capped at `max_variants`
  distinct shapes per rolling 24 hours (snapping up to an existing variant
  once at the cap to preserve warm container pools).
- **Memory enforcement & form preservation:** Both `memory=int` and
  `memory=(request, limit)` are `memory_enforced = True`, and the proxy
  preserves the base form when calling `with_options`.
- **Forbidden keys:** `ephemeral_disk`, `secrets`, and `volumes` are never
  passed to `with_options`.
- **GPU safety:** GPU fallback lists (e.g. `gpu=["H100", "A100-80GB"]`) are
  held unless `allow_fallback_collapse=True`, and a GPU is never removed from
  a GPU function.
- **Concurrency & batching:** Functions with `allow_concurrent_inputs > 1`,
  `max_inputs > 1`, or `@modal.batched` pass through untouched.
- **Importer lag guard:** Reductions are held (increases still apply) whenever
  importer lag exceeds `[modal] import_max_lag` (Python kwarg `import_max_lag_s`,
  default 30 minutes).
- **S1 inertness:** Any sizing or `with_options` error runs the original handle.

## In-container measurement (`@rs.modal.measure`)

`@rs.modal.measure` samples process RSS (default 0.5 s) and NVML GPU memory
inside the Modal container and writes a `RunRecord` on completion or failure
without ever propagating sampler or sink errors into user code.

## CLI & history import

```bash
rsz history import modal --from-json modal-runs.json --workspace acme --environment main
rsz modal rates                   # print coarse CPU/memory grid and UsageFloor rates (alias: grid)
```
