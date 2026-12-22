# dstack

`rightsizer` integrates with **dstack** both offline (pure-Rust YAML sizing and
fleet audits via `rsz`) and live via its server plugin
(`rightsizer.dstack.Plugin` / `ApplyPolicy`). Details:
[the launchers spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/launchers.md).

`rightsizer.dstack` is **strictly stdlib-only at top-level import** so the
dstack server can import it safely outside exception guards with zero
third-party SDK dependencies.

## Install

Manifest sizing (`rsz recommend|explain|apply -p dstack` and `rsz audit`) is
built into `rsz` (no Python required). The server plugin ships in base
`rightsizer` (no extra required):

```bash
uv add rightsizer                 # or: pip install rightsizer
```

## Manifest CLI (`rsz`)

```bash
rsz recommend -p dstack run.dstack.yml
rsz explain -p dstack run.dstack.yml
rsz apply -p dstack --diff run.dstack.yml
rsz apply -p dstack --reconcile run.dstack.yml
```

Supports dstack `task`, `dev-environment`, and `service` YAML configurations,
writing the range minimum while preserving and clamping against the user's
range maximum (e.g. `4..16`, `16GB..64GB`, `8GB..`).

## Server plugin (`rightsizer.dstack.Plugin` / `ApplyPolicy`)

Installed automatically via the `dstack.plugins` entry point
(`rightsizer = "rightsizer.dstack:Plugin"`) when `rightsizer` is installed in
the `dstack server` environment. Configure in `rightsizer.toml`:

```toml
[dstack]
project = "mlproj"
user = "bob"
decide_budget_ms = 1000
```

Key guarantees:

- **Plan-to-apply memoization:** `ApplyPolicy` caches the statistical estimate
  by spec digest for `plan_memo_ttl_s` (default 600 s / 10 min, configurable on
  `ApplyPolicy(plan_memo_ttl_s=...)`) so `plan` and `apply` phases see the same
  size, while still re-evaluating live `mode`, `mode_ceiling`, and circuit
  breakers on `apply`.
- **Range clamping (S4) & feasibility (S2):** Never exceeds the user's range
  maximum and reverts if no feasible catalog offer exists.
- **S1 inertness:** Never raises `ValueError` or any exception out of
  `on_run_apply`.

## Native metrics importer

```bash
rsz history import dstack --from-json dstack-runs.json --project mlproj --user bob
```

Imports `memory_working_set_bytes` (`censor = "exact"`, `resolution_s = 10.0`,
`trust = "verified"`) and classifies OOM from exit codes `-9` / `137` / `-1`
paired with termination reason or working-set proximity (≥ 90% of requested
memory).
