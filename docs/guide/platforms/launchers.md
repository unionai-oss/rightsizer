# Launchers (SkyPilot & dstack)

`rightsizer` integrates with multi-cloud launchers **SkyPilot** and **dstack**
both offline (pure-Rust YAML sizing and fleet audits via `rsz`) and live via
their server-side policy plugins (`rightsizer.skypilot.Policy` and
`rightsizer.dstack.ApplyPolicy`). Details:
[the launchers spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/launchers.md).

Both `rightsizer.skypilot` and `rightsizer.dstack` are **strictly stdlib-only
at top-level import** so SkyPilot and dstack servers can import them safely
outside exception guards with zero third-party SDK dependencies.

## SkyPilot

### Manifest CLI (`rsz`)

```bash
rsz recommend -p skypilot task.yaml
rsz explain -p skypilot task.yaml
rsz apply -p skypilot --diff task.yaml
rsz apply -p skypilot --reconcile task.yaml
rsz audit skypilot --since 30d
```

`rsz` models SkyPilot's `cpus` / `memory` lower bounds (`"8+"`, `"32+"`) with
`RequestModel::Snap`, preserves `+` vs exact scalar formatting, holds
`num_nodes > 1` as distributed, and preserves comments and formatting on apply.

### AdminPolicy plugin (`rightsizer.skypilot.Policy`)

Configure in `~/.sky/config.yaml`:

```yaml
admin_policy: rightsizer.skypilot.Policy
```

And in `rightsizer.toml`:

```toml
[skypilot]
workspace = "prod"
user = "alice"
decide_budget_ms = 1000           # wallclock S1 guard (default 1 s)
# enforce_backends = ["kubernetes", "slurm"]
```

Key guarantees:

- **S1 inertness:** Never raises `UserRequestRejectedByPolicy`; any error or
  timeout beyond `decide_budget_ms` returns the original task and config.
- **Client-side guard:** Requests with `at_client_side=True` are strictly
  recommend-only.
- **Outcome-path guard:** Reductions are only enforced when every candidate
  backend has a verified outcome path (`kubernetes` / `slurm` by default, or
  configured via `enforce_backends`).
- **Single-key K8s annotation:** Only `rightsizer.io/decision-id` is inserted
  into `kubernetes.pod_config.metadata.annotations` alongside
  `RIGHTSIZER_DECISION` in `task.envs` (also used for idempotency).
- **Feasibility check (S2):** Proposed resources are verified against the
  catalog before mutating the task.

## dstack

### Manifest CLI (`rsz`)

```bash
rsz recommend -p dstack run.dstack.yml
rsz explain -p dstack run.dstack.yml
rsz apply -p dstack --diff run.dstack.yml
rsz apply -p dstack --reconcile run.dstack.yml
```

Supports dstack `task`, `dev-environment`, and `service` YAML configurations,
writing the range minimum while preserving and clamping against the user's
range maximum (e.g. `4..16`, `16GB..64GB`, `8GB..`).

### Server plugin (`rightsizer.dstack.Plugin` / `ApplyPolicy`)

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

### Native metrics importer

```bash
rsz history import dstack --from-json dstack-runs.json --project mlproj --user bob
```

Imports `memory_working_set_bytes` (`censor = "exact"`, `resolution_s = 10.0`,
`trust = "verified"`) and classifies OOM from exit codes `-9` / `137` / `-1`
paired with termination reason or working-set proximity (≥ 90% of requested
memory).
