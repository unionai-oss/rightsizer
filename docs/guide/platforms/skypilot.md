# SkyPilot

`rightsizer` integrates with **SkyPilot** both offline (pure-Rust YAML sizing
and fleet audits via `rsz`) and live via its server-side `AdminPolicy` plugin
(`rightsizer.skypilot.Policy`). Details:
[the launchers spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/launchers.md).

`rightsizer.skypilot` is **strictly stdlib-only at top-level import** so the
SkyPilot server can import it safely outside exception guards with zero
third-party SDK dependencies.

## Install

Manifest sizing (`rsz recommend|explain|apply -p skypilot` and `rsz audit`) is
built into `rsz` (no Python required). The `AdminPolicy` plugin ships in base
`rightsizer` (no extra required):

```bash
uv add rightsizer                 # or: pip install rightsizer
```

## Manifest CLI (`rsz`)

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

## AdminPolicy plugin (`rightsizer.skypilot.Policy`)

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
