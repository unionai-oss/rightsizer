
# Configuration

rightsizer reads one configuration document. Search order (SPEC §12.1):

1. `RIGHTSIZER_CONFIG` (or `--config FILE`)
2. `./rightsizer.toml`
3. XDG: `~/.config/rightsizer/config.toml`
4. `/etc/rightsizer/config.toml`
5. `RIGHTSIZER__*` environment variables — `__` separates TOML table levels:
   `RIGHTSIZER__HISTORY__URI`, `RIGHTSIZER__POLICY__MODE`,
   `RIGHTSIZER__K8S__CLUSTER`, …

`rsz config show` prints the effective configuration (secret values redacted);
`rsz config validate` exits 2 on error. `strict = true` makes configuration
errors fatal instead of leaving rightsizer inert (for CI).

## `[history]` — the store

```toml
[history]
uri = "sqlite:///tmp/rsz/history.db"   # or file:///dir, postgres://…, s3://bucket/prefix, gs://…, az://…
```

`uri` also comes from `--store` or `RIGHTSIZER__HISTORY__URI`. Object-store
credentials come from the ambient credential chain, or are passed explicitly —
never exported into the process environment, where your own boto3/s3fs clients
would pick them up:

```toml
[history.storage_options]           # object_store keys; redacted in `rsz config show`
endpoint = "http://minio:9000"
access_key_id = "…"
secret_access_key = "…"
```

From Python: `rs.configure(store="s3://bucket/rightsizer", storage_options={...})`.

Enforce needs a **durable store shared by every writer** (object store or
postgres); a sqlite store is never considered shared, so `enforce` always
demotes to `recommend` on it. Writes from other processes become visible to a
running engine only after the history/memo TTLs (10 min, `[decision] memo_ttl`).

## `[policy]` — mode and safety

| key | default | meaning |
|---|---|---|
| `mode` | `recommend` | `off` / `observe` / `recommend` / `enforce` |
| `max_mode` | `enforce` | highest mode any surface may use |
| `enforce_without_prior` | `false` | enforce on units with no prior |
| `allow_gpu_type_change` | `false` | opt in to GPU-type changes (S2) |
| `allowed_accelerators` | – | the only accelerators allowed when type changes are on |
| `exploration` | `0.0` | exploration ε (≤ 0.05) |
| `min_history` | `3` | S3(b) measured successes needed for a reduction |
| `max_step_down` | `2` | trust-region width, cells |
| `classification_window` | `1h` | unclassified failures count as caused after this (S5) |
| `lease_ttl` | `15m` | ladder lease TTL past the failure |
| `budget_ms` | `2000` | decision budget; expiry → prior (S1). **Raise it for CPU-served models** |

## `[estimator]` — the chain

```toml
[estimator]
chain = ["gbt", "rules-sized", "history-peak", "prior"]   # first non-declining answer wins

[estimator.members.gbt]
path = "/etc/rightsizer/trees.json"     # rightsizer-trees/1 file
novelty = "…"                            # rightsizer-novelty/1 companion, when present

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"        # Estimator Protocol server (remote member)
# timeout_ms, token_env / token_file, client_cert / client_key / ca_cert (mTLS),
# coalesce_ms, max_batch, max_body_bytes

[estimator.members.pool]
op = "log-linear"                        # p ∝ Π p_i^{w_i}, renormalized per axis
members = ["gbt", "decision"]
weights = [0.7, 0.3]

[estimator.members.gate]
signal_from = "gbt"                      # needs the novelty companion
threshold = 0.95                         # an ECDF value
familiar = "pool"
novel = "rules-sized"
on_missing_signal = "novel"
```

A member with a `url` (or `kind = "remote"`) is an Estimator Protocol client;
`gbt` needs `path`; without a path `gbt` declines every context. An
unreachable or slow member falls through to the next (S1). When the chain is
the default and `members.gbt.path` is set, `gbt` goes in front automatically.
See [model serving](platforms/model-serving.md) and SPEC §6.

## `[decision]`, `[risk]`, `[breaker]`

`[decision]`: `grid` (`rs-grid-v1`), `need_headroom` (1.05), `point_sigma`
(0.35), `history_limit` (32), `max_concurrent_decisions` (64), `memo_ttl`
(10 min), `memo_capacity` (10,000).

`[risk]`: a named profile (`profile`), optionally with overridden
`oom_penalty` / `delay_penalty` / `neighbour_penalty`; no profile → chosen per
platform.

`[breaker]`: S5 breaker thresholds; an unreadable breaker state counts as
*open* for reductions.

## Platform tables

```toml
[k8s]
cluster = "dev"                 # tenant prefix k8s://dev/{namespace}
# signing_key_file for `rsz apply` (or RIGHTSIZER__K8S__SIGNING_KEY_FILE)

[slurm]
cluster = "hpc"                 # tenant prefix slurm://hpc/{account}

[flyte]
python = "…"                    # interpreter with rightsizer[flyte] for `rsz flyte …`

[ray]
python = "…"                    # interpreter with rightsizer[ray] for `rsz ray …`

[vertex]
project = "acme-ml"             # tenant prefix gcp://{project}/{principal}
location = "us-central1"
# principal, families, allowed_machine_types, catalog_path, shapes, strategy, python

[azureml]
subscription = "…"              # tenant prefix azure://{subscription}/{workspace}/{principal}
workspace = "ml-prod"
# resource_group, principal, families, allowed_instance_types, catalog_path, shapes, job_tier, python

[databricks]
workspace = "adb-123.azuredatabricks.net"  # tenant prefix databricks://{workspace}/{run_as}
cloud = "aws"                   # aws | azure | gcp
# host, run_as, warehouse_id, families, allowed_node_types, catalog_path, shapes, python

[aws]
account = "123456789012"        # tenant prefix aws://{account}/{role}
regions = ["us-east-1"]
# role, allowed_instance_types, tag ("off"|"auto"), platform_type ("EC2"|"FARGATE"|"EKS"),
# catalog_path, decide_budget_ms, shapes, python
# [aws.sagemaker]: families
# [aws.audit]: cloudtrail

[modal]
workspace = "acme"              # tenant prefix modal://{workspace}/{environment}
environment = "main"
# max_variants, import_max_lag (e.g. "30m"), allow_fallback_collapse, decide_budget_ms, python

[skypilot]
workspace = "default"           # tenant prefix sky://{workspace}/{user}
# user, enforce_backends, decide_budget_ms, shapes, python

[dstack]
project = "main"                # tenant prefix dstack://{project}/{user}
# user, server_url, token_env, decide_budget_ms, shapes, python

[metaflow]
namespace = "production"        # tenant prefix metaflow://{namespace}
# backend = "kubernetes" | "batch", decide_budget_ms, python

[airflow]
deployment = "prod"             # tenant prefix airflow://{deployment}
# decide_budget_ms, python

[serve]
# `rsz serve` daemon: socket, listen address, tenant mappings (`tenants_by_uid`)

[plugins.nomad-demo]
# out-of-process plugin by kind: path, sha256 pin, args, env, deadline_ms
```

`[privacy]` controls what remote estimators may see (SPEC §11): by default
remote members get input metadata and history, not source code
(`send_source = true` opts in).