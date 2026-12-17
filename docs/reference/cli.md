
# `rsz` CLI reference

Global flags: `-o text|json|yaml` (output format), `--config FILE`
(`RIGHTSIZER_CONFIG`), `--store URI` (overrides `history.uri`).

Configuration search order: `RIGHTSIZER_CONFIG`, `./rightsizer.toml`, XDG
(`~/.config/rightsizer/`), `/etc/rightsizer/`, then `RIGHTSIZER__*` environment
variables (`RIGHTSIZER__HISTORY__URI`, `RIGHTSIZER__POLICY__MODE`, …; `__` is a
TOML table separator). `rsz config show` prints the effective configuration;
`rsz config validate` exits 2 on error.

## Decisions

| command | what |
|---|---|
| `rsz recommend -p k8s\|slurm\|vertex\|azureml\|databricks FILE` | what the submission should request; changes nothing |
| `rsz explain [-p PLATFORM] [FILE]` | distributions, cost table, bounds, holds, advisories |
| `rsz apply [-p PLATFORM] [--diff] [--reconcile] FILE` | rewrite requests into the manifest (`--diff` previews); signs the prior for K8s, or performs increases-only minimal-diff scalar edits for managed ML (`--reconcile` allows reductions) |
| `rsz audit [PATH...]` | audit one or more manifest files/directories and report recommendations, holds, and advisories |
| `rsz shadow ...` | savings / would-fail / readiness report (SPEC §12.2) |
| `rsz outcome KEY --status STATUS [--memory-peak Q --duration 20m ...]` | record a manual (unverified) outcome |

`-p k8s` accepts Job, CronJob, Pod, JobSet, PyTorchJob, TrainJob, RayJob /
RayCluster and Volcano Job manifests; `-p slurm` reads `#SBATCH` directives;
`-p vertex` accepts CustomJob YAML/JSON, KFP v2 pipelines, and
BatchPredictionJob specs; `-p azureml` accepts Command, Pipeline, Parallel,
Kubernetes InstanceType, and Serverless specs; `-p databricks` accepts Asset
Bundle YAML and Jobs API JSON. Tenant prefixes come from `[k8s]`, `[slurm]`,
`[vertex]`, `[azureml]`, and `[databricks]` in the config.

`apply` on Kubernetes needs a signing key (it signs the original requests so
`rsz k8s restore` can undo them):

```bash
rsz webhook rotate-key --key-file ./signing.key
RIGHTSIZER__K8S__SIGNING_KEY_FILE=$PWD/signing.key rsz apply --diff train.yaml
rsz k8s restore ...                      # reverse webhook/apply mutations
```

## History

| command | what |
|---|---|
| `rsz history show KEY` | a key's records, newest first |
| `rsz history import k8s\|slurm\|flyte\|vertex\|azureml\|databricks ...` | backfill verified records (Prometheus/k8s events, `sacct --since 30d`, `flyte.remote`, Cloud Monitoring, Azure Monitor, Databricks `system.compute.node_timeline`) |
| `rsz history import jsonl FILE` | one RunRecord per line |
| `rsz history export ...` | run records (and decisions, for Parquet) |
| `rsz history compact` | compaction (a singleton job) |

Imports are idempotent: records already stored are reported as duplicates.
Writes from other processes become visible to a running engine only after the
history/memo TTLs (10 min).

## Platforms and serving

| command | what |
|---|---|
| `rsz webhook serve` | admission webhook + leader-elected watcher (+ Prometheus importer); `rsz webhook manifests` / `certs` / `rotate-key` |
| `rsz slurm sbatch [--watch] [--socket S\|--local] [--mode M] ARGS...` | sized sbatch wrapper |
| `rsz slurm install --cluster C --cli-filter PATH --job-submit PATH [--key-file F]` | install the Lua plugins; `keygen`, `rotate-key stage\|promote\|retire\|status`, `--disable` to remove |
| `rsz serve [--socket S \| --listen HOST:PORT]` | daemon: shims talk `rightsizer-plugin/1`-style RPC over a Unix socket (`SO_PEERCRED` auth) or HTTP |
| `rsz plugin list` / `rsz plugin check NAME` | out-of-process plugins (`rsz-plugin-<kind>` on PATH or `[plugins.<kind>]`); `check` runs the conformance suite |
| `rsz flyte run\|deploy\|reconcile ...` | needs `pip install 'rightsizer[flyte]'` (or `[flyte] python` / `RIGHTSIZER_PYTHON`): run-level policy (`--mode enforce`), deploy-time sizing, reconciliation |
| `rsz ray submit -- python job.py` | needs `pip install 'rightsizer[ray]'` |
| `rsz vertex\|azureml\|databricks ...` | delegates to `rightsizer.{vertex,azureml,databricks}.cli` (`catalog`, `import`, `apply`) |

## Not implemented yet (M4–M7)

`rsz suggest` and `rsz mcp` exist and report "not implemented yet".
AWS managed clouds (SageMaker, Batch, Modal), SkyPilot, dstack, Metaflow,
Airflow: not implemented.

## Sizing models from the CLI

A served model joins the chain as a remote member (needs
`cargo install rightsizer-cli --locked --features remote`; the Python
engine has the client built in):

```toml
[estimator]
chain = ["decision", "gbt", "rules-sized", "history-peak", "prior"]

[estimator.members.decision]
url = "http://127.0.0.1:8095/v1"      # + timeout_ms, token_env, mTLS, coalesce_ms, max_batch

[estimator.members.gbt]
path = "/etc/rightsizer/trees.json"   # `rightsizer models convert` output (rightsizer-trees/1)
novelty = "..."                        # rightsizer-novelty/1 companion, when present
```

Chains support pools (`op = "log-linear"`, weighted) and gates (novelty
signal → familiar/novel member); see SPEC §6.5. An unreachable or slow model
falls through to the next member (S1); `[policy] budget_ms` caps a decision —
raise it for CPU-served models.