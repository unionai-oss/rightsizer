---
icon: lucide/download
---

# Installation

Each platform installs only what it needs (ARCHITECTURE §1): Kubernetes and
Slurm users never need Python; Flyte users never get Ray or `kube-rs`, and the
reverse.

rightsizer is **pre-release**: no published binaries or wheels yet — install
from source until `0.1.0` ships.

## `rsz` (Kubernetes, Slurm, plugins)

```bash
cargo install --path crates/rightsizer-cli
```

Feature flags:

| flag | adds |
|---|---|
| `--features s3` | an S3 history store |
| `--features remote` | the Estimator Protocol client (call served models from the CLI) |
| `--no-default-features --features slurm` | a Slurm-only build without `kube-rs` |

Default features: `k8s`, `slurm`, `postgres`.

## Kubernetes webhook

The Helm chart lives in the repo:

```bash
helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
  --set cluster=prod-us-east-1 \
  --set history.postgres.url="$PG_URL" \
  --set watcher.prometheusUrl=http://prometheus-server.monitoring.svc
```

Image: `ghcr.io/unionai-oss/rsz`. See [the chart README](https://github.com/unionai-oss/rightsizer/blob/main/deploy/helm/rightsizer/README.md)
and the [Kubernetes guide](platforms/kubernetes.md).

## Python package

| you use | install |
|---|---|
| Python API | `pip install rightsizer` |
| Flyte v2 | `pip install 'rightsizer[flyte]'` |
| Ray | `pip install 'rightsizer[ray]'` |
| Model serving | `pip install 'rightsizer[serve]'` (NumPy, no torch) |
| In-process transformers backend | `pip install 'rightsizer[torch]'` |
| Trees conversion (`rightsizer models convert`) | `pip install 'rightsizer[trees]'` |
| History writes through fsspec from Python workers | `pip install 'rightsizer[fsspec]'` |

`import rightsizer` imports neither Flyte nor Ray. `rsz flyte …`, `rsz ray …`
and `rsz history import flyte` delegate to the Python package when it is
installed and print the install hint otherwise.

## From source

```bash
cargo build -p rightsizer-cli                       # target/debug/rsz
python -m venv .venv && .venv/bin/pip install maturin -e python/rightsizer-runtime
cd python/rightsizer && ../../.venv/bin/maturin develop   # rightsizer + rightsizer._core
```

## Verify

```bash
rsz config show        # the effective configuration
rsz plugin list        # out-of-process plugins on PATH
```