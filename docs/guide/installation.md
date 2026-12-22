
# Installation

Each platform installs only what it needs (ARCHITECTURE §1): Kubernetes and
Slurm users never need Python; Flyte users never get Ray or `kube-rs`, and the
reverse.

The current release is **v0.3.0** ([release notes and assets](https://github.com/unionai-oss/rightsizer/releases/tag/v0.3.0)).
Packages are published from each `vX.Y.Z` tag (see
[RELEASING.md](https://github.com/unionai-oss/rightsizer/blob/main/RELEASING.md)).

## `rsz` (Kubernetes, Slurm, managed clouds, launchers, plugins)

Pick whichever package manager you already use; they all install the same
prebuilt binary (Linux x86_64/aarch64 with glibc 2.17+, macOS arm64/x86_64).

=== "Homebrew"

    ```bash
    brew install unionai-oss/tap/rightsizer
    ```

=== "uv"

    ```bash
    uv tool install rightsizer-cli          # puts rsz on PATH
    uvx --from rightsizer-cli rsz --help    # or run it without installing
    ```

=== "Debian / Ubuntu"

    ```bash
    VERSION=0.3.0  # latest: https://github.com/unionai-oss/rightsizer/releases
    curl -fLO "https://github.com/unionai-oss/rightsizer/releases/download/v${VERSION}/rightsizer_${VERSION}_$(dpkg --print-architecture).deb"
    sudo apt install "./rightsizer_${VERSION}_$(dpkg --print-architecture).deb"
    ```

=== "RHEL / Fedora"

    ```bash
    VERSION=0.3.0
    sudo dnf install "https://github.com/unionai-oss/rightsizer/releases/download/v${VERSION}/rightsizer-${VERSION}-1.$(uname -m).rpm"
    ```

=== "Tarball"

    ```bash
    VERSION=0.3.0
    TARGET=x86_64-unknown-linux-gnu   # aarch64-unknown-linux-gnu, aarch64-apple-darwin, x86_64-apple-darwin
    curl -fL "https://github.com/unionai-oss/rightsizer/releases/download/v${VERSION}/rsz-${VERSION}-${TARGET}.tar.gz" | tar xz rsz
    sudo install -m 0755 rsz /usr/local/bin/rsz
    ```

    Checksums: `SHA256SUMS` in the same release.

=== "Cargo"

    ```bash
    cargo install rightsizer-cli --locked
    ```

    Building from source lets you choose the feature flags:

    | flag | adds |
    |---|---|
    | `--features s3` | an S3 history store |
    | `--features remote` | the Estimator Protocol client (call served models from the CLI) |
    | `--no-default-features --features slurm` | a Slurm-only build without `kube-rs` |

    Default features: `k8s`, `slurm`, `managed`, `postgres`.

The `.deb` and `.rpm` install `/usr/bin/rsz`, a stable path for the Slurm Lua
plugins (`rsz slurm install` records the path of the `rsz` that ran it).

## Kubernetes webhook

The Helm chart lives in the repo; install it from a clone (it deploys the
published `ghcr.io/unionai-oss/rsz` image):

```bash
git clone https://github.com/unionai-oss/rightsizer && cd rightsizer
helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
  --set cluster=prod-us-east-1 \
  --set history.postgres.url="$PG_URL" \
  --set watcher.prometheusUrl=http://prometheus-server.monitoring.svc
```

Image tags: `0.3.0`, `0.3` and `latest`. See [the chart README](https://github.com/unionai-oss/rightsizer/blob/main/deploy/helm/rightsizer/README.md)
and the [Kubernetes guide](platforms/kubernetes.md).

## Python package

Wheels for CPython 3.10+ on Linux (x86_64, aarch64) and macOS (arm64, x86_64).
`uv add` and `pip install` take the same names:

| you use | install |
|---|---|
| Python API (plus SkyPilot & dstack) | `uv add rightsizer` |
| Flyte v2 | `uv add 'rightsizer[flyte]'` |
| Ray | `uv add 'rightsizer[ray]'` |
| Vertex AI (GCP) | `uv add 'rightsizer[vertex]'` (or `'rightsizer[gcp]'`) |
| Azure ML | `uv add 'rightsizer[azureml]'` |
| Databricks | `uv add 'rightsizer[databricks]'` |
| AWS SageMaker & AWS Batch | `uv add 'rightsizer[aws]'` |
| Modal | `uv add 'rightsizer[modal]'` |
| Metaflow | `uv add 'rightsizer[metaflow]'` (plus `metaflow-rightsizer` for `@rightsize`) |
| Apache Airflow | `uv add 'rightsizer[airflow]'` |
| Model serving | `uv add 'rightsizer[serve]'` (NumPy, no torch) |
| In-process transformers backend | `uv add 'rightsizer[torch]'` |
| Trees conversion (`rightsizer models convert`) | `uv add 'rightsizer[trees]'` |
| History writes through fsspec from Python workers | `uv add 'rightsizer[fsspec]'` |
| `rsz` in the same environment | `uv add 'rightsizer[cli]'` |

The `rightsizer` CLI (`rightsizer serve`, `rightsizer models …`) runs without
installing anything:

```bash
uvx rightsizer --version
uvx --from 'rightsizer[serve]' rightsizer serve --help
```

`import rightsizer` imports none of Flyte, Ray, Modal, Metaflow, Airflow, or
the cloud SDKs. `rsz flyte …`, `rsz ray …`,
`rsz vertex|azureml|databricks|aws|sagemaker|aws-batch|modal|skypilot|dstack|metaflow|airflow …`,
and `rsz history import flyte|vertex|azureml|databricks|aws|sagemaker|aws-batch|modal|skypilot|dstack|metaflow|airflow`
delegate to the Python package. They run `python3 -m rightsizer…` (or
`$RIGHTSIZER_PYTHON`), so install `rightsizer[cli]` into the environment that
has the SDK, or point `RIGHTSIZER_PYTHON` at its interpreter. Without the
package they print the install hint.

## From source

```bash
cargo build -p rightsizer-cli                       # target/debug/rsz
python -m venv .venv && .venv/bin/pip install maturin -e python/rightsizer-runtime
cd python/rightsizer && ../../.venv/bin/maturin develop   # rightsizer + rightsizer._core
```

## Verify

```bash
rsz --version          # rsz 0.3.0
rsz config show        # the effective configuration
rsz plugin list        # out-of-process plugins on PATH
```