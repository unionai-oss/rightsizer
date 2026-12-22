# rightsizer-cli: `rsz`

`rsz` sizes the memory, CPU and GPU requests of AI workloads before they
run: on Kubernetes manifests (and as an admission webhook), Slurm batch
scripts (and as `cli_filter` / `job_submit` plugins), managed cloud and
launcher specs (Vertex AI, Azure ML, Databricks, AWS SageMaker & Batch,
SkyPilot, dstack), and through out-of-process plugins for other schedulers.

```bash
cargo install rightsizer-cli --locked     # installs `rsz`
brew install unionai-oss/tap/rightsizer   # prebuilt, macOS and Linux
uv tool install rightsizer-cli            # prebuilt wheel from PyPI
```

Feature flags: `s3`, `remote` (Estimator Protocol client); the default set
is `k8s`, `slurm`, `managed`, `postgres`. `--no-default-features --features slurm`
builds a Slurm-only `rsz` without `kube-rs`.

Docs: <https://unionai-oss.github.io/rightsizer/> ·
source: <https://github.com/unionai-oss/rightsizer>
