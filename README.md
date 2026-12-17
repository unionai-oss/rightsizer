<div align="center">

<img src="docs/assets/logo-animated.svg" alt="rightsizer logo" width="120">

# rightsizer

### Right-size AI workloads before they run.

[**Documentation**](https://unionai-oss.github.io/rightsizer/) ·
[Quickstart](https://unionai-oss.github.io/rightsizer/guide/quickstart/) ·
[CLI reference](https://unionai-oss.github.io/rightsizer/reference/cli/) ·
[Releases](https://github.com/unionai-oss/rightsizer/releases)

<img src="docs/assets/demo.gif" alt="rsz recommend on a Kubernetes Job asking for 16Gi and 4 CPUs: after five runs peak at 5–6Gi, rsz recommends 12Gi and 3 CPUs, and holds the applied requests at the prior until trusted measurements exist" width="860">

</div>

AI jobs ask for more memory, CPU and GPU than they need, or less than they can
safely get. **rightsizer** picks the requests from a workload's code, the
metadata of its inputs, its platform and its run history. It can recommend
requests, or enforce them under an explicit
[safety contract](https://unionai-oss.github.io/rightsizer/guide/safety/):

- it never fails a submission because of rightsizer, and never adds a limit;
- it reduces a request only with trusted evidence and an escalation path;
- circuit breakers trip on any failure it caused.

One engine and one history store (a local directory, sqlite, postgres, S3, GCS
or Azure) sit behind every surface: **Kubernetes** (CLI and admission webhook),
**Slurm** (CLI and Lua plugins), **Flyte v2**, **Ray**, plain **Python**, and
other schedulers through out-of-process plugins.

## Install

The `rsz` CLI (Kubernetes, Slurm, plugins; no Python needed):

```bash
brew install unionai-oss/tap/rightsizer     # macOS / Linux
uv tool install rightsizer-cli              # or from PyPI
cargo install rightsizer-cli --locked       # or build from crates.io
```

`.deb`, `.rpm` and tarballs are attached to each
[GitHub release](https://github.com/unionai-oss/rightsizer/releases/latest).

The Python package (CPython 3.10+, Linux and macOS):

```bash
uv add rightsizer                 # or: pip install rightsizer
uv add 'rightsizer[flyte]'        # Flyte v2
uv add 'rightsizer[ray]'          # Ray
```

The Kubernetes webhook: the Helm chart in
[`deploy/helm/rightsizer`](deploy/helm/rightsizer) (image
`ghcr.io/unionai-oss/rsz`). The
[installation guide](https://unionai-oss.github.io/rightsizer/guide/installation/)
has every option.

## Examples

### Kubernetes manifests

```console
$ rsz recommend -p k8s train.yaml
k8s://dev/ml/job/train/main [spec.template.spec.containers[main]]  mode recommend  estimator rules-sized@1
                prior    recommended    applied
  memory         16Gi           12Gi       16Gi
  cpu               4              3          4
  expected $0.0657 per run, p_fail 0.000
  held memory: s3_not_met (no ladder; 0 of 0 measured successes fit (need 3))

$ rsz explain -p k8s train.yaml     # distributions, bounds, cost and why it held
```

To size every pod at admission, install the webhook and label a namespace:

```bash
helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
  --set cluster=prod --set history.postgres.url="$PG_URL"
kubectl label ns ml rightsizer.io/enabled=true
```

### Slurm

```bash
rsz recommend -p slurm train.sbatch
```

### Python

```python
import rightsizer as rs

rs.configure(store="file:///tmp/rsz")
ctx = rs.Context(key="train", prior=rs.Resources(cpu=4, memory="16Gi"),
                 inputs=[rs.Input.sized("train.parquet", 1 << 30, "parquet")])
d = rs.recommend(ctx)          # never raises; falls back to the prior
rs.outcome(d, status="succeeded", memory_peak="5Gi", duration_s=1200)
```

### Flyte v2

```python
import flyte
import rightsizer as rs

env = rs.flyte.RightsizedEnvironment(name="train", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def train(n: int) -> int:
    return sum(range(n))
```

Each task call is sized by its parent action and measured in the child. More
examples, covering Ray, plugins and the served models, are in the
[quickstart](https://unionai-oss.github.io/rightsizer/guide/quickstart/).

## More

- [Docs](https://unionai-oss.github.io/rightsizer/): concepts, a guide per
  platform, and the CLI, SDK and protocol references.
- [Agent skill](skills/rightsizer): `npx skills add unionai-oss/rightsizer`.
- [Development](https://unionai-oss.github.io/rightsizer/development/),
  [architecture](docs/ARCHITECTURE.md), [design specs](docs/spec/SPEC.md) and
  [known limitations](docs/IMPLEMENTATION-NOTES.md#known-limitations--open-items).

rightsizer is pre-1.0. License: Apache-2.0.
