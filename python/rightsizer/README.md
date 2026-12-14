# rightsizer

Size AI workload resource requests (memory, CPU, GPU) before they run. This
package is the typed Python API over rightsizer's native (Rust) core, plus
the Flyte v2 and Ray integrations and `rightsizer serve` for the RightSize
Bench models.

```bash
uv add rightsizer                  # or: pip install rightsizer
uv add 'rightsizer[flyte]'         # Flyte v2
uv add 'rightsizer[ray]'           # Ray
uvx rightsizer --version           # run the CLI without installing
```

`import rightsizer` imports neither Flyte nor Ray. The `rsz` binary
(Kubernetes, Slurm, plugins) is a separate package: `uv tool install
rightsizer-cli`, `brew install unionai-oss/tap/rightsizer`, or
`pip install 'rightsizer[cli]'` to put it in the same environment.

Docs: <https://unionai-oss.github.io/rightsizer/> ·
source: <https://github.com/unionai-oss/rightsizer>
