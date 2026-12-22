# rightsizer

Size AI workload resource requests (memory, CPU, GPU) before they run. This
package is the typed Python API over rightsizer's native (Rust) core, plus
integrations for Flyte v2, Ray, Vertex AI, Azure ML, Databricks, AWS (SageMaker
AI & Batch), Modal, SkyPilot, dstack, Metaflow, and Apache Airflow, as well as
`rightsizer serve` for the RightSize Bench models.

```bash
uv add rightsizer                  # core API (+ SkyPilot & dstack)
uv add 'rightsizer[flyte]'         # Flyte v2
uv add 'rightsizer[ray]'           # Ray
uv add 'rightsizer[vertex]'        # Vertex AI (or 'rightsizer[gcp]')
uv add 'rightsizer[azureml]'       # Azure ML
uv add 'rightsizer[databricks]'    # Databricks
uv add 'rightsizer[aws]'           # AWS SageMaker & AWS Batch
uv add 'rightsizer[modal]'         # Modal
uv add 'rightsizer[metaflow]'      # Metaflow (+ metaflow-rightsizer extension)
uv add 'rightsizer[airflow]'       # Apache Airflow
uvx rightsizer --version           # run the CLI without installing
```

`import rightsizer` imports none of Flyte, Ray, Modal, Metaflow, Airflow, or
the cloud SDKs eagerly. The `rsz` binary (Kubernetes, Slurm, Vertex AI, Azure
ML, Databricks, AWS SageMaker & Batch, SkyPilot, dstack, plugins) is a separate
package: `uv tool install rightsizer-cli`,
`brew install unionai-oss/tap/rightsizer`, or `pip install 'rightsizer[cli]'`
to put it in the same environment.

Docs: <https://unionai-oss.github.io/rightsizer/> ·
source: <https://github.com/unionai-oss/rightsizer>
