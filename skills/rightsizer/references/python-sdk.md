# Python SDK reference

```bash
pip install rightsizer                 # core (native _core module + SkyPilot & dstack)
pip install 'rightsizer[flyte]'        # rightsizer.flyte
pip install 'rightsizer[ray]'          # rightsizer.ray
pip install 'rightsizer[vertex]'       # rightsizer.vertex / rightsizer.gcp.vertex (or 'rightsizer[gcp]')
pip install 'rightsizer[azureml]'      # rightsizer.azureml
pip install 'rightsizer[databricks]'   # rightsizer.databricks
pip install 'rightsizer[aws]'          # rightsizer.aws (SageMaker & Batch)
pip install 'rightsizer[modal]'        # rightsizer.modal
pip install 'rightsizer[metaflow]' metaflow-rightsizer   # rightsizer.metaflow + @rightsize extension
pip install 'rightsizer[airflow]'      # rightsizer.airflow
pip install 'rightsizer[serve]'        # rightsizer serve / rightsizer.serve (NumPy, no torch)
pip install 'rightsizer[torch]'        # in-process transformers backend
pip install 'rightsizer[trees]'        # rightsizer models convert
```

`import rightsizer` imports none of Flyte, Ray, Modal, Metaflow, Airflow, torch,
or the cloud SDKs; heavy dependencies are imported lazily where they are used.

## Engine and configuration

```python
import rightsizer as rs

rs.configure(store="file:///tmp/rsz")          # default engine for the module API
rs.configure(config={"history": {"uri": "s3://bucket/rightsizer"},
                   "policy": {"mode": "recommend", "budget_ms": 120000},
                   "estimator": {"chain": ["gbt", "prior"],
                                 "members": {"gbt": {"path": "/etc/rightsizer/trees.json"}}}})

eng = rs.Engine("path/to/rightsizer.toml")     # or None (search order), a dict, a TOML doc
eng.chain()                                     # resolved estimator chain
eng.config_error                                # None unless the config is invalid
```

`store` overrides `history.uri`; `storage_options` passes object-store
credentials explicitly (never through `os.environ`).

## Contexts and decisions

```python
ctx = rs.Context(
    key="k8s://dev/ml/job/etl/main",            # or python://, slurm://, flyte://, ray://, gcp://, azure://, databricks://, aws://, modal://, sky://, dstack://, metaflow://, airflow://
    prior=rs.Resources(cpu=4, memory="16Gi"),   # cores or "500m"; bytes or "16Gi"; gpu="A100-80G:1"
    code=rs.Code.from_source(SRC),              # or from_path / from_digest / from_callable
    inputs=[rs.Input.from_uri("s3://b/x.parquet", format="parquet", bytes=1 << 30),
            rs.Input.sized("y.csv", 40 << 20, "csv"),
            rs.Input.scalar("epochs", 10)],
)

d = rs.recommend(ctx)          # never raises: falls back to the prior (S1)
d.recommended.requests.memory  # bytes (int); .cpu is millicores
d.applied                      # what enforce would apply (== prior in recommend mode)
d.held                         # axes not reduced, with reasons (e.g. s3_not_met)
d.expected_cost, d.p_fail      # cost model outputs
d.advisories, d.explanation    # machine-readable advisories; human-readable lines
d.source                       # which estimator answered (kind/id/version)
d.context                      # the context it was made for (for rs.outcome)
```

Group and async: `rs.arecommend`, `rs.aoutcome`, and `rs.decide_group(ctxs)`
(set `group="…"` on each `rs.Context` to size a group under one policy).

## Outcomes and history

```python
rs.outcome(d, status="succeeded", memory_peak=int(9.8 * 2**30),
           cpu_mean=3.4, cpu_peak_window=3.6, duration_s=900)   # bytes; cores
rs.flush()                             # push buffered records
rs.recommend(ctx)                      # next decision sees the history (after TTLs)
```

Manual outcomes are `self_report` / `unverified`: they inform `history-peak`
but do **not** unlock reductions (S3 needs trusted measured successes).
`rs.build_record(d, ...)` builds a `RunRecord` directly;
`rightsizer_runtime.RunRecordWriter` writes shards from any Python worker
(`pip install 'rightsizer[fsspec]'` for remote stores); and
`python -m rightsizer.run -- CMD` wraps any subprocess with cgroup/RSS/NVML
measurement and self-reporting.

## Platform modules

```python
import rightsizer.flyte as rf
env = rf.RightsizedEnvironment(name="etl", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def child(n: int) -> int: ...

import rightsizer.ray as rr
@rr.remote(num_cpus=1, memory=2 * 2**30, key="etl-chunk")   # sizing + in-task measurement
def f(x): ...
# also: rr.rightsize (decorator on existing ray.remote fns), sized actors, data.map_batches

# Managed ML & AWS wrappers / hooks (S1 fail-open; inject RIGHTSIZER_DECISION)
import rightsizer as rs
rs.gcp.vertex.sized(custom_job, project="acme-ml", self_report=True).run()
rs.azureml.sized(ml_client, self_report=True).jobs.create_or_update(job)
rs.databricks.sized(workspace_client, cloud="aws").jobs.submit(run_name="etl", tasks=[...])
rs.aws.install(account="123456789012", role="ml-role")        # botocore hook (SageMaker & Batch)
rs.aws.sagemaker.run(training_params, wait=True)              # caller-owned OOM ladder
rs.aws.batch.submit(batch_params, wait=True)                  # caller-owned OOM ladder

# Modal, Launchers (SkyPilot & dstack), Orchestrators (Metaflow & Airflow)
sized_fn = rs.modal.sized(modal_fn, workspace="acme")         # + @rs.modal.measure in-container
# SkyPilot ~/.sky/config.yaml:  admin_policy: rightsizer.skypilot.Policy
# dstack server entry point:    dstack.plugins -> rightsizer.dstack:Plugin (ApplyPolicy)
# Metaflow step decorator:      from rightsizer.metaflow import rightsize  (@rightsize)
# Airflow local_settings.py:    from rightsizer.airflow import pod_mutation_hook
```

## Model stack (`rightsizer.models`, `rightsizer.serve`)

```python
from rightsizer.models import load_release        # a Hub repo or a local directory
from rightsizer.models.load import build          # release + backend -> servable estimator

# CLI equivalents:
#   rightsizer serve --model unionai/rightsize-decision-qwen3-1.7b --backend transformers --port 8095
#   rightsizer serve --model ... --backend vllm --launch --port 8095
#   rightsizer serve --model ... --backend openai --backend-url http://host:8000 --samples 8
#   rightsizer models convert unionai/rightsize-trees --out trees.json [--no-gpu]
#   rightsizer models merge|adapter|prompt ...
```

`rightsizer.serve.wrap(fn)` exposes any `ctx -> Estimate` callable as an
Estimator Protocol v1 server (standard library only).
