# Orchestrators (Metaflow & Apache Airflow)

`rightsizer` integrates with **Metaflow** (`@rightsize` step decorator +
`metaflow-rightsizer` namespace extension) and **Apache Airflow**
(`pod_mutation_hook` + `RightsizerTaskListener` plugin). Details:
[the orchestrators spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/orchestrators.md).

## Metaflow

### Install

```bash
uv add 'rightsizer[metaflow]' metaflow-rightsizer
# or: pip install 'rightsizer[metaflow]' metaflow-rightsizer
```

Installing the separate `metaflow-rightsizer` namespace package registers
`@rightsize` as a first-class Metaflow step decorator (usable both explicitly
as `@rightsize` and globally via `METAFLOW_DEFAULT_DECOSPECS=rightsize`).

### Configuration

```toml
[metaflow]
namespace = "prod"
backend = "kubernetes"            # kubernetes | batch
decide_budget_ms = 500
```

Per-step sampler options (`sampler=True`, `sampler_interval_s=0.5`,
`reconcile=False`) are passed on the `@rightsize(...)` decorator or via
`METAFLOW_DEFAULT_DECOSPECS`.

### Usage

```python
from metaflow import FlowSpec, kubernetes, resources, retry, step
from rightsizer.metaflow import rightsize

class TrainFlow(FlowSpec):
    @rightsize(namespace="prod")
    @retry(times=2)
    @resources(cpu=8, memory=32768)
    @kubernetes(qos="Guaranteed")
    @step
    def train(self):
        ...
```

Key guarantees:

- **Snapshot & restore per attempt:** `step_init` snapshots `@resources`,
  `@kubernetes`, and `@batch` attributes and restores them at the start of
  every `runtime_step_cli` call, so an S1 fallback on retry attempt 2 never
  inherits attempt 1's reduced size.
- **Decorator-order independence:** Decided CPU and memory are written into
  `@resources`, the compute decorator (`@kubernetes` / `@batch`), and
  `cli_args.command_options`.
- **Downstream coordination:** Sets `RIGHTSIZER_DECIDED`,
  `RIGHTSIZER_DECISION`, and `RIGHTSIZER_ATTEMPT` in `cli_args.env` plus the
  `rightsizer.io/decision-id` annotation on `@kubernetes` so AWS botocore hooks
  and K8s webhooks never double-size.
- **Platform rules:** Metaflow defaults (`cpu=1`, `memory=4096`) are marked in
  `Prior.defaulted`; `@kubernetes(qos="Burstable")` sets
  `memory_enforced = False`; `@batch(use_tmpfs=True)` without `tmpfs_size`
  holds memory reductions; deploy-time compiles (`argo-workflows create`,
  `step-functions create`, `airflow create`) apply increases only unless
  `reconcile=True` (`rsz metaflow reconcile`).
- **In-task measurement:** `task_pre_step` / `task_finished` sample process RSS
  at `sampler_interval_s` and persist `RunRecord`s to `RIGHTSIZER__HISTORY__URI`
  (or a configured sink) without failing user steps.

## Apache Airflow

### Install

```bash
uv add 'rightsizer[airflow]'      # or: pip install 'rightsizer[airflow]'
```

### Configuration

```toml
[airflow]
deployment = "prod"
decide_budget_ms = 500            # wallclock S1 guard (default 500 ms)
```

Wire `pod_mutation_hook` in `airflow_local_settings.py`:

```python
from rightsizer.airflow import pod_mutation_hook  # noqa: F401
```

`RightsizerAirflowPlugin` is discovered automatically via the `airflow.plugins`
entry point (`rightsizer`).

### How it works

- **Fail-open pod mutation (S1):** Airflow's `pod_mutation_hook` is
  fail-closed by default, so `rightsizer.airflow.pod_mutation_hook` wraps all
  work in an exception guard and a `decide_budget_ms` (500 ms) deadline. Any
  error or timeout returns the pod untouched.
- **Retry ladders on workers, never on scheduler pods:**
  `RightsizerTaskListener` sets `AttemptContext` (`try_number`,
  `max_tries + 1`) on `on_task_instance_running` and clears it on success or
  failure. Worker-side `KubernetesPodOperator`, `SageMakerTrainingOperator`,
  and `BatchOperator` tasks inherit the ladder; scheduler-side
  `KubernetesExecutor` pods have no `AttemptContext` and never claim a ladder.
- **Dynamically mapped tasks:** Tasks with `map_index >= 0` share one cached
  group decision per `(run_id, dag_id, task_id)`.
- **Idempotency:** Stamps `rightsizer.io/decision-id` on pod annotations and
  `RIGHTSIZER_DECISION` in the primary container environment; skips pods that
  already carry the annotation.
