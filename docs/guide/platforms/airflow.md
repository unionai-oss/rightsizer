# Apache Airflow

`rightsizer` integrates with **Apache Airflow** via `pod_mutation_hook` and the
`RightsizerTaskListener` plugin. Details:
[the orchestrators spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/orchestrators.md).

## Install

```bash
uv add 'rightsizer[airflow]'      # or: pip install 'rightsizer[airflow]'
```

## Configuration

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

## How it works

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
