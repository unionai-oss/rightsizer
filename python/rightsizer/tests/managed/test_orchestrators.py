"""Tests for Metaflow and Apache Airflow integrations (orchestrators.md §5)."""

from __future__ import annotations

import datetime as _dt
import importlib.util
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List

from rightsizer import Engine
from rightsizer.airflow import (
    DECISION_ANNOTATION as AF_DECISION_ANNOTATION,
    RightsizerAirflowPlugin,
    RightsizerTaskListener,
    clear_mapped_group_cache,
    pod_mutation_hook,
)
from rightsizer.metaflow import (
    DECIDED_ENV,
    DECISION_ANNOTATION as MF_DECISION_ANNOTATION,
    RightsizeStepDecorator,
)
from rightsizer_runtime.env import current_attempt, set_attempt_context

GIB = 1 << 30


def _make_engine(tmp_path) -> Engine:
    return Engine(
        {
            "history": {"uri": f"file://{tmp_path / 'store'}", "durable": True, "shared": True},
            "policy": {"mode": "enforce"},
        }
    )


def _seed_history(eng: Engine, key: str, prior_mem_gib: float, peak_gib: float, n: int = 8) -> None:
    now = _dt.datetime.now(tz=_dt.timezone.utc)
    recs = []
    for i in range(n):
        recs.append(
            {
                "v": 1,
                "key": key,
                "invocation_id": f"o-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": {"cpu": 8000, "memory": int(prior_mem_gib * GIB)}, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 0.5},
                "cpu_mean": {"value": 1.0, "censor": "exact", "resolution_s": 0.5},
                "duration_s": 90.0,
                "source": {"kind": "importer", "platform": key.split("://")[0]},
                "trust": "verified",
            }
        )
    eng.import_runs(recs)


@dataclass
class FakeDeco:
    name: str
    attributes: Dict[str, Any]
    defaults: Dict[str, Any] = field(default_factory=dict)


@dataclass
class FakeCliArgs:
    command_options: Dict[str, Any] = field(default_factory=dict)
    env: Dict[str, str] = field(default_factory=dict)
    commands: List[str] = field(default_factory=lambda: ["step"])


@dataclass
class FakeFlow:
    name: str = "TrainFlow"


def test_metaflow_snapshot_restore_decorator_order_and_guards(tmp_path):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "metaflow://prod/TrainFlow/train", prior_mem_gib=32, peak_gib=2.5)

    res_deco = FakeDeco("resources", {"cpu": 8, "memory": 32768}, defaults={"cpu": 1, "memory": 4096})
    k8s_deco = FakeDeco("kubernetes", {"cpu": 8, "memory": 32768, "qos": "Guaranteed"}, defaults={"cpu": 1, "memory": 4096})

    rs_deco = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    rs_deco.step_init(FakeFlow(), None, "train", [res_deco, k8s_deco, rs_deco])

    # Attempt 1: reduces cpu/memory across @resources, @kubernetes, AND command_options.
    cli1 = FakeCliArgs()
    dec1 = rs_deco.runtime_step_cli(cli1, retry_count=0, max_user_code_retries=2)
    assert dec1 is not None
    assert res_deco.attributes["memory"] < 32768
    assert k8s_deco.attributes["memory"] == res_deco.attributes["memory"]
    assert cli1.command_options["memory"] == res_deco.attributes["memory"]
    assert cli1.env[DECIDED_ENV] == dec1["decision_id"]
    from rightsizer_runtime.env import read_attempt, read_decision

    att = read_attempt(cli1.env)
    assert att is not None and att.attempt == 1 and att.max_attempts == 3
    denv = read_decision(cli1.env)
    assert denv is not None and denv.decision_id == dec1["decision_id"]
    assert k8s_deco.attributes["annotations"][MF_DECISION_ANNOTATION] == dec1["decision_id"]

    # Attempt 2 with S1 engine failure: MUST restore snapshot (32768), NOT keep attempt 1's reduced size!
    rs_deco._engine = object()
    cli2 = FakeCliArgs()
    dec2 = rs_deco.runtime_step_cli(cli2, retry_count=1, max_user_code_retries=2)
    assert dec2 is None
    assert res_deco.attributes["memory"] == 32768
    assert k8s_deco.attributes["memory"] == 32768

    # @batch(use_tmpfs=True) without tmpfs_size holds memory reductions (orchestrators.md §2.2).
    batch_deco = FakeDeco("batch", {"cpu": 8, "memory": 32768, "use_tmpfs": True})
    rs_batch = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    rs_batch.step_init(FakeFlow(), None, "train", [batch_deco, rs_batch])
    rs_batch.runtime_step_cli(FakeCliArgs(), retry_count=0, max_user_code_retries=0)
    assert batch_deco.attributes["memory"] == 32768

    # Deploy-time `argo-workflows create` holds reductions unless reconcile=True (including string "False" from decospecs).
    k8s_deploy = FakeDeco("kubernetes", {"cpu": 8, "memory": 32768})
    rs_dep = RightsizeStepDecorator(attributes={"namespace": "prod", "reconcile": "False"}, engine=eng)
    rs_dep.step_init(FakeFlow(), None, "train", [k8s_deploy, rs_dep])
    rs_dep.runtime_step_cli(FakeCliArgs(commands=["argo-workflows", "create"]), retry_count=0, max_user_code_retries=0)
    assert k8s_deploy.attributes["memory"] == 32768

    # @rightsize and @rightsize(...) callable decoration + GPU vendor normalization.
    from rightsizer.metaflow import rightsize

    @rightsize
    def step_a():
        pass

    @rightsize(namespace="prod")
    def step_b():
        pass

    assert len(step_a.decorators) == 1 and len(step_b.decorators) == 1

    gpu_deco = FakeDeco("kubernetes", {"cpu": 4, "memory": 16384, "gpu": 1, "gpu_vendor": "nvidia"})
    rs_gpu = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    rs_gpu.step_init(FakeFlow(), None, "train_gpu", [gpu_deco, rs_gpu])
    dec_gpu = rs_gpu.runtime_step_cli(FakeCliArgs(), retry_count=0, max_user_code_retries=0)
    assert dec_gpu is not None


def test_metaflow_in_task_sampler_and_extension_package():
    emitted = []
    deco = RightsizeStepDecorator(attributes={"namespace": "prod", "sampler_interval_s": 0.05}, sink=emitted.append)
    deco.task_pre_step("train", flow=FakeFlow())
    time.sleep(0.06)
    rec = deco.task_finished("train", flow=FakeFlow(), is_task_ok=True)
    assert rec is not None and len(emitted) == 1
    assert rec["key"] == "metaflow://prod/TrainFlow/train"
    assert rec["memory_peak"]["value"] > 0

    # Verify metaflow-rightsizer namespace extension descriptor loads cleanly.
    ext_root = Path(__file__).resolve().parents[3] / "metaflow-rightsizer" / "src"
    sys.path.insert(0, str(ext_root))
    try:
        import metaflow_extensions.rightsizer.plugins.mfextinit_rightsizer as mfext

        assert ("rightsize", ".rightsize_decorator.RightsizeStepDecorator") in mfext.STEP_DECORATORS_DESC
    finally:
        sys.path.remove(str(ext_root))


def test_airflow_pod_hook_listener_mapped_group_and_s1(tmp_path):
    clear_mapped_group_cache()
    set_attempt_context(None)
    eng = _make_engine(tmp_path)
    _seed_history(eng, "airflow://prod/ml_dag/train_task", prior_mem_gib=32, peak_gib=2.5)

    def make_pod(*, map_index=None, run_id="run-42", mem="32Gi"):
        labels = {"dag_id": "ml_dag", "task_id": "train_task", "run_id": run_id}
        if map_index is not None:
            labels["map_index"] = str(map_index)
        return {
            "metadata": {"name": "pod-1", "labels": labels, "annotations": {}},
            "spec": {
                "containers": [
                    {
                        "name": "base",
                        "resources": {"requests": {"cpu": "8", "memory": mem}, "limits": {"memory": mem}},
                        "env": [],
                    }
                ]
            },
        }

    # 1. KubernetesExecutor (scheduler-side, no AttemptContext): sizes pod, never claims ladder.
    pod1 = make_pod()
    pod_mutation_hook(pod1, engine=eng, deployment="prod")
    did1 = pod1["metadata"]["annotations"][AF_DECISION_ANNOTATION]
    assert did1
    assert pod1["spec"]["containers"][0]["resources"]["requests"]["memory"] != "32Gi"
    # Idempotent on second call.
    mem_after = pod1["spec"]["containers"][0]["resources"]["requests"]["memory"]
    pod_mutation_hook(pod1, engine=eng, deployment="prod")
    assert pod1["spec"]["containers"][0]["resources"]["requests"]["memory"] == mem_after

    # 2. Dynamically mapped tasks (map_index >= 0) share one group decision per run_id!
    mp0 = make_pod(map_index=0, run_id="mapped-run-1")
    mp1 = make_pod(map_index=1, run_id="mapped-run-1")
    pod_mutation_hook(mp0, engine=eng, deployment="prod")
    pod_mutation_hook(mp1, engine=eng, deployment="prod")
    assert mp0["metadata"]["annotations"][AF_DECISION_ANNOTATION] == mp1["metadata"]["annotations"][AF_DECISION_ANNOTATION]
    assert mp0["spec"]["containers"][0]["resources"]["requests"]["memory"] == mp1["spec"]["containers"][0]["resources"]["requests"]["memory"]

    # 3. Worker listener plugin sets AttemptContext on running and cleans up on finish.
    plugin = RightsizerAirflowPlugin()
    assert plugin.name == "rightsizer"
    listener = RightsizerTaskListener()

    @dataclass
    class FakeTI:
        try_number: int = 2
        max_tries: int = 3
        dag_id: str = "ml_dag"
        task_id: str = "train_task"
        run_id: str = "run-42"

    listener.on_task_instance_running("scheduled", FakeTI(try_number=2, max_tries=3))
    att = current_attempt()
    assert att is not None
    assert att.attempt == 2
    assert att.max_attempts == 4
    assert att.invocation_id.startswith("ml_dag/train_task/run-42/")
    listener.on_task_instance_success("running", FakeTI())
    assert current_attempt() is None

    # 4. S1 guard: broken engine never raises out of fail-closed pod_mutation_hook.
    bad_pod = make_pod()
    pod_mutation_hook(bad_pod, engine=object(), deployment="prod")
    assert bad_pod["spec"]["containers"][0]["resources"]["requests"]["memory"] == "32Gi"
