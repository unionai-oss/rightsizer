"""Tests for SkyPilot and dstack launcher integrations (launchers.md §3)."""

from __future__ import annotations

import datetime as _dt
import subprocess
import sys
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from rightsizer import Engine
from rightsizer.dstack import ApplyPolicy, classify_dstack_termination, import_dstack_runs
from rightsizer.skypilot import DECISION_ANNOTATION, DECISION_ENV, Policy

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
                "invocation_id": f"l-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": {"cpu": 16000, "memory": int(prior_mem_gib * GIB)}, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 1.0},
                "cpu_mean": {"value": 1.5, "censor": "exact", "resolution_s": 1.0},
                "duration_s": 180.0,
                "source": {"kind": "importer", "platform": key.split("://")[0]},
                "trust": "verified",
            }
        )
    eng.import_runs(recs)


def test_skypilot_and_dstack_import_stdlib_only():
    """launchers.md §1.1 & §2.1: top-level import must load zero third-party SDKs or _core."""
    code = (
        "import sys\n"
        "import rightsizer.skypilot\n"
        "import rightsizer.dstack\n"
        "for forbidden in ('sky', 'dstack', 'boto3', 'botocore', 'modal', 'metaflow', 'airflow', 'rightsizer._core'):\n"
        "    assert forbidden not in sys.modules, f'unexpectedly imported {forbidden}'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


@dataclass
class FakeSkyResources:
    cpus: Any = "16+"
    memory: Any = "64+"
    cloud: Optional[str] = "kubernetes"
    any_of: List[Any] = field(default_factory=list)
    max_restarts_on_errors: int = 0

    def copy(self, **kwargs):
        d = {"cpus": self.cpus, "memory": self.memory, "cloud": self.cloud, "any_of": list(self.any_of), "max_restarts_on_errors": self.max_restarts_on_errors}
        d.update(kwargs)
        return FakeSkyResources(**d)


@dataclass
class FakeSkyTask:
    name: str
    resources: FakeSkyResources
    envs: Dict[str, str] = field(default_factory=dict)
    num_nodes: int = 1
    run: str = "python train.py"

    def set_resources(self, r):
        self.resources = r


@dataclass
class FakeUserRequest:
    task: FakeSkyTask
    skypilot_config: Dict[str, Any] = field(default_factory=dict)
    at_client_side: bool = False


def test_skypilot_policy_mutation_idempotency_client_side_and_backend_guard(tmp_path):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "sky://prod/alice/train", prior_mem_gib=64, peak_gib=5.0)

    class TestPolicy(Policy):
        engine = eng
        workspace = "prod"
        user = "alice"

    # 1. Client-side -> strictly recommend-only (never mutates task).
    req_client = FakeUserRequest(task=FakeSkyTask(name="train", resources=FakeSkyResources(cpus="16+", memory="64+", cloud="kubernetes")), at_client_side=True)
    res_client = TestPolicy.validate_and_mutate(req_client)
    assert res_client.task.resources.cpus == "16+"
    assert res_client.task.resources.memory == "64+"
    assert DECISION_ENV not in res_client.task.envs

    # 2. Server-side on Kubernetes (has outcome path) -> mutates preserving '+' form + single annotation!
    req_k8s = FakeUserRequest(task=FakeSkyTask(name="train", resources=FakeSkyResources(cpus="16+", memory="64+", cloud="kubernetes")))
    res_k8s = TestPolicy.validate_and_mutate(req_k8s)
    assert str(res_k8s.task.resources.memory).endswith("+")
    assert res_k8s.task.resources.memory != "64+"
    did = res_k8s.task.envs[DECISION_ENV]
    anns = res_k8s.skypilot_config["kubernetes"]["pod_config"]["metadata"]["annotations"]
    from rightsizer_runtime.env import read_decision

    denv = read_decision(res_k8s.task.envs)
    assert denv is not None
    assert anns == {DECISION_ANNOTATION: denv.decision_id}

    # 3. Idempotency: re-running with RIGHTSIZER_DECISION already set is a no-op.
    res_again = TestPolicy.validate_and_mutate(FakeUserRequest(task=res_k8s.task, skypilot_config=res_k8s.skypilot_config))
    assert res_again.task.resources.memory == res_k8s.task.resources.memory
    assert res_again.task.envs[DECISION_ENV] == did

    # 4. Candidate backend without outcome path (e.g. cloud="aws" not in enforce_backends) -> holds reductions.
    req_aws = FakeUserRequest(task=FakeSkyTask(name="train", resources=FakeSkyResources(cpus="16", memory="64", cloud="aws")))
    res_aws = TestPolicy.validate_and_mutate(req_aws)
    assert res_aws.task.resources.memory == "64"

    # 5. S1 guard: broken engine never raises.
    class BrokenPolicy(Policy):
        engine = object()  # has neither decide_json nor recommend

    req_bad = FakeUserRequest(task=FakeSkyTask(name="train", resources=FakeSkyResources(cpus="8+", memory="32+")))
    res_bad = BrokenPolicy.validate_and_mutate(req_bad)
    assert res_bad.task.resources.memory == "32+"


def test_dstack_apply_policy_memo_range_clamp_and_importer(tmp_path):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "dstack://mlproj/bob/eval", prior_mem_gib=64, peak_gib=6.0)

    ceiling_mode = ["enforce"]
    policy = ApplyPolicy(engine=eng, plan_memo_ttl_s=600.0, mode_ceiling_fn=lambda: ceiling_mode[0])

    # Plan call -> mutates min, preserves user max (S4).
    spec1 = {
        "configuration": {
            "type": "task",
            "name": "eval",
            "resources": {"cpu": "16..32", "memory": "64GB..128GB"},
            "commands": ["python eval.py"],
            "env": {},
        }
    }
    out1 = policy.on_run_apply("bob", "mlproj", spec1, now=1000.0)
    did1 = out1["configuration"]["env"]["RIGHTSIZER_DECISION"]
    assert out1["configuration"]["resources"]["memory"].endswith("..128GB")
    assert not out1["configuration"]["resources"]["memory"].startswith("64GB")

    # Second call with same spec within TTL hits memo -> same decision_id,
    # AND re-evaluates mode_ceiling (setting ceiling to "recommend" stops mutation!).
    ceiling_mode[0] = "recommend"
    spec2 = {
        "configuration": {
            "type": "task",
            "name": "eval",
            "resources": {"cpu": "16..32", "memory": "64GB..128GB"},
            "commands": ["python eval.py"],
            "env": {},
        }
    }
    out2 = policy.on_run_apply("bob", "mlproj", spec2, now=1050.0)
    from rightsizer_runtime.env import read_decision

    d1 = read_decision(out1["configuration"]["env"])
    d2 = read_decision(out2["configuration"]["env"])
    assert d1 is not None and d2 is not None and d2.decision_id == d1.decision_id
    assert d2.mode.value == "recommend"
    assert out2["configuration"]["resources"]["memory"] == "64GB..128GB"

    # Ceiling "observe" must also block enforcement (mode rank fix).
    ceiling_mode[0] = "observe"
    spec3 = {
        "configuration": {
            "type": "task",
            "name": "eval",
            "resources": {"cpu": "16..32", "memory": "64GB..128GB"},
            "commands": ["python eval.py"],
            "env": {},
        }
    }
    out3 = policy.on_run_apply("bob", "mlproj", spec3, now=1060.0)
    assert out3["configuration"]["resources"]["memory"] == "64GB..128GB"

    # dstack.Plugin exposes get_apply_policies() for dstack.plugins entry point.
    from rightsizer.dstack import Plugin

    policies = Plugin().get_apply_policies()
    assert len(policies) == 1 and isinstance(policies[0], ApplyPolicy)

    # MB unit preservation in _write_range_min.
    from rightsizer.dstack._plugin import _write_range_min

    assert _write_range_min("8192MB..32768MB", 16.0, 32.0, is_mem=True) == "16384MB..32768MB"

    # Native dstack importer: working_set_bytes @ 10s + exit code -9 / -1 OOM detection.
    assert classify_dstack_termination(status="failed", exit_code=-1, working_set_bytes=15.5 * GIB, requested_mem_bytes=16 * GIB) == ("oom_killed", "observed")
    assert classify_dstack_termination(status="failed", exit_code=-9) == ("oom_killed", "inferred")
    recs = import_dstack_runs(
        [
            {
                "id": "job-1",
                "run_name": "eval",
                "status": "done",
                "cpu": 4,
                "memory_gib": 16,
                "memory_working_set_bytes": 6 * GIB,
            }
        ],
        project="mlproj",
        user="bob",
    )
    assert recs[0]["key"] == "dstack://mlproj/bob/eval"
    assert recs[0]["memory_peak"] == {"value": float(6 * GIB), "censor": "exact", "resolution_s": 10.0}
    assert recs[0]["trust"] == "verified"
