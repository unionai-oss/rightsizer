"""Comprehensive unit tests for Modal, SkyPilot, dstack, Metaflow, and Airflow integrations."""

from __future__ import annotations

import asyncio
import datetime as _dt
import json
import sys
import types
from dataclasses import dataclass, field
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rightsizer import Engine
from rightsizer.airflow import (
    DECISION_ANNOTATION as AF_DECISION_ANNOTATION,
    RightsizerAirflowPlugin,
    RightsizerTaskListener,
    clear_mapped_group_cache,
    pod_mutation_hook,
)
from rightsizer.airflow import cli as airflow_cli
from rightsizer.dstack import ApplyPolicy, Plugin, classify_dstack_termination, import_dstack_runs
from rightsizer.dstack import _plugin as dstack_plugin, cli as dstack_cli
from rightsizer.metaflow import RightsizeStepDecorator, cli as metaflow_cli
from rightsizer.modal import (
    VariantTracker,
    format_modal_gpu,
    get_last_import_at,
    import_modal,
    import_modal_runs,
    measure,
    modal_key,
    parse_modal_gpu,
    set_last_import_at,
    sized,
)
from rightsizer.modal import _measure as modal_measure, cli as modal_cli
from rightsizer.skypilot import Policy, cli as skypilot_cli, format_sky_scalar, parse_sky_scalar
from rightsizer_runtime.env import current_attempt, set_attempt_context

GIB = 1 << 30
MIB = 1 << 20


def _make_engine(tmp_path, *, mode: str = "enforce") -> Engine:
    return Engine(
        {
            "history": {"uri": f"file://{tmp_path / 'store'}", "durable": True, "shared": True},
            "policy": {"mode": mode},
        }
    )


def _seed(eng: Engine, key: str, prior_mem_gib: float, peak_gib: float, n: int = 8) -> None:
    now = _dt.datetime.now(tz=_dt.timezone.utc)
    eng.import_runs(
        [
            {
                "v": 1,
                "key": key,
                "invocation_id": f"s-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": {"cpu": 16000, "memory": int(prior_mem_gib * GIB)}, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 0.5},
                "cpu_mean": {"value": 1.0, "censor": "exact", "resolution_s": 0.5},
                "duration_s": 60.0,
                "source": {"kind": "importer", "platform": key.split("://")[0]},
                "trust": "verified",
            }
            for i in range(n)
        ]
    )


# ── Modal ────────────────────────────────────────────────────────────────


def test_modal_gpu_parsing_variants_and_aio_generators(tmp_path):
    assert parse_modal_gpu("A10") == ("A10G-24G", 1, False)
    assert parse_modal_gpu("H100!") == ("H100-80G", 1, False)
    assert parse_modal_gpu("H100!:4") == ("H100-80G", 4, False)
    assert parse_modal_gpu(["H100", "A100-80GB"]) == ("H100-80G", 1, True)
    assert parse_modal_gpu(None) == (None, 0, False)
    assert parse_modal_gpu(False) == (None, 0, False)
    assert parse_modal_gpu([]) == (None, 0, False)

    class A100:
        count = 2
        size = "80GB"

    assert parse_modal_gpu(A100()) == ("A100-80G", 2, False)
    assert format_modal_gpu("A100-80G", 2) == "A100-80GB:2"

    # VariantTracker expiry, clear, and uncovered return None.
    vt = VariantTracker(max_variants=1, window_s=100.0)
    assert vt.select("k", (1.0, 1024, None), now=1000) == (1.0, 1024, None)
    # Candidate larger than existing variant when at cap -> None (fallback to prior).
    assert vt.select("k", (2.0, 2048, None), now=1050) is None
    # After window expiry -> accepted!
    assert vt.select("k", (2.0, 2048, None), now=1200) == (2.0, 2048, None)
    vt.clear()
    assert vt.count("k", now=1200) == 0

    # Full method proxy including async generators (map.aio, starmap.aio, remote_gen.aio) & Cls __call__.
    class AsyncMethod:
        def __init__(self, fn, aio_fn):
            self._fn = fn
            self.aio = aio_fn

        def __call__(self, *a, **kw):
            return self._fn(*a, **kw)

    class FakeModal1xFn:
        def __init__(self, **spec):
            self.name = "gen_fn"
            self.app = SimpleNamespace(name="demo")
            self._spec = SimpleNamespace(**spec)
            self.opts_log = []
            self.remote = AsyncMethod(lambda x: x + 1, self._remote_aio)
            self.map = AsyncMethod(lambda xs: [x + 1 for x in xs], self._map_aio)
            self.starmap = AsyncMethod(lambda xs: [a + b for a, b in xs], self._starmap_aio)
            self.spawn = AsyncMethod(lambda x: f"call-{x}", self._spawn_aio)
            self.remote_gen = AsyncMethod(lambda n: iter(range(n)), self._gen_aio)

        async def _remote_aio(self, x):
            return x + 1

        async def _spawn_aio(self, x):
            return f"call-{x}"

        async def _map_aio(self, xs):
            for x in xs:
                yield x + 1

        async def _starmap_aio(self, xs):
            for a, b in xs:
                yield a + b

        async def _gen_aio(self, n):
            for i in range(n):
                yield i

        def local(self, x):
            return x * 10

        def __call__(self, *args):
            return ("cls_instance", args)

        def with_options(self, **kw):
            self.opts_log.append(kw)
            return self

    eng = _make_engine(tmp_path)
    _seed(eng, modal_key("ws", "main", "demo", "gen_fn"), prior_mem_gib=32, peak_gib=2.0)

    fn = FakeModal1xFn(cpu=(8.0, 16.0), memory=32768, gpu=None, max_inputs=1, is_batched=False)
    p = sized(fn, engine=eng, workspace="ws", environment="main", variant_tracker=VariantTracker(4), last_import_at=_dt.datetime.now(tz=_dt.timezone.utc))
    assert p.local(3) == 30
    assert p("init-arg") == ("cls_instance", ("init-arg",))
    assert p.spawn(5) == "call-5"
    assert list(p.starmap([(1, 2), (3, 4)])) == [3, 7]
    assert list(p.remote_gen(3)) == [0, 1, 2]
    p2 = p.with_options(timeout=60)
    assert isinstance(p2, type(p))

    async def _run_async():
        assert await p.remote.aio(10) == 11
        assert await p.spawn.aio(7) == "call-7"
        assert [v async for v in p.map.aio([1, 2, 3])] == [2, 3, 4]
        assert [v async for v in p.starmap.aio([(2, 3)])] == [5]
        assert [v async for v in p.remote_gen.aio(3)] == [0, 1, 2]

    asyncio.run(_run_async())

    # Tuple CPU form preserved.
    assert any(isinstance(o.get("cpu"), tuple) for o in fn.opts_log)

    # max_inputs > 1 (Modal 1.x @modal.concurrent) passes through unchanged.
    fn_conc = FakeModal1xFn(cpu=8.0, memory=32768, gpu=None, max_inputs=8, is_batched=False)
    sized(fn_conc, engine=eng, workspace="ws").remote(1)
    assert fn_conc.opts_log == []


def test_modal_measure_exceptions_nvml_importer_and_cli(tmp_path):
    emitted = []

    @measure
    def bare_fn(x):
        return x + 1

    assert bare_fn(1) == 2

    @measure(workspace="w", environment="main", app_name="a", interval_s=0.05, sink=emitted.append)
    def oom_fn():
        raise MemoryError("cpu oom")

    with pytest.raises(MemoryError):
        oom_fn()
    assert emitted[-1]["status"] == "oom_killed"

    @measure(workspace="w", environment="main", app_name="a", interval_s=0.05, sink=emitted.append)
    def cpu_oom_str():
        raise RuntimeError("OutOfMemoryError in host allocator")

    with pytest.raises(RuntimeError):
        cpu_oom_str()
    assert emitted[-1]["status"] == "oom_killed"

    @measure(workspace="w", environment="main", app_name="a", interval_s=0.05, sink=emitted.append)
    def gpu_oom_str():
        raise RuntimeError("CUDA out of memory")

    with pytest.raises(RuntimeError):
        gpu_oom_str()
    assert emitted[-1]["status"] == "gpu_oom"

    @measure(workspace="w", environment="main", app_name="a", interval_s=0.05, sink=emitted.append)
    async def cancelled_fn():
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(cancelled_fn())
    assert emitted[-1]["status"] == "unknown"

    # Mocked pynvml sampling.
    fake_nv = types.ModuleType("pynvml")
    fake_nv.nvmlInit = lambda: None
    fake_nv.nvmlDeviceGetCount = lambda: 1
    fake_nv.nvmlDeviceGetHandleByIndex = lambda i: f"h{i}"
    fake_nv.nvmlDeviceGetMemoryInfo = lambda h: SimpleNamespace(used=4 * GIB)
    with patch.dict(sys.modules, {"pynvml": fake_nv}):
        modal_measure._NVML_READY = None
        modal_measure._NVML_MOD = None
        assert modal_measure._current_nvml_vram_bytes() == 4 * GIB
        modal_measure._NVML_READY = None
        modal_measure._NVML_MOD = None

    # Importer handles empty cpu/memory lists & all statuses + import_modal + CLI.
    set_last_import_at(None)
    recs = import_modal_runs(
        [
            {"app": "a", "function": "f", "cpu": [], "memory": [], "status": "timeout"},
            {"app": "a", "function": "f", "cpu": (2.0, 4.0), "memory": (1024, 2048), "status": "failed", "reason": "CUDA out of memory"},
            {"app": "a", "function": "f", "status": "failed", "reason": "preempted"},
        ]
    )
    assert [r["status"] for r in recs] == ["timeout", "gpu_oom", "preempted"]
    assert get_last_import_at() is not None

    eng = _make_engine(tmp_path)
    summary = import_modal([{"app": "a", "function": "f", "status": "succeeded"}], engine=eng)
    assert summary["inserted"] == 1

    fjson = tmp_path / "modal.json"
    fjson.write_text(json.dumps({"runs": [{"app": "a", "function": "f", "status": "succeeded"}]}), encoding="utf-8")
    assert modal_cli.main(["grid"]) == 0
    assert modal_cli.main(["import", "--from-json", str(fjson), "--store", f"file://{tmp_path / 'mstore'}"]) == 0


# ── SkyPilot ─────────────────────────────────────────────────────────────


def test_skypilot_helpers_infra_user_holds_and_cli(tmp_path, capsys):
    assert parse_sky_scalar("8+") == (8.0, True)
    assert parse_sky_scalar("2.5") == (2.5, False)
    assert parse_sky_scalar(True) == (None, False)
    assert parse_sky_scalar(-1) == (None, False)
    assert parse_sky_scalar("bad") == (None, False)
    assert format_sky_scalar(4.0, True) == "4+"
    assert format_sky_scalar(2.5, False) == 2.5

    eng = _make_engine(tmp_path)
    _seed(eng, "sky://prod/alice/train", prior_mem_gib=64, peak_gib=5.0)

    class SkyCfg:
        def __init__(self):
            self.data = {}

        def get_nested(self, keys, default_value=None):
            cur = self.data
            for k in keys:
                cur = cur.get(k, {}) if isinstance(cur, dict) else {}
            return cur or default_value

        def set_nested(self, keys, val):
            cur = self.data
            for k in keys[:-1]:
                cur = cur.setdefault(k, {})
            cur[keys[-1]] = val

    class P(Policy):
        engine = eng
        workspace = "prod"

    class _FakeRes:
        def __init__(self, cpus="16+", memory="64+", cloud=None, infra=None, accelerators=None):
            self.cpus = cpus
            self.memory = memory
            self.cloud = cloud
            self.infra = infra
            self.accelerators = accelerators
            self.any_of = None
            self.ordered = None
            self.max_restarts_on_errors = 0

        def copy(self, **kw):
            return _FakeRes(
                cpus=kw.get("cpus", self.cpus),
                memory=kw.get("memory", self.memory),
                cloud=self.cloud,
                infra=self.infra,
                accelerators=self.accelerators,
            )

    # SkyPilot 0.9+ InfraInfo object & User object + get_nested/set_nested config.
    res_obj = _FakeRes(
        cpus="16+",
        memory="64+",
        infra=SimpleNamespace(cloud="kubernetes"),
        accelerators={"H100": 1},
    )
    task = SimpleNamespace(
        name="train",
        resources={res_obj},
        envs={},
        num_nodes=1,
        setup="",
        run="python train.py",
        set_resources=lambda r: setattr(task, "resources", r),
        update_envs=lambda d: task.envs.update(d),
    )
    cfg = SkyCfg()
    req = SimpleNamespace(task=task, skypilot_config=cfg, at_client_side=False, user=SimpleNamespace(name="alice"))
    out = P.validate_and_mutate(req)
    assert "RIGHTSIZER_DECISION" in out.task.envs
    assert "rightsizer.io/decision-id" in cfg.data["kubernetes"]["pod_config"]["metadata"]["annotations"]

    # Multi-node distributed & multi-candidate resources are held.
    res_multi = SimpleNamespace(cpus="16+", memory="64+", cloud="kubernetes", accelerators=["H100", "A100"], any_of=[object()], ordered=None, max_restarts_on_errors=0)
    task_dist = SimpleNamespace(name=None, resources=res_multi, envs={}, num_nodes=4, setup="pip install x", run="torchrun train.py")
    out_dist = P.validate_and_mutate(SimpleNamespace(task=task_dist, skypilot_config={}, at_client_side=False, user="alice"))
    assert out_dist.task.resources.memory == "64+"

    # CLI subcommands.
    assert skypilot_cli.main(["catalog"]) == 0
    assert skypilot_cli.main(["config-snippet"]) == 0
    assert "rightsizer.skypilot.Policy" in capsys.readouterr().out
    assert skypilot_cli.main(["import", "--since", "7d"]) == 0


# ── dstack ───────────────────────────────────────────────────────────────


def test_dstack_ranges_gpus_replicas_breakers_and_cli(tmp_path):
    assert dstack_plugin._read_range("4..") == (4.0, None, True)
    assert dstack_plugin._read_range("..16GB") == (None, 16.0, True)
    assert dstack_plugin._read_range("1TB..2TB") == (1024.0, 2048.0, True)
    assert dstack_plugin._read_range({"min": 4, "max": 16}) == (4.0, 16.0, True)
    assert dstack_plugin._read_range(SimpleNamespace(min=8, max=32)) == (8.0, 32.0, True)
    assert dstack_plugin._write_range_min("4..16", 32.0, 16.0) == "16..16"
    assert dstack_plugin._write_range_min("512MB", 0.5, None, is_mem=True) == "512MB"

    assert dstack_plugin._parse_dstack_gpu(2) == ({"accel": "unknown-gpu", "count": 2}, False)
    assert dstack_plugin._parse_dstack_gpu("A100:80GB:1..4") == ({"accel": "A100-80G", "count": 1}, True)
    assert dstack_plugin._parse_dstack_gpu({"name": ["A100", "H100"], "count": {"min": 1, "max": 2}}) == ({"accel": "A100-40G", "count": 1}, True)

    # Replicated service (replicas > 1) and multi-node held.
    eng = _make_engine(tmp_path)
    _seed(eng, "dstack://p/u/svc", prior_mem_gib=32, peak_gib=2.0)
    pol = ApplyPolicy(engine=eng)
    svc_spec = {"configuration": {"type": "service", "name": "svc", "replicas": "1..4", "resources": {"cpu": "8..16", "memory": "32GB..64GB"}, "env": []}}
    out_svc = pol.on_run_apply("u", "p", svc_spec)
    assert out_svc["configuration"]["resources"]["memory"] == "32GB..64GB"

    # Idempotency with list env.
    assert pol.on_run_apply("u", "p", out_svc) == out_svc

    # Importer termination variants & GPU parsing.
    assert classify_dstack_termination(status="failed", termination_reason="CUDA out of memory") == ("gpu_oom", "observed")
    assert classify_dstack_termination(status="failed", termination_reason="max_duration timeout") == ("timeout", "observed")
    assert classify_dstack_termination(status="failed", termination_reason="spot preempted") == ("preempted", "observed")
    assert classify_dstack_termination(status="aborted") == ("unknown", "inferred")
    recs = import_dstack_runs([{"id": "j1", "run_name": "g", "status": "done", "cpu": 4, "memory_gib": 16, "gpu": "H100:1", "gpu_memory_peak_bytes": 10 * GIB}])
    assert recs[0]["requested"]["requests"]["gpu"] == {"accel": "H100-80G", "count": 1}

    # CLI subcommands.
    assert dstack_cli.main(["catalog"]) == 0
    fjson = tmp_path / "dstack.json"
    fjson.write_text(json.dumps([{"id": "j1", "run_name": "g", "status": "done"}]), encoding="utf-8")
    assert dstack_cli.main(["import", "--from-json", str(fjson), "--store", f"file://{tmp_path / 'dstore'}"]) == 0


# ── Metaflow ─────────────────────────────────────────────────────────────


def test_metaflow_burstable_shm_local_distributed_reconcile_and_cli(tmp_path):
    eng = _make_engine(tmp_path)
    _seed(eng, "metaflow://prod/F/s", prior_mem_gib=32, peak_gib=2.0)
    flow = SimpleNamespace(name="F")

    # Local backend must NOT write cpu/memory into cli_args.command_options.
    res_d = SimpleNamespace(name="resources", attributes={"cpu": 8, "memory": 32768}, defaults={"cpu": 1, "memory": 4096})
    deco_local = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    deco_local.step_init(flow, None, "s", [res_d, deco_local])
    cli_local = SimpleNamespace(command_options={}, env={}, commands=["step"])
    deco_local.runtime_step_cli(cli_local, 0, 0)
    assert "cpu" not in cli_local.command_options and "memory" not in cli_local.command_options

    # @kubernetes(qos="Burstable") + reconcile=True on argo-workflows create.
    k8s_d = SimpleNamespace(name="kubernetes", attributes={"cpu": 8, "memory": 32768, "qos": "Burstable"}, defaults={"cpu": 1, "memory": 4096})
    deco_k = RightsizeStepDecorator(attributes={"namespace": "prod", "reconcile": True}, engine=eng)
    deco_k.step_init(flow, None, "s", [k8s_d, deco_k])
    cli_k = SimpleNamespace(command_options={}, env={}, commands=["argo-workflows", "create"])
    deco_k.runtime_step_cli(cli_k, 0, 1)
    assert k8s_d.attributes["memory"] < 32768
    assert cli_k.command_options["memory"] == k8s_d.attributes["memory"]

    # @batch(shared_memory=8192) enforces memory floor > 8192 MiB.
    batch_d = SimpleNamespace(name="batch", attributes={"cpu": 8, "memory": 32768, "shared_memory": 8192}, defaults={})
    deco_b = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    deco_b.step_init(flow, None, "s", [batch_d, deco_b])
    deco_b.runtime_step_cli(SimpleNamespace(command_options={}, env={}, commands=["step"]), 0, 0)
    assert batch_d.attributes["memory"] > 8192

    # Distributed decorator (@torchrun) holds resources.
    dist_d = SimpleNamespace(name="torchrun", attributes={}, defaults={})
    k8s_d2 = SimpleNamespace(name="kubernetes", attributes={"cpu": 8, "memory": 32768}, defaults={})
    deco_dist = RightsizeStepDecorator(attributes={"namespace": "prod"}, engine=eng)
    deco_dist.step_init(flow, None, "s", [k8s_d2, dist_d, deco_dist])
    deco_dist.runtime_step_cli(SimpleNamespace(command_options={}, env={}, commands=["step"]), 0, 0)
    assert k8s_d2.attributes["memory"] == 32768

    # task_pre_step captures run_id/task_id; task_finished accepts max_user_code_retries & persists to store_uri.
    mstore = tmp_path / "mf_store"
    mstore.mkdir()
    with patch.dict("os.environ", {"RIGHTSIZER__HISTORY__URI": f"file://{mstore}"}):
        deco_t = RightsizeStepDecorator(attributes={"namespace": "prod", "sampler": False})
        deco_t.task_pre_step("s", run_id="run-7", task_id="task-9", flow=flow)
        rec = deco_t.task_finished("s", flow=flow, is_task_ok=False, retry_count=1, max_user_code_retries=2)
    assert rec is not None
    assert rec["invocation_id"] == "run-7/task-9"
    assert rec["status"] == "failed" and rec["attempt"] == 2
    assert list(mstore.rglob("*.json"))

    # CLI subcommands.
    assert metaflow_cli.main(["reconcile", "flow.py", "--orchestrator", "step-functions"]) == 0
    mf_json = tmp_path / "mf.json"
    mf_json.write_text(json.dumps([rec]), encoding="utf-8")
    assert metaflow_cli.main(["import", "--from-json", str(mf_json), "--store", f"file://{tmp_path / 'mf_cli_store'}"]) == 0


# ── Apache Airflow (2.8–2.10 AND 3.0+ pluggy compatibility!) ──────────────


def test_airflow_listener_pluggy_compat_airflow2_and_airflow3():
    """Verify RightsizerTaskListener passes strict pluggy validation on BOTH Airflow 2.x and 3.x hookspecs."""
    import pluggy

    # Airflow 3.0+ hookspec (NO `session` parameter; `error` on failed).
    hookspec_v3 = pluggy.HookspecMarker("airflow_v3")
    hookimpl_v3 = pluggy.HookimplMarker("airflow_v3")

    class AirflowV3Spec:
        @hookspec_v3
        def on_task_instance_running(self, previous_state, task_instance): ...

        @hookspec_v3
        def on_task_instance_success(self, previous_state, task_instance): ...

        @hookspec_v3
        def on_task_instance_failed(self, previous_state, task_instance, error): ...

        @hookspec_v3
        def on_task_instance_skipped(self, previous_state, task_instance): ...

    # Airflow 2.8 hookspec (HAS `session` parameter; NO `error` on failed).
    hookspec_v2 = pluggy.HookspecMarker("airflow_v2")
    hookimpl_v2 = pluggy.HookimplMarker("airflow_v2")

    class AirflowV2Spec:
        @hookspec_v2
        def on_task_instance_running(self, previous_state, task_instance, session): ...

        @hookspec_v2
        def on_task_instance_success(self, previous_state, task_instance, session): ...

        @hookspec_v2
        def on_task_instance_failed(self, previous_state, task_instance, session): ...

    # Wrap RightsizerTaskListener's exact unbound functions with both pluggy markers
    # and register in strict PluginManagers!
    import functools

    def _clone_impl(fn, marker, *, optionalhook=False):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            return fn(*args, **kwargs)
        return marker(optionalhook=True)(wrapper) if optionalhook else marker(wrapper)

    for name, spec_cls, impl_marker in (
        ("airflow_v3", AirflowV3Spec, hookimpl_v3),
        ("airflow_v2", AirflowV2Spec, hookimpl_v2),
    ):
        pm = pluggy.PluginManager(name)
        pm.add_hookspecs(spec_cls)

        class BoundPlugin(RightsizerTaskListener):
            on_task_instance_running = _clone_impl(RightsizerTaskListener.on_task_instance_running, impl_marker)
            on_task_instance_success = _clone_impl(RightsizerTaskListener.on_task_instance_success, impl_marker)
            on_task_instance_failed = _clone_impl(RightsizerTaskListener.on_task_instance_failed, impl_marker)
            on_task_instance_skipped = _clone_impl(
                RightsizerTaskListener.on_task_instance_skipped, impl_marker, optionalhook=True
            )

        pm.register(BoundPlugin())
        pm.check_pending()  # Raises pluggy.PluginValidationError if any parameter mismatches!

    # Test failed & skipped cleanup too.
    listener = RightsizerTaskListener()
    ti = SimpleNamespace(try_number=1, max_tries=2, dag_id="d", task_id="t", run_id="r", map_index=0)
    listener.on_task_instance_running("scheduled", ti)
    assert current_attempt() is not None
    listener.on_task_instance_failed("running", ti)
    assert current_attempt() is None
    listener.on_task_instance_running("scheduled", ti)
    listener.on_task_instance_skipped("running", ti)
    assert current_attempt() is None


def test_airflow_pod_hook_objects_burstable_mapped_retry_and_cli(tmp_path):
    clear_mapped_group_cache()
    set_attempt_context(None)
    eng = _make_engine(tmp_path)
    _seed(eng, "airflow://prod/d/t", prior_mem_gib=32, peak_gib=2.5)

    # Duck-typed Kubernetes V1Pod / V1Container / V1ResourceRequirements with Burstable 2x limit ratio.
    @dataclass
    class FakeEnvVar:
        name: str
        value: str

    @dataclass
    class FakeRes:
        requests: dict
        limits: dict

    @dataclass
    class FakeContainer:
        name: str
        resources: FakeRes
        env: list = field(default_factory=list)

    @dataclass
    class FakePod:
        metadata: Any
        spec: Any

    def make_obj_pod(map_index=None):
        labels = {"airflow.apache.org/dag_id": "d", "airflow.apache.org/task_id": "t", "airflow.apache.org/run_id": "r1"}
        if map_index is not None:
            labels["map_index"] = str(map_index)
        return FakePod(
            metadata=SimpleNamespace(name="p", labels=labels, annotations={}),
            spec=SimpleNamespace(
                containers=[
                    FakeContainer(
                        name="base",
                        resources=FakeRes(requests={"cpu": "8", "memory": "32Gi"}, limits={"cpu": "16", "memory": "64Gi"}),
                        env=[FakeEnvVar(name="FOO", value="bar")],
                    )
                ]
            ),
        )

    pod = make_obj_pod()
    pod_mutation_hook(pod, engine=eng, deployment="prod")
    c0 = pod.spec.containers[0]
    assert c0.resources.requests["memory"] != "32Gi"
    assert any(isinstance(e, FakeEnvVar) and e.name == "RIGHTSIZER_DECISION" for e in c0.env)

    # Mapped task attempt 1 vs attempt 2 MUST NOT share attempt 1's cached decision!
    listener = RightsizerTaskListener()
    listener.on_task_instance_running("scheduled", SimpleNamespace(try_number=1, max_tries=2, dag_id="d", task_id="t", run_id="r1", map_index=0))
    mp_a1 = make_obj_pod(map_index=0)
    pod_mutation_hook(mp_a1, engine=eng, deployment="prod")
    did_a1 = mp_a1.metadata.annotations[AF_DECISION_ANNOTATION]

    listener.on_task_instance_running("up_for_retry", SimpleNamespace(try_number=2, max_tries=2, dag_id="d", task_id="t", run_id="r1", map_index=0))
    mp_a2 = make_obj_pod(map_index=0)
    pod_mutation_hook(mp_a2, engine=eng, deployment="prod")
    did_a2 = mp_a2.metadata.annotations[AF_DECISION_ANNOTATION]
    assert did_a2 != did_a1
    listener.on_task_instance_success("running", SimpleNamespace())

    # CLI check & import.
    assert airflow_cli.main(["check"]) == 0
    af_json = tmp_path / "af.json"
    af_json.write_text(
        json.dumps([{"v": 1, "key": "airflow://prod/d/t", "invocation_id": "i1", "attempt": 1, "started_at": "2026-01-01T00:00:00Z", "status": "succeeded", "status_confidence": "observed", "source": {"kind": "importer", "platform": "airflow"}, "trust": "verified"}]),
        encoding="utf-8",
    )
    assert airflow_cli.main(["import", "--from-json", str(af_json), "--store", f"file://{tmp_path / 'af_store'}"]) == 0
