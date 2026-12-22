"""Additional coverage tests for ``rightsizer_runtime`` (run, _aws_boot, measure, record)."""

from __future__ import annotations

import asyncio
import json
import sys
import types
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rightsizer_runtime import _aws_boot
from rightsizer_runtime.env import DECISION_ENV, DecisionEnv
from rightsizer_runtime.measure import MeasurementScope, _Nvml
from rightsizer_runtime.record import FsspecBackend
from rightsizer_runtime.run import _parse_args, main as run_main, run_command
from rightsizer_runtime.wire import Mode, Requests, ResourceSpec, RunStatus, new_ulid


def test_run_command_with_rightsizer_decision_env_records_requested(tmp_path):
    """Regression: run_command previously accessed decision.applied/origin_prior (AttributeError)."""
    did = new_ulid()
    spec = ResourceSpec(requests=Requests(cpu=2000, memory=4 * (1 << 30)))
    denv = DecisionEnv(
        decision_id=did,
        key="aws://111/role/training/my-job",
        mode=Mode.ENFORCE,
        requested=spec,
        measured=True,
    )
    store = tmp_path / "run_store"
    store.mkdir()
    env = {
        DECISION_ENV: denv.to_json(),
        "RIGHTSIZER__HISTORY__URI": f"file://{store}",
        "CUSTOM_CHILD_VAR": "hello-child",
    }
    rc, rec = run_command(
        [sys.executable, "-c", "import os, sys; assert os.environ.get('CUSTOM_CHILD_VAR') == 'hello-child'; sys.exit(0)"],
        interval_s=0.05,
        environ=env,
    )
    assert rc == 0
    assert rec is not None
    assert rec.decision_id == did
    assert rec.key == "aws://111/role/training/my-job"
    assert rec.requested is not None
    assert rec.requested.requests.cpu == 2000
    assert rec.requested.requests.memory == 4 * (1 << 30)
    assert rec.status is RunStatus.SUCCEEDED
    assert rec.source.kind == "self_report"
    shards = list(store.rglob("*.json"))
    assert len(shards) == 1


def test_run_command_keeps_self_report_source_even_with_cgroup_measurement(tmp_path):
    """Regression: on Linux cgroup hosts, rightsizer.run is still a self_report wrapper (managed-ml.md §0.4)."""
    from rightsizer_runtime.measure import MeasurementResult
    from rightsizer_runtime.wire import Censor, Measurement, utcnow

    fake_res = MeasurementResult(
        started_at=utcnow(),
        duration_s=0.1,
        attribution="container",
        memory_source="cgroup_v2",
        cpu_source="cgroup",
        memory_peak=Measurement(value=float(64 * (1 << 20)), censor=Censor.EXACT),
    )
    assert fake_res.from_cgroup is True
    store = tmp_path / "cg_store"
    store.mkdir()
    with patch.object(MeasurementScope, "start", return_value=None), patch.object(
        MeasurementScope, "stop", return_value=fake_res
    ):
        rc, rec = run_command(
            [sys.executable, "-c", "pass"],
            key="gcp://proj/sa/custom-job/train",
            store=f"file://{store}",
        )
    assert rc == 0
    assert rec is not None
    assert rec.source.kind == "self_report"


def test_run_command_mode_off_skips_recording(tmp_path):
    did = new_ulid()
    denv = DecisionEnv(decision_id=did, key="gcp://p/u/custom-job/j", mode=Mode.OFF)
    store = tmp_path / "off_store"
    store.mkdir()
    rc, rec = run_command(
        [sys.executable, "-c", "pass"],
        environ={DECISION_ENV: denv.to_json(), "RIGHTSIZER__HISTORY__URI": f"file://{store}"},
    )
    assert rc == 0
    assert rec is None
    assert list(store.rglob("*.json")) == []


def test_run_parse_args_and_main(tmp_path):
    opts, cmd = _parse_args(
        ["--key", "aws://a/r/batch/j", "--store", f"file://{tmp_path}", "--interval", "0.1",
         "--invocation", "inv-9", "--attempt", "2", "--attribution", "process", "--", sys.executable, "-c", "pass"]
    )
    assert opts["key"] == "aws://a/r/batch/j"
    assert opts["interval_s"] == pytest.approx(0.1)
    assert opts["invocation"] == "inv-9"
    assert opts["attempt"] == 2
    assert opts["attribution"] == "process"
    assert cmd[0] == sys.executable

    rc = run_main(["--key", "aws://a/r/batch/j", "--store", f"file://{tmp_path}", "--", sys.executable, "-c", "pass"])
    assert rc == 0


def test_aws_boot_install_autoload_and_s1(monkeypatch):
    called = []
    fake_aws = types.ModuleType("rightsizer.aws")
    fake_aws.install = lambda: called.append("installed")
    fake_pkg = types.ModuleType("rightsizer")
    fake_pkg.aws = fake_aws

    monkeypatch.setitem(sys.modules, "rightsizer", fake_pkg)
    monkeypatch.setitem(sys.modules, "rightsizer.aws", fake_aws)

    # Enabled via RIGHTSIZER_AWS_INSTALL=1
    monkeypatch.setenv("RIGHTSIZER_AWS_INSTALL", "1")
    monkeypatch.delenv("RIGHTSIZER_AWS_AUTOLOAD", raising=False)
    _aws_boot.maybe_install()
    assert called == ["installed"]

    # Legacy RIGHTSIZER_AWS_AUTOLOAD=1
    called.clear()
    monkeypatch.delenv("RIGHTSIZER_AWS_INSTALL", raising=False)
    monkeypatch.setenv("RIGHTSIZER_AWS_AUTOLOAD", "1")
    assert _aws_boot.maybe_install() is True
    assert called == ["installed"]

    # S1: runtime errors inside install() are suppressed.
    fake_aws.install = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
    _aws_boot.maybe_install()

    # Control flow (KeyboardInterrupt) is NOT swallowed.
    fake_aws.install = lambda: (_ for _ in ()).throw(KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        _aws_boot.maybe_install()


def test_nvml_filter_visible_cuda_visible_devices(monkeypatch):
    class FakeNv:
        def nvmlDeviceGetUUID(self, h):
            return f"GPU-{h}".encode()

    handles = ["aaa", "bbb", "ccc"]
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    assert _Nvml._filter_visible(FakeNv(), handles) == handles

    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "all")
    assert _Nvml._filter_visible(FakeNv(), handles) == handles

    # Empty string / NoDevFiles / -1 hide ALL GPUs per CUDA semantics!
    for empty_val in ("", "   ", "NoDevFiles", "none", "-1"):
        monkeypatch.setenv("CUDA_VISIBLE_DEVICES", empty_val)
        assert _Nvml._filter_visible(FakeNv(), handles) == []

    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1,GPU-ccc")
    assert _Nvml._filter_visible(FakeNv(), handles) == ["bbb", "ccc"]


def test_nvml_per_process_sampling_and_async_scope(monkeypatch):
    import os

    pid = os.getpid()

    class FakeNv:
        def nvmlInit(self):
            pass

        def nvmlShutdown(self):
            pass

        def nvmlDeviceGetCount(self):
            return 1

        def nvmlDeviceGetHandleByIndex(self, idx):
            return f"dev-{idx}"

        def nvmlDeviceGetUUID(self, h):
            return "GPU-0000"

        def nvmlDeviceGetMemoryInfo(self, h):
            return SimpleNamespace(total=16 * (1 << 30), used=8 * (1 << 30))

        def nvmlDeviceGetComputeRunningProcesses(self, h):
            return [SimpleNamespace(pid=pid, usedGpuMemory=2 * (1 << 30)), SimpleNamespace(pid=pid + 999, usedGpuMemory=5 * (1 << 30))]

        def nvmlDeviceGetUtilizationRates(self, h):
            return SimpleNamespace(gpu=45)

    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    nvml = _Nvml.open(module=FakeNv(), per_process=True)
    assert nvml is not None
    used, util = nvml.sample()
    assert used == [2 * (1 << 30)]
    assert util == [0.45]

    async def _run_async():
        async with MeasurementScope(interval_s=0.05) as scope:
            await asyncio.sleep(0.02)
        assert scope.result is not None
        assert scope.result.duration_s >= 0.0

    asyncio.run(_run_async())


def test_fsspec_backend_missing_gives_install_hint():
    with patch.dict(sys.modules, {"fsspec": None}):
        with pytest.raises(ImportError, match=r"pip install 'rightsizer\[fsspec\]'"):
            FsspecBackend("s3://bucket/prefix")
