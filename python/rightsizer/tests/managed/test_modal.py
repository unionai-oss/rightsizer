"""Tests for Modal integration (modal.md §8)."""

from __future__ import annotations

import datetime as _dt
import json

import pytest

from rightsizer import Engine
from rightsizer.modal import (
    VariantTracker,
    import_modal_runs,
    measure,
    modal_key,
    round_coarse_cpu,
    round_coarse_memory_mib,
    sized,
)
from rightsizer.modal import cli as modal_cli

GIB = 1 << 30


class FakeModalFn:
    """Duck-typed Modal Function handle for offline testing."""

    def __init__(self, name="train", app_name="demo", **spec):
        self.name = name
        self.app_name = app_name
        self.spec = dict(spec)
        self.options_log = []
        self.calls = []

    def with_options(self, **kwargs):
        self.options_log.append(dict(kwargs))
        clone = FakeModalFn(name=self.name, app_name=self.app_name, **{**self.spec, **kwargs})
        clone.options_log = self.options_log
        clone.calls = self.calls
        return clone

    def remote(self, *args, **kwargs):
        self.calls.append((self.spec, args, kwargs))
        return {"spec": dict(self.spec), "args": args}

    def map(self, iterable):
        return [self.remote(x) for x in iterable]


def _make_engine(tmp_path) -> Engine:
    return Engine(
        {
            "history": {"uri": f"file://{tmp_path / 'store'}", "durable": True, "shared": True},
            "policy": {"mode": "enforce"},
        }
    )


def _seed_modal_history(eng: Engine, key: str, prior_mem_gib: float, peak_gib: float, *, gpu=None, n: int = 8) -> None:
    now = _dt.datetime.now(tz=_dt.timezone.utc)
    recs = []
    for i in range(n):
        req = {"cpu": 8000, "memory": int(prior_mem_gib * GIB)}
        if gpu:
            req["gpu"] = {"accel": gpu, "count": 1}
        recs.append(
            {
                "v": 1,
                "key": key,
                "invocation_id": f"m-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": req, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 0.5},
                "cpu_mean": {"value": 0.8, "censor": "exact", "resolution_s": 0.5},
                "duration_s": 45.0,
                "source": {"kind": "importer", "platform": "modal"},
                "trust": "verified",
            }
        )
    eng.import_runs(recs)


def test_coarse_grid_and_variant_cap():
    assert round_coarse_cpu(0.3) == 0.5
    assert round_coarse_cpu(3.2) == 4.0
    assert round_coarse_memory_mib(1500) == 2048
    assert round_coarse_memory_mib(5000) == 8192

    tracker = VariantTracker(max_variants=4)
    k = "modal://ws/main/app/fn"
    assert tracker.select(k, (1.0, 2048, None), now=1000) == (1.0, 2048, None)
    assert tracker.select(k, (2.0, 4096, None), now=1001) == (2.0, 4096, None)
    assert tracker.select(k, (4.0, 8192, None), now=1002) == (4.0, 8192, None)
    assert tracker.select(k, (8.0, 16384, None), now=1003) == (8.0, 16384, None)
    # 5th distinct variant snaps UP to smallest covering existing variant!
    assert tracker.select(k, (1.0, 3072, None), now=1004) == (2.0, 4096, None)
    assert tracker.count(k, now=1004) == 4


def test_modal_sized_proxy_forms_gpu_fallback_concurrency_and_lag(tmp_path):
    eng = _make_engine(tmp_path)
    key = modal_key("acme", "main", "demo", "train")
    _seed_modal_history(eng, key, prior_mem_gib=32, peak_gib=2.5)

    # 1. Integer memory form preserved; no forbidden with_options keys passed.
    fn_int = FakeModalFn(name="train", app_name="demo", cpu=8.0, memory=32768)
    proxy = sized(
        fn_int,
        engine=eng,
        workspace="acme",
        environment="main",
        variant_tracker=VariantTracker(max_variants=4),
        last_import_at=_dt.datetime.now(tz=_dt.timezone.utc),
    )
    res = proxy.remote(42)
    assert res["args"] == (42,)
    assert len(fn_int.options_log) == 1
    opts = fn_int.options_log[0]
    assert isinstance(opts["memory"], int)
    assert opts["memory"] < 32768
    assert not (set(opts) & {"ephemeral_disk", "secrets", "volumes"})

    # 2. Tuple (request, limit) memory form preserved.
    fn_tup = FakeModalFn(name="train", app_name="demo", cpu=8.0, memory=(32768, 65536))
    proxy_tup = sized(
        fn_tup,
        engine=eng,
        workspace="acme",
        environment="main",
        variant_tracker=VariantTracker(max_variants=4),
        last_import_at=_dt.datetime.now(tz=_dt.timezone.utc),
    )
    proxy_tup.remote()
    assert isinstance(fn_tup.options_log[0]["memory"], tuple)
    assert fn_tup.options_log[0]["memory"][1] == 65536

    # 3. GPU fallback list held unless allow_fallback_collapse=True; never removes GPU.
    gpu_key = modal_key("acme", "main", "demo", "gpu_fn")
    _seed_modal_history(eng, gpu_key, prior_mem_gib=32, peak_gib=2.5, gpu="H100-80G")
    fn_gpu = FakeModalFn(name="gpu_fn", app_name="demo", cpu=8.0, memory=32768, gpu=["H100", "A100-80GB"])
    p_gpu = sized(
        fn_gpu,
        engine=eng,
        workspace="acme",
        environment="main",
        variant_tracker=VariantTracker(max_variants=4),
        allow_fallback_collapse=False,
        last_import_at=_dt.datetime.now(tz=_dt.timezone.utc),
    )
    p_gpu.remote()
    assert "gpu" not in fn_gpu.options_log[0]

    # 4. Concurrent & batched functions pass through untouched.
    fn_conc = FakeModalFn(name="train", app_name="demo", cpu=8.0, memory=32768, allow_concurrent_inputs=10)
    sized(fn_conc, engine=eng, workspace="acme", environment="main").remote()
    assert fn_conc.options_log == []

    fn_batch = FakeModalFn(name="train", app_name="demo", cpu=8.0, memory=32768, is_batched=True)
    sized(fn_batch, engine=eng, workspace="acme", environment="main").remote()
    assert fn_batch.options_log == []

    # 5. Importer lag > import_max_lag_s holds reductions.
    fn_lag = FakeModalFn(name="train", app_name="demo", cpu=8.0, memory=32768)
    stale_ts = _dt.datetime.now(tz=_dt.timezone.utc) - _dt.timedelta(hours=2)
    sized(
        fn_lag,
        engine=eng,
        workspace="acme",
        environment="main",
        import_max_lag_s=1800.0,
        last_import_at=stale_ts,
        variant_tracker=VariantTracker(max_variants=4),
    ).remote()
    assert fn_lag.options_log == []

    # 6. Unknown / "any" GPU maps to canonical "unknown-gpu" (no WireError).
    from rightsizer.modal._catalog import parse_modal_gpu

    assert parse_modal_gpu("any") == ("unknown-gpu", 1, False)

    # 7. @measure supports async functions and persists valid RunRecords to store_uri.
    import asyncio
    from rightsizer.modal import measure

    store_dir = tmp_path / "measure_store"
    store_dir.mkdir()

    @measure(workspace="acme", environment="main", app_name="demo", interval_s=0.05, store_uri=f"file://{store_dir}")
    async def async_job(x: int) -> int:
        await asyncio.sleep(0.02)
        return x + 1

    assert asyncio.run(async_job(41)) == 42
    shards = list(store_dir.rglob("*.json"))
    assert len(shards) == 1


def test_modal_measure_decorator_and_importer_cli(tmp_path):
    emitted = []

    @measure(workspace="acme", environment="main", app_name="demo", interval_s=0.05, sink=emitted.append)
    def work(x):
        return x * 2

    assert work(21) == 42
    assert len(emitted) == 1
    assert emitted[0]["key"] == "modal://acme/main/demo/work"
    assert emitted[0]["status"] == "succeeded"
    assert emitted[0]["memory_peak"]["value"] > 0
    assert emitted[0]["trust"] == "unverified"
    assert emitted[0]["source"] == {"kind": "self_report"}

    # Importer & CLI.
    recs = import_modal_runs(
        [{"app": "demo", "function": "work", "cpu": 4, "memory_mib": 8192, "status": "failed", "exit_code": 137, "memory_peak_mib": 8100}],
        workspace="acme",
    )
    assert recs[0]["status"] == "oom_killed"
    assert recs[0]["key"] == "modal://acme/main/demo/work"
    assert modal_cli.main(["rates"]) == 0
