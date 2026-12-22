"""Regression tests for Flyte, Ray, Models, Serve, and Export bug fixes."""

from __future__ import annotations

import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rightsizer.export import _novelty, _trees
from rightsizer.flyte import _deploy, _env, _resources
from rightsizer.models import chat, prompting
from rightsizer.models.backends.http import JsonClient
from rightsizer.models.backends.launch import Launcher
from rightsizer.models.backends.openai import OpenAIBackend
from rightsizer.models.backends.transformers_backend import _load_pretrained
from rightsizer.serve.errors import Unavailable
from rightsizer.serve.server import Coalescer, EstimatorServer
from rightsizer_runtime.wire import GpuShape, Requests


# ── Flyte regressions ────────────────────────────────────────────────────


def test_flyte_reconcile_skips_already_restored_and_keys_by_full_key(monkeypatch):
    stored: dict[str, bytes] = {}

    class MemStore:
        def get(self, p):
            return stored.get(p)

        def put(self, p, data, **_kw):
            stored[p] = data
            return True

        def list(self, prefix):
            return [(k, None) for k in stored if k.startswith(prefix)]

    store = MemStore()
    # Two tenants with the SAME task name: one already restored, one open.
    rec_done = {"task": "train", "key": "flyte://o/p1/dev/train", "version": "v1", "at": "2026-01-01T00:00:00Z", "restored_at": "2026-01-01T01:00:00Z"}
    rec_open = {"task": "train", "key": "flyte://o/p2/dev/train", "version": "v1", "at": "2026-01-01T00:00:00Z"}
    stored["v1/flyte/deploys/a.json"] = json.dumps(rec_done).encode()
    stored["v1/flyte/deploys/b.json"] = json.dumps(rec_open).encode()

    fake_eng = SimpleNamespace(
        control=lambda: {"mode_ceiling": "recommend"},
        breaker_status=lambda: [],
    )
    deploys = []
    monkeypatch.setattr(_deploy, "acquire_lease", lambda s, h: True)
    monkeypatch.setattr(_deploy._eng, "get_engine", lambda: fake_eng)
    monkeypatch.setattr(_deploy, "deploy", lambda *envs, restore=False: deploys.append((envs, restore)))

    env = SimpleNamespace(tasks={"train": object()})
    out1 = _deploy.reconcile_once([env], holder="h1", store=store)
    assert out1["restored"] == ["train"]
    assert len(deploys) == 1

    # Second round must NOT re-deploy since both records now have restored_at!
    # Update stored b.json path (reconcile_once wrote to canonical deploy record path).
    stored.pop("v1/flyte/deploys/b.json")
    out2 = _deploy.reconcile_once([env], holder="h1", store=store)
    assert out2["restored"] == []
    assert len(deploys) == 1


def test_flyte_has_rightsizer_and_non_gpu_accel_guard():
    img = SimpleNamespace(_layers=[SimpleNamespace(packages=["rightsizer"])])
    assert _env.has_rightsizer(img) is True
    img_tilde = SimpleNamespace(_layers=[SimpleNamespace(packages=["rightsizer~=0.2"])])
    assert _env.has_rightsizer(img_tilde) is True

    # TPU / Neuron accelerators must never be passed to flyte.GPU(...).
    import flyte

    prior = flyte.Resources(cpu="4", memory="16Gi", gpu="A100:1")
    merged = _resources.merge(prior, Requests(gpu=GpuShape(accel="TPU-V5E", count=1)), allow_gpu_type_change=True)
    assert merged is prior


# ── Models & Backends regressions ────────────────────────────────────────


def test_models_chat_template_jinja_http_plain_text_and_launcher_fd():
    assert "chat_template.jinja" in chat.TOKENIZER_FILES

    # JsonClient.ok() handles 200 OK plain-text "OK" (not JSON).
    class PlainHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OK")

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), PlainHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        client = JsonClient(f"http://127.0.0.1:{srv.server_address[1]}")
        assert client.ok("/health") is True
    finally:
        srv.shutdown()
        srv.server_close()

    # OpenAIBackend.generate(n=0) returns [] without making any HTTP call.
    oa = OpenAIBackend("http://127.0.0.1:1", "m")
    assert oa.generate([{"role": "user", "content": "hi"}], n=0) == []

    # _load_pretrained falls back from dtype= to torch_dtype= for transformers 4.51–4.55.
    seen_kw = []

    class OldTransformersModel:
        @classmethod
        def from_pretrained(cls, model_id, *, torch_dtype=None, revision=None):
            seen_kw.append((model_id, torch_dtype, {"revision": revision}))
            return "loaded"

    assert _load_pretrained(OldTransformersModel, "m", "fp32", revision="r1") == "loaded"
    assert seen_kw == [("m", "fp32", {"revision": "r1"})]

    # Launcher closes its log file handle even if Popen fails (FileNotFoundError).
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as td:
        lp = str(Path(td) / "launch.log")
        launcher = Launcher(["/nonexistent-binary-rsz-test"], "http://127.0.0.1:1/health", log_path=lp)
        with pytest.raises(FileNotFoundError):
            launcher.start()
        assert launcher._log is None

    # prompting handles 0-byte files and partial columns dicts safely.
    assert "0 B" in prompting.describe_input_meta({"name": "empty", "format": "csv", "bytes": 0, "columns": {}})
    assert "unknown" in prompting.describe_input_meta({"name": "empty", "format": "csv", "bytes": 0, "columns": {}})
    assert "0 B" in prompting.describe_input({"name": "x", "fmt": "csv", "columns": []}, 0)


# ── Serve regressions ────────────────────────────────────────────────────


def test_serve_close_without_start_coalescer_close_and_unicode_content_length():
    # EstimatorServer.close() before start() must return immediately (not deadlock!).
    srv = EstimatorServer(lambda ctx: {"memory": {"dist": "cells", "grid": "mem_20", "p": [1.0] + [0.0] * 19}}, port=0)
    srv.close()

    # Coalescer.close() fails pending queued futures instead of leaving them hanging forever.
    class SlowEst:
        def estimate_batch(self, ctxs, axes):
            time.sleep(0.2)
            return [{"ok": True} for _ in ctxs]

    c = Coalescer(SlowEst(), window_s=5.0, max_batch=10, max_pending=10)
    fut = c.submit([{"key": "a"}], None)
    c.close()
    with pytest.raises(Unavailable):
        fut.result(timeout=1.0)

    # Unicode digit Content-Length (e.g. "²") must return 400 BadRequest, not 500.
    with EstimatorServer(lambda ctx: {}, port=0) as live:
        import http.client

        conn = http.client.HTTPConnection("127.0.0.1", live.port, timeout=5)
        conn.putrequest("POST", "/v1/estimate")
        conn.putheader("Content-Length", "²")
        conn.endheaders()
        resp = conn.getresponse()
        assert resp.status == 400
        conn.close()


# ── Export regressions ───────────────────────────────────────────────────


def test_export_edge_cases_and_missing_extra_hints():
    with pytest.raises(ValueError, match="no boosters"):
        _trees.export_lightgbm({"memory": {}})

    # Negative feature index does not wrap around in _eval_tree.
    nodes = [{"feature": -1, "threshold": 0.5, "left": 1, "right": 2, "missing": "nan", "default_left": True}, {"leaf": 1.0}, {"leaf": 2.0}]
    assert _trees._eval_tree(nodes, [0.0, 100.0]) == 1.0

    with pytest.raises(ValueError, match="empty reference"):
        _novelty.novelty_distance({"reference": [], "mean": [], "scale": [], "k": 1}, [])
    with pytest.raises(ValueError, match="empty ecdf"):
        _novelty.evaluate_novelty({"reference": [[0.0]], "mean": [0.0], "scale": [1.0], "k": 1, "ecdf": []}, [0.0])

    with patch.dict(sys.modules, {"sklearn": None, "sklearn.ensemble": None}):
        with pytest.raises(ImportError, match=r"pip install 'rightsizer\[export\]'"):
            _trees._sklearn_trees(object(), 1, "test")
