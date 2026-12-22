"""Unit tests for ``rightsizer._deps``, ``rightsizer._managed``, and ``rightsizer.cli``."""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rightsizer import _deps, _managed, cli

GIB = 1 << 30
MIB = 1 << 20


# ── _deps & pyproject.toml sync ──────────────────────────────────────────


def test_parse_version_and_version_satisfies():
    assert _deps.parse_version("1.39.16") == (1, 39, 16)
    assert _deps.parse_version("2.13") == (2, 13, 0)
    assert _deps.parse_version("0.21.0rc1") == (0, 21, 0)
    assert _deps.parse_version("invalid") == (0,)

    assert _deps.version_satisfies("1.39.16", "1.39.16", "2.0.0")
    assert _deps.version_satisfies("1.45.5", "1.39.16", "2.0.0")
    assert not _deps.version_satisfies("1.39.15", "1.39.16", "2.0.0")
    assert not _deps.version_satisfies("2.0.0", "1.39.16", "2.0.0")
    assert _deps.version_satisfies("2026.9.0", "2023.1.0", None)


def test_require_extra_success_and_missing():
    mod = _deps.require_extra("json", "aws")
    assert mod is __import__("json")

    with pytest.raises(ImportError, match=r"pip install 'rightsizer\[modal\]'"):
        _deps.require_extra("_definitely_not_a_real_pkg_xyz", "modal", package="modal", feature="Modal test")

    with pytest.raises(RuntimeError, match=r"pip install 'rightsizer\[aws\]'"):
        _deps.require_extra("_definitely_not_a_real_pkg_xyz", "aws", error_cls=RuntimeError)


def test_check_extra_states(monkeypatch):
    with pytest.raises(KeyError, match="unknown extra"):
        _deps.check_extra("nonexistent")

    # All satisfied
    monkeypatch.setattr(_deps, "package_version", lambda name: {"boto3": "1.45.5", "botocore": "1.45.5"}.get(name))
    res = _deps.check_extra("aws")
    assert res["ok"] is True
    assert res["missing"] == []
    assert res["incompatible"] == []

    # Below minimum version
    monkeypatch.setattr(_deps, "package_version", lambda name: {"boto3": "1.34.0", "botocore": "1.39.16"}.get(name))
    res_old = _deps.check_extra("aws")
    assert res_old["ok"] is False
    assert any("boto3==1.34.0" in m for m in res_old["incompatible"])

    # Missing package
    monkeypatch.setattr(_deps, "package_version", lambda name: None)
    res_miss = _deps.check_extra("modal")
    assert res_miss["ok"] is False
    assert res_miss["missing"] == ["modal"]


def test_extra_deps_registry_matches_pyproject_toml():
    """Keep ``_deps.EXTRA_DEPS`` and ``python/rightsizer/pyproject.toml`` in exact sync."""
    pyproject = Path(__file__).resolve().parents[2] / "pyproject.toml"
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    opt = data["project"]["optional-dependencies"]

    spec_re = re.compile(r"^([A-Za-z0-9_.-]+)>=([0-9.]+)(?:,<([0-9.]+))?$")

    def flatten(extra_name: str) -> dict[str, tuple[str, str | None]]:
        out: dict[str, tuple[str, str | None]] = {}
        for item in opt[extra_name]:
            if item.startswith("rightsizer["):
                sub = item[len("rightsizer[") : item.index("]")]
                for part in sub.split(","):
                    out.update(flatten(part.strip()))
            elif item.startswith("rightsizer-runtime[") or item.startswith("rightsizer-cli"):
                continue
            else:
                m = spec_re.match(item)
                assert m, f"extra {extra_name!r} has unparsed requirement {item!r}"
                out[m.group(1)] = (m.group(2), m.group(3))
        return out

    for extra_name, entries in _deps.EXTRA_DEPS.items():
        if extra_name in ("fsspec", "nvml"):
            assert extra_name in opt
            continue
        parsed = flatten(extra_name)
        assert set(parsed) == {d for d, _, _ in entries}, f"mismatch for extra {extra_name}"
        for dist, min_v, max_v in entries:
            p_min, p_max = parsed[dist]
            assert _deps.parse_version(p_min) == _deps.parse_version(min_v), (extra_name, dist, p_min, min_v)
            if max_v is not None:
                assert p_max is not None and _deps.parse_version(p_max) == _deps.parse_version(max_v), (extra_name, dist, p_max, max_v)


# ── _managed helpers ─────────────────────────────────────────────────────


def test_parse_bool_and_platform_config():
    assert _managed.parse_bool(True) is True
    assert _managed.parse_bool(False) is False
    assert _managed.parse_bool(None, True) is True
    assert _managed.parse_bool(1) is True
    assert _managed.parse_bool(0) is False
    for truthy in ("1", "true", "TRUE", "yes", "on"):
        assert _managed.parse_bool(truthy) is True
    for falsy in ("0", "false", "False", "no", "off", ""):
        assert _managed.parse_bool(falsy, True) is False
    assert _managed.parse_bool("weird", True) is True

    fake_eng = SimpleNamespace(config={"aws": {"account": "123456"}})
    assert _managed.platform_config(fake_eng, "aws") == {"account": "123456"}
    assert _managed.platform_config(fake_eng, "missing") == {}
    assert _managed.platform_config(object(), "aws") == {}


def test_k8s_quantity_parsing_and_formatting():
    assert _managed.parse_k8s_cpu("500m") == 500
    assert _managed.parse_k8s_cpu("2") == 2000
    assert _managed.parse_k8s_cpu(1.5) == 1500
    assert _managed.parse_k8s_cpu("250000000n") == 250
    assert _managed.parse_k8s_cpu("500000u") == 500
    assert _managed.parse_k8s_cpu("1e3m") == 1000
    assert _managed.parse_k8s_cpu(True) is None
    assert _managed.parse_k8s_cpu("bad") is None
    assert _managed.parse_k8s_cpu("2x") is None

    assert _managed.parse_k8s_memory("4Gi") == 4 * GIB
    assert _managed.parse_k8s_memory("512Mi") == 512 * MIB
    assert _managed.parse_k8s_memory("1Ki") == 1024
    assert _managed.parse_k8s_memory("2Ti") == 2 * (1 << 40)
    assert _managed.parse_k8s_memory("1Pi") == 1 << 50
    assert _managed.parse_k8s_memory("1G") == 10**9
    assert _managed.parse_k8s_memory("1e9") == 10**9
    assert _managed.parse_k8s_memory(1024) == 1024
    assert _managed.parse_k8s_memory(False) is None
    assert _managed.parse_k8s_memory("bad") is None

    assert _managed.format_k8s_cpu(2000) == "2"
    assert _managed.format_k8s_cpu(500) == "500m"
    assert _managed.format_k8s_memory(4 * GIB) == "4096Mi"
    assert _managed.format_k8s_memory(1) == "1Mi"


def test_decision_env_payload_and_extract_decision_id():
    assert _managed.decision_env_payload({"id": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "mode": "off"}) is None
    assert _managed.decision_env_payload({"mode": "enforce"}) is None
    # Valid ULID encodes canonical JSON; synthetic ID falls back cleanly.
    payload = _managed.decision_env_payload(
        {"decision_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "key": "aws://a/r/training/x", "mode": "enforce"},
    )
    assert payload is not None and payload.startswith("{")
    assert _managed.extract_decision_id(payload) == "01ARZ3NDEKTSV4RRFFQ69G5FAV"
    assert _managed.extract_decision_id("bare-id") == "bare-id"
    assert _managed.extract_decision_id("{invalid") is None
    assert _managed.extract_decision_id(None) is None
    assert _managed.extract_decision_id("   ") is None


def test_parse_since_parse_doc_replace_scalar_and_catalog_helpers():
    assert _managed.parse_since("30s").total_seconds() == 30
    assert _managed.parse_since("15m").total_seconds() == 900
    assert _managed.parse_since("2h").total_seconds() == 7200
    assert _managed.parse_since("3d").total_seconds() == 3 * 86400
    assert _managed.parse_since("2w").total_seconds() == 14 * 86400
    with pytest.raises(ValueError, match="invalid --since"):
        _managed.parse_since("forever")

    assert _managed.parse_doc('{"a": 1}') == {"a": 1}
    assert _managed.parse_doc("a: 1\nb: two\n") == {"a": 1, "b": "two"}
    with patch.dict(sys.modules, {"yaml": None}):
        with pytest.raises(RuntimeError, match=r"rightsizer\[yaml\]"):
            _managed.parse_doc("a: 1\n")

    yaml_text = "machine_type: n2-standard-16 # comment\nother: n2-standard-16\n"
    new_text, pos, changed = _managed.replace_scalar(yaml_text, ("machine_type",), "n2-standard-16", "n2-standard-4")
    assert changed is True and pos > 0
    assert "machine_type: n2-standard-4 # comment" in new_text
    assert "other: n2-standard-16" in new_text
    same_text, _, changed2 = _managed.replace_scalar(yaml_text, ("machine_type",), "n2-standard-16", "n2-standard-16")
    assert not changed2 and same_text == yaml_text

    base = [
        _managed.make_shape("s1", 2, 8, "f1", 0.1, 0.03),
        _managed.make_shape("s2", 4, 16, "f1", 0.2, 0.06),
        _managed.make_shape("s3", 4, 32, "f2", 0.3, 0.09),
    ]
    merged = _managed.merge_catalog(base, [_managed.make_shape("s2", 4, 16, "f1", 0.25, 0.07), _managed.make_shape("s4", 8, 64, "f2", 0.6, 0.18)])
    assert len(merged) == 4
    assert _managed.find_shape(merged, "s2")["price"]["standard"] == 0.25
    assert [s["name"] for s in _managed.filter_catalog(merged, "s1")] == ["s1", "s2"]
    assert [s["name"] for s in _managed.filter_catalog(merged, "s1", families=["f2"])] == ["s1", "s2", "s3", "s4"]
    assert [s["name"] for s in _managed.filter_catalog(merged, "s1", allowed=["s2"])] == ["s1", "s2"]

    assert _managed.is_reduction({"memory": 16 * GIB}, {"memory": 8 * GIB}) is True
    assert _managed.is_reduction({"cpu": 4000}, {"cpu": 2000}) is True
    assert _managed.is_reduction({"gpu": {"accel": "L4-24G", "count": 2}}, {"gpu": {"accel": "L4-24G", "count": 1}}) is True
    assert _managed.is_reduction({"memory": 8 * GIB, "cpu": 2000}, {"memory": 16 * GIB, "cpu": 4000}) is False


def test_ingest_records_paths(tmp_path):
    class EngImport:
        def import_runs(self, recs):
            return {"read": len(recs), "inserted": len(recs)}

    assert _managed.ingest_records([{"a": 1}], engine=EngImport()) == {"read": 1, "inserted": 1}

    seen = []

    class EngOutcome:
        def outcome(self, r):
            seen.append(r)

        def flush(self):
            pass

    assert _managed.ingest_records([{"a": 1}, {"a": 2}], engine=EngOutcome()) == {"read": 2, "inserted": 2}
    assert len(seen) == 2

    # Fallback directly to RunRecordWriter when Engine fails to open.
    store = tmp_path / "rec_store"
    store.mkdir()
    rec = {
        "v": 1,
        "key": "aws://111/role/training/j",
        "invocation_id": "inv-1",
        "attempt": 1,
        "started_at": "2026-01-01T00:00:00Z",
        "status": "succeeded",
        "status_confidence": "observed",
        "source": {"kind": "importer", "platform": "aws"},
        "trust": "verified",
    }
    with patch("rightsizer.Engine", side_effect=RuntimeError("no native")):
        res = _managed.ingest_records([rec], store_uri=f"file://{store}")
    assert res == {"read": 1, "inserted": 1}
    assert list(store.rglob("*.json"))


# ── rightsizer.cli ───────────────────────────────────────────────────────


def test_cli_dispatch_and_missing_platform(capsys):
    assert cli.main(["--help"]) == 0
    assert cli.main([]) == 2
    assert cli.main(["unknown-cmd"]) == 2
    assert cli.main(["version"]) == 0
    assert "rightsizer" in capsys.readouterr().out

    with patch("importlib.import_module", side_effect=ImportError("no modal")):
        rc = cli.main(["modal", "rates"])
    assert rc == 2
    assert "pip install 'rightsizer[modal]'" in capsys.readouterr().err

    with patch("importlib.import_module", return_value=SimpleNamespace()):
        rc2 = cli.main(["modal", "rates"])
    assert rc2 == 2
    assert "has no main()" in capsys.readouterr().err


def test_lazy_optional_import_isolation():
    """Importing rightsizer or any platform subpackage must not eagerly import optional 3rd-party SDKs."""
    import subprocess
    import sys

    code = """
import importlib, sys
FORBIDDEN = (
    "boto3", "botocore", "modal", "sky", "dstack", "azure", "google",
    "databricks", "airflow", "metaflow", "ray", "flyte", "torch",
    "transformers", "vllm", "sglang", "openai", "lightgbm", "xgboost",
    "catboost", "sklearn",
)
MODS = [
    "rightsizer_runtime",
    "rightsizer_runtime.run",
    "rightsizer_runtime._aws_boot",
    "rightsizer",
    "rightsizer._deps",
    "rightsizer._managed",
    "rightsizer.aws",
    "rightsizer.aws.sagemaker",
    "rightsizer.aws.batch",
    "rightsizer.vertex",
    "rightsizer.azureml",
    "rightsizer.databricks",
    "rightsizer.modal",
    "rightsizer.skypilot",
    "rightsizer.dstack",
    "rightsizer.airflow",
    "rightsizer.metaflow",
]
for m in MODS:
    importlib.import_module(m)
loaded = [k for k in sys.modules if any(k == f or k.startswith(f + ".") for f in FORBIDDEN)]
assert not loaded, f"Forbidden optional deps imported eagerly: {loaded}"
"""
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
