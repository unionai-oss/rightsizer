"""Tests for rightsizer_runtime.run (self-report runner, managed-ml.md §0.4)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from rightsizer_runtime.run import (
    classify_exit_code,
    infer_key_from_env,
    main,
    run_command,
)
from rightsizer_runtime.wire import Confidence, RunStatus


def test_run_records_succeeded_child_and_preserves_exit_code(tmp_path: Path) -> None:
    store = tmp_path / "store"
    code, rec = run_command(
        [sys.executable, "-c", "x = bytearray(2 * 1024 * 1024); print('ok')"],
        key="gcp://proj/sa/custom-job/train",
        store=f"file://{store}",
        interval_s=0.05,
    )
    assert code == 0
    assert rec is not None
    assert rec.key == "gcp://proj/sa/custom-job/train"
    assert rec.status is RunStatus.SUCCEEDED
    assert rec.source.kind == "self_report"
    assert rec.duration_s is not None and rec.duration_s >= 0.0

    shards = list(store.rglob("*.json"))
    assert len(shards) == 1
    data = json.loads(shards[0].read_text())
    assert data["key"] == "gcp://proj/sa/custom-job/train"
    assert data["status"] == "succeeded"


def test_run_preserves_nonzero_exit_code_and_classifies_137(tmp_path: Path) -> None:
    store = tmp_path / "store"
    code, rec = run_command(
        [sys.executable, "-c", "import sys; sys.exit(137)"],
        key="azure://sub/ws/user/command/exp",
        store=f"file://{store}",
        interval_s=0.05,
    )
    assert code == 137
    assert rec is not None
    assert rec.status is RunStatus.OOM_KILLED
    assert rec.status_confidence is Confidence.INFERRED


def test_s1_bad_key_never_fails_child(tmp_path: Path) -> None:
    # Malformed workload key must not break the wrapped command (SPEC §2.3 S1).
    code, _ = run_command(
        [sys.executable, "-c", "import sys; sys.exit(0)"],
        key="not a valid key",
        store=f"file://{tmp_path / 'store'}",
    )
    assert code == 0


def test_infer_key_from_managed_ml_envs() -> None:
    assert (
        infer_key_from_env({"CLOUD_ML_JOB_ID": "123", "GOOGLE_CLOUD_PROJECT": "p1", "CLOUD_ML_JOB_NAME": "fit"})
        == "gcp://p1/default/custom-job/fit"
    )
    assert (
        infer_key_from_env(
            {
                "AZUREML_RUN_ID": "r1",
                "AZUREML_ARM_SUBSCRIPTION": "s1",
                "AZUREML_ARM_WORKSPACE_NAME": "ws1",
                "AZUREML_EXPERIMENT_NAME": "exp1",
            }
        )
        == "azure://s1/ws1/default/command/exp1"
    )
    assert (
        infer_key_from_env({"DATABRICKS_RUNTIME_VERSION": "15.4", "DATABRICKS_WORKSPACE_ID": "adb1", "DATABRICKS_JOB_NAME": "etl"})
        == "databricks://adb1/default/job/etl"
    )


def test_classify_exit_code_variants() -> None:
    assert classify_exit_code(0) == (RunStatus.SUCCEEDED, Confidence.OBSERVED)
    assert classify_exit_code(137) == (RunStatus.OOM_KILLED, Confidence.INFERRED)
    assert classify_exit_code(-9) == (RunStatus.OOM_KILLED, Confidence.INFERRED)
    assert classify_exit_code(143) == (RunStatus.PREEMPTED, Confidence.INFERRED)
    assert classify_exit_code(124) == (RunStatus.TIMEOUT, Confidence.INFERRED)
    assert classify_exit_code(1) == (RunStatus.FAILED, Confidence.OBSERVED)


def test_cli_main_round_trip(tmp_path: Path) -> None:
    store = tmp_path / "store"
    rc = main(["--key", "databricks://adb1/svc/job/train", "--store", f"file://{store}", "--", sys.executable, "-c", "print(42)"])
    assert rc == 0
    assert len(list(store.rglob("*.json"))) == 1
