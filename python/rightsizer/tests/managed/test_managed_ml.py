"""Tests for Vertex AI, Azure ML, and Databricks Python integrations (managed-ml.md)."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List

import pytest

import rightsizer as rs
from rightsizer_runtime.wire import Censor, Confidence, Measurement, Mode, OutcomeSource, Requests, ResourceSpec, RunRecord, RunStatus, Trust

GIB = 1 << 30
MIB = 1 << 20


def _seed_engine(tmp_path: Path, key: str, prior_mem_gib: int, peak_gib: float, n: int = 6) -> rs.Engine:
    store = tmp_path / "store"
    eng = rs.Engine(
        {
            "history": {"uri": f"file://{store}", "durable": True, "shared": True},
            "policy": {"mode": "enforce"},
        }
    )
    now = dt.datetime.now(dt.timezone.utc)
    platform = key.split("://", 1)[0]
    for i in range(n):
        rec = RunRecord(
            key=key,
            invocation_id=f"inv-{i}",
            attempt=1,
            started_at=now - dt.timedelta(hours=n - i),
            requested=ResourceSpec(requests=Requests(memory=prior_mem_gib * GIB, cpu=8000)),
            status=RunStatus.SUCCEEDED,
            status_confidence=Confidence.OBSERVED,
            memory_peak=Measurement(peak_gib * GIB, Censor.EXACT, 0.5),
            cpu_mean=Measurement(1.5, Censor.EXACT, None),
            cpu_peak_window=Measurement(2.0, Censor.EXACT, None),
            duration_s=120.0,
            source=OutcomeSource.importer(platform),
            trust=Trust.VERIFIED,
        )
        eng.outcome(rec)
    eng.flush()
    return eng


# ── Isolation ────────────────────────────────────────────────────────────


def test_import_rightsizer_does_not_load_managed_ml_or_cloud_sdks() -> None:
    code = (
        "import sys, rightsizer\n"
        "bad = [m for m in ('rightsizer._core', 'rightsizer.vertex', 'rightsizer.gcp', "
        "'rightsizer.azureml', 'rightsizer.databricks', 'google', 'azure', 'databricks') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


# ── Vertex AI ────────────────────────────────────────────────────────────


class _FakeVertexJob:
    def __init__(self, machine_type: str, display_name: str = "embed-train") -> None:
        self.project = "acme-ml"
        self.display_name = display_name
        self.worker_pool_specs: List[Dict[str, Any]] = [
            {
                "replica_count": 1,
                "machine_spec": {"machine_type": machine_type},
                "container_spec": {"image_uri": "gcr.io/acme/train:1", "command": ["python", "train.py"]},
            }
        ]
        self.ran = False

    def run(self, sync: bool = True) -> str:
        self.ran = True
        return self.worker_pool_specs[0]["machine_spec"]["machine_type"]


def test_vertex_sized_wrapper_and_gcp_namespace(tmp_path: Path) -> None:
    key = "gcp://acme-ml/default/custom-job/embed-train"
    eng = _seed_engine(tmp_path, key, prior_mem_gib=60, peak_gib=6.0)

    job = _FakeVertexJob("n2-standard-16")
    wrapped = rs.gcp.vertex.sized(job, engine=eng, mode=Mode.ENFORCE, self_report=True, store_uri=f"file://{tmp_path / 'store'}")
    mt = wrapped.run(sync=True)
    assert job.ran
    assert mt != "n2-standard-16"
    assert len(wrapped.last_decisions) == 1
    assert wrapped.last_decisions[0].mode is Mode.ENFORCE
    # Self-report command prepended and decision marker injected
    cspec = job.worker_pool_specs[0]["container_spec"]
    assert cspec["command"][:4] == ["python3", "-m", "rightsizer.run", "--"]
    env_names = {e["name"] for e in cspec["env"]}
    assert "RIGHTSIZER_DECISION" in env_names
    assert "RIGHTSIZER__HISTORY__URI" in env_names


def test_vertex_importer_censors_cloud_monitoring_at_least() -> None:
    from rightsizer.vertex import CLOUD_MONITORING_RESOLUTION_S, classify_vertex_status, record_from_vertex_job

    assert classify_vertex_status("JOB_STATE_FAILED", "Container exited with exit code 137") == (RunStatus.OOM_KILLED, Confidence.INFERRED)
    assert classify_vertex_status("JOB_STATE_FAILED", "CUDA out of memory") == (RunStatus.GPU_OOM, Confidence.INFERRED)
    assert classify_vertex_status("JOB_STATE_FAILED", "Spot VM was terminated") == (RunStatus.PREEMPTED, Confidence.INFERRED)

    job = {
        "name": "projects/p1/locations/us-central1/customJobs/99",
        "display_name": "train-l4",
        "state": "JOB_STATE_SUCCEEDED",
        "start_time": "2026-01-01T00:00:00Z",
        "end_time": "2026-01-01T00:10:00Z",
        "job_spec": {
            "worker_pool_specs": [
                {
                    "replica_count": 1,
                    "machine_spec": {"machine_type": "g2-standard-8", "accelerator_type": "NVIDIA_L4", "accelerator_count": 1},
                }
            ]
        },
    }
    rec = record_from_vertex_job(
        job,
        project="p1",
        principal="sa",
        memory_util_samples=[30.0, 50.0],
        cpu_util_samples=[25.0, 75.0],
        gpu_mem_util_samples=[40.0, 60.0],
        gpu_util_samples=[80.0],
    )
    assert rec.key == "gcp://p1/sa/custom-job/train-l4"
    assert rec.status is RunStatus.SUCCEEDED
    assert rec.memory_peak is not None
    assert rec.memory_peak.censor is Censor.AT_LEAST
    assert rec.memory_peak.resolution_s == CLOUD_MONITORING_RESOLUTION_S
    assert abs(rec.memory_peak.value - 16.0 * GIB) < 1.0
    assert rec.gpu_memory_peak is not None
    assert rec.gpu_memory_peak.censor is Censor.AT_LEAST
    assert abs(rec.gpu_memory_peak.value - 0.60 * 24.0 * GIB) < 1.0
    assert rec.gpu_util_mean == pytest.approx(0.8)


def test_vertex_cli_catalog(capsys: pytest.CaptureFixture[str]) -> None:
    from rightsizer.vertex.cli import main

    assert main(["catalog", "--family", "g2-standard"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert len(out) >= 4
    assert all(s["family"] == "g2-standard" for s in out)


# ── Azure ML ─────────────────────────────────────────────────────────────


class _FakeAzureJobs:
    def __init__(self) -> None:
        self.submitted: List[Any] = []

    def create_or_update(self, job: Any) -> Any:
        self.submitted.append(job)
        return job


class _FakeMLClient:
    def __init__(self) -> None:
        self.subscription_id = "sub-1"
        self.workspace_name = "ws-ml"
        self.jobs = _FakeAzureJobs()


def test_azureml_sized_ml_client_and_k8s_instancetype(tmp_path: Path) -> None:
    key = "azure://sub-1/ws-ml/default/command/finetune"
    eng = _seed_engine(tmp_path, key, prior_mem_gib=60, peak_gib=6.0)

    raw = _FakeMLClient()
    ml = rs.azureml.sized(raw, engine=eng, mode=Mode.ENFORCE, self_report=True)
    job = {
        "type": "command",
        "experiment_name": "finetune",
        "compute": "azureml:cpu-cluster",
        "resources": {"instance_type": "Standard_D16s_v5", "instance_count": 1},
        "command": "python train.py",
    }
    res = ml.jobs.create_or_update(job)
    assert len(raw.jobs.submitted) == 1
    assert res["resources"]["instance_type"] != "Standard_D16s_v5"
    assert res["command"].startswith("python -m rightsizer.run -- ")
    assert "RIGHTSIZER_DECISION" in res["environment_variables"]

    # Kubernetes InstanceType CR conversion
    cr = {
        "metadata": {"name": "gpu-small"},
        "spec": {"resources": {"requests": {"cpu": "4", "memory": "16Gi", "nvidia.com/gpu": "1"}}},
    }
    sh = rs.azureml.shape_from_k8s_instance_type(cr, gpu_accel="T4-16G", price_per_hr=0.55)
    assert sh["name"] == "gpu-small"
    assert sh["cpu"] == 4000
    assert sh["gpu"] == {"accel": "T4-16G", "count": 1}


def test_azureml_importer_conflicting_bounds_and_gpu_busiest_device() -> None:
    from rightsizer.azureml import AZURE_MONITOR_RESOLUTION_S, classify_azureml_status, record_from_azureml_job

    assert classify_azureml_status("Failed", "Container OOMKilled (exit code 137)") == (RunStatus.OOM_KILLED, Confidence.INFERRED)
    assert classify_azureml_status("Completed") == (RunStatus.SUCCEEDED, Confidence.OBSERVED)

    job = {
        "name": "run-42",
        "type": "command",
        "experiment_name": "train-a100",
        "status": "Completed",
        "start_time": "2026-01-01T00:00:00Z",
        "end_time": "2026-01-01T00:05:00Z",
        "resources": {"instance_type": "Standard_NC24ads_A100_v4", "instance_count": 1},
    }
    # Node-level CPU memory has conflicting bounds -> memory_peak MUST be None (SPEC §5.7)
    rec = record_from_azureml_job(
        job,
        subscription="sub-1",
        workspace="ws-1",
        cpu_mem_mb_samples=[4096.0, 8192.0],
        gpu_mem_mb_by_device={"0": [10000.0, 20000.0], "1": [12000.0, 35000.0]},
        gpu_util_pct_by_device={"0": [50.0], "1": [90.0]},
    )
    assert rec.memory_peak is None
    assert rec.gpu_memory_peak is not None
    assert rec.gpu_memory_peak.censor is Censor.AT_LEAST
    assert rec.gpu_memory_peak.resolution_s == AZURE_MONITOR_RESOLUTION_S
    assert abs(rec.gpu_memory_peak.value - 35000.0 * MIB) < 1.0
    assert rec.gpu_util_mean == pytest.approx(0.7)


# ── Databricks ───────────────────────────────────────────────────────────


class _FakeDbJobs:
    def __init__(self) -> None:
        self.submitted: List[Dict[str, Any]] = []

    def submit(self, **kwargs: Any) -> Dict[str, Any]:
        self.submitted.append(kwargs)
        return kwargs

    def create(self, **kwargs: Any) -> Dict[str, Any]:
        self.submitted.append(kwargs)
        return kwargs


class _FakeWorkspaceClient:
    def __init__(self) -> None:
        self.config = type("Cfg", (), {"host": "https://adb-123.azuredatabricks.net"})()
        self.jobs = _FakeDbJobs()


def test_databricks_sized_client_policy_and_bundle(tmp_path: Path) -> None:
    key = "databricks://adb-123.azuredatabricks.net/default/job/embed/fit"
    eng = _seed_engine(tmp_path, key, prior_mem_gib=60, peak_gib=6.0)

    raw = _FakeWorkspaceClient()
    policy = rs.databricks.ClusterPolicy({"node_type_id": {"type": "allowlist", "values": ["m5.2xlarge", "m5.4xlarge"]}})
    w = rs.databricks.sized(raw, engine=eng, cloud="aws", mode=Mode.ENFORCE, cluster_policy=policy)

    submitted = w.jobs.submit(
        run_name="embed",
        tasks=[
            {
                "task_key": "fit",
                "new_cluster": {
                    "spark_version": "15.4.x-scala2.12",
                    "node_type_id": "m5.4xlarge",
                    "num_workers": 0,
                },
            }
        ],
    )
    # Must respect cluster policy allowlist (cannot shrink below m5.2xlarge).
    chosen = submitted["tasks"][0]["new_cluster"]["node_type_id"]
    assert chosen == "m5.2xlarge"
    assert "RIGHTSIZER_DECISION" in submitted["tasks"][0]["new_cluster"]["spark_env_vars"]

    # Policy violations raise PolicyViolation directly.
    with pytest.raises(rs.databricks.PolicyViolation):
        policy.validate_node_type("m5.xlarge")

    # Deploy-time bundle apply: holds reductions unless reconcile=True.
    bundle_json = json.dumps(
        {
            "resources": {
                "jobs": {
                    "embed": {
                        "name": "embed",
                        "tasks": [
                            {
                                "task_key": "fit",
                                "new_cluster": {
                                    "spark_version": "15.4.x-scala2.12",
                                    "node_type_id": "m5.4xlarge",
                                    "num_workers": 0,
                                },
                            }
                        ],
                    }
                }
            }
        },
        indent=2,
    )
    no_rec, _ = rs.databricks.apply_bundle_text(
        bundle_json,
        workspace="adb-123.azuredatabricks.net",
        cloud="aws",
        engine=eng,
        cluster_policy=policy,
        reconcile=False,
    )
    assert '"m5.4xlarge"' in no_rec

    with_rec, _ = rs.databricks.apply_bundle_text(
        bundle_json,
        workspace="adb-123.azuredatabricks.net",
        cloud="aws",
        engine=eng,
        cluster_policy=policy,
        reconcile=True,
    )
    assert '"m5.2xlarge"' in with_rec


def test_databricks_importer_conflicting_bounds_and_spark_advisories() -> None:
    from rightsizer.databricks import classify_databricks_status, record_from_databricks_run, spark_advisories

    assert classify_databricks_status("FAILED", "DRIVER_OUT_OF_MEMORY") == (RunStatus.OOM_KILLED, Confidence.INFERRED)
    assert classify_databricks_status("SUCCESS") == (RunStatus.SUCCEEDED, Confidence.OBSERVED)

    rec = record_from_databricks_run(
        {
            "run_id": 777,
            "run_name": "etl-single",
            "node_type_id": "m5.4xlarge",
            "state": {"result_state": "SUCCESS"},
            "start_time": 1_700_000_000_000,
            "end_time": 1_700_000_600_000,
        },
        workspace="adb-1",
        run_as="svc",
        cloud="aws",
        node_timeline_rows=[
            {"cpu_user_percent": 20.0, "cpu_system_percent": 5.0, "mem_used_percent": 40.0},
            {"cpu_user_percent": 40.0, "cpu_system_percent": 10.0, "mem_used_percent": 55.0},
        ],
    )
    assert rec.key == "databricks://adb-1/svc/job/etl-single"
    # mem_used_percent has conflicting bounds -> memory_peak MUST be None (SPEC §5.7)
    assert rec.memory_peak is None
    assert rec.cpu_mean is not None and rec.cpu_mean.censor is Censor.AT_LEAST
    assert rec.cpu_peak_window is not None and abs(rec.cpu_peak_window.value - 8.0) < 1e-6

    # Multi-node Spark advisory triggers below 30% mean mem over last 5 runs.
    assert spark_advisories([20.0, 25.0, 18.0, 22.0]) == []  # < 5 runs
    advs = spark_advisories([20.0, 25.0, 18.0, 22.0, 15.0])
    assert len(advs) == 1
    assert advs[0]["kind"] == "spark_underutilized_memory"
    assert spark_advisories([50.0, 60.0, 55.0, 45.0, 52.0]) == []


def test_engine_accepts_managed_ml_config_sections(tmp_path: Path) -> None:
    eng = rs.Engine(
        {
            "history": {"uri": f"file://{tmp_path / 'store'}"},
            "vertex": {"project": "acme-ml", "location": "us-central1", "families": ["n2-standard"]},
            "azureml": {"subscription": "sub-1", "workspace": "ml-prod"},
            "databricks": {"workspace": "adb-1.azuredatabricks.net", "cloud": "aws"},
        }
    )
    assert eng.config_error is None
    cfg = eng.config
    assert cfg["vertex"]["project"] == "acme-ml"
    assert cfg["azureml"]["workspace"] == "ml-prod"
    assert cfg["databricks"]["cloud"] == "aws"

