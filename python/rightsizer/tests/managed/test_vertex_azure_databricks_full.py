"""Comprehensive unit tests for Vertex AI, Azure ML, and Databricks integrations."""

from __future__ import annotations

import datetime as dt
import io
import json
import sys
import types
from dataclasses import dataclass, field
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import rightsizer as rs
from rightsizer.azureml import cli as azure_cli
from rightsizer.azureml._catalog import refresh_prices_from_retail_api
from rightsizer.azureml._importer import import_azureml_jobs, record_from_azureml_job
from rightsizer.databricks import ClusterPolicy, PolicyViolation, cli as db_cli
from rightsizer.databricks._catalog import databricks_catalog, shape_from_node_type_row
from rightsizer.databricks._importer import import_databricks_runs, record_from_databricks_run
from rightsizer.databricks._sdk import apply_bundle_text, is_single_node_cluster, size_job_payload
from rightsizer.vertex import cli as vertex_cli
from rightsizer.vertex._catalog import resolve_machine_spec, vertex_catalog
from rightsizer.vertex._importer import import_vertex_jobs, record_from_vertex_job
from rightsizer.vertex._sdk import size_job_spec
from rightsizer_runtime.env import read_decision
from rightsizer_runtime.wire import Confidence, Measurement, Mode, OutcomeSource, Requests, ResourceSpec, RunRecord, RunStatus, Trust, Censor

GIB = 1 << 30
MIB = 1 << 20


def _seed(tmp_path, key: str, prior_mem_gib: int = 60, peak_gib: float = 6.0, n: int = 6) -> rs.Engine:
    eng = rs.Engine({"history": {"uri": f"file://{tmp_path / 'store'}", "durable": True, "shared": True}, "policy": {"mode": "enforce"}})
    now = dt.datetime.now(dt.timezone.utc)
    plat = key.split("://", 1)[0]
    for i in range(n):
        eng.outcome(
            RunRecord(
                key=key,
                invocation_id=f"inv-{i}",
                attempt=1,
                started_at=now - dt.timedelta(hours=n - i),
                requested=ResourceSpec(requests=Requests(memory=prior_mem_gib * GIB, cpu=8000)),
                status=RunStatus.SUCCEEDED,
                status_confidence=Confidence.OBSERVED,
                memory_peak=Measurement(peak_gib * GIB, Censor.EXACT, 0.5),
                cpu_mean=Measurement(1.2, Censor.EXACT, None),
                duration_s=90.0,
                source=OutcomeSource.importer(plat),
                trust=Trust.VERIFIED,
            )
        )
    eng.flush()
    return eng


# ── Vertex AI ────────────────────────────────────────────────────────────


def test_vertex_catalog_holds_gca_resource_and_importer(tmp_path):
    cat = vertex_catalog()
    sh_gpu = resolve_machine_spec(cat, "n1-standard-8", "NVIDIA_TESLA_T4", 2)
    assert sh_gpu is not None and sh_gpu["gpu"] == {"accel": "T4-16G", "count": 2}
    assert sh_gpu["price"]["standard"] > resolve_machine_spec(cat, "n1-standard-8")["price"]["standard"]

    eng = _seed(tmp_path, "gcp://p1/default/custom-job/j1")

    # MIG gpu_partition_size with accel_count != 1 skipped; tpu_topology and multi-replica held; Mode.OFF omits marker.
    spec_mig_bad = {"worker_pool_specs": [{"replica_count": 1, "machine_spec": {"machine_type": "a2-highgpu-1g", "accelerator_type": "NVIDIA_TESLA_A100", "accelerator_count": 2, "gpu_partition_size": "1g.5gb"}}]}
    _, decs_mig = size_job_spec(spec_mig_bad, display_name="j1", project="p1", engine=eng, mode=Mode.ENFORCE)
    assert decs_mig == []

    spec_tpu = {"worker_pool_specs": [{"replica_count": 1, "machine_spec": {"machine_type": "n2-standard-16", "tpu_topology": "2x2"}}]}
    upd_tpu, _ = size_job_spec(spec_tpu, display_name="j1", project="p1", engine=eng, mode=Mode.ENFORCE)
    assert upd_tpu["worker_pool_specs"][0]["machine_spec"]["machine_type"] == "n2-standard-16"

    spec_off = {"worker_pool_specs": [{"replica_count": 1, "machine_spec": {"machine_type": "n2-standard-16"}, "container_spec": {"image_uri": "img", "env": []}}]}
    upd_off, _ = size_job_spec(spec_off, display_name="j1", project="p1", engine=eng, mode=Mode.OFF)
    assert upd_off["worker_pool_specs"][0]["container_spec"]["env"] == []

    # Canonical DecisionEnv JSON written and readable by rightsizer_runtime.env.read_decision.
    upd_on, decs_on = size_job_spec(spec_off, display_name="j1", project="p1", engine=eng, mode=Mode.ENFORCE)
    env_map = {e["name"]: e["value"] for e in upd_on["worker_pool_specs"][0]["container_spec"]["env"]}
    denv = read_decision(env_map)
    assert denv is not None and denv.decision_id == decs_on[0].id and denv.requested is not None

    # Idempotency skips when RIGHTSIZER_DECISION already present.
    _, decs_idem = size_job_spec(upd_on, display_name="j1", project="p1", engine=eng, mode=Mode.ENFORCE)
    assert decs_idem == []

    # Real-style google-cloud-aiplatform CustomJob with _gca_resource proto write-back!
    proto_pool = SimpleNamespace(
        replica_count=1,
        machine_spec=SimpleNamespace(machine_type="n2-standard-16", accelerator_type=SimpleNamespace(name="ACCELERATOR_TYPE_UNSPECIFIED"), accelerator_count=0, gpu_partition_size="", tpu_topology=""),
        container_spec=SimpleNamespace(image_uri="gcr.io/p/img:1", command=["python", "train.py"], env=[]),
        python_package_spec=None,
    )
    gca_job = SimpleNamespace(
        project="p1",
        display_name="j1",
        _gca_resource=SimpleNamespace(job_spec=SimpleNamespace(worker_pool_specs=[proto_pool], scheduling=SimpleNamespace(strategy=SimpleNamespace(name="SPOT"), restart_job_on_worker_restart=True))),
        submit=lambda **kw: "submitted",
    )
    wrapped = rs.gcp.vertex.sized(gca_job, engine=eng, mode=Mode.ENFORCE, self_report=True, store_uri=f"file://{tmp_path / 'store'}")
    assert wrapped.submit() == "submitted"
    assert proto_pool.machine_spec.machine_type != "n2-standard-16"
    assert any(e.name == "RIGHTSIZER_DECISION" for e in proto_pool.container_spec.env)
    assert proto_pool.container_spec.command[:4] == ["python3", "-m", "rightsizer.run", "--"]

    # record_from_vertex_job extracts decision_id from container_spec env.
    rec = record_from_vertex_job({"name": "customJobs/1", "display_name": "j1", "state": "JOB_STATE_SUCCEEDED", "job_spec": upd_on}, project="p1")
    assert rec.decision_id == decs_on[0].id

    # Mocked live import_vertex_jobs + missing dependency hint.
    now = dt.datetime.now(dt.timezone.utc)
    fake_ai = types.ModuleType("google.cloud.aiplatform_v1")
    fake_ai.JobServiceClient = lambda client_options=None: SimpleNamespace(
        list_custom_jobs=lambda parent: [
            SimpleNamespace(
                name="projects/p1/locations/us-central1/customJobs/42",
                display_name="j1",
                state=SimpleNamespace(name="JOB_STATE_SUCCEEDED"),
                error=None,
                start_time=now - dt.timedelta(minutes=10),
                create_time=now - dt.timedelta(minutes=10),
                end_time=now - dt.timedelta(minutes=5),
                job_spec=SimpleNamespace(worker_pool_specs=[SimpleNamespace(replica_count=1, machine_spec=SimpleNamespace(machine_type="n2-standard-8", accelerator_type=None, accelerator_count=0))]),
            )
        ]
    )
    fake_mon = types.ModuleType("google.cloud.monitoring_v3")
    fake_mon.TimeInterval = lambda **kw: kw
    fake_mon.ListTimeSeriesRequest = SimpleNamespace(TimeSeriesView=SimpleNamespace(FULL="FULL"))
    fake_mon.MetricServiceClient = lambda: SimpleNamespace(
        list_time_series=lambda request: [SimpleNamespace(points=[SimpleNamespace(value=SimpleNamespace(double_value=40.0, int64_value=0))])]
    )
    fake_gcloud = types.ModuleType("google.cloud")
    fake_gcloud.aiplatform_v1 = fake_ai
    fake_gcloud.monitoring_v3 = fake_mon
    fake_google = types.ModuleType("google")
    fake_google.cloud = fake_gcloud

    with patch.dict(sys.modules, {"google": fake_google, "google.cloud": fake_gcloud, "google.cloud.aiplatform_v1": fake_ai, "google.cloud.monitoring_v3": fake_mon}):
        res_imp = import_vertex_jobs(project="p1", engine=eng)
        assert res_imp["inserted"] == 1
        assert vertex_cli.main(["import", "--project", "p1", "--store", f"file://{tmp_path / 'vcli'}"]) == 0

    with patch.dict(sys.modules, {"google.cloud": None, "google.cloud.aiplatform_v1": None, "google.cloud.monitoring_v3": None}):
        with pytest.raises(RuntimeError, match=r"rightsizer\[vertex\]"):
            import_vertex_jobs(project="p1")


# ── Azure ML ─────────────────────────────────────────────────────────────


def test_azureml_pipeline_retail_prices_querymetrics_and_legacy_fallback(tmp_path):
    eng = _seed(tmp_path, "azure://s1/w1/default/pipeline/pipe/step_a")

    # Pipeline multi-step + Spot tier + retry_settings + Mode.OFF + SDK object.
    pipe_job = {
        "type": "pipeline",
        "experiment_name": "pipe",
        "jobs": {
            "step_a": {
                "resources": {"instance_type": "Standard_D16s_v5", "instance_count": 1},
                "queue_settings": {"job_tier": "Spot"},
                "retry_settings": {"max_retries": 2},
            },
            "step_dist": {
                "resources": {"instance_type": "Standard_D16s_v5", "instance_count": 4},
            },
        },
    }
    sized_pipe, decs = rs.azureml.size_job(pipe_job, subscription="s1", workspace="w1", engine=eng, mode=Mode.ENFORCE)
    assert len(decs) == 2
    assert sized_pipe["jobs"]["step_a"]["resources"]["instance_type"] != "Standard_D16s_v5"
    assert sized_pipe["jobs"]["step_dist"]["resources"]["instance_type"] == "Standard_D16s_v5"
    denv = read_decision(sized_pipe["jobs"]["step_a"]["environment_variables"])
    assert denv is not None and denv.requested is not None

    # record_from_azureml_job with cpu_mem_container_scoped=True & decision_id extraction.
    rec_scoped = record_from_azureml_job(
        {"name": "r1", "type": "command", "experiment_name": "e", "status": "Completed", "resources": {"instance_type": "Standard_D8s_v5"}, "environment_variables": sized_pipe["jobs"]["step_a"]["environment_variables"]},
        subscription="s1",
        workspace="w1",
        cpu_mem_mb_samples=[2048.0, 4096.0],
        cpu_mem_container_scoped=True,
        cpu_util_pct_samples=[25.0, 50.0],
    )
    assert rec_scoped.memory_peak is not None and rec_scoped.memory_peak.value == pytest.approx(4096.0 * MIB)
    assert rec_scoped.decision_id == denv.decision_id

    # Mocked refresh_prices_from_retail_api.
    page1 = json.dumps({"Items": [{"armSkuName": "Standard_D4s_v5", "productName": "Virtual Machines Dv5 Series", "retailPrice": 0.21, "meterName": "D4s v5"}, {"armSkuName": "Standard_D4s_v5", "productName": "Windows", "retailPrice": 0.99, "meterName": "D4s v5"}], "NextPageLink": "https://prices.azure.com/page2"}).encode()
    page2 = json.dumps({"Items": [{"armSkuName": "Standard_D4s_v5", "productName": "Virtual Machines Dv5 Series", "retailPrice": 0.05, "meterName": "D4s v5 Spot"}], "NextPageLink": None}).encode()
    pages = [page1, page2]

    class FakeResp:
        def __init__(self, body):
            self._body = body

        def read(self):
            return self._body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    with patch("urllib.request.urlopen", side_effect=lambda url, timeout=15.0: FakeResp(pages.pop(0))):
        refreshed = refresh_prices_from_retail_api("eastus")
        d4 = next(s for s in refreshed if s["name"] == "Standard_D4s_v5")
        assert d4["price"]["standard"] == pytest.approx(0.21)
        assert d4["price"]["spot"] == pytest.approx(0.05)

    # Live import_azureml_jobs with NEW `azure-monitor-querymetrics` (MetricsClient.query_resources)
    # verifying CPU and GPU queries are separated so Azure Monitor never 400s!
    now = dt.datetime.now(dt.timezone.utc)
    seen_filters = []

    class FakeMetricsClient:
        def __init__(self, endpoint, cred):
            self.endpoint = endpoint

        def query_resources(self, resource_ids, metric_namespace, metric_names, timespan, granularity, aggregations, filter):
            seen_filters.append((tuple(metric_names), filter))
            if "CpuUtilization" in metric_names:
                return [SimpleNamespace(metrics=[SimpleNamespace(name="CpuUtilization", time_series=[SimpleNamespace(metadata_values={}, data=[SimpleNamespace(maximum=50.0)])])])]
            return [SimpleNamespace(metrics=[SimpleNamespace(name="GpuMemoryUtilizationMegabytes", time_series=[SimpleNamespace(metadata_values={"deviceid": "0"}, data=[SimpleNamespace(maximum=12000.0)])])])]

    fake_ml_mod = types.ModuleType("azure.ai.ml")
    fake_ml_mod.MLClient = lambda cred, sub, rg, ws: SimpleNamespace(
        workspaces=SimpleNamespace(get=lambda name: SimpleNamespace(location="westus2")),
        jobs=SimpleNamespace(
            list=lambda: [
                SimpleNamespace(
                    name="run-oom",
                    type="command",
                    experiment_name="exp1",
                    display_name="exp1",
                    status="Failed",
                    error={"message": "Container OOMKilled exit code 137"},
                    exit_code=137,
                    creation_context=SimpleNamespace(created_at=now - dt.timedelta(minutes=5), last_modified_at=now),
                    resources=SimpleNamespace(instance_type="Standard_NC24ads_A100_v4", instance_count=1),
                )
            ]
        ),
    )
    fake_id_mod = types.ModuleType("azure.identity")
    fake_id_mod.DefaultAzureCredential = lambda: object()
    fake_qm_mod = types.ModuleType("azure.monitor.querymetrics")
    fake_qm_mod.MetricsClient = FakeMetricsClient
    fake_qm_mod.MetricAggregationType = SimpleNamespace(MAXIMUM="Maximum")

    with patch.dict(
        sys.modules,
        {
            "azure": types.ModuleType("azure"),
            "azure.ai": types.ModuleType("azure.ai"),
            "azure.ai.ml": fake_ml_mod,
            "azure.identity": fake_id_mod,
            "azure.monitor": types.ModuleType("azure.monitor"),
            "azure.monitor.querymetrics": fake_qm_mod,
        },
    ):
        res_az = import_azureml_jobs(subscription="s1", resource_group="rg1", workspace="w1", engine=eng)
        assert res_az["inserted"] == 1
        # Verify CpuUtilization query does NOT include DeviceId filter!
        assert any(names == ("CpuUtilization",) and "DeviceId" not in flt for names, flt in seen_filters)
        assert any("GpuMemoryUtilizationMegabytes" in names and "DeviceId eq '*'" in flt for names, flt in seen_filters)

    # CLI catalog.
    assert azure_cli.main(["catalog", "--family", "Dv5"]) == 0


# ── Databricks ───────────────────────────────────────────────────────────


def test_databricks_sdk_dataclass_roundtrip_policy_regex_bundle_and_importer(tmp_path):
    # Catalog helpers: node_type_id, GCP family, GPU accel inference.
    assert len(databricks_catalog("azure")) > 0
    assert len(databricks_catalog("gcp")) > 0
    assert len(databricks_catalog(None)) > len(databricks_catalog("aws"))
    sh_gcp = shape_from_node_type_row({"node_type_id": "n2-standard-8", "num_cores": 8, "memory_mb": 32768})
    assert sh_gcp["name"] == "n2-standard-8" and sh_gcp["family"] == "n2-standard"
    sh_h100 = shape_from_node_type_row({"node_type": "p5.48xlarge", "core_count": 192, "memory_mb": 2097152, "gpu_count": 8})
    assert sh_h100["gpu"] == {"accel": "H100-80G", "count": 8}

    # ClusterPolicy: ALL rule types including regex!
    pol = ClusterPolicy.from_json(
        json.dumps(
            {
                "node_type_id": {"type": "regex", "pattern": r"m5\.(2|4)xlarge"},
                "spark_version": {"type": "fixed", "value": "15.4.x"},
                "init_scripts": {"type": "forbidden"},
                "blocked_type": {"type": "blocklist", "values": ["bad"]},
                "num_workers": {"type": "range", "minValue": 0, "maxValue": 4},
                "any_field": {"type": "unlimited"},
            }
        )
    )
    assert pol.check("node_type_id", "m5.2xlarge")[0] is True
    assert pol.check("node_type_id", "m5.xlarge")[0] is False
    assert pol.check("spark_version", "15.4.x")[0] is True
    assert pol.check("spark_version", "14.3.x")[0] is False
    assert pol.check("init_scripts", "x")[0] is False
    assert pol.check("blocked_type", "bad")[0] is False
    assert pol.check("num_workers", 2)[0] is True
    assert pol.check("num_workers", 8)[0] is False
    assert pol.check("any_field", "anything")[0] is True

    # is_single_node_cluster variants.
    assert is_single_node_cluster({"autoscale": {"min_workers": 1, "max_workers": 4}}) is False
    assert is_single_node_cluster({"spark_conf": {"spark.master": "local[*]"}}) is True
    assert is_single_node_cluster({"custom_tags": {"ResourceClass": "SingleNode"}}) is True

    # CRITICAL SDK REGRESSION: SizedWorkspaceClient.jobs.submit/create MUST preserve SDK dataclass types via from_dict()!
    @dataclass
    class FakeClusterSpec:
        spark_version: str
        node_type_id: str
        num_workers: int = 0
        spark_env_vars: dict = field(default_factory=dict)

        def as_dict(self):
            return {"spark_version": self.spark_version, "node_type_id": self.node_type_id, "num_workers": self.num_workers, "spark_env_vars": dict(self.spark_env_vars)}

        @classmethod
        def from_dict(cls, d):
            return cls(spark_version=d["spark_version"], node_type_id=d["node_type_id"], num_workers=d.get("num_workers", 0), spark_env_vars=d.get("spark_env_vars") or {})

    @dataclass
    class FakeSubmitTask:
        task_key: str
        new_cluster: FakeClusterSpec

        def as_dict(self):
            return {"task_key": self.task_key, "new_cluster": self.new_cluster.as_dict()}

        @classmethod
        def from_dict(cls, d):
            return cls(task_key=d["task_key"], new_cluster=FakeClusterSpec.from_dict(d["new_cluster"]))

    eng = _seed(tmp_path, "databricks://adb.test/default/job/embed/fit")
    received = []

    class StrictDbJobs:
        def submit(self, **kwargs):
            # Real databricks-sdk calls .as_dict() on every task object!
            serialized = [t.as_dict() for t in kwargs["tasks"]]
            received.append(serialized)
            return serialized

        def create(self, **kwargs):
            return self.submit(**kwargs)

    w = rs.databricks.sized(SimpleNamespace(config=SimpleNamespace(host="https://adb.test"), jobs=StrictDbJobs()), engine=eng, cloud="aws", mode=Mode.ENFORCE)
    task_obj = FakeSubmitTask(task_key="fit", new_cluster=FakeClusterSpec(spark_version="15.4.x", node_type_id="m5.4xlarge", num_workers=0))
    w.jobs.submit(run_name="embed", tasks=[task_obj])
    assert len(received) == 1
    assert received[0][0]["new_cluster"]["node_type_id"] != "m5.4xlarge"
    assert read_decision(received[0][0]["new_cluster"]["spark_env_vars"]) is not None

    # YAML bundle with tasks BEFORE job_clusters and driver_node_type_id!
    yaml_bundle = (
        "resources:\n"
        "  jobs:\n"
        "    embed:\n"
        "      name: embed\n"
        "      tasks:\n"
        "        - task_key: fit\n"
        "          new_cluster:\n"
        "            node_type_id: m5.4xlarge\n"
        "            driver_node_type_id: m5.4xlarge\n"
        "            num_workers: 0\n"
        "      job_clusters:\n"
        "        - job_cluster_key: c1\n"
        "          new_cluster:\n"
        "            node_type_id: m5.2xlarge\n"
        "            num_workers: 4\n"
    )
    rewritten, _ = apply_bundle_text(yaml_bundle, workspace="adb.test", cloud="aws", engine=eng, reconcile=True)
    assert "node_type_id: m5.4xlarge" not in rewritten
    assert "driver_node_type_id: m5.4xlarge" not in rewritten
    # Multi-node job_cluster stays unchanged!
    assert "node_type_id: m5.2xlarge" in rewritten

    # Mocked live import_databricks_runs (multi-task + warehouse SQL + host fallback).
    fake_sdk = types.ModuleType("databricks.sdk")
    fake_sdk.WorkspaceClient = lambda: SimpleNamespace(
        config=SimpleNamespace(host="https://adb-live.cloud.databricks.com"),
        statement_execution=SimpleNamespace(
            execute_statement=lambda **kw: SimpleNamespace(
                manifest=SimpleNamespace(schema=SimpleNamespace(columns=[SimpleNamespace(name="cluster_id"), SimpleNamespace(name="cpu_user_percent"), SimpleNamespace(name="cpu_system_percent")])),
                result=SimpleNamespace(data_array=[["c-1", "30.0", "10.0"]]),
            )
        ),
        jobs=SimpleNamespace(
            list_runs=lambda **kw: [
                SimpleNamespace(
                    as_dict=lambda: {
                        "run_id": 101,
                        "run_name": "multi",
                        "state": {"result_state": "SUCCESS"},
                        "tasks": [
                            {"task_key": "t1", "cluster_instance": {"cluster_id": "c-1"}, "new_cluster": {"node_type_id": "m5.4xlarge"}},
                        ],
                    }
                )
            ]
        ),
    )
    with patch.dict(sys.modules, {"databricks": types.ModuleType("databricks"), "databricks.sdk": fake_sdk}):
        imp_res = import_databricks_runs(warehouse_id="wh-1", cloud="aws", engine=eng)
        assert imp_res["inserted"] == 1

    # CLI subcommands: catalog + bundle.
    assert db_cli.main(["catalog", "--cloud", "aws", "--family", "m5"]) == 0
    bfile = tmp_path / "databricks.yml"
    bfile.write_text(yaml_bundle, encoding="utf-8")
    out_file = tmp_path / "out.yml"
    assert db_cli.main(["bundle", str(bfile), "--cloud", "aws", "--out", str(out_file)]) == 0
    assert out_file.exists()
