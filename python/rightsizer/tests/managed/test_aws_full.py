"""Comprehensive unit tests for ``rightsizer.aws`` (catalog, hooks, importers, ladders, CLI)."""

from __future__ import annotations

import datetime as _dt
import json
import sys
import types
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from rightsizer import Engine
from rightsizer.aws import (
    attach_client,
    aws_batch_ec2_catalog,
    aws_fargate_combos,
    batch,
    batch_key,
    classify_failure,
    import_batch,
    import_batch_jobs,
    import_sagemaker,
    import_sagemaker_jobs,
    is_legal_fargate_combo,
    sagemaker,
    sagemaker_catalog,
    size_batch_params,
    size_sagemaker_params,
    uninstall,
)
from rightsizer.aws import _hook, cli as aws_cli
from rightsizer.aws._catalog import bytes_to_mib_ceil, filter_sagemaker_catalog, format_vcpu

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
                "invocation_id": f"i-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": {"cpu": 16000, "memory": int(prior_mem_gib * GIB)}, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 0.5},
                "cpu_mean": {"value": 1.0, "censor": "exact", "resolution_s": 0.5},
                "duration_s": 60.0,
                "source": {"kind": "importer", "platform": "aws"},
                "trust": "verified",
            }
            for i in range(n)
        ]
    )


def test_aws_catalog_helpers_and_fargate_32_vcpu_exact_table():
    ec2 = aws_batch_ec2_catalog()
    assert any(s["name"] == "m5.4xlarge" for s in ec2)
    assert format_vcpu(250) == "0.25"
    assert format_vcpu(2000) == "2"
    assert bytes_to_mib_ceil(1) == 1
    assert bytes_to_mib_ceil(2 * MIB + 1) == 3

    # Exact AWS Batch on Fargate 32 vCPU options: 60 GiB, 120 GiB, 244 GiB.
    assert is_legal_fargate_combo(32.0, 61440)
    assert is_legal_fargate_combo(32.0, 122880)
    assert is_legal_fargate_combo(32.0, 249856)
    assert not is_legal_fargate_combo(32.0, 65536)
    assert not is_legal_fargate_combo(32.0, 131072)

    # Same-GPU-count filtering invariant.
    cat = sagemaker_catalog()
    g5_1gpu = filter_sagemaker_catalog(cat, "ml.g5.4xlarge", families=["ml.g5", "ml.g6"])
    assert all(s.get("gpu") and s["gpu"]["count"] == 1 for s in g5_1gpu)
    assert not any(s["name"] == "ml.g5.12xlarge" for s in g5_1gpu)

    cpu_only = filter_sagemaker_catalog(cat, "ml.m5.4xlarge", families=["ml.m5", "ml.g5"])
    assert all(s.get("gpu") is None for s in cpu_only)


def test_sagemaker_processing_transform_holds_tags_and_256_char_env(tmp_path):
    eng = _make_engine(tmp_path)
    _seed(eng, "aws://111/r/processing/proc-job", prior_mem_gib=60, peak_gib=4.0)
    _seed(eng, "aws://111/r/transform/xform-job", prior_mem_gib=60, peak_gib=4.0)

    # CreateProcessingJob: resizes AND caps Environment value at 256 chars (AWS API limit).
    proc_params = {
        "ProcessingJobName": "proc-job",
        "ProcessingResources": {"ClusterConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}},
    }
    proc_out, proc_decs = size_sagemaker_params("CreateProcessingJob", proc_params, engine=eng, account="111", role="r")
    assert len(proc_decs) == 1
    assert proc_out["ProcessingResources"]["ClusterConfig"]["InstanceType"] != "ml.m5.4xlarge"
    assert len(proc_out["Environment"]["RIGHTSIZER_DECISION"]) <= 256

    # CreateTransformJob with InstanceCount > 1 is data-parallel (NOT held).
    tx_params = {
        "TransformJobName": "xform-job",
        "TransformResources": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 4},
    }
    tx_out, _ = size_sagemaker_params("CreateTransformJob", tx_params, engine=eng, account="111", role="r")
    assert tx_out["TransformResources"]["InstanceType"] != "ml.m5.4xlarge"

    # Holds: InstanceGroups, TrainingPlanArn, InstancePreferences, Training InstanceCount > 1.
    for extra_rc in (
        {"InstanceGroups": [{"InstanceGroupName": "g1", "InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}]},
        {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 2},
        {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1, "TrainingPlanArn": "arn:aws:sagemaker:us-east-1:111:training-plan/tp"},
        {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1, "InstancePreferences": [{"InstanceType": "ml.m5.4xlarge"}]},
    ):
        p = {"TrainingJobName": "proc-job", "ResourceConfig": extra_rc}
        out, _ = size_sagemaker_params("CreateTrainingJob", p, engine=eng, account="111", role="r")
        if "InstanceType" in extra_rc:
            assert out["ResourceConfig"]["InstanceType"] == "ml.m5.4xlarge"

    # Pipeline Environment param ref is never mutated.
    pdef = {
        "Steps": [
            {
                "Name": "S1",
                "Type": "Training",
                "Arguments": {
                    "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1},
                    "Environment": {"Get": "Parameters.EnvMap"},
                },
            }
        ]
    }
    p_out, _ = size_sagemaker_params("CreatePipeline", {"PipelineName": "p", "PipelineDefinition": pdef}, engine=eng, account="111", role="r")
    assert p_out["PipelineDefinition"]["Steps"][0]["Arguments"]["Environment"] == {"Get": "Parameters.EnvMap"}

    # Auto tagging probes IAM SimulatePrincipalPolicy (with mocked iam_client).
    _hook._INSTALLED_LOCK_STATE["tag_allowed_cache"] = None

    class FakeIam:
        principal_arn = "arn:aws:iam::111:role/r"

        def simulate_principal_policy(self, PolicySourceArn, ActionNames):
            return {"EvaluationResults": [{"EvalDecision": "allowed"}]}

    tagged, _ = size_sagemaker_params("CreateProcessingJob", proc_params, engine=eng, account="111", role="r", tag="auto", iam_client=FakeIam())
    assert any(t["Key"] == "rightsizer:decision-id" for t in tagged.get("Tags", []))
    _hook._INSTALLED_LOCK_STATE["tag_allowed_cache"] = None


def test_batch_ec2_linux_floor_array_service_job_and_hook_validation(tmp_path):
    eng = _make_engine(tmp_path)
    _seed(eng, "aws://111/r/batch/ec2-job", prior_mem_gib=16, peak_gib=2.0)

    # Empty SubmitJob without containerProperties/containerOverrides is left untouched (safe for unknown platform).
    bare = {"jobName": "ec2-job", "jobQueue": "q", "jobDefinition": "def:1"}
    bare_out, bare_decs = size_batch_params("SubmitJob", bare, engine=eng, account="111", role="r")
    assert bare_out == bare and bare_decs == []

    # EC2 with linuxParameters.sharedMemorySize sets memory floor (> 6144 MiB) + array group.
    ec2_p = {
        "jobName": "ec2-job",
        "jobDefinition": "def:1",
        "arrayProperties": {"size": 10},
        "retryStrategy": {"attempts": 3},
        "timeout": {"attemptDurationSeconds": 1800},
        "containerProperties": {
            "vcpus": 4,
            "memory": 16384,
            "linuxParameters": {"sharedMemorySize": 6144, "tmpfs": [{"size": 1024}]},
        },
    }
    ec2_out, decs = size_batch_params("SubmitJob", ec2_p, engine=eng, account="111", role="r")
    assert len(decs) == 1
    rr = {r["type"]: r["value"] for r in ec2_out["containerOverrides"]["resourceRequirements"]}
    assert int(rr["MEMORY"]) > 6144

    # nodeOverrides marker skips re-sizing (idempotency).
    node_p = {
        "jobName": "ec2-job",
        "nodeOverrides": {"nodePropertyOverrides": [{"containerOverrides": {"environment": [{"name": "RIGHTSIZER_DECISION", "value": "dec-1"}]}}]},
    }
    assert size_batch_params("SubmitJob", node_p, engine=eng)[1] == []

    # SubmitServiceJob with non-SAGEMAKER_TRAINING serviceJobType is skipped safely.
    other_svc = {"jobName": "s", "serviceJobType": "OTHER_SERVICE", "serviceRequestPayload": "{}"}
    assert size_batch_params("SubmitServiceJob", other_svc, engine=eng)[1] == []

    # attach_client + S1 validation rejection rolls back params cleanly.
    events_reg = {}
    fake_client = SimpleNamespace(meta=SimpleNamespace(events=SimpleNamespace(register=lambda name, fn, unique_id=None: events_reg.setdefault(name, fn))))
    attach_client(fake_client, "sagemaker", engine=eng, account="111", role="r")
    assert "before-parameter-build.sagemaker.CreateTrainingJob" in events_reg

    with patch.object(_hook, "_validate_with_botocore", return_value=False):
        p = {"TrainingJobName": "proc-job", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}}
        orig = json.loads(json.dumps(p))
        events_reg["before-parameter-build.sagemaker.CreateTrainingJob"](params=p, model=SimpleNamespace(input_shape=object()))
        assert p == orig

    # uninstall() is safe when not globally installed.
    uninstall()


def test_aws_importers_live_mocked_and_missing_boto3(tmp_path):
    # Live import_sagemaker with pagination + CloudWatch metrics.
    class FakeSm:
        def list_training_jobs(self, **kw):
            if kw.get("NextToken"):
                return {"TrainingJobSummaries": [{"TrainingJobName": "t2"}]}
            return {"TrainingJobSummaries": [{"TrainingJobName": "t1"}], "NextToken": "p2"}

        def describe_training_job(self, TrainingJobName):
            return {
                "TrainingJobName": TrainingJobName,
                "TrainingJobStatus": "Completed",
                "ResourceConfig": {"InstanceType": "ml.m5.2xlarge"},
                "TrainingStartTime": _dt.datetime(2026, 1, 1, 0, 0, tzinfo=_dt.timezone.utc),
                "TrainingEndTime": _dt.datetime(2026, 1, 1, 0, 10, tzinfo=_dt.timezone.utc),
            }

        def list_processing_jobs(self, **kw):
            return {"ProcessingJobSummaries": [{"ProcessingJobName": "p1"}]}

        def describe_processing_job(self, ProcessingJobName):
            return {"ProcessingJobName": ProcessingJobName, "ProcessingJobStatus": "Completed", "ProcessingResources": {"ClusterConfig": {"InstanceType": "ml.m5.xlarge"}}}

        def list_transform_jobs(self, **kw):
            return {"TransformJobSummaries": [{"TransformJobName": "x1"}]}

        def describe_transform_job(self, TransformJobName):
            return {"TransformJobName": TransformJobName, "TransformJobStatus": "Completed", "TransformResources": {"InstanceType": "ml.m5.xlarge"}}

    class FakeCw:
        def get_metric_statistics(self, MetricName, Statistics, **kw):
            return {"Datapoints": [{Statistics[0]: 42.0}]}

    eng = _make_engine(tmp_path)
    res_sm = import_sagemaker(since="30d", account="111", role="r", engine=eng, sm_client=FakeSm(), cw_client=FakeCw())
    assert res_sm["inserted"] == 4

    # Live import_batch with queue discovery + pagination.
    now_ms = int(_dt.datetime.now(tz=_dt.timezone.utc).timestamp() * 1000)

    class FakeBatch:
        def describe_job_queues(self, **kw):
            return {"jobQueues": [{"jobQueueName": "q1"}]}

        def list_jobs(self, jobQueue, jobStatus, **kw):
            if jobStatus == "SUCCEEDED":
                return {"jobSummaryList": [{"jobId": "j1", "createdAt": now_ms}]}
            return {"jobSummaryList": []}

        def describe_jobs(self, jobs):
            return {
                "jobs": [
                    {
                        "jobId": "j1",
                        "jobName": "etl",
                        "status": "SUCCEEDED",
                        "startedAt": now_ms,
                        "stoppedAt": now_ms + 60_000,
                        "container": {"vcpus": 2, "memory": 4096},
                    }
                ]
            }

    res_b = import_batch(since="30d", account="111", role="r", engine=eng, batch_client=FakeBatch())
    assert res_b["inserted"] == 1

    # Missing boto3 gives clear rightsizer[aws] install hint.
    with patch.dict(sys.modules, {"boto3": None}):
        with pytest.raises(RuntimeError, match=r"rightsizer\[aws\]"):
            import_sagemaker()
        with pytest.raises(RuntimeError, match=r"rightsizer\[aws\]"):
            import_batch()
        with pytest.raises(RuntimeError, match=r"rightsizer\[aws\]"):
            sagemaker.run({"TrainingJobName": "x"})
        with pytest.raises(RuntimeError, match=r"rightsizer\[aws\]"):
            batch.submit({"jobName": "x"})


def test_sagemaker_and_batch_ladders_edge_cases_and_cli(tmp_path, capsys):
    eng = _make_engine(tmp_path)
    _seed(eng, "aws://111/r/batch/eks-ladder", prior_mem_gib=16, peak_gib=2.0)

    # wait=False returns immediately.
    r_nowait = sagemaker.run(
        {"TrainingJobName": "a" * 60 + "-2026-01-01-00-00-00-000", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge"}},
        submit_fn=lambda p: {"ok": True},
        wait=False,
        engine=eng,
    )
    assert r_nowait["status"] == "submitted"

    # Unsupported SageMaker operation raises ValueError.
    with pytest.raises(ValueError, match="unsupported SageMaker operation"):
        sagemaker.run({"TrainingJobName": "x"}, operation="CreateHyperParameterTuningJob", client=object())

    # EKS Batch ladder strips stale RIGHTSIZER_DECISION from eksPropertiesOverride across attempts.
    eks_submits = []
    polls = [
        {"status": "FAILED", "container": {"exitCode": 137, "reason": "OutOfMemoryError"}},
        {"status": "SUCCEEDED", "container": {"exitCode": 0}},
    ]
    eks_params = {
        "jobName": "eks-ladder",
        "eksPropertiesOverride": {
            "podProperties": {
                "containers": [
                    {
                        "name": "main",
                        "resources": {"requests": {"cpu": "4", "memory": "16Gi"}, "limits": {"cpu": "4", "memory": "16Gi"}},
                        "env": [{"name": "RIGHTSIZER_DECISION", "value": "stale-id"}],
                    }
                ]
            }
        },
    }
    res_eks = batch.submit(
        eks_params,
        submit_fn=lambda p: eks_submits.append(p) or {"jobId": f"id-{len(eks_submits)}"},
        poll_fn=lambda jid, r: polls.pop(0),
        wait=True,
        max_attempts=3,
        engine=eng,
        account="111",
        role="r",
    )
    assert res_eks["status"] == "succeeded" and len(eks_submits) == 2

    # CLI subcommands: catalog + import --from-json + batch_key fallback to jobDefinition.
    assert batch_key("111", "r", "", job_definition="arn:aws:batch:us-east-1:111:job-definition/my-def:3") == "aws://111/r/batch/my-def"
    assert aws_cli.main(["catalog", "--service", "sagemaker"]) == 0
    assert aws_cli.main(["catalog", "--service", "ec2"]) == 0
    payload_file = tmp_path / "jobs.json"
    payload_file.write_text(
        json.dumps(
            {
                "jobs": [
                    {"TrainingJobName": "t1", "TrainingJobStatus": "Completed", "ResourceConfig": {"InstanceType": "ml.m5.xlarge"}},
                    {"jobId": "b1", "jobName": "b1", "status": "SUCCEEDED", "container": {"vcpus": 2, "memory": 4096}},
                ],
                "metrics": {"b1": {"MemoryUtilized": 1024, "cpu_mean_cores": 0.5}},
            }
        ),
        encoding="utf-8",
    )
    assert aws_cli.main(["import", "--from-json", str(payload_file), "--store", f"file://{tmp_path / 'cli_store'}"]) == 0
    out = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert out["inserted"] == 2
