"""Tests for AWS SageMaker AI & AWS Batch integration (aws.md §10)."""

from __future__ import annotations

import datetime as _dt
import json
import sys
import types
import warnings

import pytest

import rightsizer as rs
from rightsizer import Engine
from rightsizer.aws import (
    aws_fargate_combos,
    batch,
    classify_failure,
    import_batch_jobs,
    import_sagemaker_jobs,
    install,
    is_legal_fargate_combo,
    sagemaker,
    sagemaker_key,
    size_batch_params,
    size_sagemaker_params,
    strip_sdk_job_suffix,
)
from rightsizer.aws import cli as aws_cli

GIB = 1 << 30


def _make_engine(tmp_path, *, mode: str = "enforce") -> Engine:
    return Engine(
        {
            "history": {"uri": f"file://{tmp_path / 'store'}", "durable": True, "shared": True},
            "policy": {"mode": mode},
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
                "invocation_id": f"inv-{i}",
                "attempt": 1,
                "started_at": (now - _dt.timedelta(hours=n - i)).isoformat().replace("+00:00", "Z"),
                "requested": {"requests": {"cpu": 16000, "memory": int(prior_mem_gib * GIB)}, "limits": {}},
                "status": "succeeded",
                "status_confidence": "observed",
                "memory_peak": {"value": float(peak_gib * GIB), "censor": "exact", "resolution_s": 0.5},
                "cpu_mean": {"value": 1.2, "censor": "exact", "resolution_s": 0.5},
                "duration_s": 120.0,
                "source": {"kind": "importer", "platform": "aws"},
                "trust": "verified",
            }
        )
    eng.import_runs(recs)


def test_sagemaker_naming_and_failure_classification():
    assert strip_sdk_job_suffix("fraud_train-2026-04-01-12-30-45-123") == "fraud-train"
    assert strip_sdk_job_suffix("fraud_train-rs2") == "fraud-train"
    assert sagemaker_key("123", "ml-role", "training", "fraud_train-2026-04-01-12-30-45-123") == "aws://123/ml-role/training/fraud-train"
    assert sagemaker_key("123", "ml-role", "training", "x", tags=[{"Key": "rightsizer:key", "Value": "custom/key"}]) == "aws://123/ml-role/training/custom/key"

    assert classify_failure(status="Completed") == ("succeeded", "observed")
    assert classify_failure(status="Failed", failure_reason="RuntimeError: CUDA out of memory") == ("gpu_oom", "observed")
    assert classify_failure(status="Failed", exit_code=137, status_reason="OutOfMemoryError: Container killed") == ("oom_killed", "observed")
    assert classify_failure(status="Failed", exit_code=137) == ("oom_killed", "inferred")
    assert classify_failure(status="Failed", failure_reason="MaxRuntimeExceeded") == ("timeout", "observed")
    assert classify_failure(status="Failed", failure_reason="SpotInterrupted") == ("preempted", "observed")


def test_sagemaker_training_sizing_idempotency_and_holds(tmp_path, monkeypatch):
    eng = _make_engine(tmp_path)
    key = "aws://111/ml-role/training/fraud-train"
    _seed_history(eng, key, prior_mem_gib=60, peak_gib=6.0, n=8)

    params = {
        "TrainingJobName": "fraud-train-2026-04-01-12-00-00-001",
        "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1},
    }
    sized, decs = size_sagemaker_params("CreateTrainingJob", params, engine=eng, account="111", role="ml-role")
    assert len(decs) == 1
    assert sized["ResourceConfig"]["InstanceType"] != "ml.m5.4xlarge"
    from rightsizer_runtime.env import read_decision

    denv = read_decision(sized["Environment"])
    assert denv is not None and denv.decision_id == decs[0]["decision_id"]
    # Tags off by default (aws.md §2.2).
    assert "Tags" not in sized

    # Idempotent: second call sees RIGHTSIZER_DECISION marker and skips.
    sized2, decs2 = size_sagemaker_params("CreateTrainingJob", sized, engine=eng, account="111", role="ml-role")
    assert decs2 == []
    assert sized2 == sized

    # Warm pool (KeepAlivePeriodInSeconds > 0) held.
    warm = {
        "TrainingJobName": "fraud-train-2026-04-01-12-00-00-002",
        "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1, "KeepAlivePeriodInSeconds": 300},
    }
    warm_out, _ = size_sagemaker_params("CreateTrainingJob", warm, engine=eng, account="111", role="ml-role")
    assert warm_out["ResourceConfig"]["InstanceType"] == "ml.m5.4xlarge"

    # RIGHTSIZER_DECIDED in process env -> stamps marker only, never mutates instance type.
    monkeypatch.setenv("RIGHTSIZER_DECIDED", "dec-upstream-99")
    decided_out, decs3 = size_sagemaker_params("CreateTrainingJob", params, engine=eng, account="111", role="ml-role")
    assert decided_out["ResourceConfig"]["InstanceType"] == "ml.m5.4xlarge"
    assert decided_out["Environment"]["RIGHTSIZER_DECISION"] == "dec-upstream-99"
    assert decs3[0]["skipped"] == "already_decided_env"


def test_aws_review_regressions(tmp_path):
    # 1. strip_sdk_job_suffix strips -rs2 before timestamp so ladder attempts share one WorkloadKey.
    assert strip_sdk_job_suffix("fraud_train-2026-04-01-12-30-45-123-rs2") == "fraud-train"

    # 2. EKS Batch sizing mutates eksPropertiesOverride and never injects containerOverrides.
    eng = _make_engine(tmp_path)
    _seed_history(eng, "aws://111/ml-role/batch/eks-job", prior_mem_gib=32, peak_gib=2.0, n=8)
    eks_params = {
        "jobName": "eks-job",
        "eksPropertiesOverride": {
            "podProperties": {
                "containers": [
                    {
                        "name": "main",
                        "resources": {"requests": {"cpu": "4", "memory": "32Gi"}, "limits": {"cpu": "4", "memory": "32Gi"}},
                    }
                ]
            }
        },
    }
    sized_eks, decs_eks = size_batch_params("SubmitJob", eks_params, engine=eng, account="111", role="ml-role")
    assert len(decs_eks) == 1
    assert "containerOverrides" not in sized_eks
    c0 = sized_eks["eksPropertiesOverride"]["podProperties"]["containers"][0]
    assert any(e["name"] == "RIGHTSIZER_DECISION" for e in c0.get("env", []))

    # 3. SageMaker GPU VRAM derived from catalog accel (H100 = 80 GiB, not hardcoded 24 GiB).
    sm_recs = import_sagemaker_jobs(
        [{"TrainingJobName": "h100-run", "TrainingJobStatus": "Completed", "ResourceConfig": {"InstanceType": "ml.p5.48xlarge"}}],
        metrics_by_job={"h100-run": {"GPUMemoryUtilization": 50.0}},
    )
    assert len(sm_recs) == 1
    assert abs(sm_recs[0]["gpu_memory_peak"]["value"] - 40.0 * GIB) < 1e6

    # 4. import_batch_jobs skips SageMaker dicts in mixed `--service all` payloads.
    mixed = [
        {"TrainingJobName": "sm-only", "TrainingJobStatus": "Completed", "ResourceConfig": {"InstanceType": "ml.m5.xlarge"}},
        {"jobId": "b-1", "jobName": "batch-only", "status": "SUCCEEDED", "container": {"resourceRequirements": [{"type": "MEMORY", "value": "4096"}]}},
    ]
    b_recs = import_batch_jobs(mixed)
    assert len(b_recs) == 1 and b_recs[0]["invocation_id"] == "b-1"


def test_sagemaker_pipeline_and_update_pipeline_never_tags(tmp_path):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "aws://111/ml-role/training/pipe/Train", prior_mem_gib=60, peak_gib=6.0, n=8)
    pdef = {
        "Steps": [
            {
                "Name": "Train",
                "Type": "Training",
                "Arguments": {"ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}},
            },
            {
                "Name": "ParamStep",
                "Type": "Processing",
                "Arguments": {"ProcessingResources": {"ClusterConfig": {"InstanceType": {"Get": "Parameters.Inst"}, "InstanceCount": 1}}},
            },
        ]
    }
    # Deploy-time CreatePipeline without reconcile holds reductions.
    p = {"PipelineName": "pipe", "PipelineDefinition": json.dumps(pdef)}
    out_no_rec, _ = size_sagemaker_params("CreatePipeline", p, engine=eng, account="111", role="ml-role", tag="on", reconcile=False)
    parsed_no_rec = json.loads(out_no_rec["PipelineDefinition"])
    assert parsed_no_rec["Steps"][0]["Arguments"]["ResourceConfig"]["InstanceType"] == "ml.m5.4xlarge"
    assert any(t["Key"] == "rightsizer:decision-id" for t in out_no_rec.get("Tags", []))

    # UpdatePipeline with reconcile=True rewrites step AND NEVER adds Tags (aws.md §2.2).
    out_upd, _ = size_sagemaker_params("UpdatePipeline", p, engine=eng, account="111", role="ml-role", tag="on", reconcile=True)
    parsed_upd = json.loads(out_upd["PipelineDefinition"])
    assert parsed_upd["Steps"][0]["Arguments"]["ResourceConfig"]["InstanceType"] != "ml.m5.4xlarge"
    assert parsed_upd["Steps"][1]["Arguments"]["ProcessingResources"]["ClusterConfig"]["InstanceType"] == {"Get": "Parameters.Inst"}
    assert "Tags" not in out_upd


def test_sagemaker_caller_owned_ladder_and_checkpoint_preservation(tmp_path):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "aws://111/ml-role/training/ladder-job", prior_mem_gib=60, peak_gib=6.0, n=8)

    submitted = []

    def fake_submit(p):
        submitted.append(p)
        return {"TrainingJobArn": f"arn:aws:sagemaker:us-east-1:111:training-job/{p['TrainingJobName']}"}

    polls = [
        {"TrainingJobStatus": "Failed", "FailureReason": "AlgorithmError: OutOfMemoryError (exit code 137)"},
        {"TrainingJobStatus": "Completed"},
    ]

    def fake_poll(job_name, resp):
        return polls.pop(0)

    res = sagemaker.run(
        {
            "TrainingJobName": "ladder-job",
            "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1},
            "CheckpointConfig": {"S3Uri": "s3://my-bucket/ckpts/ladder-job/"},
        },
        submit_fn=fake_submit,
        poll_fn=fake_poll,
        wait=True,
        max_attempts=3,
        engine=eng,
        account="111",
        role="ml-role",
    )
    assert res["status"] == "succeeded"
    assert len(submitted) == 2
    assert submitted[0]["TrainingJobName"] == "ladder-job"
    assert submitted[1]["TrainingJobName"] == "ladder-job-rs2"
    # CheckpointConfig.S3Uri preserved across attempts.
    assert submitted[1]["CheckpointConfig"]["S3Uri"] == "s3://my-bucket/ckpts/ladder-job/"

    # Non-OOM failure stops immediately without retrying.
    non_oom_calls = []
    res_fail = sagemaker.run(
        {"TrainingJobName": "code-bug", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}},
        submit_fn=lambda p: non_oom_calls.append(p) or {},
        poll_fn=lambda name, r: {"TrainingJobStatus": "Failed", "FailureReason": "ValueError: bad column"},
        wait=True,
        max_attempts=3,
        engine=eng,
    )
    assert res_fail["status"] == "failed"
    assert len(non_oom_calls) == 1


def test_aws_batch_fargate_combos_service_job_and_ladder(tmp_path):
    assert is_legal_fargate_combo(0.25, 512)
    assert is_legal_fargate_combo(4.0, 16384)
    assert not is_legal_fargate_combo(0.25, 16384)
    assert len(aws_fargate_combos()) == 8

    eng = _make_engine(tmp_path)
    _seed_history(eng, "aws://111/ml-role/batch/etl", prior_mem_gib=16, peak_gib=2.0, n=8)
    params = {
        "jobName": "etl",
        "platformCapabilities": ["FARGATE"],
        "containerOverrides": {"resourceRequirements": [{"type": "VCPU", "value": "4"}, {"type": "MEMORY", "value": "16384"}]},
    }
    sized, decs = size_batch_params("SubmitJob", params, engine=eng, account="111", role="ml-role")
    assert len(decs) == 1
    rr = {r["type"]: r["value"] for r in sized["containerOverrides"]["resourceRequirements"]}
    assert is_legal_fargate_combo(float(rr["VCPU"]), int(rr["MEMORY"]))

    # SubmitServiceJob wraps CreateTrainingJob JSON payload.
    _seed_history(eng, "aws://111/ml-role/training/svc-train", prior_mem_gib=60, peak_gib=6.0, n=8)
    svc = {
        "jobName": "svc-wrapper",
        "serviceRequestPayload": json.dumps(
            {"TrainingJobName": "svc-train", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}}
        ),
    }
    svc_out, svc_decs = size_batch_params("SubmitServiceJob", svc, engine=eng, account="111", role="ml-role")
    assert len(svc_decs) == 1
    inner = json.loads(svc_out["serviceRequestPayload"])
    assert inner["ResourceConfig"]["InstanceType"] != "ml.m5.4xlarge"

    # Batch caller ladder escalates on exitCode 137.
    sub_log = []
    poll_seq = [
        {"status": "FAILED", "container": {"exitCode": 137, "reason": "OutOfMemoryError"}},
        {"status": "SUCCEEDED", "container": {"exitCode": 0}},
    ]
    b_res = batch.submit(
        params,
        submit_fn=lambda p: sub_log.append(p) or {"jobId": f"id-{len(sub_log)}"},
        poll_fn=lambda jid, r: poll_seq.pop(0),
        wait=True,
        max_attempts=3,
        engine=eng,
        account="111",
        role="ml-role",
    )
    assert b_res["status"] == "succeeded"
    assert len(sub_log) == 2
    assert sub_log[1]["jobName"] == "etl-rs2"


def test_botocore_event_emitter_and_v3_cache_warning(tmp_path, monkeypatch):
    eng = _make_engine(tmp_path)
    _seed_history(eng, "aws://111/ml-role/training/hook-job", prior_mem_gib=60, peak_gib=6.0, n=8)

    class FakeEmitter:
        def __init__(self):
            self.handlers = {}

        def register(self, event_name, handler, unique_id=None):
            self.handlers[event_name] = handler

    class FakeSession:
        def __init__(self):
            self.events = FakeEmitter()

    # Simulate populated SageMaker v3 cache -> emits RuntimeWarning.
    fake_mod = types.ModuleType("sagemaker.core.utils.utils")
    fake_mod._client_cache = {"sagemaker": object()}
    monkeypatch.setitem(sys.modules, "sagemaker.core.utils.utils", fake_mod)

    sess = FakeSession()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ok = install(session=sess, engine=eng, account="111", role="ml-role")
    assert ok is True
    assert any("sagemaker.core.utils.utils" in str(w.message) for w in caught)
    assert len(sess.events.handlers) == 7

    # Fire CreateTrainingJob hook in-place.
    p = {"TrainingJobName": "hook-job", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}}
    sess.events.handlers["before-parameter-build.sagemaker.CreateTrainingJob"](params=p, model=None)
    assert p["ResourceConfig"]["InstanceType"] != "ml.m5.4xlarge"
    assert "RIGHTSIZER_DECISION" in p["Environment"]


def test_aws_importers_and_cli(tmp_path):
    sm_recs = import_sagemaker_jobs(
        [
            {
                "TrainingJobName": "cls-2026-04-01-10-00-00-000",
                "TrainingJobStatus": "Completed",
                "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1},
                "Environment": {"RIGHTSIZER_DECISION": "dec-1"},
            }
        ],
        metrics_by_job={"cls-2026-04-01-10-00-00-000": {"MemoryUtilization": 25.0, "CPUUtilization": 200.0}},
        account="111",
        role="ml-role",
    )
    assert len(sm_recs) == 1
    assert sm_recs[0]["key"] == "aws://111/ml-role/training/cls"
    assert sm_recs[0]["memory_peak"]["resolution_s"] == 60.0
    assert sm_recs[0]["cpu_mean"]["value"] == pytest.approx(2.0)

    b_recs = import_batch_jobs(
        [
            {
                "jobId": "b-1",
                "jobName": "etl-1",
                "status": "FAILED",
                "container": {
                    "exitCode": 137,
                    "reason": "OutOfMemoryError",
                    "resourceRequirements": [{"type": "VCPU", "value": "2"}, {"type": "MEMORY", "value": "4096"}],
                },
            }
        ],
        account="111",
        role="ml-role",
    )
    assert b_recs[0]["status"] == "oom_killed"
    assert b_recs[0]["key"] == "aws://111/ml-role/batch/etl-1"

    assert aws_cli.main(["catalog", "--service", "fargate"]) == 0
