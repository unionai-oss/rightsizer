//! End-to-end CLI tests for Vertex AI, Azure ML, and Databricks (`recommend -p`,
//! `explain -p`, `apply -p`, `audit`).

use assert_cmd::Command;
use rightsizer_core::{Bytes, Censor, Confidence, Measurement, MilliCpu, OutcomeSource, Requests, ResourceSpec, RunRecord, RunStatus, Trust, WorkloadKey};

fn rsz() -> Command {
    #[allow(deprecated)]
    Command::cargo_bin("rsz").expect("rsz binary")
}

fn write_history_jsonl(path: &std::path::Path, key: &str, prior_mem_gib: u64, peak_gib: f64, n: usize) {
    let now = chrono::Utc::now();
    let mut lines = String::new();
    for i in 0..n {
        let rec = RunRecord {
            v: rightsizer_core::WIRE_VERSION,
            key: WorkloadKey::parse(key).unwrap(),
            cluster: None,
            invocation_id: format!("inv-{i}"),
            attempt: 1,
            decision_id: None,
            started_at: now - chrono::Duration::hours((n - i) as i64),
            inputs: vec![],
            code_digest: None,
            requested: Some(ResourceSpec {
                requests: Requests { memory: Some(Bytes::gib(prior_mem_gib)), cpu: Some(MilliCpu(8000)), ..Default::default() },
                limits: Default::default(),
            }),
            origin_prior: None,
            status: RunStatus::Succeeded,
            status_confidence: Confidence::Observed,
            memory_peak: Some(Measurement { value: peak_gib * (1u64 << 30) as f64, censor: Censor::Exact, resolution_s: Some(0.5) }),
            cpu_mean: Some(Measurement::exact(1.0)),
            cpu_peak_window: Some(Measurement::exact(1.5)),
            cpu_throttled_frac: None,
            gpu_memory_peak: None,
            gpu_util_mean: None,
            t_peak_frac: None,
            duration_s: Some(120.0),
            staged_bytes: None,
            source: OutcomeSource::Importer { platform: WorkloadKey::parse(key).unwrap().platform },
            trust: Trust::Verified,
        };
        lines.push_str(&serde_json::to_string(&rec).unwrap());
        lines.push('\n');
    }
    std::fs::write(path, lines).unwrap();
}

#[test]
fn vertex_recommend_apply_and_audit() {
    let dir = tempfile::tempdir().unwrap();
    let store = format!("file://{}", dir.path().join("store").display());
    let cfg = dir.path().join("rsz.toml");
    std::fs::write(
        &cfg,
        format!(
            "[history]\nuri = {store:?}\ndurable = true\nshared = true\n\n\
             [policy]\nmode = \"enforce\"\n\n\
             [vertex]\nproject = \"acme\"\nprincipal = \"ml@acme.iam.gserviceaccount.com\"\n"
        ),
    )
    .unwrap();

    let job_file = dir.path().join("vertex_job.yaml");
    std::fs::write(
        &job_file,
        "displayName: train-v1\njobSpec:\n  workerPoolSpecs:\n    - replicaCount: 1\n      machineSpec:\n        machineType: n2-standard-16\n      containerSpec:\n        imageUri: gcr.io/acme/train:1\n",
    )
    .unwrap();

    let hist = dir.path().join("hist.jsonl");
    write_history_jsonl(&hist, "gcp://acme/ml@acme.iam.gserviceaccount.com/custom-job/train-v1", 60, 6.0, 6);

    rsz().args(["--config", cfg.to_str().unwrap(), "history", "import", "jsonl", hist.to_str().unwrap()]).assert().success();

    // Recommend outputs a decision with a smaller catalog shape.
    let out = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "vertex", job_file.to_str().unwrap()]).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let shape = v["shape"].as_str().expect("decision shape");
    assert_ne!(shape, "n2-standard-16");

    // Deploy-time apply WITHOUT --reconcile holds reductions (leaves n2-standard-16 untouched).
    let no_rec = rsz().args(["--config", cfg.to_str().unwrap(), "apply", "-p", "vertex", job_file.to_str().unwrap()]).output().unwrap();
    assert!(no_rec.status.success(), "stderr: {}", String::from_utf8_lossy(&no_rec.stderr));
    assert!(String::from_utf8_lossy(&no_rec.stdout).contains("n2-standard-16"));

    // Deploy-time apply WITH --reconcile rewrites machineType.
    let rec = rsz().args(["--config", cfg.to_str().unwrap(), "apply", "-p", "vertex", "--reconcile", job_file.to_str().unwrap()]).output().unwrap();
    assert!(rec.status.success(), "stderr: {}", String::from_utf8_lossy(&rec.stderr));
    let rewritten = String::from_utf8_lossy(&rec.stdout);
    assert!(rewritten.contains(shape), "rewritten:\n{rewritten}");
    assert!(!rewritten.contains("n2-standard-16"));

    // Audit produces JSON report with platform metadata.
    let aud = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "audit", "vertex", "--since", "30d"]).output().unwrap();
    assert!(aud.status.success(), "stderr: {}", String::from_utf8_lossy(&aud.stderr));
    let av: serde_json::Value = serde_json::from_slice(&aud.stdout).unwrap();
    assert_eq!(av["platform"], "vertex");
    assert!(av["tier_note"].as_str().unwrap().contains("Vertex AI"));
}

#[test]
fn azureml_and_databricks_recommend() {
    let dir = tempfile::tempdir().unwrap();
    let store = format!("file://{}", dir.path().join("store").display());
    let cfg = dir.path().join("rsz.toml");
    std::fs::write(
        &cfg,
        format!(
            "[history]\nuri = {store:?}\n\n\
             [azureml]\nsubscription = \"sub1\"\nworkspace = \"ws1\"\nprincipal = \"dev\"\n\n\
             [databricks]\nworkspace = \"adb1\"\nrun_as = \"svc\"\ncloud = \"aws\"\n"
        ),
    )
    .unwrap();

    let az_file = dir.path().join("job.yaml");
    std::fs::write(
        &az_file,
        "type: command\nexperiment_name: cls\ncompute: azureml:cpu\nresources:\n  instance_type: Standard_D8s_v5\ncommand: python train.py\n",
    )
    .unwrap();
    let out = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "azureml", az_file.to_str().unwrap()]).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["key"], "azure://sub1/ws1/dev/command/cls");

    let db_file = dir.path().join("databricks.yml");
    std::fs::write(
        &db_file,
        "resources:\n  jobs:\n    train:\n      name: feat-train\n      tasks:\n        - task_key: fit\n          new_cluster:\n            spark_version: 15.4.x-scala2.12\n            node_type_id: m5.4xlarge\n            num_workers: 0\n",
    )
    .unwrap();
    let out = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "databricks", db_file.to_str().unwrap()]).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["key"], "databricks://adb1/svc/job/feat-train/fit");
}

#[test]
fn sagemaker_batch_skypilot_dstack_recommend_apply_and_audit() {
    let dir = tempfile::tempdir().unwrap();
    let store = format!("file://{}", dir.path().join("store").display());
    let cfg = dir.path().join("rsz.toml");
    std::fs::write(
        &cfg,
        format!(
            "[history]\nuri = {store:?}\ndurable = true\nshared = true\n\n\
             [policy]\nmode = \"enforce\"\n\n\
             [aws]\naccount = \"111122223333\"\nrole = \"ml-role\"\n\n\
             [skypilot]\nworkspace = \"prod\"\nuser = \"alice\"\n\n\
             [dstack]\nproject = \"mlproj\"\nuser = \"bob\"\n"
        ),
    )
    .unwrap();

    // 1. SageMaker: import history, recommend, apply --reconcile, audit.
    let sm_file = dir.path().join("sm_job.json");
    std::fs::write(
        &sm_file,
        r#"{"TrainingJobName": "fraud-train-2026-04-01-12-00-00-001", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1}}"#,
    )
    .unwrap();
    let hist = dir.path().join("sm_hist.jsonl");
    write_history_jsonl(&hist, "aws://111122223333/ml-role/training/fraud-train", 60, 6.0, 6);
    rsz().args(["--config", cfg.to_str().unwrap(), "history", "import", "jsonl", hist.to_str().unwrap()]).assert().success();

    let out = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "sagemaker", sm_file.to_str().unwrap()]).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["key"], "aws://111122223333/ml-role/training/fraud-train");
    let shape = v["shape"].as_str().expect("sagemaker shape");
    assert_ne!(shape, "ml.m5.4xlarge");

    let rec = rsz().args(["--config", cfg.to_str().unwrap(), "apply", "-p", "sagemaker", "--reconcile", sm_file.to_str().unwrap()]).output().unwrap();
    assert!(rec.status.success(), "stderr: {}", String::from_utf8_lossy(&rec.stderr));
    assert!(String::from_utf8_lossy(&rec.stdout).contains(shape));

    let aud = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "audit", "aws", "--since", "30d"]).output().unwrap();
    assert!(aud.status.success(), "stderr: {}", String::from_utf8_lossy(&aud.stderr));
    let av: serde_json::Value = serde_json::from_slice(&aud.stdout).unwrap();
    assert_eq!(av["platform"], "aws");

    // 2. AWS Batch Fargate recommend.
    let batch_file = dir.path().join("batch_job.json");
    std::fs::write(
        &batch_file,
        r#"{"jobName": "etl-fargate", "platformCapabilities": ["FARGATE"], "containerOverrides": {"resourceRequirements": [{"type": "VCPU", "value": "4"}, {"type": "MEMORY", "value": "16384"}]}}"#,
    )
    .unwrap();
    let bout = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "aws-batch", batch_file.to_str().unwrap()]).output().unwrap();
    assert!(bout.status.success(), "stderr: {}", String::from_utf8_lossy(&bout.stderr));
    let bv: serde_json::Value = serde_json::from_slice(&bout.stdout).unwrap();
    assert_eq!(bv["key"], "aws://111122223333/ml-role/batch/etl-fargate");

    // 3. SkyPilot YAML recommend.
    let sky_file = dir.path().join("task.yaml");
    std::fs::write(&sky_file, "name: sky-train\nresources:\n  cpus: 8+\n  memory: 32+\nrun: python train.py\n").unwrap();
    let sout = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "skypilot", sky_file.to_str().unwrap()]).output().unwrap();
    assert!(sout.status.success(), "stderr: {}", String::from_utf8_lossy(&sout.stderr));
    let sv: serde_json::Value = serde_json::from_slice(&sout.stdout).unwrap();
    assert_eq!(sv["key"], "sky://prod/alice/sky-train");

    // 4. dstack YAML recommend + apply --reconcile.
    let ds_file = dir.path().join("run.dstack.yml");
    std::fs::write(&ds_file, "type: task\nname: ds-eval\nresources:\n  cpu: 4..16\n  memory: 16GB..64GB\ncommands:\n  - python eval.py\n").unwrap();
    let dout = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "recommend", "-p", "dstack", ds_file.to_str().unwrap()]).output().unwrap();
    assert!(dout.status.success(), "stderr: {}", String::from_utf8_lossy(&dout.stderr));
    let dv: serde_json::Value = serde_json::from_slice(&dout.stdout).unwrap();
    assert_eq!(dv["key"], "dstack://mlproj/bob/ds-eval");

    let dapp =
        rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "apply", "-p", "dstack", "--reconcile", ds_file.to_str().unwrap()]).output().unwrap();
    assert!(dapp.status.success(), "stderr: {}", String::from_utf8_lossy(&dapp.stderr));
    let dapv: serde_json::Value = serde_json::from_slice(&dapp.stdout).unwrap();
    assert_eq!(dapv["platform"], "dstack");

    // 5. AWS Batch apply -o json reports canonical "aws-batch" and --watch is rejected.
    let bapp = rsz().args(["--config", cfg.to_str().unwrap(), "-o", "json", "apply", "-p", "aws-batch", batch_file.to_str().unwrap()]).output().unwrap();
    assert!(bapp.status.success(), "stderr: {}", String::from_utf8_lossy(&bapp.stderr));
    let bapv: serde_json::Value = serde_json::from_slice(&bapp.stdout).unwrap();
    assert_eq!(bapv["platform"], "aws-batch");

    rsz().args(["--config", cfg.to_str().unwrap(), "apply", "-p", "aws-batch", "--watch", batch_file.to_str().unwrap()]).assert().code(3);
}
