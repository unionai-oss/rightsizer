//! Managed ML and launcher platform adapters for `rightsizer`:
//!
//! - `vertex`: Google Vertex AI (CustomJobs, KFP v2 pipelines, Batch Prediction)
//! - `azureml`: Azure Machine Learning (Command, Pipeline, Parallel, Kubernetes compute, Serverless)
//! - `databricks`: Databricks (single-node and GPU job clusters, bundle YAML, Jobs API JSON, cluster policies)
//! - `sagemaker`: AWS SageMaker AI (Training, Processing, Transform, Pipelines, SubmitServiceJob)
//! - `aws_batch`: AWS Batch (EC2, Fargate Combos, EKS, array, multi-node)
//! - `skypilot`: SkyPilot task YAML (`RequestModel::Snap`)
//! - `dstack`: dstack run configuration YAML (`RequestModel::Snap`, range rewriting)
//! - `catalog`: built-in machine-type catalogs and filtering rules
//!
//! All adapters are pure Rust with zero cloud-SDK dependencies; live cloud API
//! wrappers, hooks, importers and catalog refreshers live in the Python
//! `rightsizer.{vertex,azureml,databricks,aws,modal,skypilot,dstack,metaflow,airflow}` packages.

#![forbid(unsafe_code)]

pub mod aws_batch;
pub mod azureml;
pub mod catalog;
pub mod databricks;
pub mod dstack;
pub mod edit;
pub mod sagemaker;
pub mod skypilot;
pub mod vertex;

pub use aws_batch::{AwsBatchAdapter, AwsBatchSettings};
pub use azureml::{AzureMlAdapter, AzureMlSettings};
pub use databricks::{ClusterPolicy, DatabricksAdapter, DatabricksSettings, PolicyRule};
pub use dstack::{DstackAdapter, DstackSettings};
pub use sagemaker::{SageMakerAdapter, SageMakerSettings};
pub use skypilot::{SkyPilotAdapter, SkyPilotSettings};
pub use vertex::{VertexAdapter, VertexSettings};

/// Whether a decision represents a memory, CPU, or GPU reduction relative to the unit's prior.
/// Deploy-time surfaces (`rsz apply` on KFP IR / Azure ML YAML / Databricks bundles / SageMaker / Batch / launchers)
/// apply increases only unless `--reconcile` is enabled (managed-ml.md §1.2, §4).
pub fn is_reduction(prior: &rightsizer_core::Requests, applied: &rightsizer_core::Requests) -> bool {
    let mem_down = match (prior.memory, applied.memory) {
        (Some(p), Some(a)) => a < p,
        _ => false,
    };
    let cpu_down = match (prior.cpu, applied.cpu) {
        (Some(p), Some(a)) => a < p,
        _ => false,
    };
    let gpu_down = match (prior.gpu, applied.gpu) {
        (Some(p), None) => p.count > 0,
        (Some(p), Some(a)) => {
            a.count < p.count
                || match (p.accel.usable_memory(), a.accel.usable_memory()) {
                    (Some(pm), Some(am)) => am < pm,
                    _ => false,
                }
        }
        _ => false,
    };
    mem_down || cpu_down || gpu_down
}

#[cfg(test)]
mod tests {
    use super::*;
    use rightsizer_core::{Bytes, Censor, Confidence, Measurement, Mode, OutcomeSource, RunRecord, RunStatus, Trust, WorkloadKey};
    use rightsizer_engine::{Config, ContextInput, DecideRequest, Engine, Policy, store::Role};
    use rightsizer_plugin::{Adapter, AdapterEnv, Native, Patch, PlatformModel, SkipReason, apply_text_edits};

    fn coarse_history_runs(key: WorkloadKey, prior_mem_gib: u64, peak_gib: f64, n: usize) -> Vec<RunRecord> {
        let now = chrono::Utc::now();
        (0..n)
            .map(|i| RunRecord {
                v: rightsizer_core::WIRE_VERSION,
                key: key.clone(),
                cluster: None,
                invocation_id: format!("inv-{i}"),
                attempt: 1,
                decision_id: None,
                started_at: now - chrono::Duration::hours((n - i) as i64),
                inputs: vec![],
                code_digest: None,
                requested: Some(rightsizer_core::ResourceSpec {
                    requests: rightsizer_core::Requests {
                        memory: Some(Bytes::gib(prior_mem_gib)),
                        cpu: Some(rightsizer_core::MilliCpu(8000)),
                        ..Default::default()
                    },
                    limits: Default::default(),
                }),
                origin_prior: None,
                status: RunStatus::Succeeded,
                status_confidence: Confidence::Observed,
                memory_peak: Some(Measurement {
                    value: peak_gib * (1u64 << 30) as f64,
                    censor: Censor::Exact,
                    resolution_s: Some(0.5), // self-report fast path
                }),
                cpu_mean: Some(Measurement::exact(1.5)),
                cpu_peak_window: Some(Measurement::exact(2.0)),
                cpu_throttled_frac: None,
                gpu_memory_peak: None,
                gpu_util_mean: None,
                t_peak_frac: None,
                duration_s: Some(120.0),
                staged_bytes: None,
                source: OutcomeSource::Importer { platform: key.platform.clone() },
                trust: Trust::Verified,
            })
            .collect()
    }

    #[tokio::test]
    async fn vertex_custom_job_extract_decide_render_validate() {
        let yaml = r#"
displayName: embed-train
jobSpec:
  workerPoolSpecs:
    - replicaCount: 1
      machineSpec:
        machineType: n2-standard-16
      containerSpec:
        imageUri: gcr.io/proj/train:v1
  scheduling:
    strategy: SPOT
    restartJobOnWorkerRestart: true
"#;
        let native = Native::Document { media_type: "application/yaml".into(), bytes: yaml.as_bytes().to_vec() };
        let env = AdapterEnv {
            settings: serde_json::json!({"project": "acme-ml", "principal": "trainer@acme.iam.gserviceaccount.com"}).as_object().unwrap().clone(),
            ..Default::default()
        };
        let adapter = VertexAdapter::new(VertexSettings::from_env(&env));
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert!(ex.skip.is_none());
        assert_eq!(ex.tenant.as_str(), "acme-ml/trainer@acme.iam.gserviceaccount.com");
        assert_eq!(ex.units.len(), 1);
        let u = &ex.units[0];
        let key = u.workload_key("gcp", &ex.tenant).unwrap();
        assert_eq!(key.to_string(), "gcp://acme-ml/trainer@acme.iam.gserviceaccount.com/custom-job/embed-train");
        assert_eq!(adapter.reference(u).retry.same_size, 1);

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.history.uri = Some(format!("file://{}", dir.path().display()));
        cfg.history.durable = Some(true);
        cfg.history.shared = Some(true);
        cfg.policy.mode = Mode::Enforce;
        let eng = Engine::builder(cfg).role(Role::Operator).build().await.unwrap();
        for rec in coarse_history_runs(key.clone(), 60, 8.0, 5) {
            eng.outcome(rec).await.unwrap();
        }
        eng.flush().await;

        let state = adapter.state_for_unit(u, &env);
        let d = eng
            .decide(DecideRequest {
                context: ContextInput::Seed {
                    key,
                    unit: u.id.clone(),
                    group: u.group.clone(),
                    seed: u.seed.clone(),
                    prior: u.prior.clone(),
                    platform: adapter.reference(u),
                },
                constraints: u.constraints.clone(),
                state,
                policy: Policy { mode: Some(Mode::Enforce), ..Default::default() },
                budget_ms: None,
                dry_run: false,
            })
            .await;
        assert_eq!(d.mode, Mode::Enforce);
        assert_ne!(d.shape.as_deref(), Some("n2-standard-16"));
        let patch = adapter.render(&native, &[(u.id.clone(), d.applied.clone())]).await.unwrap();
        adapter.validate(&native, &patch, &env).await.unwrap();
        if let Patch::TextEdits { edits } = patch {
            let rewritten = apply_text_edits(yaml, &edits).unwrap();
            assert!(rewritten.contains(d.shape.as_deref().unwrap()), "{rewritten}");
            assert!(!rewritten.contains("n2-standard-16"), "{rewritten}");
        } else {
            panic!("expected TextEdits, got {patch:?}");
        }
    }

    #[tokio::test]
    async fn vertex_kfp_pipeline_is_recommend_only() {
        let yaml = r#"
pipelineInfo:
  name: rag-pipeline
deploymentSpec:
  executors:
    exec-embed:
      container:
        image: gcr.io/proj/embed:v1
        resources:
          cpuLimit: 8
          memoryLimit: 32
"#;
        let native = Native::Document { media_type: "application/yaml".into(), bytes: yaml.as_bytes().to_vec() };
        let env = AdapterEnv::default();
        let adapter = VertexAdapter::new(VertexSettings::default());
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert_eq!(ex.units.len(), 1);
        let st = adapter.state_for_unit(&ex.units[0], &env);
        match st.request_model {
            rightsizer_core::RequestModel::Snap { exact, instance_bounded, .. } => {
                assert!(!exact, "KFP on Vertex snap is undocumented -> inexact -> recommend only");
                assert!(instance_bounded);
            }
            other => panic!("expected Snap, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn vertex_mig_validation_rejects_count_gt_1() {
        let json = r#"{
          "display_name": "mig-job",
          "job_spec": {
            "worker_pool_specs": [{
              "replica_count": 1,
              "machine_spec": {
                "machine_type": "a2-highgpu-1g",
                "accelerator_type": "NVIDIA_TESLA_A100",
                "accelerator_count": 2,
                "gpu_partition_size": "1g.5gb"
              }
            }]
          }
        }"#;
        let native = Native::Document { media_type: "application/json".into(), bytes: json.as_bytes().to_vec() };
        let adapter = VertexAdapter::new(VertexSettings::default());
        let patch = Patch::Options { options: serde_json::json!({"worker_pool_specs[0]": "a2-highgpu-1g"}).as_object().unwrap().clone() };
        let rej = adapter.validate(&native, &patch, &AdapterEnv::default()).await.unwrap_err();
        assert_eq!(rej.reason, "mig_accelerator_count");
    }

    #[tokio::test]
    async fn azureml_command_and_pipeline_jobs() {
        let yaml = r#"
$schema: https://azuremlschemas.azureedge.net/latest/commandJob.schema.json
type: command
experiment_name: finetune
compute: azureml:gpu-cluster
resources:
  instance_type: Standard_D16s_v5
  instance_count: 1
queue_settings:
  job_tier: Spot
command: python train.py
"#;
        let native = Native::Document { media_type: "application/yaml".into(), bytes: yaml.as_bytes().to_vec() };
        let env = AdapterEnv {
            settings: serde_json::json!({
                "subscription": "sub-1",
                "workspace": "ws-ml",
                "principal": "alice",
                "allowed_instance_types": ["Standard_D4s_v5", "Standard_D8s_v5", "Standard_D16s_v5"]
            })
            .as_object()
            .unwrap()
            .clone(),
            ..Default::default()
        };
        let adapter = AzureMlAdapter::new(AzureMlSettings::from_env(&env));
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert_eq!(ex.tenant.as_str(), "sub-1/ws-ml/alice");
        assert_eq!(ex.units.len(), 1);
        let key = ex.units[0].workload_key("azure", &ex.tenant).unwrap();
        assert_eq!(key.to_string(), "azure://sub-1/ws-ml/alice/command/finetune");

        // Disallowed instance type is rejected by validate.
        let bad = Patch::Options { options: serde_json::json!({"resources": "Standard_D32s_v5"}).as_object().unwrap().clone() };
        let rej = adapter.validate(&native, &bad, &env).await.unwrap_err();
        assert_eq!(rej.reason, "instance_type_not_allowed");
    }

    #[tokio::test]
    async fn databricks_bundle_single_node_vs_multinode_and_policy() {
        let yaml = r#"
resources:
  jobs:
    train_job:
      name: daily-embed
      job_clusters:
        - job_cluster_key: gpu_single
          new_cluster:
            spark_version: 15.4.x-gpu-ml-scala2.12
            node_type_id: m5.4xlarge
            num_workers: 0
            custom_tags:
              ResourceClass: SingleNode
      tasks:
        - task_key: etl
          max_retries: 2
          new_cluster:
            spark_version: 15.4.x-scala2.12
            node_type_id: m5.2xlarge
            num_workers: 4
"#;
        let native = Native::Document { media_type: "application/yaml".into(), bytes: yaml.as_bytes().to_vec() };
        let env = AdapterEnv {
            settings: serde_json::json!({
                "workspace": "adb-99",
                "run_as": "ml-svc",
                "cloud": "aws",
                "cluster_policy": {
                    "node_type_id": {"type": "allowlist", "values": ["m5.2xlarge", "m5.4xlarge"]}
                }
            })
            .as_object()
            .unwrap()
            .clone(),
            ..Default::default()
        };
        let adapter = DatabricksAdapter::new(DatabricksSettings::from_env(&env));
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert_eq!(ex.tenant.as_str(), "adb-99/ml-svc");
        assert_eq!(ex.units.len(), 2);
        // Unit 0: single-node -> not held
        assert!(!ex.units[0].distributed);
        assert!(ex.units[0].constraints.held.is_empty());
        // Unit 1: multi-node Spark -> held (advisories only in v1)
        assert!(ex.units[1].distributed);
        assert!(!ex.units[1].constraints.held.is_empty());

        // Cluster policy rejects a node_type_id outside the allowlist.
        let bad_patch = Patch::Options {
            options: serde_json::json!({"resources.jobs.train_job.job_clusters[gpu_single].new_cluster": "m5.xlarge"}).as_object().unwrap().clone(),
        };
        let rej = adapter.validate(&native, &bad_patch, &env).await.unwrap_err();
        assert_eq!(rej.reason, "cluster_policy");

        // Serverless job is skipped cleanly.
        let serverless = r#"{"name": "sl-job", "tasks": [{"task_key": "t1", "notebook_task": {"notebook_path": "/a"}}]}"#;
        let ex2 = adapter.extract(&Native::Document { media_type: "application/json".into(), bytes: serverless.as_bytes().to_vec() }, &env).await.unwrap();
        assert!(matches!(ex2.skip, Some(SkipReason::Unsupported { .. })));
    }

    #[tokio::test]
    async fn sagemaker_training_warm_pool_gpu_count_and_pipelines() {
        let json = r#"{
          "TrainingJobName": "llama_ft-2026-11-18-10-20-30-123",
          "ResourceConfig": { "InstanceType": "ml.g5.4xlarge", "InstanceCount": 1, "VolumeSizeInGB": 100 },
          "StoppingCondition": { "MaxRuntimeInSeconds": 3600 }
        }"#;
        let native = Native::Document { media_type: "application/json".into(), bytes: json.as_bytes().to_vec() };
        let env = AdapterEnv {
            settings: serde_json::json!({
                "account": "123456789012",
                "role": "ml-trainer",
                "allowed_instance_types": ["ml.g5.xlarge", "ml.g5.2xlarge", "ml.g5.4xlarge", "ml.g5.12xlarge"]
            })
            .as_object()
            .unwrap()
            .clone(),
            ..Default::default()
        };
        let adapter = SageMakerAdapter::new(SageMakerSettings::from_env(&env));
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert_eq!(ex.tenant.as_str(), "123456789012/ml-trainer");
        assert_eq!(ex.units.len(), 1);
        let u = &ex.units[0];
        assert_eq!(u.key_suffix, "training/llama-ft");
        assert_eq!(adapter.reference(u).walltime_s, Some(3600));
        // Same-GPU-count constraint: ml.g5.4xlarge has 1 GPU, so ml.g5.12xlarge (4 GPUs) is filtered out.
        let st = adapter.state_for_unit(u, &env);
        if let rightsizer_core::RequestModel::Catalog { shapes } = st.request_model {
            assert!(shapes.iter().all(|s| s.gpu.map(|g| g.count) == Some(1)));
            assert!(!shapes.iter().any(|s| s.name == "ml.g5.12xlarge"));
        } else {
            panic!("expected Catalog");
        }

        // Warm pool holds instance type (aws.md §3.2).
        let warm = r#"{"TrainingJobName": "wp", "ResourceConfig": {"InstanceType": "ml.m5.4xlarge", "InstanceCount": 1, "KeepAlivePeriodInSeconds": 600}}"#;
        let ex_wp = adapter.extract(&Native::Document { media_type: "application/json".into(), bytes: warm.as_bytes().to_vec() }, &env).await.unwrap();
        assert!(!ex_wp.units[0].constraints.held.is_empty());

        // Transform with InstanceCount > 1 is data-parallel (not held).
        let xform = r#"{"TransformJobName": "batch-infer", "TransformResources": {"InstanceType": "ml.m5.2xlarge", "InstanceCount": 4}}"#;
        let ex_tx = adapter.extract(&Native::Document { media_type: "application/json".into(), bytes: xform.as_bytes().to_vec() }, &env).await.unwrap();
        assert!(!ex_tx.units[0].distributed);
        assert!(ex_tx.units[0].constraints.held.is_empty());

        // Disallowed instance type rejected by validate.
        let bad = Patch::Options { options: serde_json::json!({"ResourceConfig": "ml.p5.48xlarge"}).as_object().unwrap().clone() };
        let rej = adapter.validate(&native, &bad, &env).await.unwrap_err();
        assert_eq!(rej.reason, "instance_type_not_allowed");
    }

    #[tokio::test]
    async fn aws_batch_fargate_combos_and_linux_shm_floor() {
        let fargate_json = r#"{
          "jobName": "etl-fargate",
          "jobDefinition": "etl-def:1",
          "platformCapabilities": ["FARGATE"],
          "containerOverrides": {
            "resourceRequirements": [
              {"type": "VCPU", "value": "2"},
              {"type": "MEMORY", "value": "8192"}
            ]
          },
          "retryStrategy": {
            "attempts": 3,
            "evaluateOnExit": [{"onReason": "OutOfMemoryError*", "action": "EXIT"}]
          }
        }"#;
        let native = Native::Document { media_type: "application/json".into(), bytes: fargate_json.as_bytes().to_vec() };
        let adapter = AwsBatchAdapter::new(AwsBatchSettings::default());
        let env = AdapterEnv::default();
        let ex = adapter.extract(&native, &env).await.unwrap();
        assert_eq!(ex.units.len(), 1);
        // evaluateOnExit sends OutOfMemoryError* to EXIT -> same_size retries = 0.
        assert_eq!(adapter.reference(&ex.units[0]).retry.same_size, 0);
        let st = adapter.state_for_unit(&ex.units[0], &env);
        assert!(matches!(st.request_model, rightsizer_core::RequestModel::Combos { .. }));

        // Illegal Fargate combo rejected by validate.
        let bad = Patch::Options {
            options: serde_json::json!({"containerOverrides": [{"type": "VCPU", "value": "0.25"}, {"type": "MEMORY", "value": "8192"}]})
                .as_object()
                .unwrap()
                .clone(),
        };
        let rej = adapter.validate(&native, &bad, &env).await.unwrap_err();
        assert_eq!(rej.reason, "fargate_illegal_combo");

        // linuxParameters.sharedMemorySize sets a floor.
        let shm_json = r#"{
          "jobName": "shm-job",
          "containerProperties": {
            "resourceRequirements": [{"type": "VCPU", "value": "4"}, {"type": "MEMORY", "value": "16384"}],
            "linuxParameters": {"sharedMemorySize": 4096}
          }
        }"#;
        let ex_shm = adapter.extract(&Native::Document { media_type: "application/json".into(), bytes: shm_json.as_bytes().to_vec() }, &env).await.unwrap();
        assert!(ex_shm.units[0].constraints.floor.memory.unwrap().0 > 4096 * (1 << 20));
    }

    #[tokio::test]
    async fn skypilot_and_dstack_extract_and_render() {
        let sky_yaml = "name: train-llm\nresources:\n  cpus: 8+\n  memory: 32+\nrun: python train.py\n";
        let sky_native = Native::Document { media_type: "application/yaml".into(), bytes: sky_yaml.as_bytes().to_vec() };
        let sky_env = AdapterEnv { settings: serde_json::json!({"workspace": "ml", "user": "alice"}).as_object().unwrap().clone(), ..Default::default() };
        let sky = SkyPilotAdapter::new(SkyPilotSettings::from_env(&sky_env));
        let ex = sky.extract(&sky_native, &sky_env).await.unwrap();
        assert_eq!(ex.tenant.as_str(), "ml/alice");
        assert_eq!(ex.units[0].key_suffix, "train-llm");
        // Render preserves the `N+` form.
        let new_spec = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(rightsizer_core::MilliCpu(4000)), memory: Some(Bytes::gib(16)), ..Default::default() },
            limits: Default::default(),
        };
        let patch = sky.render(&sky_native, &[(ex.units[0].id.clone(), new_spec)]).await.unwrap();
        if let Patch::TextEdits { edits } = patch {
            let out = apply_text_edits(sky_yaml, &edits).unwrap();
            assert!(out.contains("cpus: 4+"), "{out}");
            assert!(out.contains("memory: 16+"), "{out}");
        } else {
            panic!("expected TextEdits");
        }

        // dstack range preserves user max and clamps to max.
        let ds_yaml = "type: task\nname: embed\nresources:\n  cpu: 4..16\n  memory: 16GB..64GB\ncommands:\n  - python embed.py\n";
        let ds_native = Native::Document { media_type: "application/yaml".into(), bytes: ds_yaml.as_bytes().to_vec() };
        let ds_env = AdapterEnv { settings: serde_json::json!({"project": "core", "user": "bob"}).as_object().unwrap().clone(), ..Default::default() };
        let ds = DstackAdapter::new(DstackSettings::from_env(&ds_env));
        let ex_ds = ds.extract(&ds_native, &ds_env).await.unwrap();
        assert_eq!(ex_ds.tenant.as_str(), "core/bob");
        assert_eq!(ex_ds.units[0].constraints.ceiling.memory, Some(Bytes::gib(64)));
        let oversized = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(rightsizer_core::MilliCpu(32000)), memory: Some(Bytes::gib(128)), ..Default::default() },
            limits: Default::default(),
        };
        let patch_ds = ds.render(&ds_native, &[(ex_ds.units[0].id.clone(), oversized)]).await.unwrap();
        if let Patch::TextEdits { edits } = patch_ds {
            let out = apply_text_edits(ds_yaml, &edits).unwrap();
            assert!(out.contains("cpu: 16..16"), "{out}");
            assert!(out.contains("memory: 64GB..64GB"), "{out}");
        } else {
            panic!("expected TextEdits");
        }
    }

    #[tokio::test]
    async fn review_regressions_rust_adapters() {
        // 1. dstack MB/TB and mixed-unit ranges convert accurately without 1024x corruption.
        let mb_yaml = "type: task\nname: mb-task\nresources:\n  memory: 8192MB..32768MB\ncommands:\n  - python run.py\n";
        let mb_native = Native::Document { media_type: "application/yaml".into(), bytes: mb_yaml.as_bytes().to_vec() };
        let ds = DstackAdapter::new(DstackSettings::default());
        let ex_mb = ds.extract(&mb_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_mb.units[0].prior.spec.requests.memory, Some(Bytes::gib(8)));
        assert_eq!(ex_mb.units[0].constraints.ceiling.memory, Some(Bytes::gib(32)));
        let spec_16g = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { memory: Some(Bytes::gib(16)), ..Default::default() },
            limits: Default::default(),
        };
        let p_mb = ds.render(&mb_native, &[(ex_mb.units[0].id.clone(), spec_16g)]).await.unwrap();
        if let Patch::TextEdits { edits } = p_mb {
            let out = apply_text_edits(mb_yaml, &edits).unwrap();
            assert!(out.contains("memory: 16384MB..32768MB"), "{out}");
        } else {
            panic!("expected TextEdits for MB range");
        }

        let mixed_yaml = "type: task\nname: mixed\nresources:\n  memory: 512MB..16GB\n  gpu: A100:1\ncommands:\n  - python run.py\n";
        let mixed_native = Native::Document { media_type: "application/yaml".into(), bytes: mixed_yaml.as_bytes().to_vec() };
        let ex_mix = ds.extract(&mixed_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_mix.units[0].constraints.ceiling.memory, Some(Bytes::gib(16)));
        assert_eq!(ex_mix.units[0].prior.spec.requests.gpu.map(|g| g.count), Some(1));

        // 2. SageMaker non-ASCII > 24-byte job name does not panic.
        let non_ascii = "トレーニングジョブ名前テスト用文字列";
        let _ = sagemaker::strip_sdk_job_suffix(non_ascii);

        // 3. SageMaker SubmitServiceJob renders escaped JSON and multi-step Pipeline edits Step 2 only.
        let svc_json =
            r#"{"serviceRequestPayload":"{\"TrainingJobName\":\"svc-job\",\"ResourceConfig\":{\"InstanceType\":\"ml.m5.4xlarge\",\"InstanceCount\":1}}"}"#;
        let svc_native = Native::Document { media_type: "application/json".into(), bytes: svc_json.as_bytes().to_vec() };
        let sm = SageMakerAdapter::new(SageMakerSettings::default());
        let ex_svc = sm.extract(&svc_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_svc.units.len(), 1);
        let sm_cat = catalog::sagemaker_catalog();
        let m5_2xl = catalog::find_shape(&sm_cat, "ml.m5.2xlarge").unwrap();
        let spec_2xl = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(m5_2xl.cpu), memory: Some(m5_2xl.usable()), ..Default::default() },
            limits: Default::default(),
        };
        let p_svc = sm.render(&svc_native, &[(ex_svc.units[0].id.clone(), spec_2xl.clone())]).await.unwrap();
        if let Patch::TextEdits { edits } = p_svc {
            let out = apply_text_edits(svc_json, &edits).unwrap();
            assert!(out.contains("ml.m5.2xlarge"), "{out}");
        } else {
            panic!("expected TextEdits for SubmitServiceJob");
        }

        let pipe_json = r#"{"PipelineName":"p","PipelineDefinition":{"Steps":[{"Name":"Step1","Type":"Training","Arguments":{"ResourceConfig":{"InstanceType":"ml.m5.4xlarge"}}},{"Name":"Step2","Type":"Training","Arguments":{"ResourceConfig":{"InstanceType":"ml.m5.4xlarge"}}}]}}"#;
        let pipe_native = Native::Document { media_type: "application/json".into(), bytes: pipe_json.as_bytes().to_vec() };
        let ex_pipe = sm.extract(&pipe_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_pipe.units.len(), 2);
        let p_pipe = sm.render(&pipe_native, &[(ex_pipe.units[1].id.clone(), spec_2xl)]).await.unwrap();
        if let Patch::TextEdits { edits } = p_pipe {
            let out = apply_text_edits(pipe_json, &edits).unwrap();
            assert!(out.contains(r#""Step1","Type":"Training","Arguments":{"ResourceConfig":{"InstanceType":"ml.m5.4xlarge"}}"#), "{out}");
            assert!(out.contains(r#""Step2","Type":"Training","Arguments":{"ResourceConfig":{"InstanceType":"ml.m5.2xlarge"}}"#), "{out}");
        } else {
            panic!("expected TextEdits for Pipeline Step2");
        }

        // 4. Empty allowed_instance_types = [] does not block all resizes.
        let empty_allow_env = AdapterEnv { settings: serde_json::json!({"allowed_instance_types": []}).as_object().unwrap().clone(), ..Default::default() };
        let st = sm.state_for_unit(&ex_svc.units[0], &empty_allow_env);
        if let rightsizer_core::RequestModel::Catalog { shapes } = st.request_model {
            assert!(shapes.len() > 1, "empty allow-list should not filter out all shapes");
        }

        // 5. AWS Batch Fargate edits BOTH VCPU and MEMORY and rejects illegal TextEdits in validate.
        let fg_json = r#"{"jobName":"fg","platformCapabilities":["FARGATE"],"containerOverrides":{"environment":[{"name":"PORT","value":"16384"}],"resourceRequirements":[{"type":"VCPU","value":"4"},{"type":"MEMORY","value":"16384"}]}}"#;
        let fg_native = Native::Document { media_type: "application/json".into(), bytes: fg_json.as_bytes().to_vec() };
        let batch = AwsBatchAdapter::new(AwsBatchSettings::default());
        let ex_fg = batch.extract(&fg_native, &AdapterEnv::default()).await.unwrap();
        let legal_fg = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(rightsizer_core::MilliCpu(1000)), memory: Some(Bytes::gib(2)), ..Default::default() },
            limits: Default::default(),
        };
        let p_fg = batch.render(&fg_native, &[(ex_fg.units[0].id.clone(), legal_fg)]).await.unwrap();
        batch.validate(&fg_native, &p_fg, &AdapterEnv::default()).await.unwrap();
        if let Patch::TextEdits { edits } = p_fg {
            let out = apply_text_edits(fg_json, &edits).unwrap();
            assert!(out.contains(r#""name":"PORT","value":"16384""#), "env var must not be corrupted: {out}");
            assert!(out.contains(r#""type":"VCPU","value":"1""#), "{out}");
            assert!(out.contains(r#""type":"MEMORY","value":"2048""#), "{out}");
        } else {
            panic!("expected TextEdits for Fargate");
        }

        // 6. AWS Batch GPU job preserves GPU in Prior; EKS container extracts & validates.
        let gpu_batch = r#"{"jobName":"g","containerProperties":{"resourceRequirements":[{"type":"VCPU","value":"4"},{"type":"MEMORY","value":"16384"},{"type":"GPU","value":"1"}]}}"#;
        let ex_bg = batch
            .extract(&Native::Document { media_type: "application/json".into(), bytes: gpu_batch.as_bytes().to_vec() }, &AdapterEnv::default())
            .await
            .unwrap();
        assert_eq!(ex_bg.units[0].prior.spec.requests.gpu.map(|g| g.count), Some(1));

        let eks_batch = r#"{"jobName":"eks-j","eksPropertiesOverride":{"podProperties":{"containers":[{"name":"main","resources":{"requests":{"cpu":"1","memory":"4Gi"},"limits":{"cpu":"2","memory":"4Gi"}}}]}}}"#;
        let ex_eks = batch
            .extract(&Native::Document { media_type: "application/json".into(), bytes: eks_batch.as_bytes().to_vec() }, &AdapterEnv::default())
            .await
            .unwrap();
        assert_eq!(ex_eks.units.len(), 1);
        assert_eq!(ex_eks.units[0].prior.spec.requests.memory, Some(Bytes::gib(4)));

        // 7. is_reduction detects GPU VRAM reductions even when host CPU/RAM are equal.
        let p_a100_80 = rightsizer_core::Requests {
            cpu: Some(rightsizer_core::MilliCpu(96000)),
            memory: Some(Bytes::gib(1000)),
            gpu: Some(rightsizer_core::GpuShape { accel: rightsizer_core::AcceleratorId::A100_80G, count: 8 }),
            ..Default::default()
        };
        let a_a100_40 = rightsizer_core::Requests {
            cpu: Some(rightsizer_core::MilliCpu(96000)),
            memory: Some(Bytes::gib(1000)),
            gpu: Some(rightsizer_core::GpuShape { accel: rightsizer_core::AcceleratorId::A100_40G, count: 8 }),
            ..Default::default()
        };
        assert!(is_reduction(&p_a100_80, &a_a100_40));

        // 8. SkyPilot fractional CPU (`2.5`), accelerators, and `enforce_backends` outcome-path guard.
        let sky_gpu = "name: gpu-job\nresources:\n  cloud: aws\n  cpus: 2.5\n  memory: 16+\n  accelerators: L4:1\nrun: python train.py\n";
        let sky_native = Native::Document { media_type: "application/yaml".into(), bytes: sky_gpu.as_bytes().to_vec() };
        let sky = SkyPilotAdapter::new(SkyPilotSettings::default());
        let ex_sky = sky.extract(&sky_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_sky.units[0].prior.spec.requests.gpu, Some(rightsizer_core::GpuShape { accel: rightsizer_core::AcceleratorId::L4_24G, count: 1 }));
        assert!(
            ex_sky.units[0].constraints.held.iter().any(|h| h.reason == rightsizer_core::HoldReason::Unclassifiable),
            "raw cloud VM backend must hold incompressible reductions as Unclassifiable"
        );
        let k8s_sky = "name: k8s-job\nresources:\n  cloud: kubernetes\n  cpus: 4\n  memory: 16\nrun: python train.py\n";
        let ex_k8s_sky =
            sky.extract(&Native::Document { media_type: "application/yaml".into(), bytes: k8s_sky.as_bytes().to_vec() }, &AdapterEnv::default()).await.unwrap();
        assert!(
            !ex_k8s_sky.units[0].constraints.held.iter().any(|h| h.reason == rightsizer_core::HoldReason::Unclassifiable),
            "kubernetes backend has verified outcome path"
        );
    }

    #[tokio::test]
    async fn comprehensive_review_regressions() {
        // 1. AWS Batch Fargate 32 vCPU valid memory combos are 61440, 122880, 249856 MiB (not 253952).
        let combos = catalog::aws_fargate_combos();
        let mems_32: Vec<u64> = combos.iter().find(|c| c.cpu.0 == 32000).unwrap().memory.iter().map(|m| m.0 / (1 << 20)).collect();
        assert_eq!(mems_32, vec![61440, 122880, 249856]);

        // 2. AWS Batch EKS: bumping requests.cpu above limits.cpu also raises limits.cpu;
        //    and JSON patch changing nvidia.com/gpu (RFC 6901 ~1) is rejected by validate.
        let batch = AwsBatchAdapter::new(AwsBatchSettings::default());
        let eks_json = r#"{"jobName":"eks-grow","eksPropertiesOverride":{"podProperties":{"containers":[{"name":"main","resources":{"requests":{"cpu":"1","memory":"4Gi"},"limits":{"cpu":"2","memory":"4Gi"}}}]}}}"#;
        let eks_native = Native::Document { media_type: "application/json".into(), bytes: eks_json.as_bytes().to_vec() };
        let ex_eks = batch.extract(&eks_native, &AdapterEnv::default()).await.unwrap();
        let bigger = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(rightsizer_core::MilliCpu(4000)), memory: Some(Bytes::gib(8)), ..Default::default() },
            limits: Default::default(),
        };
        let p_eks = batch.render(&eks_native, &[(ex_eks.units[0].id.clone(), bigger)]).await.unwrap();
        batch.validate(&eks_native, &p_eks, &AdapterEnv::default()).await.unwrap();
        if let Patch::TextEdits { edits } = &p_eks {
            let out = apply_text_edits(eks_json, edits).unwrap();
            assert!(out.contains(r#""requests":{"cpu":"4","memory":"8192Mi"}"#), "{out}");
            assert!(out.contains(r#""limits":{"cpu":"4","memory":"8192Mi"}"#), "{out}");
        } else {
            panic!("expected TextEdits for EKS");
        }
        let eks_gpu_json = r#"{"jobName":"eks-gpu","eksPropertiesOverride":{"podProperties":{"containers":[{"name":"main","resources":{"requests":{"cpu":"1","memory":"4Gi","nvidia.com/gpu":"1"},"limits":{"cpu":"2","memory":"4Gi","nvidia.com/gpu":"1"}}}]}}}"#;
        let eks_gpu_native = Native::Document { media_type: "application/json".into(), bytes: eks_gpu_json.as_bytes().to_vec() };
        let gpu_idx = eks_gpu_json.rfind("\"1\"").unwrap();
        let bad_gpu_patch = Patch::TextEdits { edits: vec![rightsizer_plugin::TextEdit { start: gpu_idx, end: gpu_idx + 3, replacement: "\"2\"".into() }] };
        let rej_gpu = batch.validate(&eks_gpu_native, &bad_gpu_patch, &AdapterEnv::default()).await.unwrap_err();
        assert_eq!(rej_gpu.reason, "eks_gpu_request_must_equal_limit");

        // 3. Vertex AI: multi-pool render advances cursor; N1+GPU render resolves N1 catalog; empty allow-list does not reject.
        let vertex = VertexAdapter::new(VertexSettings::default());
        let vx_multi = r#"{"displayName":"multi","jobSpec":{"workerPoolSpecs":[{"machineSpec":{"machineType":"n2-standard-8"},"replicaCount":1},{"machineSpec":{"machineType":"n2-standard-8"},"replicaCount":1}]}}"#;
        let vx_native = Native::Document { media_type: "application/json".into(), bytes: vx_multi.as_bytes().to_vec() };
        let ex_vx = vertex.extract(&vx_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_vx.units.len(), 2);
        let vx_cat = catalog::vertex_catalog();
        let n2_4 = catalog::find_shape(&vx_cat, "n2-standard-4").unwrap();
        let spec_n2_4 = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(n2_4.cpu), memory: Some(n2_4.usable()), ..Default::default() },
            limits: Default::default(),
        };
        let p_vx = vertex.render(&vx_native, &[(ex_vx.units[1].id.clone(), spec_n2_4)]).await.unwrap();
        if let Patch::TextEdits { edits } = &p_vx {
            let out = apply_text_edits(vx_multi, edits).unwrap();
            assert!(
                out.contains(
                    r#""workerPoolSpecs":[{"machineSpec":{"machineType":"n2-standard-8"},"replicaCount":1},{"machineSpec":{"machineType":"n2-standard-4""#
                ),
                "{out}"
            );
        } else {
            panic!("expected TextEdits for Vertex multi-pool");
        }
        let vx_n1_gpu = r#"{"displayName":"n1gpu","jobSpec":{"workerPoolSpecs":[{"machineSpec":{"machineType":"n1-standard-16","acceleratorType":"NVIDIA_TESLA_T4","acceleratorCount":1},"replicaCount":1}]}}"#;
        let vx_n1_native = Native::Document { media_type: "application/json".into(), bytes: vx_n1_gpu.as_bytes().to_vec() };
        let ex_n1 = vertex.extract(&vx_n1_native, &AdapterEnv::default()).await.unwrap();
        let n1_8 = catalog::find_shape(&vx_cat, "n1-standard-8").unwrap();
        let spec_n1_8 = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests {
                cpu: Some(n1_8.cpu),
                memory: Some(n1_8.usable()),
                gpu: Some(rightsizer_core::GpuShape { accel: rightsizer_core::AcceleratorId::T4_16G, count: 1 }),
                ..Default::default()
            },
            limits: Default::default(),
        };
        let p_n1 = vertex.render(&vx_n1_native, &[(ex_n1.units[0].id.clone(), spec_n1_8)]).await.unwrap();
        if let Patch::TextEdits { edits } = &p_n1 {
            let out = apply_text_edits(vx_n1_gpu, edits).unwrap();
            assert!(out.contains("n1-standard-8"), "{out}");
        } else {
            panic!("expected TextEdits for Vertex N1+GPU");
        }
        let empty_vx_env = AdapterEnv { settings: serde_json::json!({"allowed_machine_types": []}).as_object().unwrap().clone(), ..Default::default() };
        vertex.validate(&vx_n1_native, &p_n1, &empty_vx_env).await.unwrap();

        // 4. Azure ML: empty pipeline jobs: {} returns NoUnits; reverse-alpha pipeline edits the right step; empty allow-list ok.
        let az = AzureMlAdapter::new(AzureMlSettings::default());
        let empty_pipe = "type: pipeline\njobs: {}\n";
        let ex_ep = az
            .extract(&Native::Document { media_type: "application/yaml".into(), bytes: empty_pipe.as_bytes().to_vec() }, &AdapterEnv::default())
            .await
            .unwrap();
        assert!(matches!(ex_ep.skip, Some(SkipReason::NoUnits)));

        let az_pipe = "type: pipeline\njobs:\n  z_step:\n    resources:\n      instance_type: Standard_D8s_v5\n  a_step:\n    resources:\n      instance_type: Standard_D8s_v5\n";
        let az_native = Native::Document { media_type: "application/yaml".into(), bytes: az_pipe.as_bytes().to_vec() };
        let ex_az = az.extract(&az_native, &AdapterEnv::default()).await.unwrap();
        let z_unit = ex_az.units.iter().find(|u| u.id.0.contains("z_step")).unwrap();
        let az_cat = catalog::azureml_catalog();
        let d4 = catalog::find_shape(&az_cat, "Standard_D4s_v5").unwrap();
        let spec_d4 = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(d4.cpu), memory: Some(d4.usable()), ..Default::default() },
            limits: Default::default(),
        };
        let p_az = az.render(&az_native, &[(z_unit.id.clone(), spec_d4)]).await.unwrap();
        if let Patch::TextEdits { edits } = &p_az {
            let out = apply_text_edits(az_pipe, edits).unwrap();
            assert!(out.contains("z_step:\n    resources:\n      instance_type: Standard_D4s_v5"), "{out}");
            assert!(out.contains("a_step:\n    resources:\n      instance_type: Standard_D8s_v5"), "{out}");
        } else {
            panic!("expected TextEdits for Azure ML pipeline");
        }
        let empty_az_env = AdapterEnv { settings: serde_json::json!({"allowed_instance_types": []}).as_object().unwrap().clone(), ..Default::default() };
        az.validate(&az_native, &p_az, &empty_az_env).await.unwrap();

        // 5. Databricks: regex + unknown policy rules deserialize; empty allow-list ok; serverless GPU skips node_type_id check.
        let db_env = AdapterEnv {
            settings: serde_json::json!({
                "workspace": "adb-1",
                "run_as": "svc",
                "cloud": "aws",
                "allowed_node_types": [],
                "cluster_policy": {
                    "node_type_id": {"type": "regex", "pattern": "^m5\\..*"},
                    "autotermination_minutes": {"type": "unlimited", "defaultValue": 30}
                }
            })
            .as_object()
            .unwrap()
            .clone(),
            ..Default::default()
        };
        let db = DatabricksAdapter::new(DatabricksSettings::from_env(&db_env));
        let db_json = r#"{"name":"j","new_cluster":{"node_type_id":"m5.4xlarge","num_workers":0,"custom_tags":{"ResourceClass":"SingleNode"}}}"#;
        let db_native = Native::Document { media_type: "application/json".into(), bytes: db_json.as_bytes().to_vec() };
        let ok_patch = Patch::Options { options: serde_json::json!({"new_cluster": "m5.2xlarge"}).as_object().unwrap().clone() };
        db.validate(&db_native, &ok_patch, &db_env).await.unwrap();
        let bad_patch = Patch::Options { options: serde_json::json!({"new_cluster": "c5.2xlarge"}).as_object().unwrap().clone() };
        assert_eq!(db.validate(&db_native, &bad_patch, &db_env).await.unwrap_err().reason, "cluster_policy");
        let sg_patch = Patch::Options { options: serde_json::json!({"new_cluster": "GPU_1xA10G"}).as_object().unwrap().clone() };
        db.validate(&db_native, &sg_patch, &db_env).await.unwrap();

        // 6. dstack object-form {min, max} string-with-unit and anchored cpu.min edit.
        let ds_obj = "type: task\nname: obj\nresources:\n  gpu:\n    count:\n      min: 1\n  cpu:\n    min: 4\n    max: 16\n  memory:\n    min: 16GB\n    max: 64GB\ncommands:\n  - python run.py\n";
        let ds_native = Native::Document { media_type: "application/yaml".into(), bytes: ds_obj.as_bytes().to_vec() };
        let ds = DstackAdapter::new(DstackSettings::default());
        let ex_dso = ds.extract(&ds_native, &AdapterEnv::default()).await.unwrap();
        assert_eq!(ex_dso.units[0].prior.spec.requests.memory, Some(Bytes::gib(16)));
        assert_eq!(ex_dso.units[0].constraints.ceiling.memory, Some(Bytes::gib(64)));
        let new_dso = rightsizer_core::ResourceSpec {
            requests: rightsizer_core::Requests { cpu: Some(rightsizer_core::MilliCpu(8000)), memory: Some(Bytes::gib(32)), ..Default::default() },
            limits: Default::default(),
        };
        let p_dso = ds.render(&ds_native, &[(ex_dso.units[0].id.clone(), new_dso)]).await.unwrap();
        if let Patch::TextEdits { edits } = p_dso {
            let out = apply_text_edits(ds_obj, &edits).unwrap();
            assert!(out.contains("gpu:\n    count:\n      min: 1"), "gpu.count.min must not be touched: {out}");
            assert!(out.contains("cpu:\n    min: 8"), "{out}");
            assert!(out.contains("memory:\n    min: 32GB"), "{out}");
        } else {
            panic!("expected TextEdits for dstack object-form");
        }
    }
}
