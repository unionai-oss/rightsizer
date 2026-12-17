//! Managed ML platform adapters for `rightsizer` (managed-ml.md):
//!
//! - `vertex`: Google Vertex AI (CustomJobs, KFP v2 pipelines, Batch Prediction)
//! - `azureml`: Azure Machine Learning (Command, Pipeline, Parallel, Kubernetes compute, Serverless)
//! - `databricks`: Databricks (single-node and GPU job clusters, bundle YAML, Jobs API JSON, cluster policies)
//! - `catalog`: built-in machine-type catalogs and filtering rules
//!
//! All three adapters are pure Rust with zero cloud-SDK dependencies; live cloud
//! API wrappers, importers and catalog refreshers live in the Python
//! `rightsizer.{vertex,azureml,databricks}` packages.

#![forbid(unsafe_code)]

pub mod azureml;
pub mod catalog;
pub mod databricks;
pub mod edit;
pub mod vertex;

pub use azureml::{AzureMlAdapter, AzureMlSettings};
pub use databricks::{ClusterPolicy, DatabricksAdapter, DatabricksSettings, PolicyRule};
pub use vertex::{VertexAdapter, VertexSettings};

/// Whether a decision represents a memory or CPU reduction relative to the unit's prior.
/// Deploy-time surfaces (`rsz apply` on KFP IR / Azure ML YAML / Databricks bundles)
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
    mem_down || cpu_down
}

#[cfg(test)]
mod tests {
    use super::*;
    use rightsizer_core::{
        Bytes, Censor, Confidence, Measurement, Mode, OutcomeSource, RunRecord, RunStatus, Trust, WorkloadKey,
    };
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
            settings: serde_json::json!({"project": "acme-ml", "principal": "trainer@acme.iam.gserviceaccount.com"})
                .as_object()
                .unwrap()
                .clone(),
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
            options: serde_json::json!({"resources.jobs.train_job.job_clusters[gpu_single].new_cluster": "m5.xlarge"})
                .as_object()
                .unwrap()
                .clone(),
        };
        let rej = adapter.validate(&native, &bad_patch, &env).await.unwrap_err();
        assert_eq!(rej.reason, "cluster_policy");

        // Serverless job is skipped cleanly.
        let serverless = r#"{"name": "sl-job", "tasks": [{"task_key": "t1", "notebook_task": {"notebook_path": "/a"}}]}"#;
        let ex2 = adapter
            .extract(&Native::Document { media_type: "application/json".into(), bytes: serverless.as_bytes().to_vec() }, &env)
            .await
            .unwrap();
        assert!(matches!(ex2.skip, Some(SkipReason::Unsupported { .. })));
    }
}
