//! Google Vertex AI adapter and platform model (managed-ml.md §1).
//!
//! Supports:
//! - **Custom jobs** (`job_spec.worker_pool_specs[i].machine_spec` / camelCase):
//!   `RequestModel::Catalog`, `PriceModel::Instance`.
//! - **Vertex AI Pipelines (KFP v2)** compiled IR YAML
//!   (`deploymentSpec.executors.*.container.resources`):
//!   `RequestModel::Snap { exact: false, instance_bounded: true }` (recommend only).
//! - **Batch prediction** (`dedicated_resources.machine_spec`): tier A/R only
//!   (held in enforce mode).

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, Bytes, Constraints, ContextSeed, GpuShape, Hold, HoldReason, MilliCpu, PlatformRef, PlatformRetry, PlatformState, PriceModel, Prior,
    RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{AcceleratorMap, Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit};
use serde_json::{Map, Value};

use crate::catalog::{
    default_reserved, extra_bool, extra_str, extra_u64, filter_catalog, find_shape, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix,
    setting, vertex_catalog,
};
use crate::edit::{find_scalar_end, replace_scalar};

/// Configuration for the Vertex AI adapter (read from `[vertex]` / `AdapterEnv::settings`).
#[derive(Clone, Debug, Default)]
pub struct VertexSettings {
    /// GCP project id.
    pub project: Option<String>,
    /// Region (`us-central1`, …).
    pub location: Option<String>,
    /// Default principal when credentials do not provide one.
    pub principal: Option<String>,
    /// Allowed machine families for cross-family moves.
    pub families: Vec<String>,
    /// Explicit allow-list of machine types.
    pub allowed_machine_types: Option<Vec<String>>,
    /// Default scheduling strategy (`"STANDARD"`, `"SPOT"`, `"FLEX_START"`).
    pub strategy: Option<String>,
    /// Extra or overridden catalog shapes.
    pub shapes: Vec<Shape>,
}

impl VertexSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        VertexSettings {
            project: setting(&env.settings, "project").or_else(|| env.cluster.clone()),
            location: setting(&env.settings, "location"),
            principal: setting(&env.settings, "principal").or_else(|| env.principal.clone()),
            families: setting(&env.settings, "families").unwrap_or_default(),
            allowed_machine_types: setting(&env.settings, "allowed_machine_types"),
            strategy: setting(&env.settings, "strategy"),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Full machine catalog (built-in + overrides).
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(vertex_catalog(), self.shapes.clone())
    }
}

/// Canonical ⇄ Vertex AI native accelerator map (`google/cloud/aiplatform/v1/accelerator_type.proto`).
pub fn accelerator_map() -> AcceleratorMap {
    use AcceleratorId::*;
    let mut m = AcceleratorMap::default();
    m.insert(T4_16G, "NVIDIA_TESLA_T4");
    m.insert(L4_24G, "NVIDIA_L4");
    m.insert(A100_40G, "NVIDIA_TESLA_A100");
    m.insert(A100_80G, "NVIDIA_A100_80GB");
    m.insert(H100_80G, "NVIDIA_H100_80GB");
    m.insert(H100_80G, "NVIDIA_H100_MEGA_80GB");
    m.insert(H200_141G, "NVIDIA_H200_141GB");
    m.insert(B200_180G, "NVIDIA_B200");
    m.insert(TPU_V5E, "TPU_V5_LITEPOD");
    m.insert(TPU_V5P, "TPU_V5P");
    m.insert(TPU_V6E, "TPU_V6E");
    m
}

/// Hourly GPU add-on price for attachable GPUs on N1 machines (us-central1 Vertex AI training).
fn attachable_gpu_price_per_hr(accel: AcceleratorId) -> f64 {
    match accel {
        AcceleratorId::T4_16G => 0.42,
        AcceleratorId::L4_24G => 0.72,
        AcceleratorId::A100_40G => 3.52,
        AcceleratorId::A100_80G => 4.75,
        AcceleratorId::H100_80G => 11.0,
        _ => 1.0,
    }
}

fn get_any<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|k| obj.get(*k))
}

fn str_any<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    get_any(obj, keys).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn u64_any(obj: &Value, keys: &[&str]) -> Option<u64> {
    get_any(obj, keys).and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
}

fn bool_any(obj: &Value, keys: &[&str]) -> bool {
    get_any(obj, keys).and_then(Value::as_bool).unwrap_or(false)
}

fn has_decision_marker(pool: &Value) -> Option<String> {
    for spec_key in ["container_spec", "containerSpec", "python_package_spec", "pythonPackageSpec"] {
        if let Some(envs) = pool.get(spec_key).and_then(|s| s.get("env")).and_then(Value::as_array) {
            for entry in envs {
                if entry.get("name").and_then(Value::as_str) == Some("RIGHTSIZER_DECISION") {
                    return Some(entry.get("value").and_then(Value::as_str).unwrap_or_default().to_string());
                }
            }
        }
    }
    None
}

fn usage_from_strategy(strategy: Option<&str>) -> String {
    match strategy.map(str::to_ascii_uppercase).as_deref() {
        Some("SPOT") => "spot".into(),
        Some("FLEX_START") => "flex_start".into(),
        _ => "standard".into(),
    }
}

/// Resolve a Vertex `machine_spec` to a [`Shape`] (handling both built-in GPU
/// machines like `g2-standard-8` and CPU machines with attached GPUs like
/// `n1-standard-8` + `NVIDIA_TESLA_T4`).
pub fn resolve_machine_spec(
    catalog: &[Shape],
    accel_map: &AcceleratorMap,
    machine_type: &str,
    accelerator_type: Option<&str>,
    accelerator_count: Option<u32>,
) -> Option<Shape> {
    let base = find_shape(catalog, machine_type)?.clone();
    let accel_name = accelerator_type.filter(|s| !s.is_empty() && *s != "ACCELERATOR_TYPE_UNSPECIFIED");
    let count = accelerator_count.unwrap_or(0);
    if let Some(native_accel) = accel_name
        && count > 0
    {
        let canonical = accel_map.canonical(native_accel);
        if base.gpu.is_some() {
            return Some(base);
        }
        let mut s = base;
        let addon = attachable_gpu_price_per_hr(canonical) * count as f64;
        for (k, v) in &mut s.price {
            let mult = match k.as_str() {
                "spot" => 0.35,
                "flex_start" => 0.55,
                _ => 1.0,
            };
            *v += addon * mult;
        }
        s.gpu = Some(GpuShape { accel: canonical, count });
        return Some(s);
    }
    Some(base)
}

fn shape_to_prior(sh: &Shape) -> Prior {
    Prior {
        spec: ResourceSpec {
            requests: Requests { cpu: Some(sh.cpu), memory: Some(sh.usable()), gpu: sh.gpu, ephemeral_storage: None, shm: None },
            limits: Default::default(),
        },
        defaulted: Default::default(),
        qos: None,
    }
}

fn derive_tenant(doc: &Value, settings: &VertexSettings, env: &AdapterEnv) -> Result<Tenant, PluginError> {
    let project = settings
        .project
        .as_deref()
        .or_else(|| {
            // Parse project from resource `name`: projects/{project}/locations/{loc}/...
            doc.get("name").and_then(Value::as_str).and_then(|n| n.strip_prefix("projects/")).and_then(|rest| rest.split('/').next())
        })
        .or(env.namespace.as_deref())
        .unwrap_or("default");
    let principal = settings
        .principal
        .as_deref()
        .or(env.principal.as_deref())
        .or_else(|| get_any(doc, &["job_spec", "jobSpec"]).and_then(|js| str_any(js, &["service_account", "serviceAccount"])))
        .unwrap_or("default");
    let t = format!("{}/{}", sanitize_segment(project, "default"), sanitize_segment(principal, "default"));
    Tenant::new(t).map_err(|e| PluginError::InvalidNative(e.to_string()))
}

/// Google Vertex AI [`Adapter`] and [`PlatformModel`].
#[derive(Clone, Debug)]
pub struct VertexAdapter {
    settings: VertexSettings,
    accels: AcceleratorMap,
}

impl VertexAdapter {
    /// Create a new Vertex AI adapter from settings.
    pub fn new(settings: VertexSettings) -> Self {
        VertexAdapter { settings, accels: accelerator_map() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> VertexSettings {
        let from_env = VertexSettings::from_env(env);
        VertexSettings {
            project: from_env.project.or_else(|| self.settings.project.clone()),
            location: from_env.location.or_else(|| self.settings.location.clone()),
            principal: from_env.principal.or_else(|| self.settings.principal.clone()),
            families: if from_env.families.is_empty() { self.settings.families.clone() } else { from_env.families },
            allowed_machine_types: from_env.allowed_machine_types.or_else(|| self.settings.allowed_machine_types.clone()),
            strategy: from_env.strategy.or_else(|| self.settings.strategy.clone()),
            shapes: if from_env.shapes.is_empty() { self.settings.shapes.clone() } else { from_env.shapes },
        }
    }

    fn extract_custom_job(&self, doc: &Value, job_spec: &Value, settings: &VertexSettings, tenant: Tenant) -> Result<Extracted, PluginError> {
        let pools = get_any(job_spec, &["worker_pool_specs", "workerPoolSpecs"])
            .and_then(Value::as_array)
            .ok_or_else(|| PluginError::InvalidNative("Vertex CustomJob missing worker_pool_specs".into()))?;
        if pools.is_empty() {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::NoUnits) });
        }
        for pool in pools {
            if let Some(did) = has_decision_marker(pool) {
                return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: (!did.is_empty()).then_some(did) }) });
            }
        }
        let catalog = settings.catalog();
        let display_name = str_any(doc, &["display_name", "displayName"]).unwrap_or("custom-job");
        let scheduling = get_any(job_spec, &["scheduling"]);
        let restart = scheduling.is_some_and(|s| bool_any(s, &["restart_job_on_worker_restart", "restartJobOnWorkerRestart"]));
        let strategy = scheduling.and_then(|s| str_any(s, &["strategy"])).or(settings.strategy.as_deref()).unwrap_or("STANDARD");
        let labels: BTreeMap<String, String> = doc
            .get("labels")
            .and_then(Value::as_object)
            .map(|m| m.iter().filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string()))).collect())
            .unwrap_or_default();

        let mut units = Vec::new();
        for (idx, pool) in pools.iter().enumerate() {
            let Some(ms) = get_any(pool, &["machine_spec", "machineSpec"]) else {
                continue;
            };
            let machine_type = str_any(ms, &["machine_type", "machineType"]).unwrap_or("n1-standard-4");
            let accel_type = str_any(ms, &["accelerator_type", "acceleratorType"]);
            let accel_count = u64_any(ms, &["accelerator_count", "acceleratorCount"]).map(|c| c as u32);
            let gpu_partition = str_any(ms, &["gpu_partition_size", "gpuPartitionSize"]);
            let tpu_topology = str_any(ms, &["tpu_topology", "tpuTopology"]);
            let replicas = u64_any(pool, &["replica_count", "replicaCount"]).unwrap_or(1);

            let resolved = resolve_machine_spec(&catalog, &self.accels, machine_type, accel_type, accel_count);
            let prior = resolved.as_ref().map(shape_to_prior).unwrap_or_default();

            let distributed = idx > 0 || replicas > 1;
            let mut constraints = Constraints::default();
            if distributed {
                constraints.held.push(Hold::with(Axis::Memory, HoldReason::Distributed, "distributed worker pool: held in v1"));
                constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Distributed, "distributed worker pool: held in v1"));
                constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Distributed, "distributed worker pool: held in v1"));
            }
            if gpu_partition.is_some() {
                constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, "MIG gpu_partition_size set: GPU held"));
            }
            if tpu_topology.is_some() {
                constraints.held.push(Hold::with(Axis::Memory, HoldReason::Platform, "TPU topology set: machine spec held"));
                constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Platform, "TPU topology set: machine spec held"));
                constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, "TPU topology set: machine spec held"));
            }
            if resolved.is_none() {
                constraints.held.push(Hold::with(Axis::Memory, HoldReason::Platform, format!("machine_type {machine_type:?} not in catalog")));
                constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Platform, format!("machine_type {machine_type:?} not in catalog")));
            }

            let mut seed = ContextSeed { labels: labels.clone(), ..Default::default() };
            seed.manifest.extra.insert("vertex_kind".into(), ScalarValue::Str("custom_job".into()));
            seed.manifest.extra.insert("machine_type".into(), ScalarValue::Str(machine_type.into()));
            seed.manifest.extra.insert("strategy".into(), ScalarValue::Str(strategy.into()));
            seed.manifest.extra.insert("restart_on_worker_restart".into(), ScalarValue::Bool(restart));
            seed.manifest.extra.insert("replica_count".into(), ScalarValue::Int(replicas as i64));
            if let Some(at) = accel_type {
                seed.manifest.extra.insert("accelerator_type".into(), ScalarValue::Str(at.into()));
            }
            if let Some(ac) = accel_count {
                seed.manifest.extra.insert("accelerator_count".into(), ScalarValue::Int(ac as i64));
            }
            if let Some(gp) = gpu_partition {
                seed.manifest.extra.insert("gpu_partition_size".into(), ScalarValue::Str(gp.into()));
            }
            if let Some(tt) = tpu_topology {
                seed.manifest.extra.insert("tpu_topology".into(), ScalarValue::Str(tt.into()));
            }
            if let Some(img) = get_any(pool, &["container_spec", "containerSpec"]).and_then(|c| str_any(c, &["image_uri", "imageUri"])) {
                seed.manifest.extra.insert("image".into(), ScalarValue::Str(img.to_string()));
            }

            let suffix = if pools.len() == 1 {
                sanitize_suffix(&format!("custom-job/{display_name}"), "custom-job")
            } else {
                sanitize_suffix(&format!("custom-job/{display_name}/pool-{idx}"), "custom-job")
            };
            units.push(Unit {
                id: UnitId(format!("worker_pool_specs[{idx}]")),
                group: None,
                key_suffix: suffix,
                prior,
                seed,
                constraints,
                distributed,
                key: None,
            });
        }
        Ok(Extracted { tenant, units, skip: None })
    }

    fn extract_kfp_pipeline(&self, doc: &Value, deploy_spec: &Value, tenant: Tenant) -> Result<Extracted, PluginError> {
        let executors = deploy_spec
            .get("executors")
            .and_then(Value::as_object)
            .ok_or_else(|| PluginError::InvalidNative("KFP IR missing deploymentSpec.executors".into()))?;
        let pipeline_name = doc.get("pipelineInfo").and_then(|p| p.get("name")).and_then(Value::as_str).unwrap_or("pipeline");
        let mut units = Vec::new();
        for (exec_name, exec) in executors {
            let Some(container) = exec.get("container") else {
                continue;
            };
            let res = container.get("resources");
            let mut defaulted = rightsizer_core::AxisSet::default();
            // Default Vertex Pipelines machine is e2-standard-4 (4 vCPU, 16 GiB).
            let cpu_cores =
                res.and_then(|r| get_any(r, &["cpuLimit", "resourceCpuLimit"])).and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
            let cpu = match cpu_cores {
                Some(c) if c > 0.0 => MilliCpu((c * 1000.0).round() as u32),
                _ => {
                    defaulted.insert(Axis::Cpu);
                    MilliCpu(4000)
                }
            };
            let mem_gb = res
                .and_then(|r| get_any(r, &["memoryLimit", "resourceMemoryLimit"]))
                .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
            let mem = match mem_gb {
                Some(g) if g > 0.0 => Bytes::from_gib_f64(g),
                _ => {
                    defaulted.insert(Axis::Memory);
                    Bytes::gib(16)
                }
            };
            let gpu = res.and_then(|r| r.get("accelerator")).and_then(|a| {
                let t = a.get("type").and_then(Value::as_str)?;
                let c = u64_any(a, &["count"]).unwrap_or(1) as u32;
                (c > 0).then(|| GpuShape { accel: self.accels.canonical(t), count: c })
            });

            let mut seed = ContextSeed::default();
            seed.manifest.extra.insert("vertex_kind".into(), ScalarValue::Str("kfp_pipeline".into()));
            seed.manifest.extra.insert("executor".into(), ScalarValue::Str(exec_name.clone()));
            if let Some(img) = container.get("image").and_then(Value::as_str) {
                seed.manifest.extra.insert("image".into(), ScalarValue::Str(img.to_string()));
            }

            // Vertex KFP caps at 96 CPUs and 624 GB (managed-ml.md §1.2).
            let constraints = Constraints {
                ceiling: Requests { cpu: Some(MilliCpu(96_000)), memory: Some(Bytes::gib(624)), ..Default::default() },
                ceiling_reason: Some("vertex_kfp_max".into()),
                ..Default::default()
            };
            units.push(Unit {
                id: UnitId(format!("deploymentSpec.executors[{exec_name}]")),
                group: None,
                key_suffix: sanitize_suffix(&format!("pipeline/{pipeline_name}/{exec_name}"), "pipeline"),
                prior: Prior {
                    spec: ResourceSpec { requests: Requests { cpu: Some(cpu), memory: Some(mem), gpu, ..Default::default() }, limits: Default::default() },
                    defaulted,
                    qos: None,
                },
                seed,
                constraints,
                distributed: false,
                key: None,
            });
        }
        let skip = if units.is_empty() { Some(SkipReason::NoUnits) } else { None };
        Ok(Extracted { tenant, units, skip })
    }

    fn extract_batch_prediction(&self, doc: &Value, ded: &Value, settings: &VertexSettings, tenant: Tenant) -> Result<Extracted, PluginError> {
        let ms = get_any(ded, &["machine_spec", "machineSpec"])
            .ok_or_else(|| PluginError::InvalidNative("Vertex BatchPredictionJob missing dedicated_resources.machine_spec".into()))?;
        let machine_type = str_any(ms, &["machine_type", "machineType"]).unwrap_or("n1-standard-4");
        let accel_type = str_any(ms, &["accelerator_type", "acceleratorType"]);
        let accel_count = u64_any(ms, &["accelerator_count", "acceleratorCount"]).map(|c| c as u32);
        let catalog = settings.catalog();
        let resolved = resolve_machine_spec(&catalog, &self.accels, machine_type, accel_type, accel_count);
        let prior = resolved.as_ref().map(shape_to_prior).unwrap_or_default();
        let display_name = str_any(doc, &["display_name", "displayName"]).unwrap_or("batch-prediction");

        // managed-ml.md §1.3: no per-job memory metric documented -> tier A and R only.
        let constraints = Constraints {
            held: vec![
                Hold::with(Axis::Memory, HoldReason::Platform, "Vertex batch prediction has no per-job memory metric (tier A/R only)"),
                Hold::with(Axis::Cpu, HoldReason::Platform, "Vertex batch prediction has no per-job memory metric (tier A/R only)"),
            ],
            ..Default::default()
        };
        let mut seed = ContextSeed::default();
        seed.manifest.extra.insert("vertex_kind".into(), ScalarValue::Str("batch_prediction".into()));
        seed.manifest.extra.insert("machine_type".into(), ScalarValue::Str(machine_type.into()));

        Ok(Extracted {
            tenant,
            units: vec![Unit {
                id: UnitId("dedicated_resources.machine_spec".into()),
                group: None,
                key_suffix: sanitize_suffix(&format!("batch-prediction/{display_name}"), "batch-prediction"),
                prior,
                seed,
                constraints,
                distributed: false,
                key: None,
            }],
            skip: None,
        })
    }

    /// Build `PlatformState` tailored to a specific extracted unit (e.g. Catalog
    /// for CustomJob, inexact Snap for KFP v2 pipelines).
    pub fn state_for_unit(&self, unit: &Unit, env: &AdapterEnv) -> PlatformState {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let kind = extra_str(&unit.seed.manifest.extra, "vertex_kind").unwrap_or("custom_job");
        if kind == "kfp_pipeline" {
            // managed-ml.md §1.2: Snap algorithm undocumented -> exact = false (recommend-only).
            return PlatformState {
                shapes: vec![],
                request_model: RequestModel::Snap { shapes: catalog, exact: false, instance_bounded: true },
                price: PriceModel::Instance { usage: Some("standard".into()) },
                quota: None,
                floors: Requests::default(),
                cpu_granularity: Some(MilliCpu(1000)),
            };
        }
        let prior_mt = extra_str(&unit.seed.manifest.extra, "machine_type");
        let strategy = extra_str(&unit.seed.manifest.extra, "strategy").or(settings.strategy.as_deref());
        let filtered = filter_catalog(&catalog, prior_mt, &settings.families, settings.allowed_machine_types.as_deref());
        // If the prior had an attached GPU on an N1 machine, include matching attachable-GPU variants.
        let mut shapes = filtered;
        if let Some(accel_str) = extra_str(&unit.seed.manifest.extra, "accelerator_type")
            && let Some(cnt) = extra_u64(&unit.seed.manifest.extra, "accelerator_count").map(|c| c as u32)
            && cnt > 0
            && prior_mt.is_some_and(|m| m.starts_with("n1-"))
        {
            shapes = shapes.into_iter().filter_map(|s| resolve_machine_spec(&catalog, &self.accels, &s.name, Some(accel_str), Some(cnt))).collect();
        }
        PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes },
            price: PriceModel::Instance { usage: Some(usage_from_strategy(strategy)) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        }
    }
}

#[async_trait]
impl Adapter for VertexAdapter {
    fn kind(&self) -> &str {
        "gcp"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        let settings = self.effective_settings(env);
        let tenant = derive_tenant(&doc, &settings, env)?;
        if let Some(js) = get_any(&doc, &["job_spec", "jobSpec"]) {
            return self.extract_custom_job(&doc, js, &settings, tenant);
        }
        if get_any(&doc, &["worker_pool_specs", "workerPoolSpecs"]).is_some() {
            return self.extract_custom_job(&doc, &doc, &settings, tenant);
        }
        if let Some(ds) = doc.get("deploymentSpec") {
            return self.extract_kfp_pipeline(&doc, ds, tenant);
        }
        if let Some(ded) = get_any(&doc, &["dedicated_resources", "dedicatedResources"]) {
            return self.extract_batch_prediction(&doc, ded, &settings, tenant);
        }
        Err(PluginError::InvalidNative(
            "unrecognized Vertex AI submission: expected CustomJob (job_spec.worker_pool_specs), KFP v2 IR (deploymentSpec), or BatchPredictionJob (dedicated_resources)".into(),
        ))
    }

    async fn render(&self, native: &Native, decisions: &[(UnitId, ResourceSpec)]) -> Result<Patch, PluginError> {
        if decisions.is_empty() {
            return Ok(Patch::None);
        }
        let doc = parse_native_value(native)?;
        let catalog = self.settings.catalog();
        let by_id: BTreeMap<&str, &ResourceSpec> = decisions.iter().map(|(id, spec)| (id.0.as_str(), spec)).collect();

        if let Native::Document { bytes, .. } = native
            && let Ok(text) = std::str::from_utf8(bytes)
        {
            let mut edits = Vec::new();
            let mut cursor = 0usize;
            if let Some(pools) = get_any(&doc, &["job_spec", "jobSpec"])
                .or(Some(&doc))
                .and_then(|js| get_any(js, &["worker_pool_specs", "workerPoolSpecs"]))
                .and_then(Value::as_array)
            {
                for (idx, pool) in pools.iter().enumerate() {
                    let uid = format!("worker_pool_specs[{idx}]");
                    let Some(ms) = get_any(pool, &["machine_spec", "machineSpec"]) else { continue };
                    let Some(old_mt) = str_any(ms, &["machine_type", "machineType"]) else { continue };
                    let Some(spec) = by_id.get(uid.as_str()) else {
                        // Advance cursor past untouched pool's machine_type so later pools with same type edit the right slot.
                        if let Some(next) = find_scalar_end(text, &["machine_type", "machineType"], old_mt, cursor) {
                            cursor = next;
                        }
                        continue;
                    };
                    // Resolve N1 + attachable GPU catalog when the pool attaches a GPU to an N1 machine.
                    let pool_catalog: Vec<Shape>;
                    let search_cat: &[Shape] = if old_mt.starts_with("n1-")
                        && let Some(accel_str) = str_any(ms, &["accelerator_type", "acceleratorType"])
                        && let Some(cnt) = u64_any(ms, &["accelerator_count", "acceleratorCount"]).filter(|&c| c > 0)
                    {
                        pool_catalog = catalog
                            .iter()
                            .filter_map(|s| {
                                if s.name.starts_with("n1-") {
                                    resolve_machine_spec(&catalog, &self.accels, &s.name, Some(accel_str), Some(cnt as u32))
                                } else {
                                    Some(s.clone())
                                }
                            })
                            .collect();
                        &pool_catalog
                    } else {
                        &catalog
                    };
                    if let Some(target) = pick_matching_shape(search_cat, old_mt, spec)
                        && target.name != old_mt
                        && let Some((ed, next)) = replace_scalar(text, &["machine_type", "machineType"], old_mt, &target.name, cursor)
                    {
                        edits.push(ed);
                        cursor = next;
                    } else if let Some(next) = find_scalar_end(text, &["machine_type", "machineType"], old_mt, cursor) {
                        cursor = next;
                    }
                }
            }
            return Ok(if edits.is_empty() { Patch::None } else { Patch::TextEdits { edits } });
        }

        let mut opts = Map::new();
        for (uid, spec) in decisions {
            if let Some(sh) = pick_matching_shape(&catalog, "", spec) {
                opts.insert(uid.0.clone(), Value::String(sh.name.clone()));
            }
        }
        Ok(if opts.is_empty() { Patch::None } else { Patch::Options { options: opts } })
    }

    async fn validate(&self, native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        if patch.is_none() {
            return Ok(());
        }
        let doc = parse_native_value(native).map_err(|e| Rejection { reason: "invalid_native".into(), detail: Some(e.to_string()), field: None })?;
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();

        // Check MIG constraint: gpu_partition_size requires accelerator_count == 1 (managed-ml.md §1.1).
        if let Some(pools) = get_any(&doc, &["job_spec", "jobSpec"])
            .or(Some(&doc))
            .and_then(|js| get_any(js, &["worker_pool_specs", "workerPoolSpecs"]))
            .and_then(Value::as_array)
        {
            for (idx, pool) in pools.iter().enumerate() {
                if let Some(ms) = get_any(pool, &["machine_spec", "machineSpec"])
                    && str_any(ms, &["gpu_partition_size", "gpuPartitionSize"]).is_some()
                    && u64_any(ms, &["accelerator_count", "acceleratorCount"]).unwrap_or(1) != 1
                {
                    return Err(Rejection {
                        reason: "mig_accelerator_count".into(),
                        detail: Some("gpu_partition_size requires accelerator_count == 1".into()),
                        field: Some(format!("worker_pool_specs[{idx}].machine_spec.accelerator_count")),
                    });
                }
            }
        }

        // Validate every target machine type in the patch.
        let targets: Vec<String> = match patch {
            Patch::TextEdits { edits } => edits.iter().map(|e| e.replacement.clone()).collect(),
            Patch::Options { options } => options.values().filter_map(|v| v.as_str().map(str::to_string)).collect(),
            _ => vec![],
        };
        for mt in targets {
            if find_shape(&catalog, &mt).is_none() {
                return Err(Rejection {
                    reason: "unknown_machine_type".into(),
                    detail: Some(format!("{mt:?} is not in the Vertex AI machine catalog")),
                    field: Some("machine_type".into()),
                });
            }
            if let Some(allow) = &settings.allowed_machine_types
                && !allow.is_empty()
                && !allow.iter().any(|a| a == &mt)
            {
                return Err(Rejection {
                    reason: "machine_type_not_allowed".into(),
                    detail: Some(format!("{mt:?} is not in [vertex] allowed_machine_types")),
                    field: Some("machine_type".into()),
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
impl PlatformModel for VertexAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        let restart = extra_bool(&unit.seed.manifest.extra, "restart_on_worker_restart").unwrap_or(false);
        let mut p = PlatformRef::new("gcp");
        p.retry = PlatformRetry { same_size: u32::from(restart), ladder: None };
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let filtered = filter_catalog(&catalog, None, &settings.families, settings.allowed_machine_types.as_deref());
        Ok(PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes: filtered },
            price: PriceModel::Instance { usage: Some(usage_from_strategy(settings.strategy.as_deref())) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        })
    }

    fn accelerators(&self) -> &AcceleratorMap {
        &self.accels
    }
}

/// Find the catalog shape whose (usable memory, cpu, gpu) matches `spec` (preferring same family as `prior_mt`).
pub(crate) fn pick_matching_shape<'a>(catalog: &'a [Shape], prior_mt: &str, spec: &ResourceSpec) -> Option<&'a Shape> {
    let prior_family = find_shape(catalog, prior_mt).map(|s| s.family.as_str());
    let req = &spec.requests;
    let gpu_matches = |s: &Shape| -> bool {
        match req.gpu {
            Some(g) => s.gpu.is_some_and(|sg| sg.count == g.count && sg.accel == g.accel),
            None => s.gpu.is_none(),
        }
    };
    // Exact usable-memory + cpu + gpu match first, preferring prior's family.
    let exact = catalog.iter().filter(|s| req.memory.is_none_or(|m| s.usable() == m || s.memory == m) && req.cpu.is_none_or(|c| s.cpu == c) && gpu_matches(s));
    if let Some(sh) = exact.clone().find(|s| prior_family.is_none_or(|pf| s.family == pf)) {
        return Some(sh);
    }
    if let Some(sh) = exact.into_iter().next() {
        return Some(sh);
    }
    // Fallback: cheapest covering shape in same family (or catalog).
    let mut covering: Vec<&Shape> =
        catalog.iter().filter(|s| req.memory.is_none_or(|m| s.usable() >= m) && req.cpu.is_none_or(|c| s.cpu >= c) && gpu_matches(s)).collect();
    covering.sort_by(|a, b| {
        let af = prior_family.is_some_and(|pf| a.family == pf);
        let bf = prior_family.is_some_and(|pf| b.family == pf);
        bf.cmp(&af).then_with(|| a.price_for(None).total_cmp(&b.price_for(None)))
    });
    covering.into_iter().next()
}

/// Default reserved bytes helper re-export for tests.
#[allow(dead_code)]
pub(crate) fn _reserved(b: u64) -> Bytes {
    default_reserved(b)
}
