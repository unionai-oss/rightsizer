//! Azure Machine Learning adapter and platform model (managed-ml.md §3).
//!
//! Supports:
//! - Command jobs (`commandJob.schema.json`: `type: command`)
//! - Pipeline jobs (`pipelineJob.schema.json`: `type: pipeline`, per-step `jobs.<step>.resources`)
//! - Parallel jobs (`type: parallel`, `retry_settings.max_retries`)
//! - Kubernetes compute (`InstanceType` shapes configured via `[azureml] shapes`)
//! - Serverless compute (`queue_settings.job_tier`: `Standard` / `Spot`)

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, AxisSet, Constraints, ContextSeed, Hold, HoldReason, MilliCpu, PlatformRef, PlatformRetry, PlatformState, PriceModel, Prior,
    RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{
    AcceleratorMap, Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit,
};
use serde_json::{Map, Value};

use crate::catalog::{
    azureml_catalog, extra_str, extra_u64, filter_catalog, find_shape, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix, setting,
};
use crate::edit::replace_scalar;
use crate::vertex::pick_matching_shape;

/// Configuration for the Azure ML adapter (read from `[azureml]` / `AdapterEnv::settings`).
#[derive(Clone, Debug, Default)]
pub struct AzureMlSettings {
    /// Azure subscription id.
    pub subscription: Option<String>,
    /// Resource group.
    pub resource_group: Option<String>,
    /// Azure ML workspace name.
    pub workspace: Option<String>,
    /// Default principal.
    pub principal: Option<String>,
    /// Allowed VM families for cross-family moves.
    pub families: Vec<String>,
    /// Explicit allow-list of instance types.
    pub allowed_instance_types: Option<Vec<String>>,
    /// Default serverless job tier (`"Standard"`, `"Spot"`).
    pub job_tier: Option<String>,
    /// Custom or overridden catalog shapes (including Kubernetes compute `InstanceType` CR shapes).
    pub shapes: Vec<Shape>,
}

impl AzureMlSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        AzureMlSettings {
            subscription: setting(&env.settings, "subscription"),
            resource_group: setting(&env.settings, "resource_group"),
            workspace: setting(&env.settings, "workspace").or_else(|| env.cluster.clone()),
            principal: setting(&env.settings, "principal").or_else(|| env.principal.clone()),
            families: setting(&env.settings, "families").unwrap_or_default(),
            allowed_instance_types: setting(&env.settings, "allowed_instance_types"),
            job_tier: setting(&env.settings, "job_tier"),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Full catalog (built-in Azure VMs + configured Kubernetes `InstanceType` / custom shapes).
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(azureml_catalog(), self.shapes.clone())
    }
}

/// Canonical ⇄ Azure ML native accelerator map.
pub fn accelerator_map() -> AcceleratorMap {
    use AcceleratorId::*;
    let mut m = AcceleratorMap::default();
    m.insert(T4_16G, "NVIDIA-Tesla-T4");
    m.insert(A10_24G, "NVIDIA-A10");
    m.insert(A100_40G, "NVIDIA-A100-40GB");
    m.insert(A100_80G, "NVIDIA-A100-80GB");
    m.insert(H100_80G, "NVIDIA-H100-80GB");
    m.insert(H200_141G, "NVIDIA-H200-141GB");
    m
}

fn usage_from_tier(tier: Option<&str>) -> String {
    match tier.map(str::to_ascii_lowercase).as_deref() {
        Some("spot") | Some("lowpriority") => "spot".into(),
        _ => "standard".into(),
    }
}

fn has_decision_marker(obj: &Value) -> Option<String> {
    obj.get("environment_variables")
        .and_then(Value::as_object)
        .and_then(|m| m.get("RIGHTSIZER_DECISION"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn derive_tenant(doc: &Value, settings: &AzureMlSettings, env: &AdapterEnv) -> Result<Tenant, PluginError> {
    let sub = settings.subscription.as_deref().unwrap_or("default");
    let ws = settings.workspace.as_deref().or(env.namespace.as_deref()).unwrap_or("default");
    let principal = settings
        .principal
        .as_deref()
        .or(env.principal.as_deref())
        .or_else(|| doc.pointer("/systemData/createdBy").and_then(Value::as_str))
        .unwrap_or("default");
    let t = format!(
        "{}/{}/{}",
        sanitize_segment(sub, "default"),
        sanitize_segment(ws, "default"),
        sanitize_segment(principal, "default"),
    );
    Tenant::new(t).map_err(|e| PluginError::InvalidNative(e.to_string()))
}

fn shape_to_prior(sh: &Shape) -> Prior {
    Prior {
        spec: ResourceSpec {
            requests: Requests { cpu: Some(sh.cpu), memory: Some(sh.usable()), gpu: sh.gpu, ..Default::default() },
            limits: Default::default(),
        },
        defaulted: AxisSet::default(),
        qos: None,
    }
}

fn extract_job_unit(
    obj: &Value,
    unit_id: String,
    key_suffix: String,
    catalog: &[Shape],
    default_tier: Option<&str>,
) -> Unit {
    let resources = obj.get("resources");
    let instance_type = resources
        .and_then(|r| r.get("instance_type"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let instance_count = resources
        .and_then(|r| r.get("instance_count"))
        .and_then(Value::as_u64)
        .unwrap_or(1);
    let compute = obj.get("compute").and_then(Value::as_str).unwrap_or("serverless");
    let job_tier = obj
        .pointer("/queue_settings/job_tier")
        .and_then(Value::as_str)
        .or(default_tier)
        .unwrap_or("Standard");
    let max_retries = obj
        .pointer("/retry_settings/max_retries")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32;

    let mut constraints = Constraints::default();
    let distributed = instance_count > 1;
    if distributed {
        constraints.held.push(Hold::with(Axis::Memory, HoldReason::Distributed, "instance_count > 1: distributed job held in v1"));
        constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Distributed, "instance_count > 1: distributed job held in v1"));
        constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Distributed, "instance_count > 1: distributed job held in v1"));
    }

    let prior = match instance_type {
        Some(it) => match find_shape(catalog, it) {
            Some(sh) => shape_to_prior(sh),
            None => {
                constraints.held.push(Hold::with(
                    Axis::Memory,
                    HoldReason::Platform,
                    format!("instance_type {it:?} not in catalog"),
                ));
                constraints.held.push(Hold::with(
                    Axis::Cpu,
                    HoldReason::Platform,
                    format!("instance_type {it:?} not in catalog"),
                ));
                Prior::default()
            }
        },
        None => {
            // Serverless with no explicit instance_type: Azure picks based on quota/cost/perf.
            let mut defaulted = AxisSet::default();
            defaulted.insert(Axis::Memory);
            defaulted.insert(Axis::Cpu);
            Prior { spec: ResourceSpec::default(), defaulted, qos: None }
        }
    };

    let mut seed = ContextSeed::default();
    if let Some(tags) = obj.get("tags").and_then(Value::as_object) {
        for (k, v) in tags {
            if let Some(s) = v.as_str() {
                seed.labels.insert(k.clone(), s.to_string());
            }
        }
    }
    seed.manifest.extra.insert("compute".into(), ScalarValue::Str(compute.into()));
    seed.manifest.extra.insert("job_tier".into(), ScalarValue::Str(job_tier.into()));
    seed.manifest.extra.insert("instance_count".into(), ScalarValue::Int(instance_count as i64));
    seed.manifest.extra.insert("max_retries".into(), ScalarValue::Int(max_retries as i64));
    if let Some(it) = instance_type {
        seed.manifest.extra.insert("instance_type".into(), ScalarValue::Str(it.into()));
    }
    if let Some(env_ref) = obj.get("environment").and_then(Value::as_str) {
        seed.manifest.extra.insert("environment".into(), ScalarValue::Str(env_ref.to_string()));
    }

    Unit {
        id: UnitId(unit_id),
        group: None,
        key_suffix,
        prior,
        seed,
        constraints,
        distributed,
        key: None,
    }
}

/// Azure Machine Learning [`Adapter`] and [`PlatformModel`].
#[derive(Clone, Debug)]
pub struct AzureMlAdapter {
    settings: AzureMlSettings,
    accels: AcceleratorMap,
}

impl AzureMlAdapter {
    /// Create a new Azure ML adapter from settings.
    pub fn new(settings: AzureMlSettings) -> Self {
        AzureMlAdapter { settings, accels: accelerator_map() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> AzureMlSettings {
        let from_env = AzureMlSettings::from_env(env);
        AzureMlSettings {
            subscription: from_env.subscription.or_else(|| self.settings.subscription.clone()),
            resource_group: from_env.resource_group.or_else(|| self.settings.resource_group.clone()),
            workspace: from_env.workspace.or_else(|| self.settings.workspace.clone()),
            principal: from_env.principal.or_else(|| self.settings.principal.clone()),
            families: if from_env.families.is_empty() { self.settings.families.clone() } else { from_env.families },
            allowed_instance_types: from_env.allowed_instance_types.or_else(|| self.settings.allowed_instance_types.clone()),
            job_tier: from_env.job_tier.or_else(|| self.settings.job_tier.clone()),
            shapes: if from_env.shapes.is_empty() { self.settings.shapes.clone() } else { from_env.shapes },
        }
    }

    /// Build `PlatformState` tailored to a specific extracted unit.
    pub fn state_for_unit(&self, unit: &Unit, env: &AdapterEnv) -> PlatformState {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let prior_it = extra_str(&unit.seed.manifest.extra, "instance_type");
        let tier = extra_str(&unit.seed.manifest.extra, "job_tier").or(settings.job_tier.as_deref());
        let shapes = filter_catalog(&catalog, prior_it, &settings.families, settings.allowed_instance_types.as_deref());
        PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes },
            price: PriceModel::Instance { usage: Some(usage_from_tier(tier)) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        }
    }
}

#[async_trait]
impl Adapter for AzureMlAdapter {
    fn kind(&self) -> &str {
        "azure"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        let settings = self.effective_settings(env);
        let tenant = derive_tenant(&doc, &settings, env)?;
        let catalog = settings.catalog();
        let job_type = doc.get("type").and_then(Value::as_str).unwrap_or("command");
        let exp = doc
            .get("experiment_name")
            .or_else(|| doc.get("display_name"))
            .or_else(|| doc.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("job");

        if job_type == "pipeline" || doc.get("jobs").and_then(Value::as_object).is_some() {
            let jobs = doc
                .get("jobs")
                .and_then(Value::as_object)
                .ok_or_else(|| PluginError::InvalidNative("Azure ML pipeline missing jobs map".into()))?;
            let mut units = Vec::new();
            for (step_name, step_val) in jobs {
                if has_decision_marker(step_val).is_some() {
                    continue;
                }
                let suffix = sanitize_suffix(&format!("pipeline/{exp}/{step_name}"), "pipeline");
                units.push(extract_job_unit(
                    step_val,
                    format!("jobs.{step_name}.resources"),
                    suffix,
                    &catalog,
                    settings.job_tier.as_deref(),
                ));
            }
            let skip = if units.is_empty() {
                Some(SkipReason::AlreadySized { decision_id: None })
            } else {
                None
            };
            return Ok(Extracted { tenant, units, skip });
        }

        if let Some(did) = has_decision_marker(&doc) {
            return Ok(Extracted {
                tenant,
                units: vec![],
                skip: Some(SkipReason::AlreadySized { decision_id: (!did.is_empty()).then_some(did) }),
            });
        }

        if doc.get("command").is_none()
            && doc.get("resources").is_none()
            && doc.get("compute").is_none()
            && doc.get("type").is_none()
        {
            return Err(PluginError::InvalidNative(
                "unrecognized Azure ML job spec: expected command/pipeline/parallel job with resources or compute".into(),
            ));
        }

        let suffix = sanitize_suffix(&format!("{job_type}/{exp}"), "command");
        let unit = extract_job_unit(&doc, "resources".into(), suffix, &catalog, settings.job_tier.as_deref());
        Ok(Extracted { tenant, units: vec![unit], skip: None })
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
            if let Some(jobs) = doc.get("jobs").and_then(Value::as_object) {
                for (step_name, step_val) in jobs {
                    let uid = format!("jobs.{step_name}.resources");
                    let Some(spec) = by_id.get(uid.as_str()) else { continue };
                    let Some(old_it) = step_val.pointer("/resources/instance_type").and_then(Value::as_str) else { continue };
                    if let Some(target) = pick_matching_shape(&catalog, old_it, spec)
                        && target.name != old_it
                        && let Some((ed, next)) = replace_scalar(text, &["instance_type"], old_it, &target.name, cursor)
                    {
                        edits.push(ed);
                        cursor = next;
                    }
                }
            } else if let Some(spec) = by_id.get("resources")
                && let Some(old_it) = doc.pointer("/resources/instance_type").and_then(Value::as_str)
                && let Some(target) = pick_matching_shape(&catalog, old_it, spec)
                && target.name != old_it
                && let Some((ed, _)) = replace_scalar(text, &["instance_type"], old_it, &target.name, 0)
            {
                edits.push(ed);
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

    async fn validate(&self, _native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        if patch.is_none() {
            return Ok(());
        }
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let targets: Vec<String> = match patch {
            Patch::TextEdits { edits } => edits.iter().map(|e| e.replacement.clone()).collect(),
            Patch::Options { options } => options.values().filter_map(|v| v.as_str().map(str::to_string)).collect(),
            _ => vec![],
        };
        for it in targets {
            if find_shape(&catalog, &it).is_none() {
                return Err(Rejection {
                    reason: "unknown_instance_type".into(),
                    detail: Some(format!("{it:?} is not in the Azure ML instance catalog")),
                    field: Some("resources.instance_type".into()),
                });
            }
            if let Some(allow) = &settings.allowed_instance_types
                && !allow.iter().any(|a| a == &it)
            {
                return Err(Rejection {
                    reason: "instance_type_not_allowed".into(),
                    detail: Some(format!("{it:?} is not in [azureml] allowed_instance_types")),
                    field: Some("resources.instance_type".into()),
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
impl PlatformModel for AzureMlAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        let retries = extra_u64(&unit.seed.manifest.extra, "max_retries").unwrap_or(0) as u32;
        let mut p = PlatformRef::new("azure");
        p.retry = PlatformRetry { same_size: retries, ladder: None };
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let filtered = filter_catalog(&catalog, None, &settings.families, settings.allowed_instance_types.as_deref());
        Ok(PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes: filtered },
            price: PriceModel::Instance { usage: Some(usage_from_tier(settings.job_tier.as_deref())) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        })
    }

    fn accelerators(&self) -> &AcceleratorMap {
        &self.accels
    }
}
