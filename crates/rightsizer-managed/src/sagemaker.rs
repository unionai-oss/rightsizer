//! AWS SageMaker AI adapter and platform model (aws.md §3).
//!
//! Supports:
//! - `CreateTrainingJob` (`ResourceConfig`: `InstanceType`, `InstanceCount`,
//!   `KeepAlivePeriodInSeconds`, `TrainingPlanArn`, `InstancePreferences`, `InstanceGroups`)
//! - `CreateProcessingJob` (`ProcessingResources.ClusterConfig`)
//! - `CreateTransformJob` (`TransformResources`; `InstanceCount > 1` is data-parallel, not gang)
//! - `CreatePipeline` / `UpdatePipeline` (inline `PipelineDefinition` JSON; `PipelineDefinitionS3Location` recommend-only)
//! - `SubmitServiceJob` with embedded `serviceRequestPayload` JSON string

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    Axis, AxisSet, Constraints, ContextSeed, GpuShape, Hold, HoldReason, PlatformRef, PlatformRetry, PlatformState, PriceModel, Prior, RequestModel, Requests,
    ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

use crate::catalog::{
    extra_str, extra_u64, filter_catalog, find_shape, merge_catalog, parse_native_value, sagemaker_catalog, sanitize_segment, sanitize_suffix, setting,
};
use crate::edit::replace_scalar;
use crate::vertex::pick_matching_shape;

/// Configuration for the SageMaker AI adapter (`[aws]` / `[aws.sagemaker]`).
#[derive(Clone, Debug, Default)]
pub struct SageMakerSettings {
    /// AWS account id (tenant segment 1: `aws://{account}/{role}`).
    pub account: Option<String>,
    /// IAM role name (tenant segment 2).
    pub role: Option<String>,
    /// Allowed CPU families for cross-family moves (`[aws.sagemaker] families`).
    pub families: Vec<String>,
    /// Explicit allow-list of instance types (`[aws] allowed_instance_types`).
    pub allowed_instance_types: Option<Vec<String>>,
    /// Custom or overridden catalog shapes.
    pub shapes: Vec<Shape>,
}

impl SageMakerSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        let sm_families: Vec<String> = env
            .settings
            .get("sagemaker")
            .and_then(|v| v.get("families"))
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .or_else(|| setting(&env.settings, "families"))
            .unwrap_or_default();
        SageMakerSettings {
            account: setting(&env.settings, "account").or_else(|| env.cluster.clone()),
            role: setting(&env.settings, "role").or_else(|| env.principal.clone()),
            families: sm_families,
            allowed_instance_types: setting(&env.settings, "allowed_instance_types"),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Full SageMaker `ml.*` catalog (built-in + configured overrides).
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(sagemaker_catalog(), self.shapes.clone())
    }
}

/// Strip the SageMaker SDK timestamp suffix `-YYYY-MM-DD-HH-MM-SS-mmm` and normalize `_` → `-`.
pub fn strip_sdk_job_suffix(name: &str) -> String {
    let bytes = name.as_bytes();
    // `-YYYY-MM-DD-HH-MM-SS-mmm` is 24 ASCII bytes.
    if bytes.len() > 24 {
        let t = &bytes[bytes.len() - 24..];
        let dashes = t[0] == b'-' && t[5] == b'-' && t[8] == b'-' && t[11] == b'-' && t[14] == b'-' && t[17] == b'-' && t[20] == b'-';
        let digits = [1..5, 6..8, 9..11, 12..14, 15..17, 18..20, 21..24].iter().all(|r| t[r.clone()].iter().all(u8::is_ascii_digit));
        if dashes && digits {
            // All 24 trailing bytes are ASCII, so `bytes.len() - 24` is a valid UTF-8 char boundary.
            return name[..bytes.len() - 24].replace('_', "-");
        }
    }
    name.replace('_', "-")
}

fn has_decision_marker(doc: &Value) -> Option<String> {
    doc.get("Environment")
        .and_then(Value::as_object)
        .and_then(|m| m.get("RIGHTSIZER_DECISION"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn key_tag(doc: &Value) -> Option<&str> {
    doc.get("Tags").and_then(Value::as_array).and_then(|tags| {
        tags.iter().find_map(|t| {
            let k = t.get("Key").and_then(Value::as_str)?;
            if k == "rightsizer:key" { t.get("Value").and_then(Value::as_str).filter(|s| !s.is_empty()) } else { None }
        })
    })
}

fn fallback_job_name(doc: &Value, default_name: &str) -> String {
    if let Some(prog) = doc.pointer("/HyperParameters/sagemaker_program").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        let trimmed = prog.trim_matches('"').trim_matches('\'');
        if !trimmed.is_empty() {
            return trimmed.replace('_', "-");
        }
    }
    if let Some(img) = doc
        .pointer("/AlgorithmSpecification/TrainingImage")
        .or_else(|| doc.pointer("/AppSpecification/ImageUri"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        let mut h = Sha256::new();
        h.update(img.as_bytes());
        if let Some(ep) = doc.pointer("/AppSpecification/ContainerEntrypoint").and_then(Value::as_array) {
            for item in ep {
                if let Some(s) = item.as_str() {
                    h.update(b"\0");
                    h.update(s.as_bytes());
                }
            }
        }
        let hex_str = hex::encode(h.finalize());
        return format!("{default_name}-{}", &hex_str[..12]);
    }
    default_name.to_string()
}

fn derive_tenant(settings: &SageMakerSettings, env: &AdapterEnv) -> Result<Tenant, PluginError> {
    let account = settings.account.as_deref().or(env.cluster.as_deref()).unwrap_or("default");
    let role = settings.role.as_deref().or(env.principal.as_deref()).unwrap_or("default");
    Tenant::new(format!("{}/{}", sanitize_segment(account, "default"), sanitize_segment(role, "default")))
        .map_err(|e| PluginError::InvalidNative(e.to_string()))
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

fn is_pipeline_param_ref(val: &Value) -> bool {
    val.as_object().is_some_and(|o| o.contains_key("Get") || o.contains_key("Std:Join"))
}

fn extract_single_job(doc: &Value, job_kind: &str, unit_id: String, name_hint: &str, settings: &SageMakerSettings, catalog: &[Shape]) -> Vec<Unit> {
    let rc = match job_kind {
        "training" => doc.get("ResourceConfig"),
        "processing" => doc.pointer("/ProcessingResources/ClusterConfig"),
        "transform" => doc.get("TransformResources"),
        _ => None,
    };
    let Some(rc) = rc else {
        return vec![];
    };

    let base_name = key_tag(doc).map(str::to_string).unwrap_or_else(|| strip_sdk_job_suffix(name_hint));
    let walltime_s = doc.pointer("/StoppingCondition/MaxRuntimeInSeconds").and_then(Value::as_u64);
    let spot = doc.get("EnableManagedSpotTraining").and_then(Value::as_bool).unwrap_or(false);
    let usage = if spot { "spot" } else { job_kind };

    // Heterogeneous cluster: InstanceGroups -> one unit per group, all held in v1 (aws.md §3.1).
    if let Some(groups) = rc.get("InstanceGroups").and_then(Value::as_array)
        && !groups.is_empty()
    {
        return groups
            .iter()
            .enumerate()
            .map(|(idx, g)| {
                let gname = g.get("InstanceGroupName").and_then(Value::as_str).unwrap_or("group");
                let it = g.get("InstanceType").and_then(Value::as_str);
                let mut constraints = Constraints::default();
                for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
                    constraints.held.push(Hold::with(ax, HoldReason::Distributed, "SageMaker InstanceGroups heterogeneous cluster held in v1"));
                }
                let prior = it.and_then(|t| find_shape(catalog, t)).map(shape_to_prior).unwrap_or_default();
                let mut extra = BTreeMap::new();
                extra.insert("job_kind".into(), ScalarValue::Str(job_kind.into()));
                extra.insert("usage".into(), ScalarValue::Str(usage.into()));
                if let Some(t) = it {
                    extra.insert("instance_type".into(), ScalarValue::Str(t.into()));
                }
                if let Some(w) = walltime_s {
                    extra.insert("walltime_s".into(), ScalarValue::Int(w as i64));
                }
                let mut seed = ContextSeed::default();
                seed.manifest.extra = extra;
                Unit {
                    id: UnitId(format!("{unit_id}.InstanceGroups[{idx}]")),
                    key_suffix: sanitize_suffix(&format!("{job_kind}/{base_name}/{gname}"), "sagemaker/group"),
                    key: None,
                    group: None,
                    seed,
                    prior,
                    constraints,
                    distributed: true,
                }
            })
            .collect();
    }

    let mut constraints = Constraints::default();
    let count = rc.get("InstanceCount").and_then(Value::as_u64).unwrap_or(1);
    let keep_alive = rc.get("KeepAlivePeriodInSeconds").and_then(Value::as_u64).unwrap_or(0);
    let training_plan = rc.get("TrainingPlanArn").and_then(Value::as_str).filter(|s| !s.is_empty());
    let has_prefs = rc.get("InstancePreferences").and_then(Value::as_array).is_some_and(|a| !a.is_empty());

    let it_val = rc.get("InstanceType");
    let mut instance_type: Option<String> = None;
    if let Some(v) = it_val {
        if is_pipeline_param_ref(v) {
            constraints.pinned.insert(Axis::Memory);
            constraints.pinned.insert(Axis::Cpu);
            constraints.pinned.insert(Axis::GpuType);
        } else if let Some(s) = v.as_str()
            && !s.is_empty()
        {
            instance_type = Some(s.to_string());
        }
    }
    if instance_type.is_none()
        && has_prefs
        && let Some(first) = rc.get("InstancePreferences").and_then(Value::as_array).and_then(|a| a.first()).and_then(Value::as_str)
    {
        instance_type = Some(first.to_string());
    }

    // Distributed: Training/Processing with InstanceCount > 1 are gang-scheduled (held);
    // Transform with InstanceCount > 1 is data-parallel (type may change, count held).
    let distributed = count > 1 && job_kind != "transform";
    if distributed {
        for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
            constraints.held.push(Hold::with(ax, HoldReason::Distributed, format!("InstanceCount={count} > 1: distributed SageMaker job held")));
        }
    }
    if keep_alive > 0 {
        for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
            constraints.held.push(Hold::with(ax, HoldReason::Platform, "KeepAlivePeriodInSeconds > 0: warm pool type held (aws.md §3.2)"));
        }
    }
    if training_plan.is_some() {
        for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
            constraints.held.push(Hold::with(ax, HoldReason::Platform, "TrainingPlanArn set: reserved instance type held (aws.md §3.2)"));
        }
    }
    if has_prefs {
        for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
            constraints.held.push(Hold::with(ax, HoldReason::Platform, "InstancePreferences fallback list held in v1 (aws.md §3.1)"));
        }
    }

    let prior = match instance_type.as_deref() {
        Some(t) => match find_shape(catalog, t) {
            Some(sh) => shape_to_prior(sh),
            None => {
                constraints.held.push(Hold::with(Axis::Memory, HoldReason::Platform, format!("InstanceType {t:?} not in catalog")));
                constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Platform, format!("InstanceType {t:?} not in catalog")));
                Prior::default()
            }
        },
        None => Prior::default(),
    };

    // Populate allowed GPU shapes with the same GPU count so opt-in `allow_gpu_type_change` has candidates.
    if let Some(pg) = prior.spec.requests.gpu {
        let filtered = filtered_sagemaker_catalog(settings, catalog, instance_type.as_deref());
        let mut gpu_shapes: Vec<GpuShape> = Vec::new();
        for sh in &filtered {
            if let Some(g) = sh.gpu
                && g.count == pg.count
                && !gpu_shapes.contains(&g)
            {
                gpu_shapes.push(g);
            }
        }
        if !gpu_shapes.is_empty() {
            constraints.allowed_shapes = Some(gpu_shapes);
        }
    }

    let mut extra = BTreeMap::new();
    extra.insert("job_kind".into(), ScalarValue::Str(job_kind.into()));
    extra.insert("usage".into(), ScalarValue::Str(usage.into()));
    extra.insert("instance_count".into(), ScalarValue::Int(count as i64));
    extra.insert("spot".into(), ScalarValue::Bool(spot));
    if let Some(ref t) = instance_type {
        extra.insert("instance_type".into(), ScalarValue::Str(t.clone()));
    }
    if let Some(w) = walltime_s {
        extra.insert("walltime_s".into(), ScalarValue::Int(w as i64));
    }
    let mut seed = ContextSeed::default();
    if let Some(img) = doc.pointer("/AlgorithmSpecification/TrainingImage").or_else(|| doc.pointer("/AppSpecification/ImageUri")).and_then(Value::as_str) {
        extra.insert("image".into(), ScalarValue::Str(img.to_string()));
    }
    seed.manifest.extra = extra;

    vec![Unit {
        id: UnitId(unit_id),
        key_suffix: sanitize_suffix(&format!("{job_kind}/{base_name}"), "sagemaker/job"),
        key: None,
        group: None,
        seed,
        prior,
        constraints,
        distributed,
    }]
}

fn filtered_sagemaker_catalog(settings: &SageMakerSettings, catalog: &[Shape], prior_type: Option<&str>) -> Vec<Shape> {
    let prior_gpu_count = prior_type.and_then(|t| find_shape(catalog, t)).and_then(|sh| sh.gpu.map(|g| g.count));
    let mut filtered = filter_catalog(catalog, prior_type, &settings.families, settings.allowed_instance_types.as_deref());
    // aws.md §3.2: size changes only among sizes with the same GPU count.
    if let Some(pgc) = prior_gpu_count {
        filtered.retain(|sh| Some(sh.name.as_str()) == prior_type || sh.gpu.map(|g| g.count) == Some(pgc));
    } else {
        filtered.retain(|sh| Some(sh.name.as_str()) == prior_type || sh.gpu.is_none());
    }
    filtered
}

/// Pure-Rust AWS SageMaker AI adapter & platform model (`aws.md` §3).
pub struct SageMakerAdapter {
    settings: SageMakerSettings,
    accels: rightsizer_plugin::AcceleratorMap,
}

impl SageMakerAdapter {
    /// Create a new adapter.
    pub fn new(settings: SageMakerSettings) -> Self {
        SageMakerAdapter { settings, accels: rightsizer_plugin::AcceleratorMap::default() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> SageMakerSettings {
        if env.settings.is_empty() && env.cluster.is_none() && env.principal.is_none() {
            return self.settings.clone();
        }
        let from = SageMakerSettings::from_env(env);
        SageMakerSettings {
            account: from.account.or_else(|| self.settings.account.clone()),
            role: from.role.or_else(|| self.settings.role.clone()),
            families: if from.families.is_empty() { self.settings.families.clone() } else { from.families },
            allowed_instance_types: from.allowed_instance_types.or_else(|| self.settings.allowed_instance_types.clone()),
            shapes: if from.shapes.is_empty() { self.settings.shapes.clone() } else { from.shapes },
        }
    }

    /// Build the per-unit `PlatformState` with same-GPU-count filtering (`aws.md` §3.2).
    pub fn state_for_unit(&self, unit: &Unit, env: &AdapterEnv) -> PlatformState {
        let s = self.effective_settings(env);
        let catalog = s.catalog();
        let prior_type = extra_str(&unit.seed.manifest.extra, "instance_type");
        let usage = extra_str(&unit.seed.manifest.extra, "usage").unwrap_or("training").to_string();
        let filtered = filtered_sagemaker_catalog(&s, &catalog, prior_type);

        PlatformState {
            request_model: RequestModel::Catalog { shapes: filtered },
            price: PriceModel::Instance { usage: Some(usage) },
            quota: None,
            ..Default::default()
        }
    }
}

fn find_step_anchor_offset(text: &str, unit_id: &str) -> usize {
    if let Some(step_name) = unit_id.strip_prefix("Steps[").and_then(|s| s.strip_suffix(']')) {
        for pat in [format!("\"{step_name}\""), format!("\\\"{step_name}\\\""), format!("Name: {step_name}"), format!("Name: \"{step_name}\"")] {
            if let Some(pos) = text.find(&pat) {
                return pos;
            }
        }
    }
    0
}

#[async_trait]
impl Adapter for SageMakerAdapter {
    fn kind(&self) -> &str {
        "aws"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let mut doc = parse_native_value(native)?;
        let s = self.effective_settings(env);
        let tenant = derive_tenant(&s, env)?;
        let catalog = s.catalog();

        // SubmitServiceJob wrapping CreateTrainingJob as JSON string (aws.md §2.1).
        if let Some(payload_str) = doc.get("serviceRequestPayload").and_then(Value::as_str) {
            doc = serde_json::from_str(payload_str).map_err(|e| PluginError::Parse(format!("invalid serviceRequestPayload JSON: {e}")))?;
        }

        if let Some(id) = has_decision_marker(&doc) {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id) }) });
        }

        // Pipelines: CreatePipeline / UpdatePipeline (aws.md §3.5).
        if doc.get("PipelineDefinitionS3Location").is_some() && doc.get("PipelineDefinition").is_none() {
            return Ok(Extracted {
                tenant,
                units: vec![],
                skip: Some(SkipReason::Unsupported { detail: "PipelineDefinitionS3Location is recommend-only in v1 (aws.md §3.5)".into() }),
            });
        }
        if let Some(pdef) = doc.get("PipelineDefinition") {
            let parsed_def: Value = match pdef {
                Value::String(raw) => serde_json::from_str(raw).map_err(|e| PluginError::Parse(format!("invalid PipelineDefinition JSON: {e}")))?,
                Value::Object(_) => pdef.clone(),
                _ => return Err(PluginError::InvalidNative("PipelineDefinition must be a JSON string or object".into())),
            };
            let pipeline_name = doc.get("PipelineName").and_then(Value::as_str).unwrap_or("pipeline");
            let mut units = Vec::new();
            let mut already_sized_id: Option<String> = None;
            let mut candidate_steps = 0usize;
            if let Some(steps) = parsed_def.get("Steps").and_then(Value::as_array) {
                for step in steps {
                    let stype = step.get("Type").and_then(Value::as_str).unwrap_or("");
                    let sname = step.get("Name").and_then(Value::as_str).unwrap_or("step");
                    let args = step.get("Arguments").unwrap_or(&Value::Null);
                    let job_kind = match stype {
                        "Training" => "training",
                        "Processing" => "processing",
                        "Transform" => "transform",
                        _ => continue,
                    };
                    candidate_steps += 1;
                    if let Some(id) = has_decision_marker(args) {
                        already_sized_id = Some(id);
                        continue;
                    }
                    let step_units = extract_single_job(args, job_kind, format!("Steps[{sname}]"), &format!("{pipeline_name}/{sname}"), &s, &catalog);
                    units.extend(step_units);
                }
            }
            if units.is_empty() && candidate_steps > 0 && already_sized_id.is_some() {
                return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: already_sized_id }) });
            }
            return Ok(Extracted { tenant, units, skip: None });
        }

        // Direct Training / Processing / Transform jobs.
        if doc.get("ResourceConfig").is_some() {
            let name = doc
                .get("TrainingJobName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| fallback_job_name(&doc, "training-job"));
            let units = extract_single_job(&doc, "training", "ResourceConfig".into(), &name, &s, &catalog);
            return Ok(Extracted { tenant, units, skip: None });
        }
        if doc.pointer("/ProcessingResources/ClusterConfig").is_some() {
            let name = doc
                .get("ProcessingJobName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| fallback_job_name(&doc, "processing-job"));
            let units = extract_single_job(&doc, "processing", "ProcessingResources.ClusterConfig".into(), &name, &s, &catalog);
            return Ok(Extracted { tenant, units, skip: None });
        }
        if doc.get("TransformResources").is_some() {
            let name = doc
                .get("TransformJobName")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| fallback_job_name(&doc, "transform-job"));
            let units = extract_single_job(&doc, "transform", "TransformResources".into(), &name, &s, &catalog);
            return Ok(Extracted { tenant, units, skip: None });
        }

        Err(PluginError::InvalidNative(
            "unrecognized SageMaker request: expected ResourceConfig, ProcessingResources.ClusterConfig, TransformResources, or PipelineDefinition".into(),
        ))
    }

    async fn render(&self, native: &Native, decisions: &[(UnitId, ResourceSpec)]) -> Result<Patch, PluginError> {
        if decisions.is_empty() {
            return Ok(Patch::None);
        }
        let mut doc = parse_native_value(native)?;
        // Unwrap SubmitServiceJob embedded payload so `find_unit_instance_type` sees `ResourceConfig`.
        if let Some(payload_str) = doc.get("serviceRequestPayload").and_then(Value::as_str) {
            doc = serde_json::from_str(payload_str).map_err(|e| PluginError::Parse(format!("invalid serviceRequestPayload JSON: {e}")))?;
        }
        let catalog = self.settings.catalog();

        if let Native::Document { bytes, .. } = native {
            let text = String::from_utf8(bytes.clone()).map_err(|e| PluginError::Parse(e.to_string()))?;
            let mut edits = Vec::new();
            let mut cursor = 0usize;
            for (uid, spec) in decisions {
                let old_type = find_unit_instance_type(&doc, &uid.0);
                if let Some(old) = old_type {
                    let filtered = filtered_sagemaker_catalog(&self.settings, &catalog, Some(&old));
                    if let Some(new_shape) = pick_matching_shape(&filtered, &old, spec)
                        && old != new_shape.name
                    {
                        let anchor = find_step_anchor_offset(&text, &uid.0);
                        let start_at = if anchor > 0 { anchor } else { cursor };
                        if let Some((ed, next)) = replace_scalar(&text, &["InstanceType"], &old, &new_shape.name, start_at) {
                            edits.push(ed);
                            if anchor == 0 {
                                cursor = next;
                            }
                        }
                    }
                }
            }
            return Ok(if edits.is_empty() { Patch::None } else { Patch::TextEdits { edits } });
        }

        let mut options = Map::new();
        for (uid, spec) in decisions {
            let old_type = find_unit_instance_type(&doc, &uid.0);
            let filtered = filtered_sagemaker_catalog(&self.settings, &catalog, old_type.as_deref());
            if let Some(sh) = pick_matching_shape(&filtered, old_type.as_deref().unwrap_or(""), spec) {
                options.insert(uid.0.clone(), Value::String(sh.name.clone()));
            }
        }
        Ok(if options.is_empty() { Patch::None } else { Patch::Options { options } })
    }

    async fn validate(&self, _native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        let s = self.effective_settings(env);
        let catalog = s.catalog();
        let check_name = |name: &str| -> Result<(), Rejection> {
            if find_shape(&catalog, name).is_none() {
                return Err(Rejection {
                    reason: "unknown_instance_type".into(),
                    detail: Some(format!("{name:?} is not in SageMaker catalog")),
                    field: Some("InstanceType".into()),
                });
            }
            if let Some(ref allow) = s.allowed_instance_types
                && !allow.is_empty()
                && !allow.iter().any(|a| a == name)
            {
                return Err(Rejection {
                    reason: "instance_type_not_allowed".into(),
                    detail: Some(format!("{name:?} is not in allowed_instance_types")),
                    field: Some("InstanceType".into()),
                });
            }
            Ok(())
        };
        match patch {
            Patch::None => Ok(()),
            Patch::Options { options } => {
                for v in options.values() {
                    if let Some(name) = v.as_str() {
                        check_name(name)?;
                    }
                }
                Ok(())
            }
            Patch::TextEdits { edits } => {
                for ed in edits {
                    check_name(&ed.replacement)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

fn find_unit_instance_type(doc: &Value, unit_id: &str) -> Option<String> {
    if unit_id == "ResourceConfig" {
        return doc.pointer("/ResourceConfig/InstanceType").and_then(Value::as_str).map(str::to_string);
    }
    if unit_id == "ProcessingResources.ClusterConfig" {
        return doc.pointer("/ProcessingResources/ClusterConfig/InstanceType").and_then(Value::as_str).map(str::to_string);
    }
    if unit_id == "TransformResources" {
        return doc.pointer("/TransformResources/InstanceType").and_then(Value::as_str).map(str::to_string);
    }
    if let Some(rest) = unit_id.strip_prefix("Steps[").and_then(|s| s.strip_suffix(']'))
        && let Some(pdef) = doc.get("PipelineDefinition")
    {
        let parsed: Option<Value> = match pdef {
            Value::String(raw) => serde_json::from_str(raw).ok(),
            Value::Object(_) => Some(pdef.clone()),
            _ => None,
        };
        if let Some(steps) = parsed.as_ref().and_then(|v| v.get("Steps")).and_then(Value::as_array) {
            for st in steps {
                if st.get("Name").and_then(Value::as_str) == Some(rest) {
                    return st
                        .pointer("/Arguments/ResourceConfig/InstanceType")
                        .or_else(|| st.pointer("/Arguments/ProcessingResources/ClusterConfig/InstanceType"))
                        .or_else(|| st.pointer("/Arguments/TransformResources/InstanceType"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
            }
        }
    }
    None
}

#[async_trait]
impl PlatformModel for SageMakerAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        let walltime_s = extra_u64(&unit.seed.manifest.extra, "walltime_s");
        let mut p = PlatformRef::new("sagemaker");
        p.memory_enforced = true;
        p.retry = PlatformRetry { same_size: 0, ladder: None };
        p.walltime_s = walltime_s;
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let s = self.effective_settings(env);
        Ok(PlatformState {
            request_model: RequestModel::Catalog { shapes: s.catalog() },
            price: PriceModel::Instance { usage: Some("training".into()) },
            ..Default::default()
        })
    }

    fn accelerators(&self) -> &rightsizer_plugin::AcceleratorMap {
        &self.accels
    }
}
