//! Databricks adapter, cluster policy validator and platform model (managed-ml.md §4).
//!
//! Scope in v1: single-node and GPU job clusters. Multi-node Spark clusters are
//! held (advisories only); serverless jobs without `hardware_accelerator` are
//! skipped cleanly.
//!
//! Supports:
//! - Databricks Asset Bundle YAML (`databricks.yml`: `resources.jobs.*.job_clusters`,
//!   `tasks[].new_cluster`)
//! - Jobs API JSON (`jobs/create`, `jobs/runs/submit`)
//! - Cluster policy validation (`allowlist`, `blocklist`, `fixed`, `forbidden`, `range`)

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, AxisSet, Constraints, ContextSeed, Hold, HoldReason, MilliCpu, PlatformRef, PlatformRetry, PlatformState, PriceModel, Prior,
    RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{AcceleratorMap, Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::catalog::{
    databricks_catalog, extra_str, extra_u64, filter_catalog, find_shape, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix, setting,
};
use crate::edit::replace_scalar;
use crate::vertex::pick_matching_shape;

/// Configuration for the Databricks adapter (`[databricks]` / `AdapterEnv::settings`).
#[derive(Clone, Debug, Default)]
pub struct DatabricksSettings {
    /// Workspace id (`databricks://{workspace}/{run_as}`).
    pub workspace: Option<String>,
    /// Default `run_as` principal.
    pub run_as: Option<String>,
    /// Underlying cloud (`"aws"`, `"azure"`, `"gcp"`).
    pub cloud: Option<String>,
    /// Allowed families for cross-family moves.
    pub families: Vec<String>,
    /// Explicit allow-list of node types.
    pub allowed_node_types: Option<Vec<String>>,
    /// Cluster policy definition to validate patches against (managed-ml.md §4).
    pub cluster_policy: Option<ClusterPolicy>,
    /// Extra or overridden catalog shapes.
    pub shapes: Vec<Shape>,
}

impl DatabricksSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        DatabricksSettings {
            workspace: setting(&env.settings, "workspace").or_else(|| env.cluster.clone()),
            run_as: setting(&env.settings, "run_as").or_else(|| env.principal.clone()),
            cloud: setting(&env.settings, "cloud"),
            families: setting(&env.settings, "families").unwrap_or_default(),
            allowed_node_types: setting(&env.settings, "allowed_node_types"),
            cluster_policy: setting(&env.settings, "cluster_policy"),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Full node-type catalog (built-in for cloud + overrides).
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(databricks_catalog(self.cloud.as_deref()), self.shapes.clone())
    }
}

/// A Databricks cluster policy definition (attribute name → rule).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClusterPolicy(pub BTreeMap<String, PolicyRule>);

/// One attribute rule inside a Databricks cluster policy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum PolicyRule {
    /// Value must equal `value`.
    Fixed {
        /// The fixed value.
        value: Value,
    },
    /// Attribute must not be set.
    Forbidden {},
    /// Value must be one of `values`.
    Allowlist {
        /// Allowed values.
        values: Vec<Value>,
    },
    /// Value must not be one of `values`.
    Blocklist {
        /// Forbidden values.
        values: Vec<Value>,
    },
    /// Numeric value bounded by `minValue` / `maxValue`.
    Range {
        /// Inclusive minimum.
        #[serde(rename = "minValue", default)]
        min_value: Option<f64>,
        /// Inclusive maximum.
        #[serde(rename = "maxValue", default)]
        max_value: Option<f64>,
    },
    /// Regular expression constraint (Databricks cluster policy `"regex"` rule).
    Regex {
        /// Regex pattern string.
        #[serde(default)]
        pattern: String,
    },
    /// No constraint.
    Unlimited {},
    /// Any future / unknown Databricks policy rule type (preserved without disabling the policy).
    #[serde(other)]
    Other,
}

impl ClusterPolicy {
    /// Validate a candidate `node_type_id` against this cluster policy (managed-ml.md §4).
    pub fn check_node_type(&self, field: &str, node_type: &str) -> Result<(), Rejection> {
        let Some(rule) = self.0.get(field) else {
            return Ok(());
        };
        match rule {
            PolicyRule::Fixed { value } => {
                if value.as_str() != Some(node_type) {
                    return Err(Rejection {
                        reason: "cluster_policy".into(),
                        detail: Some(format!("cluster policy fixes {field} to {value}, cannot set {node_type:?}")),
                        field: Some(field.into()),
                    });
                }
            }
            PolicyRule::Forbidden {} => {
                return Err(Rejection {
                    reason: "cluster_policy".into(),
                    detail: Some(format!("cluster policy forbids setting {field}")),
                    field: Some(field.into()),
                });
            }
            PolicyRule::Allowlist { values } => {
                if !values.iter().any(|v| v.as_str() == Some(node_type)) {
                    return Err(Rejection {
                        reason: "cluster_policy".into(),
                        detail: Some(format!("{node_type:?} is not in cluster policy {field} allowlist")),
                        field: Some(field.into()),
                    });
                }
            }
            PolicyRule::Blocklist { values } => {
                if values.iter().any(|v| v.as_str() == Some(node_type)) {
                    return Err(Rejection {
                        reason: "cluster_policy".into(),
                        detail: Some(format!("{node_type:?} is in cluster policy {field} blocklist")),
                        field: Some(field.into()),
                    });
                }
            }
            PolicyRule::Regex { pattern } => {
                if !pattern.is_empty() && !regex_matches(pattern, node_type) {
                    return Err(Rejection {
                        reason: "cluster_policy".into(),
                        detail: Some(format!("{node_type:?} does not match cluster policy {field} regex {pattern:?}")),
                        field: Some(field.into()),
                    });
                }
            }
            PolicyRule::Range { .. } | PolicyRule::Unlimited {} | PolicyRule::Other => {}
        }
        Ok(())
    }

    /// Filter a catalog to shapes allowed by `node_type_id` rule, preserving `prior`.
    pub fn filter_shapes(&self, shapes: Vec<Shape>, prior: Option<&str>) -> Vec<Shape> {
        shapes.into_iter().filter(|s| Some(s.name.as_str()) == prior || self.check_node_type("node_type_id", &s.name).is_ok()).collect()
    }
}

/// Canonical ⇄ Databricks native accelerator map (including Serverless GPU AI Runtime enums).
pub fn accelerator_map() -> AcceleratorMap {
    use AcceleratorId::*;
    let mut m = AcceleratorMap::default();
    m.insert(T4_16G, "T4");
    m.insert(A10G_24G, "A10G");
    m.insert(A10G_24G, "GPU_1xA10G");
    m.insert(A10G_24G, "GPU_4xA10G");
    m.insert(A100_40G, "A100");
    m.insert(A100_80G, "A100_80GB");
    m.insert(H100_80G, "H100");
    m.insert(H100_80G, "GPU_1xH100");
    m.insert(H100_80G, "GPU_8xH100");
    m
}

fn is_single_node(cluster: &Value) -> bool {
    if cluster.get("autoscale").is_some() {
        return false;
    }
    if let Some(nw) = cluster.get("num_workers").and_then(Value::as_u64) {
        return nw == 0;
    }
    if cluster.pointer("/spark_conf/spark.master").and_then(Value::as_str).is_some_and(|m| m.starts_with("local")) {
        return true;
    }
    if cluster.pointer("/custom_tags/ResourceClass").and_then(Value::as_str) == Some("SingleNode") {
        return true;
    }
    false
}

fn has_decision_marker(cluster: &Value) -> Option<String> {
    cluster.get("spark_env_vars").and_then(Value::as_object).and_then(|m| m.get("RIGHTSIZER_DECISION")).and_then(Value::as_str).map(str::to_string)
}

fn derive_tenant(doc: &Value, settings: &DatabricksSettings, env: &AdapterEnv) -> Result<Tenant, PluginError> {
    let ws = settings
        .workspace
        .as_deref()
        .or_else(|| {
            doc.pointer("/workspace/host").and_then(Value::as_str).map(|h| h.trim_start_matches("https://").trim_start_matches("http://").trim_end_matches('/'))
        })
        .or(env.namespace.as_deref())
        .unwrap_or("default");
    let run_as = settings
        .run_as
        .as_deref()
        .or(env.principal.as_deref())
        .or_else(|| doc.pointer("/run_as/user_name").and_then(Value::as_str))
        .or_else(|| doc.pointer("/run_as/service_principal_name").and_then(Value::as_str))
        .unwrap_or("default");
    let t = format!("{}/{}", sanitize_segment(ws, "default"), sanitize_segment(run_as, "default"));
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

fn extract_cluster_unit(cluster: &Value, unit_id: String, key_suffix: String, max_retries: u32, catalog: &[Shape]) -> Option<Unit> {
    let node_type = cluster.get("node_type_id").or_else(|| cluster.get("driver_node_type_id")).and_then(Value::as_str).filter(|s| !s.is_empty())?;
    let single = is_single_node(cluster);
    let mut constraints = Constraints::default();
    if !single {
        // managed-ml.md §4: multi-node Spark clusters get advisories only in v1.
        constraints.held.push(Hold::with(
            Axis::Memory,
            HoldReason::Platform,
            "multi-node Spark cluster: advisories only in v1 (single-node and GPU clusters only)",
        ));
        constraints.held.push(Hold::with(
            Axis::Cpu,
            HoldReason::Platform,
            "multi-node Spark cluster: advisories only in v1 (single-node and GPU clusters only)",
        ));
        constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, "multi-node Spark cluster: advisories only in v1"));
    }
    let prior = match find_shape(catalog, node_type) {
        Some(sh) => shape_to_prior(sh),
        None => {
            constraints.held.push(Hold::with(Axis::Memory, HoldReason::Platform, format!("node_type_id {node_type:?} not in catalog")));
            constraints.held.push(Hold::with(Axis::Cpu, HoldReason::Platform, format!("node_type_id {node_type:?} not in catalog")));
            Prior::default()
        }
    };

    let mut seed = ContextSeed::default();
    if let Some(tags) = cluster.get("custom_tags").and_then(Value::as_object) {
        for (k, v) in tags {
            if let Some(s) = v.as_str() {
                seed.labels.insert(k.clone(), s.to_string());
            }
        }
    }
    seed.manifest.extra.insert("node_type_id".into(), ScalarValue::Str(node_type.into()));
    seed.manifest.extra.insert("single_node".into(), ScalarValue::Bool(single));
    seed.manifest.extra.insert("max_retries".into(), ScalarValue::Int(max_retries as i64));
    seed.manifest.extra.insert("pricing_basis".into(), ScalarValue::Str("vm_only".into()));
    if let Some(sv) = cluster.get("spark_version").and_then(Value::as_str) {
        seed.manifest.extra.insert("spark_version".into(), ScalarValue::Str(sv.to_string()));
    }
    if let Some(nw) = cluster.get("num_workers").and_then(Value::as_u64) {
        seed.manifest.extra.insert("num_workers".into(), ScalarValue::Int(nw as i64));
    }

    Some(Unit { id: UnitId(unit_id), group: None, key_suffix, prior, seed, constraints, distributed: !single, key: None })
}

fn extract_serverless_gpu_unit(accel: &str, unit_id: String, key_suffix: String, catalog: &[Shape]) -> Unit {
    let mut constraints = Constraints::default();
    let prior = match find_shape(catalog, accel) {
        Some(sh) => shape_to_prior(sh),
        None => {
            constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, format!("hardware_accelerator {accel:?} not in catalog")));
            Prior::default()
        }
    };
    let mut seed = ContextSeed::default();
    seed.manifest.extra.insert("hardware_accelerator".into(), ScalarValue::Str(accel.into()));
    seed.manifest.extra.insert("serverless_gpu".into(), ScalarValue::Bool(true));
    seed.manifest.extra.insert("pricing_basis".into(), ScalarValue::Str("vm_only".into()));
    Unit { id: UnitId(unit_id), group: None, key_suffix, prior, seed, constraints, distributed: false, key: None }
}

fn extract_job_clusters(job_prefix: &str, job_name: &str, job: &Value, catalog: &[Shape], units: &mut Vec<Unit>, already_sized: &mut Option<String>) {
    if let Some(jcs) = job.get("job_clusters").and_then(Value::as_array) {
        for jc in jcs {
            let key = jc.get("job_cluster_key").and_then(Value::as_str).unwrap_or("cluster");
            if let Some(nc) = jc.get("new_cluster") {
                if let Some(did) = has_decision_marker(nc) {
                    *already_sized = Some(did);
                    return;
                }
                let uid =
                    if job_prefix.is_empty() { format!("job_clusters[{key}].new_cluster") } else { format!("{job_prefix}.job_clusters[{key}].new_cluster") };
                let suffix = sanitize_suffix(&format!("job/{job_name}/cluster/{key}"), "job");
                if let Some(u) = extract_cluster_unit(nc, uid, suffix, 0, catalog) {
                    units.push(u);
                }
            }
        }
    }
    if let Some(tasks) = job.get("tasks").and_then(Value::as_array) {
        for (idx, task) in tasks.iter().enumerate() {
            let tkey = task.get("task_key").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| format!("task-{idx}"));
            let retries = task.get("max_retries").and_then(Value::as_u64).unwrap_or(0) as u32;
            if let Some(nc) = task.get("new_cluster") {
                if let Some(did) = has_decision_marker(nc) {
                    *already_sized = Some(did);
                    return;
                }
                let uid = if job_prefix.is_empty() { format!("tasks[{tkey}].new_cluster") } else { format!("{job_prefix}.tasks[{tkey}].new_cluster") };
                let suffix = sanitize_suffix(&format!("job/{job_name}/{tkey}"), "job");
                if let Some(u) = extract_cluster_unit(nc, uid, suffix, retries, catalog) {
                    units.push(u);
                }
            } else if let Some(accel) = task.get("hardware_accelerator").or_else(|| task.pointer("/compute/hardware_accelerator")).and_then(Value::as_str) {
                let uid = if job_prefix.is_empty() {
                    format!("tasks[{tkey}].hardware_accelerator")
                } else {
                    format!("{job_prefix}.tasks[{tkey}].hardware_accelerator")
                };
                let suffix = sanitize_suffix(&format!("job/{job_name}/{tkey}"), "job");
                units.push(extract_serverless_gpu_unit(accel, uid, suffix, catalog));
            }
        }
    }
    if let Some(nc) = job.get("new_cluster") {
        if let Some(did) = has_decision_marker(nc) {
            *already_sized = Some(did);
            return;
        }
        let uid = if job_prefix.is_empty() { "new_cluster".into() } else { format!("{job_prefix}.new_cluster") };
        let suffix = sanitize_suffix(&format!("job/{job_name}"), "job");
        if let Some(u) = extract_cluster_unit(nc, uid, suffix, 0, catalog) {
            units.push(u);
        }
    }
}

/// Databricks [`Adapter`] and [`PlatformModel`].
#[derive(Clone, Debug)]
pub struct DatabricksAdapter {
    settings: DatabricksSettings,
    accels: AcceleratorMap,
}

impl DatabricksAdapter {
    /// Create a new Databricks adapter from settings.
    pub fn new(settings: DatabricksSettings) -> Self {
        DatabricksAdapter { settings, accels: accelerator_map() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> DatabricksSettings {
        let from_env = DatabricksSettings::from_env(env);
        DatabricksSettings {
            workspace: from_env.workspace.or_else(|| self.settings.workspace.clone()),
            run_as: from_env.run_as.or_else(|| self.settings.run_as.clone()),
            cloud: from_env.cloud.or_else(|| self.settings.cloud.clone()),
            families: if from_env.families.is_empty() { self.settings.families.clone() } else { from_env.families },
            allowed_node_types: from_env.allowed_node_types.or_else(|| self.settings.allowed_node_types.clone()),
            cluster_policy: from_env.cluster_policy.or_else(|| self.settings.cluster_policy.clone()),
            shapes: if from_env.shapes.is_empty() { self.settings.shapes.clone() } else { from_env.shapes },
        }
    }

    /// Build `PlatformState` tailored to a specific extracted unit.
    pub fn state_for_unit(&self, unit: &Unit, env: &AdapterEnv) -> PlatformState {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let prior_nt = extra_str(&unit.seed.manifest.extra, "node_type_id").or_else(|| extra_str(&unit.seed.manifest.extra, "hardware_accelerator"));
        let mut shapes = filter_catalog(&catalog, prior_nt, &settings.families, settings.allowed_node_types.as_deref());
        if let Some(policy) = &settings.cluster_policy {
            shapes = policy.filter_shapes(shapes, prior_nt);
        }
        PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes },
            price: PriceModel::Instance { usage: Some("standard".into()) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        }
    }
}

#[async_trait]
impl Adapter for DatabricksAdapter {
    fn kind(&self) -> &str {
        "databricks"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        let settings = self.effective_settings(env);
        let tenant = derive_tenant(&doc, &settings, env)?;
        let catalog = settings.catalog();
        let mut units = Vec::new();
        let mut already_sized = None;

        // Bundle YAML: `resources.jobs.<name>`
        if let Some(jobs) = doc.pointer("/resources/jobs").and_then(Value::as_object) {
            for (job_key, job_val) in jobs {
                let job_name = job_val.get("name").and_then(Value::as_str).unwrap_or(job_key);
                extract_job_clusters(&format!("resources.jobs.{job_key}"), job_name, job_val, &catalog, &mut units, &mut already_sized);
                if already_sized.is_some() {
                    break;
                }
            }
        } else if doc.get("job_clusters").is_some() || doc.get("tasks").is_some() || doc.get("new_cluster").is_some() {
            // Jobs API JSON (`jobs/create` or `jobs/runs/submit`)
            let job_name = doc.get("name").or_else(|| doc.get("run_name")).and_then(Value::as_str).unwrap_or("job");
            extract_job_clusters("", job_name, &doc, &catalog, &mut units, &mut already_sized);
        } else {
            return Err(PluginError::InvalidNative(
                "unrecognized Databricks submission: expected bundle YAML (resources.jobs) or Jobs API JSON (tasks/job_clusters/new_cluster)".into(),
            ));
        }

        if let Some(did) = already_sized {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: (!did.is_empty()).then_some(did) }) });
        }
        if units.is_empty() {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::Unsupported { detail: "serverless job has no resource knobs".into() }) });
        }
        Ok(Extracted { tenant, units, skip: None })
    }

    async fn render(&self, native: &Native, decisions: &[(UnitId, ResourceSpec)]) -> Result<Patch, PluginError> {
        if decisions.is_empty() {
            return Ok(Patch::None);
        }
        let doc = parse_native_value(native)?;
        let catalog = self.settings.catalog();
        let by_id: BTreeMap<&str, &ResourceSpec> = decisions.iter().map(|(id, spec)| (id.0.as_str(), spec)).collect();

        // Collect (unit_id, old_node_type_id) in document order.
        let mut unit_priors: Vec<(String, String, bool)> = Vec::new();
        let mut collect_job = |prefix: &str, job: &Value| {
            if let Some(jcs) = job.get("job_clusters").and_then(Value::as_array) {
                for jc in jcs {
                    let key = jc.get("job_cluster_key").and_then(Value::as_str).unwrap_or("cluster");
                    if let Some(nt) = jc.pointer("/new_cluster/node_type_id").and_then(Value::as_str) {
                        let uid =
                            if prefix.is_empty() { format!("job_clusters[{key}].new_cluster") } else { format!("{prefix}.job_clusters[{key}].new_cluster") };
                        unit_priors.push((uid, nt.into(), false));
                    }
                }
            }
            if let Some(tasks) = job.get("tasks").and_then(Value::as_array) {
                for (idx, task) in tasks.iter().enumerate() {
                    let tkey = task.get("task_key").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| format!("task-{idx}"));
                    if let Some(nt) = task.pointer("/new_cluster/node_type_id").and_then(Value::as_str) {
                        let uid = if prefix.is_empty() { format!("tasks[{tkey}].new_cluster") } else { format!("{prefix}.tasks[{tkey}].new_cluster") };
                        unit_priors.push((uid, nt.into(), false));
                    } else if let Some(acc) = task.get("hardware_accelerator").or_else(|| task.pointer("/compute/hardware_accelerator")).and_then(Value::as_str)
                    {
                        let uid = if prefix.is_empty() {
                            format!("tasks[{tkey}].hardware_accelerator")
                        } else {
                            format!("{prefix}.tasks[{tkey}].hardware_accelerator")
                        };
                        unit_priors.push((uid, acc.into(), true));
                    }
                }
            }
            if let Some(nt) = job.pointer("/new_cluster/node_type_id").and_then(Value::as_str) {
                let uid = if prefix.is_empty() { "new_cluster".into() } else { format!("{prefix}.new_cluster") };
                unit_priors.push((uid, nt.into(), false));
            }
        };

        if let Some(jobs) = doc.pointer("/resources/jobs").and_then(Value::as_object) {
            for (k, v) in jobs {
                collect_job(&format!("resources.jobs.{k}"), v);
            }
        } else {
            collect_job("", &doc);
        }

        if let Native::Document { bytes, .. } = native
            && let Ok(text) = std::str::from_utf8(bytes)
        {
            let mut edits = Vec::new();
            let mut cursor = 0usize;
            for (uid, old_val, is_sgpu) in &unit_priors {
                let Some(spec) = by_id.get(uid.as_str()) else { continue };
                if let Some(target) = pick_matching_shape(&catalog, old_val, spec)
                    && target.name != *old_val
                {
                    let keys: &[&str] = if *is_sgpu { &["hardware_accelerator"] } else { &["node_type_id"] };
                    if let Some((ed, next)) = replace_scalar(text, keys, old_val, &target.name, cursor) {
                        edits.push(ed);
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
        for nt in targets {
            if find_shape(&catalog, &nt).is_none() {
                return Err(Rejection {
                    reason: "unknown_node_type".into(),
                    detail: Some(format!("{nt:?} is not in the Databricks node-type catalog")),
                    field: Some("node_type_id".into()),
                });
            }
            if let Some(allow) = &settings.allowed_node_types
                && !allow.is_empty()
                && !allow.iter().any(|a| a == &nt)
            {
                return Err(Rejection {
                    reason: "node_type_not_allowed".into(),
                    detail: Some(format!("{nt:?} is not in [databricks] allowed_node_types")),
                    field: Some("node_type_id".into()),
                });
            }
            if let Some(policy) = &settings.cluster_policy
                && !nt.starts_with("GPU_")
            {
                policy.check_node_type("node_type_id", &nt)?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl PlatformModel for DatabricksAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        let retries = extra_u64(&unit.seed.manifest.extra, "max_retries").unwrap_or(0) as u32;
        let mut p = PlatformRef::new("databricks");
        p.retry = PlatformRetry { same_size: retries, ladder: None };
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let settings = self.effective_settings(env);
        let catalog = settings.catalog();
        let mut shapes = filter_catalog(&catalog, None, &settings.families, settings.allowed_node_types.as_deref());
        if let Some(policy) = &settings.cluster_policy {
            shapes = policy.filter_shapes(shapes, None);
        }
        Ok(PlatformState {
            shapes: vec![],
            request_model: RequestModel::Catalog { shapes },
            price: PriceModel::Instance { usage: Some("standard".into()) },
            quota: None,
            floors: Requests::default(),
            cpu_granularity: Some(MilliCpu(1000)),
        })
    }

    fn accelerators(&self) -> &AcceleratorMap {
        &self.accels
    }
}

/// Zero-dependency linear-time full-string regex matcher for Databricks cluster
/// policy `"regex"` rules (Databricks evaluates policies with Java `String.matches`,
/// i.e. full-string match). Supports `^`, `$`, `.`, `*`, `+`, `?`, `|`, `(...)`,
/// `[...]` / `[^...]`, `\d`/`\w`/`\s`, and escaped literals; malformed patterns
/// fail closed (`false`).
fn regex_matches(pattern: &str, text: &str) -> bool {
    #[derive(Clone)]
    enum Inst {
        Lit(char),
        Any,
        Class { neg: bool, ranges: Vec<(char, char)> },
        Split(usize, usize),
        Jmp(usize),
        Match,
    }

    fn parse_class(chars: &[char], i: &mut usize) -> Option<Inst> {
        let mut neg = false;
        if *i < chars.len() && chars[*i] == '^' {
            neg = true;
            *i += 1;
        }
        let mut ranges = Vec::new();
        while *i < chars.len() && chars[*i] != ']' {
            let c = if chars[*i] == '\\' && *i + 1 < chars.len() {
                *i += 2;
                chars[*i - 1]
            } else {
                let c = chars[*i];
                *i += 1;
                c
            };
            if *i + 1 < chars.len() && chars[*i] == '-' && chars[*i + 1] != ']' {
                *i += 1;
                let end = if chars[*i] == '\\' && *i + 1 < chars.len() {
                    *i += 2;
                    chars[*i - 1]
                } else {
                    let e = chars[*i];
                    *i += 1;
                    e
                };
                ranges.push((c, end));
            } else {
                ranges.push((c, c));
            }
        }
        if *i >= chars.len() || chars[*i] != ']' {
            return None;
        }
        *i += 1;
        Some(Inst::Class { neg, ranges })
    }

    fn compile_alt(chars: &[char], i: &mut usize, out: &mut Vec<Inst>) -> Option<()> {
        let mut branches = Vec::new();
        loop {
            let mut branch = Vec::new();
            compile_seq(chars, i, &mut branch)?;
            branches.push(branch);
            if *i < chars.len() && chars[*i] == '|' {
                *i += 1;
            } else {
                break;
            }
        }
        if branches.len() == 1 {
            out.extend(branches.pop().unwrap());
            return Some(());
        }
        let mut end_jmps = Vec::new();
        for (idx, b) in branches.into_iter().enumerate() {
            let is_last = idx == 0;
            let _ = is_last;
            // Emit Split to this branch vs next.
            let split_idx = out.len();
            out.push(Inst::Split(split_idx + 1, 0));
            let base = out.len();
            append_shifted(out, b, base);
            let jmp_idx = out.len();
            out.push(Inst::Jmp(0));
            end_jmps.push((split_idx, jmp_idx));
        }
        let end = out.len();
        for w in 0..end_jmps.len() {
            let (sp, jmp) = end_jmps[w];
            let next_target = if w + 1 < end_jmps.len() { end_jmps[w + 1].0 } else { end };
            if w + 1 == end_jmps.len() {
                // Last branch doesn't need to split to `end` (which would skip the branch).
                out[sp] = Inst::Jmp(sp + 1);
            } else {
                out[sp] = Inst::Split(sp + 1, next_target);
            }
            out[jmp] = Inst::Jmp(end);
        }
        Some(())
    }

    fn append_shifted(out: &mut Vec<Inst>, frag: Vec<Inst>, offset: usize) {
        for inst in frag {
            out.push(match inst {
                Inst::Split(a, b) => Inst::Split(a + offset, b + offset),
                Inst::Jmp(a) => Inst::Jmp(a + offset),
                other => other,
            });
        }
    }

    fn compile_seq(chars: &[char], i: &mut usize, out: &mut Vec<Inst>) -> Option<()> {
        while *i < chars.len() && chars[*i] != '|' && chars[*i] != ')' {
            let mut atom = Vec::new();
            match chars[*i] {
                '^' | '$' => {
                    *i += 1;
                    continue;
                }
                '.' => {
                    *i += 1;
                    atom.push(Inst::Any);
                }
                '\\' => {
                    *i += 1;
                    if *i >= chars.len() {
                        return None;
                    }
                    let c = chars[*i];
                    *i += 1;
                    atom.push(match c {
                        'd' => Inst::Class { neg: false, ranges: vec![('0', '9')] },
                        'w' => Inst::Class { neg: false, ranges: vec![('a', 'z'), ('A', 'Z'), ('0', '9'), ('_', '_')] },
                        's' => Inst::Class { neg: false, ranges: vec![(' ', ' '), ('\t', '\t'), ('\n', '\n'), ('\r', '\r')] },
                        other => Inst::Lit(other),
                    });
                }
                '[' => {
                    *i += 1;
                    atom.push(parse_class(chars, i)?);
                }
                '(' => {
                    *i += 1;
                    if *i + 1 < chars.len() && chars[*i] == '?' && chars[*i + 1] == ':' {
                        *i += 2;
                    }
                    compile_alt(chars, i, &mut atom)?;
                    if *i >= chars.len() || chars[*i] != ')' {
                        return None;
                    }
                    *i += 1;
                }
                '*' | '+' | '?' => return None,
                c => {
                    *i += 1;
                    atom.push(Inst::Lit(c));
                }
            }
            if *i < chars.len() {
                match chars[*i] {
                    '*' => {
                        *i += 1;
                        let start = out.len();
                        let len = atom.len();
                        out.push(Inst::Split(start + 1, start + len + 2));
                        append_shifted(out, atom, start + 1);
                        out.push(Inst::Jmp(start));
                    }
                    '+' => {
                        *i += 1;
                        let start = out.len();
                        let len = atom.len();
                        append_shifted(out, atom, start);
                        out.push(Inst::Split(start, start + len + 1));
                    }
                    '?' => {
                        *i += 1;
                        let start = out.len();
                        let len = atom.len();
                        out.push(Inst::Split(start + 1, start + len + 1));
                        append_shifted(out, atom, start + 1);
                    }
                    _ => {
                        let base = out.len();
                        append_shifted(out, atom, base);
                    }
                }
            } else {
                let base = out.len();
                append_shifted(out, atom, base);
            }
        }
        Some(())
    }

    let chars: Vec<char> = pattern.chars().collect();
    let mut i = 0;
    let mut prog = Vec::new();
    if compile_alt(&chars, &mut i, &mut prog).is_none() || i != chars.len() {
        return false;
    }
    prog.push(Inst::Match);

    let add_state = |prog: &[Inst], pc: usize, states: &mut Vec<usize>, seen: &mut Vec<bool>| {
        let mut stack = vec![pc];
        while let Some(p) = stack.pop() {
            if p >= prog.len() || seen[p] {
                continue;
            }
            seen[p] = true;
            match prog[p] {
                Inst::Split(a, b) => {
                    stack.push(b);
                    stack.push(a);
                }
                Inst::Jmp(a) => stack.push(a),
                _ => states.push(p),
            }
        }
    };

    let mut cur = Vec::new();
    let mut seen = vec![false; prog.len()];
    add_state(&prog, 0, &mut cur, &mut seen);
    for ch in text.chars() {
        let mut next = Vec::new();
        seen.fill(false);
        for &pc in &cur {
            let matched = match &prog[pc] {
                Inst::Lit(c) => *c == ch,
                Inst::Any => ch != '\n',
                Inst::Class { neg, ranges } => {
                    let hit = ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi);
                    if *neg { !hit } else { hit }
                }
                _ => false,
            };
            if matched {
                add_state(&prog, pc + 1, &mut next, &mut seen);
            }
        }
        cur = next;
        if cur.is_empty() {
            return false;
        }
    }
    cur.iter().any(|&pc| matches!(prog[pc], Inst::Match))
}
