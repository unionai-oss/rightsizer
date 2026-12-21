//! SkyPilot task YAML adapter and platform model (launchers.md §1).
//!
//! Handles SkyPilot task specifications (`name`, `num_nodes`, `resources`, `envs`,
//! `setup`, `run`) for offline CLI `rsz recommend|explain|apply -p skypilot`.
//! Live server-side enforcement runs via `rightsizer.skypilot.Policy` (`sky.AdminPolicy`).

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, AxisSet, Bytes, Constraints, ContextSeed, GpuShape, Hold, HoldReason, MilliCpu, PlatformRef, PlatformRetry, PlatformState, PriceModel,
    Prior, RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit, apply_text_edits};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

use crate::catalog::{extra_u64, launcher_catalog, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix, setting};
use crate::edit::replace_scalar;

const GIB: u64 = 1 << 30;

/// Configuration for the SkyPilot adapter (`[skypilot]`).
#[derive(Clone, Debug, Default)]
pub struct SkyPilotSettings {
    /// SkyPilot workspace (`sky://{workspace}/{user}`).
    pub workspace: Option<String>,
    /// SkyPilot user name.
    pub user: Option<String>,
    /// Backends with verified outcome paths.
    pub enforce_backends: Vec<String>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<Shape>,
}

impl SkyPilotSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        SkyPilotSettings {
            workspace: setting(&env.settings, "workspace").or_else(|| env.cluster.clone()),
            user: setting(&env.settings, "user").or_else(|| env.principal.clone()),
            enforce_backends: setting(&env.settings, "enforce_backends").unwrap_or_default(),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Catalog of feasible cloud instances.
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(launcher_catalog(), self.shapes.clone())
    }
}

/// Parse a SkyPilot numeric or `"N+"` scalar (e.g. `4`, `"8+"`, `"32+"`).
/// Returns `(value, is_plus)` for strictly positive finite numbers.
pub fn parse_sky_scalar(val: &Value) -> Option<(f64, bool)> {
    let parse_pos = |v: f64| (v.is_finite() && v > 0.0).then_some(v);
    match val {
        Value::Number(n) => n.as_f64().and_then(parse_pos).map(|v| (v, false)),
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(rest) = trimmed.strip_suffix('+') {
                rest.trim().parse::<f64>().ok().and_then(parse_pos).map(|v| (v, true))
            } else {
                trimmed.parse::<f64>().ok().and_then(parse_pos).map(|v| (v, false))
            }
        }
        _ => None,
    }
}

fn format_sky_scalar(v: f64, is_plus: bool) -> String {
    let base = if (v - v.round()).abs() < 1e-6 {
        format!("{}", v.round() as u64)
    } else {
        let mut s = format!("{v:.2}");
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
        s
    };
    if is_plus { format!("{base}+") } else { base }
}

fn raw_scalar_str(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn map_accel_name(raw: &str) -> AcceleratorId {
    let up = raw.trim().to_ascii_uppercase().replace('_', "-");
    if let Ok(a) = up.parse::<AcceleratorId>() {
        return a;
    }
    match up.as_str() {
        "T4" => AcceleratorId::T4_16G,
        "L4" => AcceleratorId::L4_24G,
        "A10G" => AcceleratorId::A10G_24G,
        "L40S" => AcceleratorId::L40S_48G,
        "A100" | "A100-40GB" => AcceleratorId::A100_40G,
        "A100-80GB" => AcceleratorId::A100_80G,
        "H100" | "H100-80GB" => AcceleratorId::H100_80G,
        "H200" => AcceleratorId::H200_141G,
        "B200" => AcceleratorId::B200_180G,
        _ => AcceleratorId::UnknownGpu,
    }
}

/// Parse SkyPilot `resources.accelerators` (e.g. `"A100:1"`, `"L4:2"`, `{"A100": 1}`, or multi-candidate).
/// Returns `(Option<GpuShape>, is_multi_candidate)`.
fn parse_sky_accelerators(val: &Value) -> (Option<GpuShape>, bool) {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return (None, false);
            }
            let (name, count) = match trimmed.split_once(':') {
                Some((n, c)) => (n.trim(), c.trim().parse::<u32>().ok().filter(|&x| x > 0).unwrap_or(1)),
                None => (trimmed, 1),
            };
            (Some(GpuShape { accel: map_accel_name(name), count }), false)
        }
        Value::Object(map) => {
            if map.is_empty() {
                return (None, false);
            }
            let multi = map.len() > 1;
            let first = map.iter().next().map(|(k, v)| {
                let count = v.as_u64().filter(|&x| x > 0).unwrap_or(1) as u32;
                GpuShape { accel: map_accel_name(k), count }
            });
            (first, multi)
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                return (None, false);
            }
            let multi = arr.len() > 1;
            let (first, _) = parse_sky_accelerators(&arr[0]);
            (first, multi)
        }
        _ => (None, false),
    }
}

/// Whether the task targets a backend with a verified outcome path (launchers.md §1.5, SPEC §2.3 S5).
fn backend_has_outcome_path(doc: &Value, enforce_backends: &[String]) -> bool {
    let raw_backend = doc
        .pointer("/resources/cloud")
        .or_else(|| doc.pointer("/resources/infra"))
        .and_then(Value::as_str)
        .map(|s| s.split('/').next().unwrap_or(s).trim().to_ascii_lowercase());
    let Some(backend) = raw_backend.filter(|s| !s.is_empty()) else {
        // Unspecified cloud may land on any raw VM cloud without an outcome path.
        return false;
    };
    if matches!(backend.as_str(), "kubernetes" | "k8s" | "slurm") {
        return true;
    }
    enforce_backends.iter().any(|b| b.eq_ignore_ascii_case(&backend))
}

fn digest_setup_run(doc: &Value) -> String {
    let setup = doc.get("setup").and_then(Value::as_str).unwrap_or("");
    let run = doc.get("run").and_then(Value::as_str).unwrap_or("");
    let mut h = Sha256::new();
    h.update(setup.trim().as_bytes());
    h.update(b"\0");
    h.update(run.trim().as_bytes());
    let hex_str = hex::encode(h.finalize());
    format!("task-{}", &hex_str[..12])
}

/// Pure-Rust SkyPilot adapter & platform model (`launchers.md` §1).
pub struct SkyPilotAdapter {
    settings: SkyPilotSettings,
    accels: rightsizer_plugin::AcceleratorMap,
}

impl SkyPilotAdapter {
    /// Create a new adapter.
    pub fn new(settings: SkyPilotSettings) -> Self {
        SkyPilotAdapter { settings, accels: rightsizer_plugin::AcceleratorMap::default() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> SkyPilotSettings {
        if env.settings.is_empty() && env.cluster.is_none() && env.principal.is_none() {
            return self.settings.clone();
        }
        let from = SkyPilotSettings::from_env(env);
        SkyPilotSettings {
            workspace: from.workspace.or_else(|| self.settings.workspace.clone()),
            user: from.user.or_else(|| self.settings.user.clone()),
            enforce_backends: if from.enforce_backends.is_empty() { self.settings.enforce_backends.clone() } else { from.enforce_backends },
            shapes: if from.shapes.is_empty() { self.settings.shapes.clone() } else { from.shapes },
        }
    }

    /// Build `PlatformState` (`RequestModel::Snap` over SkyPilot catalog shapes).
    pub fn state_for_unit(&self, _unit: &Unit, env: &AdapterEnv) -> PlatformState {
        let s = self.effective_settings(env);
        PlatformState {
            request_model: RequestModel::Snap { shapes: s.catalog(), exact: true, instance_bounded: true },
            price: PriceModel::Instance { usage: Some("standard".into()) },
            ..Default::default()
        }
    }

    fn check_feasibility(&self, catalog: &[Shape], req_cpu: Option<MilliCpu>, req_mem: Option<Bytes>, req_gpu: Option<GpuShape>) -> Result<(), Rejection> {
        let feasible = catalog.iter().any(|sh| {
            let gpu_ok = match req_gpu {
                Some(g) if g.accel == AcceleratorId::UnknownGpu => sh.gpu.is_some_and(|sg| sg.count >= g.count),
                Some(g) => sh.gpu.is_some_and(|sg| sg.accel == g.accel && sg.count == g.count),
                None => true,
            };
            req_cpu.is_none_or(|c| sh.cpu >= c) && req_mem.is_none_or(|m| sh.usable() >= m) && gpu_ok
        });
        if !feasible {
            return Err(Rejection {
                reason: "no_feasible_instance".into(),
                detail: Some("mutated SkyPilot resources have no feasible catalog instance (S2)".into()),
                field: Some("resources".into()),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Adapter for SkyPilotAdapter {
    fn kind(&self) -> &str {
        "sky"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        let s = self.effective_settings(env);
        let ws = s.workspace.as_deref().unwrap_or("default");
        let user = s.user.as_deref().unwrap_or("default");
        let tenant = Tenant::new(format!("{}/{}", sanitize_segment(ws, "default"), sanitize_segment(user, "default")))
            .map_err(|e| PluginError::InvalidNative(e.to_string()))?;

        if let Some(id) =
            doc.get("envs").and_then(Value::as_object).and_then(|e| e.get("RIGHTSIZER_DECISION")).and_then(Value::as_str).filter(|s| !s.is_empty())
        {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id.to_string()) }) });
        }

        let res = doc.get("resources");
        if res.is_none() && doc.get("run").is_none() && doc.get("name").is_none() {
            return Err(PluginError::InvalidNative("unrecognized SkyPilot task YAML: expected `resources` or `run`".into()));
        }

        let num_nodes = doc.get("num_nodes").and_then(Value::as_u64).unwrap_or(1);
        let distributed = num_nodes > 1;
        let has_candidates = res.and_then(|r| r.get("any_of").or_else(|| r.get("ordered"))).is_some();

        let (cpus, cpus_plus) = res.and_then(|r| r.get("cpus")).and_then(parse_sky_scalar).map(|(v, p)| (Some(v), p)).unwrap_or((None, false));
        let (mem_gb, mem_plus) = res.and_then(|r| r.get("memory")).and_then(parse_sky_scalar).map(|(v, p)| (Some(v), p)).unwrap_or((None, false));
        let (gpu, multi_gpu_candidates) = res.and_then(|r| r.get("accelerators")).map(parse_sky_accelerators).unwrap_or((None, false));

        let mut constraints = Constraints::default();
        if distributed {
            for ax in [Axis::GpuType, Axis::Memory, Axis::Cpu] {
                constraints.held.push(Hold::with(ax, HoldReason::Distributed, format!("num_nodes={num_nodes} > 1: distributed SkyPilot task held")));
            }
        }
        if has_candidates {
            for ax in [Axis::Memory, Axis::Cpu, Axis::GpuType] {
                constraints.held.push(Hold::with(ax, HoldReason::Platform, "any_of/ordered candidate lists are held in v1 (launchers.md §1.2)"));
            }
        }
        if multi_gpu_candidates {
            constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, "multi-candidate accelerator specs are held in v1 (launchers.md §1.2)"));
        }

        let can_classify = backend_has_outcome_path(&doc, &s.enforce_backends);
        if !can_classify {
            for ax in [Axis::Memory, Axis::GpuType] {
                constraints.held.push(Hold::with(ax, HoldReason::Unclassifiable, "SkyPilot VM backend lacks verified outcome path (launchers.md §1.5, S5)"));
            }
        }
        let mut extra = BTreeMap::new();
        extra.insert("cpus_plus".into(), ScalarValue::Bool(cpus_plus));
        extra.insert("mem_plus".into(), ScalarValue::Bool(mem_plus));
        extra.insert("can_classify".into(), ScalarValue::Bool(can_classify));
        let max_restarts = doc.pointer("/resources/job_recovery/max_restarts_on_errors").and_then(Value::as_u64).unwrap_or(0);
        extra.insert("max_restarts".into(), ScalarValue::Int(max_restarts as i64));

        let mut seed = ContextSeed::default();
        seed.manifest.extra = extra;
        let suffix = doc.get("name").and_then(Value::as_str).filter(|n| !n.is_empty()).map(str::to_string).unwrap_or_else(|| digest_setup_run(&doc));

        let prior = Prior {
            spec: ResourceSpec {
                requests: Requests {
                    cpu: cpus.map(|c| MilliCpu((c * 1000.0).round() as u32)),
                    memory: mem_gb.map(|g| Bytes((g * GIB as f64).round() as u64)),
                    gpu,
                    ..Default::default()
                },
                limits: Default::default(),
            },
            defaulted: AxisSet::default(),
            qos: None,
        };

        Ok(Extracted {
            tenant,
            units: vec![Unit {
                id: UnitId("resources".into()),
                key_suffix: sanitize_suffix(&suffix, "task"),
                key: None,
                group: None,
                seed,
                prior,
                constraints,
                distributed,
            }],
            skip: None,
        })
    }

    async fn render(&self, native: &Native, decisions: &[(UnitId, ResourceSpec)]) -> Result<Patch, PluginError> {
        if decisions.is_empty() {
            return Ok(Patch::None);
        }
        let doc = parse_native_value(native)?;
        let res = doc.get("resources");
        let cpus_raw = res.and_then(|r| r.get("cpus"));
        let mem_raw = res.and_then(|r| r.get("memory"));
        let (old_cpus, cpus_plus) = cpus_raw.and_then(parse_sky_scalar).map(|(v, p)| (Some(v), p)).unwrap_or((None, false));
        let (old_mem, mem_plus) = mem_raw.and_then(parse_sky_scalar).map(|(v, p)| (Some(v), p)).unwrap_or((None, false));
        let (_, spec) = &decisions[0];

        if let Native::Document { bytes, .. } = native {
            let text = String::from_utf8(bytes.clone()).map_err(|e| PluginError::Parse(e.to_string()))?;
            let mut edits = Vec::new();
            if let (Some(oc), Some(nc)) = (old_cpus, spec.requests.cpu) {
                let old_s = cpus_raw.and_then(raw_scalar_str).unwrap_or_else(|| format_sky_scalar(oc, cpus_plus));
                let new_s = format_sky_scalar(nc.0 as f64 / 1000.0, cpus_plus);
                if old_s != new_s
                    && let Some((ed, _)) = replace_scalar(&text, &["cpus"], &old_s, &new_s, 0)
                {
                    edits.push(ed);
                }
            }
            if let (Some(om), Some(nm)) = (old_mem, spec.requests.memory) {
                let old_s = mem_raw.and_then(raw_scalar_str).unwrap_or_else(|| format_sky_scalar(om, mem_plus));
                let new_s = format_sky_scalar((nm.0 as f64 / GIB as f64).ceil(), mem_plus);
                if old_s != new_s
                    && let Some((ed, _)) = replace_scalar(&text, &["memory"], &old_s, &new_s, 0)
                {
                    edits.push(ed);
                }
            }
            return Ok(if edits.is_empty() { Patch::None } else { Patch::TextEdits { edits } });
        }

        let mut options = Map::new();
        if let Some(nc) = spec.requests.cpu {
            options.insert("cpus".into(), Value::String(format_sky_scalar(nc.0 as f64 / 1000.0, cpus_plus)));
        }
        if let Some(nm) = spec.requests.memory {
            options.insert("memory".into(), Value::String(format_sky_scalar((nm.0 as f64 / GIB as f64).ceil(), mem_plus)));
        }
        Ok(if options.is_empty() { Patch::None } else { Patch::Options { options } })
    }

    async fn validate(&self, native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        let s = self.effective_settings(env);
        let catalog = s.catalog();
        let native_doc = parse_native_value(native).ok();
        let native_gpu = native_doc.as_ref().and_then(|d| d.pointer("/resources/accelerators")).and_then(|v| parse_sky_accelerators(v).0);

        match patch {
            Patch::None => Ok(()),
            Patch::Options { options } => {
                let req_cpu = options.get("cpus").and_then(parse_sky_scalar).map(|(v, _)| MilliCpu((v * 1000.0).round() as u32));
                let req_mem = options.get("memory").and_then(parse_sky_scalar).map(|(v, _)| Bytes((v * GIB as f64).round() as u64));
                self.check_feasibility(&catalog, req_cpu, req_mem, native_gpu)
            }
            Patch::TextEdits { edits } => {
                if let Native::Document { bytes, .. } = native
                    && let Ok(text) = std::str::from_utf8(bytes)
                {
                    let mutated = apply_text_edits(text, edits).map_err(|e| Rejection {
                        reason: "invalid_text_edits".into(),
                        detail: Some(e.to_string()),
                        field: None,
                    })?;
                    let mutated_doc = parse_native_value(&Native::Document { media_type: "application/yaml".into(), bytes: mutated.into_bytes() })
                        .map_err(|e| Rejection { reason: "invalid_mutated_document".into(), detail: Some(e.to_string()), field: None })?;
                    let req_cpu = mutated_doc.pointer("/resources/cpus").and_then(parse_sky_scalar).map(|(v, _)| MilliCpu((v * 1000.0).round() as u32));
                    let req_mem = mutated_doc.pointer("/resources/memory").and_then(parse_sky_scalar).map(|(v, _)| Bytes((v * GIB as f64).round() as u64));
                    let req_gpu = mutated_doc.pointer("/resources/accelerators").and_then(|v| parse_sky_accelerators(v).0);
                    self.check_feasibility(&catalog, req_cpu, req_mem, req_gpu)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl PlatformModel for SkyPilotAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        let restarts = extra_u64(&unit.seed.manifest.extra, "max_restarts").unwrap_or(0) as u32;
        let mut p = PlatformRef::new("skypilot");
        p.memory_enforced = true;
        p.retry = PlatformRetry { same_size: restarts, ladder: None };
        p.walltime_s = None;
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let s = self.effective_settings(env);
        Ok(PlatformState {
            request_model: RequestModel::Snap { shapes: s.catalog(), exact: true, instance_bounded: true },
            price: PriceModel::Instance { usage: Some("standard".into()) },
            ..Default::default()
        })
    }

    fn accelerators(&self) -> &rightsizer_plugin::AcceleratorMap {
        &self.accels
    }
}
