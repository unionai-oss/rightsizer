//! dstack run configuration YAML adapter and platform model (launchers.md §2).
//!
//! Handles dstack run specs (`type`, `name`, `nodes`, `resources` ranges like
//! `cpu: 4..`, `memory: 16GB..64GB`, `gpu: A100:1`, `commands`, `env`). Writes
//! the range minimum and preserves/clamps against the user's maximum (S4).

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, AxisSet, Bytes, Constraints, ContextSeed, GpuShape, Hold, HoldReason, MilliCpu, PlatformRef, PlatformRetry, PlatformState, PriceModel,
    Prior, RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, Unit, apply_text_edits};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

use crate::catalog::{launcher_catalog, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix, setting};
use crate::edit::replace_scalar;

const GIB: u64 = 1 << 30;

/// Configuration for the dstack adapter (`[dstack]`).
#[derive(Clone, Debug, Default)]
pub struct DstackSettings {
    /// dstack project (`dstack://{project}/{user}`).
    pub project: Option<String>,
    /// dstack user name.
    pub user: Option<String>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<Shape>,
}

impl DstackSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        DstackSettings {
            project: setting(&env.settings, "project").or_else(|| env.cluster.clone()),
            user: setting(&env.settings, "user").or_else(|| env.principal.clone()),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// Catalog of feasible offers.
    pub fn catalog(&self) -> Vec<Shape> {
        merge_catalog(launcher_catalog(), self.shapes.clone())
    }
}

/// Parsed dstack range (`min..max`, `min..`, `..max`, or exact `val`).
#[derive(Clone, Debug, PartialEq)]
pub struct DstackRange {
    /// Lower bound in its own unit (`min_unit`), if any.
    pub min: Option<f64>,
    /// Upper bound in its own unit (`max_unit`), if any.
    pub max: Option<f64>,
    /// Unit of `min` (e.g. `"GB"`, `"MB"`, `"TB"`, or `""` for CPU).
    pub min_unit: String,
    /// Unit of `max` (preserved separately for mixed-unit ranges like `512MB..16GB`).
    pub max_unit: String,
    /// Whether the original representation used `..`.
    pub is_range: bool,
}

impl DstackRange {
    /// Minimum value converted to GiB (for memory ranges).
    pub fn min_gib(&self) -> Option<f64> {
        self.min.map(|v| to_gib(v, &self.min_unit))
    }

    /// Maximum value converted to GiB (for memory ranges).
    pub fn max_gib(&self) -> Option<f64> {
        self.max.map(|v| to_gib(v, &self.max_unit))
    }
}

fn parse_pos_f64(v: f64) -> Option<f64> {
    (v.is_finite() && v > 0.0).then_some(v)
}

fn parse_num_unit(s: &str) -> Option<(f64, String)> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    let idx = t.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(t.len());
    let num: f64 = parse_pos_f64(t[..idx].parse().ok()?)?;
    let unit = t[idx..].trim().to_string();
    Some((num, unit))
}

/// Parse a dstack range value from JSON/YAML.
pub fn parse_dstack_range(val: &Value) -> Option<DstackRange> {
    match val {
        Value::Number(n) => n.as_f64().and_then(parse_pos_f64).map(|v| DstackRange {
            min: Some(v),
            max: Some(v),
            min_unit: String::new(),
            max_unit: String::new(),
            is_range: false,
        }),
        Value::String(s) => {
            let t = s.trim();
            if let Some((lo, hi)) = t.split_once("..") {
                let lo_p = parse_num_unit(lo);
                let hi_p = parse_num_unit(hi);
                if lo_p.is_none() && hi_p.is_none() {
                    return None;
                }
                let raw_lo_u = lo_p.as_ref().map(|(_, u)| u.clone()).unwrap_or_default();
                let raw_hi_u = hi_p.as_ref().map(|(_, u)| u.clone()).unwrap_or_default();
                let min_unit = if !raw_lo_u.is_empty() { raw_lo_u } else { raw_hi_u.clone() };
                let max_unit = if !raw_hi_u.is_empty() { raw_hi_u } else { min_unit.clone() };
                Some(DstackRange { min: lo_p.map(|(n, _)| n), max: hi_p.map(|(n, _)| n), min_unit, max_unit, is_range: true })
            } else {
                let (n, u) = parse_num_unit(t)?;
                Some(DstackRange { min: Some(n), max: Some(n), min_unit: u.clone(), max_unit: u, is_range: false })
            }
        }
        Value::Object(map) => {
            let parse_bound = |v: &Value| -> Option<(f64, String)> {
                if let Some(n) = v.as_f64().and_then(parse_pos_f64) {
                    return Some((n, String::new()));
                }
                v.as_str().and_then(parse_num_unit)
            };
            let (min, min_u) = map.get("min").and_then(parse_bound).map(|(n, u)| (Some(n), u)).unwrap_or((None, String::new()));
            let (max, max_u) = map.get("max").and_then(parse_bound).map(|(n, u)| (Some(n), u)).unwrap_or((None, String::new()));
            if min.is_none() && max.is_none() {
                return None;
            }
            let min_unit = if !min_u.is_empty() { min_u } else { max_u.clone() };
            let max_unit = if !max_u.is_empty() { max_u } else { min_unit.clone() };
            Some(DstackRange { min, max, min_unit, max_unit, is_range: true })
        }
        _ => None,
    }
}

fn fmt_num(v: f64) -> String {
    if (v - v.round()).abs() < 1e-6 {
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
    }
}

fn to_gib(val: f64, unit: &str) -> f64 {
    match unit.to_ascii_uppercase().as_str() {
        "MB" | "MIB" => val / 1024.0,
        "TB" | "TIB" => val * 1024.0,
        _ => val,
    }
}

fn from_gib(gib: f64, unit: &str) -> f64 {
    match unit.to_ascii_uppercase().as_str() {
        "MB" | "MIB" => gib * 1024.0,
        "TB" | "TIB" => gib / 1024.0,
        _ => gib,
    }
}

/// Render a mutated CPU range writing `new_min` (in vCPUs) while preserving the user's maximum.
pub fn render_dstack_range(orig: &DstackRange, new_min: f64) -> String {
    let clamped = match orig.max {
        Some(mx) if orig.is_range => new_min.min(mx),
        _ => new_min,
    };
    let u = &orig.min_unit;
    let mu = &orig.max_unit;
    if orig.is_range {
        match orig.max {
            Some(mx) => format!("{}{u}..{}{mu}", fmt_num(clamped), fmt_num(mx)),
            None => format!("{}{u}..", fmt_num(clamped)),
        }
    } else {
        format!("{}{u}", fmt_num(clamped))
    }
}

/// Render a mutated memory range writing `new_min_gib` (in GiB), converting
/// cleanly into `orig.min_unit` and clamping against `orig.max_gib()`.
pub fn render_dstack_memory_range(orig: &DstackRange, new_min_gib: f64) -> String {
    let clamped_gib = match orig.max_gib() {
        Some(mx_gib) if orig.is_range => new_min_gib.min(mx_gib),
        _ => new_min_gib,
    };
    let u = &orig.min_unit;
    let mu = &orig.max_unit;
    let min_in_unit = from_gib(clamped_gib, u);
    if orig.is_range {
        match orig.max {
            Some(mx) => format!("{}{u}..{}{mu}", fmt_num(min_in_unit), fmt_num(mx)),
            None => format!("{}{u}..", fmt_num(min_in_unit)),
        }
    } else {
        format!("{}{u}", fmt_num(min_in_unit))
    }
}

fn raw_scalar_str(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn map_dstack_gpu_name(raw: &str) -> AcceleratorId {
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

/// Parse dstack `resources.gpu` (e.g. `"A100:1"`, `"A100:80GB:2"`, `1`, `{"name": ["A100"], "count": 1}`).
fn parse_dstack_gpu(val: &Value) -> Option<GpuShape> {
    match val {
        Value::Number(n) => n.as_u64().filter(|&c| c > 0).map(|c| GpuShape { accel: AcceleratorId::UnknownGpu, count: c as u32 }),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(c) = trimmed.parse::<u32>() {
                return (c > 0).then_some(GpuShape { accel: AcceleratorId::UnknownGpu, count: c });
            }
            let parts: Vec<&str> = trimmed.split(':').map(str::trim).filter(|p| !p.is_empty()).collect();
            let first = *parts.first()?;
            let mut count = 1u32;
            let mut mem_suffix = "";
            for p in &parts[1..] {
                if let Some(lo) = p.split("..").next()
                    && let Ok(c) = lo.parse::<u32>()
                    && c > 0
                {
                    count = c;
                } else if p.to_ascii_uppercase().ends_with("GB") {
                    mem_suffix = p;
                }
            }
            let combined = if !mem_suffix.is_empty() { format!("{first}-{mem_suffix}") } else { first.to_string() };
            Some(GpuShape { accel: map_dstack_gpu_name(&combined), count })
        }
        Value::Object(map) => {
            let count = map
                .get("count")
                .and_then(|v| v.as_u64().or_else(|| v.as_object().and_then(|o| o.get("min")).and_then(Value::as_u64)))
                .filter(|&c| c > 0)
                .unwrap_or(1) as u32;
            let name = map.get("name").and_then(|v| v.as_str().or_else(|| v.as_array().and_then(|a| a.first()).and_then(Value::as_str))).unwrap_or("");
            if name.is_empty() && map.get("count").is_none() {
                return None;
            }
            Some(GpuShape { accel: if name.is_empty() { AcceleratorId::UnknownGpu } else { map_dstack_gpu_name(name) }, count })
        }
        _ => None,
    }
}

fn digest_commands(doc: &Value) -> String {
    let mut h = Sha256::new();
    if let Some(cmds) = doc.get("commands").and_then(Value::as_array) {
        for c in cmds {
            if let Some(s) = c.as_str() {
                h.update(s.trim().as_bytes());
                h.update(b"\n");
            }
        }
    }
    let hex_str = hex::encode(h.finalize());
    format!("run-{}", &hex_str[..12])
}

fn has_decision_marker(doc: &Value) -> Option<String> {
    match doc.get("env") {
        Some(Value::Object(m)) => m.get("RIGHTSIZER_DECISION").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string),
        Some(Value::Array(arr)) => arr.iter().find_map(|item| {
            let s = item.as_str()?;
            s.strip_prefix("RIGHTSIZER_DECISION=").filter(|v| !v.is_empty()).map(str::to_string)
        }),
        _ => None,
    }
}

/// Pure-Rust dstack adapter & platform model (`launchers.md` §2).
pub struct DstackAdapter {
    settings: DstackSettings,
    accels: rightsizer_plugin::AcceleratorMap,
}

impl DstackAdapter {
    /// Create a new adapter.
    pub fn new(settings: DstackSettings) -> Self {
        DstackAdapter { settings, accels: rightsizer_plugin::AcceleratorMap::default() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> DstackSettings {
        if env.settings.is_empty() && env.cluster.is_none() && env.principal.is_none() {
            return self.settings.clone();
        }
        let from = DstackSettings::from_env(env);
        DstackSettings {
            project: from.project.or_else(|| self.settings.project.clone()),
            user: from.user.or_else(|| self.settings.user.clone()),
            shapes: if from.shapes.is_empty() { self.settings.shapes.clone() } else { from.shapes },
        }
    }

    /// Build `PlatformState` (`RequestModel::Snap` over dstack offers).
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
                reason: "no_feasible_offer".into(),
                detail: Some("mutated dstack resources have no feasible catalog offer (S2)".into()),
                field: Some("resources".into()),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Adapter for DstackAdapter {
    fn kind(&self) -> &str {
        "dstack"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        let s = self.effective_settings(env);
        let project = s.project.as_deref().unwrap_or("default");
        let user = s.user.as_deref().unwrap_or("default");
        let tenant = Tenant::new(format!("{}/{}", sanitize_segment(project, "default"), sanitize_segment(user, "default")))
            .map_err(|e| PluginError::InvalidNative(e.to_string()))?;

        if let Some(id) = has_decision_marker(&doc) {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id) }) });
        }

        let res = doc.get("resources");
        if res.is_none() && doc.get("commands").is_none() && doc.get("type").is_none() {
            return Err(PluginError::InvalidNative("unrecognized dstack run YAML: expected `type`, `resources`, or `commands`".into()));
        }

        let nodes = doc.get("nodes").and_then(Value::as_u64).unwrap_or(1);
        let distributed = nodes > 1;
        let cpu_r = res.and_then(|r| r.get("cpu")).and_then(parse_dstack_range);
        let mem_r = res.and_then(|r| r.get("memory")).and_then(parse_dstack_range);
        let gpu = res.and_then(|r| r.get("gpu")).and_then(parse_dstack_gpu);

        let mut constraints = Constraints::default();
        if distributed {
            for ax in [Axis::GpuType, Axis::Memory, Axis::Cpu] {
                constraints.held.push(Hold::with(ax, HoldReason::Distributed, format!("nodes={nodes} > 1: distributed dstack run held")));
            }
        }
        // User's range max becomes the ceiling (launchers.md §2.2, S4).
        if let Some(ref cr) = cpu_r
            && cr.is_range
            && let Some(mx) = cr.max
        {
            constraints.ceiling.cpu = Some(MilliCpu((mx * 1000.0).round() as u32));
        }
        if let Some(ref mr) = mem_r
            && mr.is_range
            && let Some(mx_gib) = mr.max_gib()
        {
            constraints.ceiling.memory = Some(Bytes((mx_gib * GIB as f64).round() as u64));
        }

        let prior = Prior {
            spec: ResourceSpec {
                requests: Requests {
                    cpu: cpu_r.as_ref().and_then(|r| r.min).map(|c| MilliCpu((c * 1000.0).round() as u32)),
                    memory: mem_r.as_ref().and_then(DstackRange::min_gib).map(|g| Bytes((g * GIB as f64).round() as u64)),
                    gpu,
                    ..Default::default()
                },
                limits: Default::default(),
            },
            defaulted: AxisSet::default(),
            qos: None,
        };

        let mut extra = BTreeMap::new();
        if let Some(t) = doc.get("type").and_then(Value::as_str) {
            extra.insert("run_type".into(), ScalarValue::Str(t.into()));
        }
        let mut seed = ContextSeed::default();
        seed.manifest.extra = extra;
        let suffix = doc.get("name").and_then(Value::as_str).filter(|n| !n.is_empty()).map(str::to_string).unwrap_or_else(|| digest_commands(&doc));

        Ok(Extracted {
            tenant,
            units: vec![Unit {
                id: UnitId("resources".into()),
                key_suffix: sanitize_suffix(&suffix, "run"),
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
        let cpu_raw = res.and_then(|r| r.get("cpu"));
        let mem_raw = res.and_then(|r| r.get("memory"));
        let cpu_r = cpu_raw.and_then(parse_dstack_range);
        let mem_r = mem_raw.and_then(parse_dstack_range);
        let (_, spec) = &decisions[0];

        if let Native::Document { bytes, .. } = native {
            let text = String::from_utf8(bytes.clone()).map_err(|e| PluginError::Parse(e.to_string()))?;
            let mut edits = Vec::new();
            if let (Some(cr), Some(nc)) = (&cpu_r, spec.requests.cpu) {
                if let Some(obj) = cpu_raw.and_then(Value::as_object) {
                    if let Some(old_min_raw) = obj.get("min").and_then(raw_scalar_str) {
                        let clamped = cr.max.map_or(nc.0 as f64 / 1000.0, |mx| (nc.0 as f64 / 1000.0).min(mx));
                        let new_min_s = fmt_num(clamped);
                        let cpu_anchor = text.find("cpu:").or_else(|| text.find("\"cpu\"")).unwrap_or(0);
                        if old_min_raw != new_min_s
                            && let Some((ed, _)) = replace_scalar(&text, &["min"], &old_min_raw, &new_min_s, cpu_anchor)
                        {
                            edits.push(ed);
                        }
                    }
                } else {
                    let old_s = cpu_raw.and_then(raw_scalar_str).unwrap_or_default();
                    let new_s = render_dstack_range(cr, nc.0 as f64 / 1000.0);
                    if !old_s.is_empty()
                        && old_s != new_s
                        && let Some((ed, _)) = replace_scalar(&text, &["cpu"], &old_s, &new_s, 0)
                    {
                        edits.push(ed);
                    }
                }
            }
            if let (Some(mr), Some(nm)) = (&mem_r, spec.requests.memory) {
                let new_gib = (nm.0 as f64 / GIB as f64).ceil();
                if let Some(obj) = mem_raw.and_then(Value::as_object) {
                    if let Some(old_min_raw) = obj.get("min").and_then(raw_scalar_str) {
                        let clamped = mr.max_gib().map_or(new_gib, |mx| new_gib.min(mx));
                        let new_min_s = format!("{}{}", fmt_num(from_gib(clamped, &mr.min_unit)), mr.min_unit);
                        let mem_anchor = text.find("memory:").or_else(|| text.find("\"memory\"")).unwrap_or(0);
                        if old_min_raw != new_min_s
                            && let Some((ed, _)) = replace_scalar(&text, &["min"], &old_min_raw, &new_min_s, mem_anchor)
                        {
                            edits.push(ed);
                        }
                    }
                } else {
                    let old_s = mem_raw.and_then(raw_scalar_str).unwrap_or_default();
                    let new_s = render_dstack_memory_range(mr, new_gib);
                    if !old_s.is_empty()
                        && old_s != new_s
                        && let Some((ed, _)) = replace_scalar(&text, &["memory"], &old_s, &new_s, 0)
                    {
                        edits.push(ed);
                    }
                }
            }
            return Ok(if edits.is_empty() { Patch::None } else { Patch::TextEdits { edits } });
        }

        let mut options = Map::new();
        if let (Some(cr), Some(nc)) = (&cpu_r, spec.requests.cpu) {
            options.insert("cpu".into(), Value::String(render_dstack_range(cr, nc.0 as f64 / 1000.0)));
        }
        if let (Some(mr), Some(nm)) = (&mem_r, spec.requests.memory) {
            options.insert("memory".into(), Value::String(render_dstack_memory_range(mr, (nm.0 as f64 / GIB as f64).ceil())));
        }
        Ok(if options.is_empty() { Patch::None } else { Patch::Options { options } })
    }

    async fn validate(&self, native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        let s = self.effective_settings(env);
        let catalog = s.catalog();
        let native_doc = parse_native_value(native).ok();
        let native_gpu = native_doc.as_ref().and_then(|d| d.pointer("/resources/gpu")).and_then(parse_dstack_gpu);

        match patch {
            Patch::None => Ok(()),
            Patch::Options { options } => {
                let cr = options.get("cpu").and_then(parse_dstack_range);
                let mr = options.get("memory").and_then(parse_dstack_range);
                let req_cpu = cr.as_ref().and_then(|r| r.min).map(|v| MilliCpu((v * 1000.0).round() as u32));
                let req_mem = mr.as_ref().and_then(DstackRange::min_gib).map(|g| Bytes((g * GIB as f64).round() as u64));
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
                    let cr = mutated_doc.pointer("/resources/cpu").and_then(parse_dstack_range);
                    let mr = mutated_doc.pointer("/resources/memory").and_then(parse_dstack_range);
                    let req_cpu = cr.as_ref().and_then(|r| r.min).map(|v| MilliCpu((v * 1000.0).round() as u32));
                    let req_mem = mr.as_ref().and_then(DstackRange::min_gib).map(|g| Bytes((g * GIB as f64).round() as u64));
                    let req_gpu = mutated_doc.pointer("/resources/gpu").and_then(parse_dstack_gpu);
                    self.check_feasibility(&catalog, req_cpu, req_mem, req_gpu)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl PlatformModel for DstackAdapter {
    fn reference(&self, _unit: &Unit) -> PlatformRef {
        let mut p = PlatformRef::new("dstack");
        p.memory_enforced = true;
        p.retry = PlatformRetry { same_size: 0, ladder: None };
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
