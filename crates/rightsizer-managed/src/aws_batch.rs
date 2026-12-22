//! AWS Batch adapter and platform model (aws.md §4).
//!
//! Supports:
//! - Container jobs (`SubmitJob` with `containerOverrides.resourceRequirements` or job definition `containerProperties`)
//! - Array jobs (`arrayProperties.size` → group)
//! - Multi-node parallel jobs (`nodeOverrides` → distributed)
//! - EKS job queues (`eksPropertiesOverride` / `eksProperties` → memory req=limit, CPU in 0.25 steps, GPU req=limit)
//! - `SubmitServiceJob` (`serviceRequestPayload` → delegated to `SageMakerAdapter`)
//! - EC2 (`RequestModel::Free` + `Packed` over registered memory) vs Fargate (`RequestModel::Combos` + `Linear`)

use std::collections::BTreeMap;

use async_trait::async_trait;
use rightsizer_core::{
    AcceleratorId, Axis, AxisSet, Bytes, Constraints, ContextSeed, GpuShape, GroupId, Hold, HoldReason, Limits, MilliCpu, NodeShape, PlatformRef,
    PlatformRetry, PlatformState, PriceModel, Prior, Rates, RequestModel, Requests, ResourceSpec, ScalarValue, Shape, Tenant, UnitId,
};
use rightsizer_plugin::{Adapter, AdapterEnv, Extracted, Native, Patch, PlatformModel, PluginError, Rejection, SkipReason, TextEdit, Unit, apply_text_edits};
use serde_json::{Map, Value};

use crate::catalog::{
    aws_batch_ec2_catalog, aws_fargate_combos, extra_str, extra_u64, merge_catalog, parse_native_value, sanitize_segment, sanitize_suffix, setting,
};
use crate::edit::replace_scalar;
use crate::sagemaker::{SageMakerAdapter, SageMakerSettings};

const MIB: u64 = 1 << 20;

/// Configuration for the AWS Batch adapter.
#[derive(Clone, Debug, Default)]
pub struct AwsBatchSettings {
    /// AWS account id.
    pub account: Option<String>,
    /// IAM role name.
    pub role: Option<String>,
    /// Default compute platform (`"EC2"`, `"FARGATE"`, `"EKS"`).
    pub platform_type: Option<String>,
    /// Additional or overridden EC2 shapes.
    pub shapes: Vec<Shape>,
}

impl AwsBatchSettings {
    /// Parse from `AdapterEnv`.
    pub fn from_env(env: &AdapterEnv) -> Self {
        AwsBatchSettings {
            account: setting(&env.settings, "account").or_else(|| env.cluster.clone()),
            role: setting(&env.settings, "role").or_else(|| env.principal.clone()),
            platform_type: setting(&env.settings, "platform_type"),
            shapes: setting(&env.settings, "shapes").unwrap_or_default(),
        }
    }

    /// EC2 instance catalog with registered memory.
    pub fn ec2_catalog(&self) -> Vec<Shape> {
        merge_catalog(aws_batch_ec2_catalog(), self.shapes.clone())
    }
}

fn has_env_marker(envs: Option<&Value>) -> Option<String> {
    envs.and_then(Value::as_array).and_then(|arr| {
        arr.iter().find_map(|e| {
            let name = e.get("name").and_then(Value::as_str)?;
            if name == "RIGHTSIZER_DECISION" { e.get("value").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string) } else { None }
        })
    })
}

fn parse_pos_f64(v: f64) -> Option<f64> {
    (v.is_finite() && v > 0.0).then_some(v)
}

fn parse_resource_reqs(container: Option<&Value>) -> (Option<MilliCpu>, Option<Bytes>, Option<u32>) {
    let Some(c) = container else {
        return (None, None, None);
    };
    let mut cpu = c.get("vcpus").and_then(Value::as_f64).and_then(parse_pos_f64).map(|v| MilliCpu((v * 1000.0).round() as u32));
    let mut mem = c.get("memory").and_then(Value::as_u64).filter(|&m| m > 0).and_then(|m| m.checked_mul(MIB)).map(Bytes);
    let mut gpu: Option<u32> = None;

    if let Some(reqs) = c.get("resourceRequirements").and_then(Value::as_array) {
        for r in reqs {
            let kind = r.get("type").and_then(Value::as_str).unwrap_or("");
            let val = r.get("value").and_then(Value::as_str).unwrap_or("");
            match kind {
                "VCPU" => {
                    if let Ok(v) = val.parse::<f64>()
                        && let Some(v) = parse_pos_f64(v)
                    {
                        cpu = Some(MilliCpu((v * 1000.0).round() as u32));
                    }
                }
                "MEMORY" => {
                    if let Ok(m) = val.parse::<u64>()
                        && m > 0
                        && let Some(bytes) = m.checked_mul(MIB)
                    {
                        mem = Some(Bytes(bytes));
                    }
                }
                "GPU" => {
                    if let Ok(g) = val.parse::<u32>()
                        && g > 0
                    {
                        gpu = Some(g);
                    }
                }
                _ => {}
            }
        }
    }
    (cpu, mem, gpu)
}

fn parse_eks_qty_cpu(val: &str) -> Option<MilliCpu> {
    let s = val.trim();
    if let Some(m) = s.strip_suffix('m') {
        m.parse::<u32>().ok().filter(|&x| x > 0).map(MilliCpu)
    } else {
        s.parse::<f64>().ok().and_then(parse_pos_f64).map(|v| MilliCpu((v * 1000.0).round() as u32))
    }
}

fn parse_eks_qty_mem(val: &str) -> Option<Bytes> {
    rightsizer_core::units::parse_k8s_bytes(val.trim()).ok().filter(|b| b.0 > 0)
}

fn parse_eks_container(c: &Value) -> (Requests, Limits) {
    let reqs = c.pointer("/resources/requests");
    let lims = c.pointer("/resources/limits");
    let req_cpu = reqs.and_then(|r| r.get("cpu")).and_then(Value::as_str).and_then(parse_eks_qty_cpu);
    let req_mem = reqs.and_then(|r| r.get("memory")).and_then(Value::as_str).and_then(parse_eks_qty_mem);
    let lim_cpu = lims.and_then(|l| l.get("cpu")).and_then(Value::as_str).and_then(parse_eks_qty_cpu);
    let lim_mem = lims.and_then(|l| l.get("memory")).and_then(Value::as_str).and_then(parse_eks_qty_mem);
    let gpu = lims
        .and_then(|l| l.get("nvidia.com/gpu"))
        .or_else(|| reqs.and_then(|r| r.get("nvidia.com/gpu")))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|&g| g > 0)
        .map(|count| GpuShape { accel: AcceleratorId::UnknownGpu, count });
    let requests = Requests { cpu: req_cpu.or(lim_cpu), memory: req_mem.or(lim_mem), gpu, ..Default::default() };
    let limits = Limits { cpu: lim_cpu, memory: lim_mem, ..Default::default() };
    (requests, limits)
}

fn min_linux_memory_mib(container: Option<&Value>) -> u64 {
    let Some(lp) = container.and_then(|c| c.get("linuxParameters")) else {
        return 0;
    };
    let shm = lp.get("sharedMemorySize").and_then(Value::as_u64).unwrap_or(0);
    let tmpfs: u64 = lp
        .get("tmpfs")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(|t| t.get("size").and_then(Value::as_u64)).fold(0u64, u64::saturating_add))
        .unwrap_or(0);
    shm.max(tmpfs)
}

fn rule_matches_oom(r: &Value) -> bool {
    let reason = r.get("onReason").and_then(Value::as_str).unwrap_or("");
    let status_reason = r.get("onStatusReason").and_then(Value::as_str).unwrap_or("");
    let exit_code = r.get("onExitCode").and_then(Value::as_str).unwrap_or("");
    let reason_low = reason.to_ascii_lowercase();
    let sr_low = status_reason.to_ascii_lowercase();
    let wildcard_only = reason == "*" || status_reason == "*" || exit_code == "*";
    let explicit_oom = reason_low.contains("outofmemory")
        || sr_low.contains("outofmemory")
        || exit_code == "137"
        || (reason.is_empty() && status_reason.is_empty() && exit_code.is_empty());
    wildcard_only || explicit_oom
}

fn count_oom_same_size_retries(doc: &Value) -> u32 {
    let Some(rs) = doc.get("retryStrategy") else {
        return 0;
    };
    let attempts = rs.get("attempts").and_then(Value::as_u64).unwrap_or(1);
    if attempts <= 1 {
        return 0;
    }
    if let Some(rules) = rs.get("evaluateOnExit").and_then(Value::as_array) {
        // AWS Batch evaluates rules in order; first matching rule decides RETRY vs EXIT.
        for r in rules {
            if !rule_matches_oom(r) {
                continue;
            }
            let action = r.get("action").and_then(Value::as_str).unwrap_or("").to_ascii_uppercase();
            if action == "EXIT" {
                return 0;
            }
            if action == "RETRY" {
                return (attempts - 1).min(u32::MAX as u64) as u32;
            }
        }
    }
    (attempts - 1).min(u32::MAX as u64) as u32
}

fn detect_platform_type(doc: &Value, default_pt: Option<&str>) -> String {
    if doc.get("eksPropertiesOverride").is_some() || doc.get("eksProperties").is_some() {
        return "EKS".into();
    }
    if let Some(caps) = doc.get("platformCapabilities").and_then(Value::as_array)
        && caps.iter().any(|c| c.as_str().is_some_and(|s| s.eq_ignore_ascii_case("FARGATE")))
    {
        return "FARGATE".into();
    }
    if let Some(pt) = doc.get("platformType").and_then(Value::as_str) {
        return pt.to_ascii_uppercase();
    }
    default_pt.unwrap_or("EC2").to_ascii_uppercase()
}

fn format_vcpu_str(c: MilliCpu) -> String {
    let v = (c.0 as f64) / 1000.0;
    if (v - v.round()).abs() < 1e-6 {
        format!("{}", v.round() as u64)
    } else {
        let mut s = format!("{v:.3}");
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
        s
    }
}

/// Find the byte offset of the `resourceRequirements` entry whose `"type"` is
/// `kind` (e.g. `"VCPU"` or `"MEMORY"`) starting at `start_offset`, then
/// replace its `"value"` scalar without touching unrelated `"value"` keys
/// (such as environment variables) or deprecated `"memory"`/`"vcpus"` fields.
fn replace_batch_req_value(text: &str, kind: &str, old_val: &str, new_val: &str, start_offset: usize) -> Option<(TextEdit, usize)> {
    if old_val == new_val || start_offset >= text.len() || !text.is_char_boundary(start_offset) {
        return None;
    }
    let slice = &text[start_offset..];
    for marker in [format!("\"type\": \"{kind}\""), format!("\"type\":\"{kind}\""), format!("type: {kind}"), format!("type: \"{kind}\"")] {
        let mut search = 0usize;
        while let Some(rel) = slice[search..].find(&marker) {
            let abs = start_offset + search + rel;
            // Scope search to the enclosing entry (until `}` in JSON or next `- ` item in YAML).
            let entry_end = text[abs..].find('}').map(|i| abs + i + 1).unwrap_or(text.len());
            let entry_slice = &text[abs..entry_end];
            if let Some((mut ed, next)) = replace_scalar(entry_slice, &["value"], old_val, new_val, 0) {
                ed.start += abs;
                ed.end += abs;
                return Some((ed, abs + next));
            }
            search += rel + marker.len();
        }
    }
    None
}

/// Pure-Rust AWS Batch adapter & platform model (`aws.md` §4).
pub struct AwsBatchAdapter {
    settings: AwsBatchSettings,
    accels: rightsizer_plugin::AcceleratorMap,
}

impl AwsBatchAdapter {
    /// Create a new adapter.
    pub fn new(settings: AwsBatchSettings) -> Self {
        AwsBatchAdapter { settings, accels: rightsizer_plugin::AcceleratorMap::default() }
    }

    fn effective_settings(&self, env: &AdapterEnv) -> AwsBatchSettings {
        if env.settings.is_empty() && env.cluster.is_none() && env.principal.is_none() {
            return self.settings.clone();
        }
        let from = AwsBatchSettings::from_env(env);
        AwsBatchSettings {
            account: from.account.or_else(|| self.settings.account.clone()),
            role: from.role.or_else(|| self.settings.role.clone()),
            platform_type: from.platform_type.or_else(|| self.settings.platform_type.clone()),
            shapes: if from.shapes.is_empty() { self.settings.shapes.clone() } else { from.shapes },
        }
    }

    /// Per-unit `PlatformState` (EC2 `Free`+`Packed` vs Fargate `Combos`+`Linear`).
    pub fn state_for_unit(&self, unit: &Unit, env: &AdapterEnv) -> PlatformState {
        if extra_str(&unit.seed.manifest.extra, "job_kind").is_some() {
            let sm = SageMakerAdapter::new(SageMakerSettings::from_env(env));
            return sm.state_for_unit(unit, env);
        }
        let s = self.effective_settings(env);
        let pt = extra_str(&unit.seed.manifest.extra, "platform_type").unwrap_or("EC2");
        if pt == "FARGATE" {
            return PlatformState {
                request_model: RequestModel::Combos { combos: aws_fargate_combos() },
                price: PriceModel::Linear { rates: Rates { cpu_core_hr: 0.04048, mem_gib_hr: 0.004445, gpu_hr: BTreeMap::new() } },
                ..Default::default()
            };
        }
        let shapes: Vec<NodeShape> = s
            .ec2_catalog()
            .into_iter()
            .map(|sh| NodeShape {
                name: Some(sh.name.clone()),
                cpu: sh.cpu,
                memory: sh.usable(),
                gpu: sh.gpu,
                price_per_hour: sh.price_for(Some("standard")),
                host_per_gpu: None,
            })
            .collect();
        PlatformState {
            shapes,
            request_model: RequestModel::Free,
            price: PriceModel::Packed,
            cpu_granularity: if pt == "EKS" { Some(MilliCpu(250)) } else { None },
            ..Default::default()
        }
    }

    fn validate_resource_reqs(&self, doc: &Value, pt: &str, min_linux: u64, reqs: &Value) -> Result<(), Rejection> {
        let Some(arr) = reqs.as_array() else {
            return Ok(());
        };
        let (base_cpu, base_mem, base_gpu) = parse_resource_reqs(doc.get("containerProperties"));
        let (ov_cpu, ov_mem, ov_gpu) = parse_resource_reqs(doc.get("containerOverrides"));
        let mut vcpu_m: Option<u32> = ov_cpu.or(base_cpu).map(|c| c.0);
        let mut mem_mib: Option<u64> = ov_mem.or(base_mem).map(|m| m.0 / MIB);
        let mut has_gpu = ov_gpu.or(base_gpu).is_some_and(|g| g > 0);

        for item in arr {
            let k = item.get("type").and_then(Value::as_str).unwrap_or("");
            let v = item.get("value").and_then(Value::as_str).unwrap_or("");
            match k {
                "VCPU" => vcpu_m = v.parse::<f64>().ok().and_then(parse_pos_f64).map(|x| (x * 1000.0).round() as u32),
                "MEMORY" => mem_mib = v.parse::<u64>().ok(),
                "GPU" => has_gpu = v.parse::<u32>().unwrap_or(0) > 0,
                _ => {}
            }
        }
        if let Some(m) = mem_mib
            && min_linux > 0
            && m <= min_linux
        {
            return Err(Rejection {
                reason: "linux_parameters_memory_floor".into(),
                detail: Some(format!("MEMORY {m} MiB must exceed sharedMemorySize/tmpfs {min_linux} MiB")),
                field: Some("MEMORY".into()),
            });
        }
        if pt == "FARGATE" {
            if has_gpu {
                return Err(Rejection { reason: "fargate_no_gpu".into(), detail: Some("Fargate does not support GPU".into()), field: Some("GPU".into()) });
            }
            if let (Some(c), Some(m)) = (vcpu_m, mem_mib) {
                let combos = aws_fargate_combos();
                let mem_bytes = m.saturating_mul(MIB);
                let ok = combos.iter().any(|cb| cb.cpu.0 == c && cb.memory.iter().any(|mb| mb.0 == mem_bytes));
                if !ok {
                    return Err(Rejection {
                        reason: "fargate_illegal_combo".into(),
                        detail: Some(format!("vCPU={}m MEMORY={m}MiB is not a legal Fargate combo", c)),
                        field: Some("resourceRequirements".into()),
                    });
                }
            }
        }
        if pt == "EKS"
            && let Some(c) = vcpu_m
            && c % 250 != 0
        {
            return Err(Rejection {
                reason: "eks_cpu_step".into(),
                detail: Some(format!("Batch on EKS requires CPU in 0.25 steps, got {c}m")),
                field: Some("VCPU".into()),
            });
        }
        Ok(())
    }

    fn validate_eks_containers(&self, doc: &Value) -> Result<(), Rejection> {
        let containers = doc
            .pointer("/eksPropertiesOverride/podProperties/containers")
            .or_else(|| doc.pointer("/eksProperties/podProperties/containers"))
            .and_then(Value::as_array);
        let Some(containers) = containers else {
            return Ok(());
        };
        for c in containers {
            let (reqs, lims) = parse_eks_container(c);
            if let Some(cpu) = reqs.cpu
                && cpu.0 % 250 != 0
            {
                return Err(Rejection {
                    reason: "eks_cpu_step".into(),
                    detail: Some(format!("Batch on EKS requires CPU in 0.25 steps, got {}m", cpu.0)),
                    field: Some("resources.requests.cpu".into()),
                });
            }
            if let (Some(rc), Some(lc)) = (reqs.cpu, lims.cpu)
                && rc > lc
            {
                return Err(Rejection {
                    reason: "eks_cpu_request_exceeds_limit".into(),
                    detail: Some(format!("EKS CPU request {}m exceeds limit {}m", rc.0, lc.0)),
                    field: Some("resources.requests.cpu".into()),
                });
            }
            if let (Some(rm), Some(lm)) = (reqs.memory, lims.memory)
                && rm != lm
            {
                return Err(Rejection {
                    reason: "eks_memory_request_must_equal_limit".into(),
                    detail: Some(format!("Batch on EKS requires memory request ({}) == limit ({})", rm.0, lm.0)),
                    field: Some("resources.limits.memory".into()),
                });
            }
            let req_gpu = c.pointer("/resources/requests/nvidia.com~1gpu").and_then(Value::as_str);
            let lim_gpu = c.pointer("/resources/limits/nvidia.com~1gpu").and_then(Value::as_str);
            if let (Some(rg), Some(lg)) = (req_gpu, lim_gpu)
                && rg != lg
            {
                return Err(Rejection {
                    reason: "eks_gpu_request_must_equal_limit".into(),
                    detail: Some(format!("Batch on EKS requires GPU request ({rg}) == limit ({lg})")),
                    field: Some("resources.limits.nvidia.com/gpu".into()),
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Adapter for AwsBatchAdapter {
    fn kind(&self) -> &str {
        "aws"
    }

    async fn extract(&self, native: &Native, env: &AdapterEnv) -> Result<Extracted, PluginError> {
        let doc = parse_native_value(native)?;
        // SubmitServiceJob wraps a SageMaker TrainingJob in `serviceRequestPayload` (aws.md §2.1, §4.1).
        if doc.get("serviceRequestPayload").and_then(Value::as_str).is_some() {
            let sm = SageMakerAdapter::new(SageMakerSettings::from_env(env));
            return sm.extract(native, env).await;
        }

        let s = self.effective_settings(env);
        let account = s.account.as_deref().or(env.cluster.as_deref()).unwrap_or("default");
        let role = s.role.as_deref().or(env.principal.as_deref()).unwrap_or("default");
        let tenant = Tenant::new(format!("{}/{}", sanitize_segment(account, "default"), sanitize_segment(role, "default")))
            .map_err(|e| PluginError::InvalidNative(e.to_string()))?;

        // Check markers across container override/properties surfaces (aws.md §2.1).
        if let Some(id) =
            has_env_marker(doc.pointer("/containerOverrides/environment")).or_else(|| has_env_marker(doc.pointer("/containerProperties/environment")))
        {
            return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id) }) });
        }

        let job_name = doc.get("jobName").and_then(Value::as_str).or_else(|| doc.get("jobDefinition").and_then(Value::as_str)).unwrap_or("batch-job");
        let pt = detect_platform_type(&doc, s.platform_type.as_deref());
        let same_size = count_oom_same_size_retries(&doc);
        let walltime_s = doc.pointer("/timeout/attemptDurationSeconds").and_then(Value::as_u64);
        let array_size = doc.pointer("/arrayProperties/size").and_then(Value::as_u64);
        let group = array_size.filter(|&n| n > 1).map(|_| GroupId(format!("batch-array/{job_name}")));

        // EKS job queues (`eksPropertiesOverride` / `eksProperties`, aws.md §4.1).
        if let Some(containers) = doc
            .pointer("/eksPropertiesOverride/podProperties/containers")
            .or_else(|| doc.pointer("/eksProperties/podProperties/containers"))
            .and_then(Value::as_array)
        {
            for c in containers {
                if let Some(id) = has_env_marker(c.get("env")) {
                    return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id) }) });
                }
            }
            let mut units = Vec::new();
            for (idx, c) in containers.iter().enumerate() {
                let cname = c.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_else(|| format!("container-{idx}"));
                let (requests, limits) = parse_eks_container(c);
                let mut extra = BTreeMap::new();
                extra.insert("platform_type".into(), ScalarValue::Str("EKS".into()));
                extra.insert("same_size_retries".into(), ScalarValue::Int(same_size as i64));
                if let Some(w) = walltime_s {
                    extra.insert("walltime_s".into(), ScalarValue::Int(w as i64));
                }
                let mut seed = ContextSeed::default();
                seed.manifest.extra = extra;
                units.push(Unit {
                    id: UnitId(format!("eks.containers[{idx}]")),
                    key_suffix: sanitize_suffix(&format!("batch/{job_name}/{cname}"), "batch/eks"),
                    key: None,
                    group: group.clone(),
                    seed,
                    prior: Prior { spec: ResourceSpec { requests, limits }, defaulted: AxisSet::default(), qos: None },
                    constraints: Constraints::default(),
                    distributed: false,
                });
            }
            return Ok(Extracted { tenant, units, skip: None });
        }

        // Multi-node parallel jobs (`nodeOverrides`).
        if let Some(ranges) = doc.pointer("/nodeOverrides/nodePropertyOverrides").and_then(Value::as_array)
            && !ranges.is_empty()
        {
            let mut units = Vec::new();
            for (idx, nr) in ranges.iter().enumerate() {
                let co = nr.get("containerOverrides");
                if let Some(id) = has_env_marker(co.and_then(|c| c.get("environment"))) {
                    return Ok(Extracted { tenant, units: vec![], skip: Some(SkipReason::AlreadySized { decision_id: Some(id) }) });
                }
                let (cpu, mem, gpu) = parse_resource_reqs(co);
                let mut constraints = Constraints::default();
                constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Distributed, "multi-node Batch job: GPU count/type held"));
                let min_linux = min_linux_memory_mib(co);
                if min_linux > 0 {
                    constraints.floor.memory = Some(Bytes(min_linux.saturating_add(1).saturating_mul(MIB)));
                }
                let mut extra = BTreeMap::new();
                extra.insert("platform_type".into(), ScalarValue::Str(pt.clone()));
                extra.insert("same_size_retries".into(), ScalarValue::Int(same_size as i64));
                if let Some(w) = walltime_s {
                    extra.insert("walltime_s".into(), ScalarValue::Int(w as i64));
                }
                let mut seed = ContextSeed::default();
                seed.manifest.extra = extra;
                let gpu_shape = gpu.map(|count| GpuShape { accel: AcceleratorId::UnknownGpu, count });
                units.push(Unit {
                    id: UnitId(format!("nodeOverrides[{idx}]")),
                    key_suffix: sanitize_suffix(&format!("batch/{job_name}/node-{idx}"), "batch/node"),
                    key: None,
                    group: group.clone(),
                    seed,
                    prior: Prior {
                        spec: ResourceSpec { requests: Requests { cpu, memory: mem, gpu: gpu_shape, ..Default::default() }, limits: Default::default() },
                        defaulted: AxisSet::default(),
                        qos: None,
                    },
                    constraints,
                    distributed: true,
                });
            }
            return Ok(Extracted { tenant, units, skip: None });
        }

        // Standard container job (job definition overlaid by containerOverrides).
        let base_c = doc.get("containerProperties");
        let ov_c = doc.get("containerOverrides");
        let (b_cpu, b_mem, b_gpu) = parse_resource_reqs(base_c);
        let (o_cpu, o_mem, o_gpu) = parse_resource_reqs(ov_c);
        let cpu = o_cpu.or(b_cpu);
        let mem = o_mem.or(b_mem);
        let gpu = o_gpu.or(b_gpu);

        if cpu.is_none() && mem.is_none() && gpu.is_none() && doc.get("jobDefinition").is_none() {
            return Err(PluginError::InvalidNative("unrecognized AWS Batch submission".into()));
        }

        let mut constraints = Constraints::default();
        let min_linux = min_linux_memory_mib(base_c).max(min_linux_memory_mib(ov_c));
        if min_linux > 0 {
            constraints.floor.memory = Some(Bytes(min_linux.saturating_add(1).saturating_mul(MIB)));
        }
        if pt == "FARGATE" && gpu.is_some() {
            constraints.held.push(Hold::with(Axis::GpuType, HoldReason::Platform, "GPU is not available on AWS Batch Fargate"));
        }

        let mut extra = BTreeMap::new();
        extra.insert("platform_type".into(), ScalarValue::Str(pt));
        extra.insert("same_size_retries".into(), ScalarValue::Int(same_size as i64));
        if let Some(m) = mem {
            extra.insert("prior_memory_mib".into(), ScalarValue::Int((m.0 / MIB) as i64));
        }
        if let Some(c) = cpu {
            extra.insert("prior_vcpu_millis".into(), ScalarValue::Int(c.0 as i64));
        }
        if let Some(w) = walltime_s {
            extra.insert("walltime_s".into(), ScalarValue::Int(w as i64));
        }
        let mut seed = ContextSeed::default();
        seed.manifest.extra = extra;
        let gpu_shape = gpu.map(|count| GpuShape { accel: AcceleratorId::UnknownGpu, count });

        Ok(Extracted {
            tenant,
            units: vec![Unit {
                id: UnitId("containerOverrides".into()),
                key_suffix: sanitize_suffix(&format!("batch/{job_name}"), "batch/job"),
                key: None,
                group,
                seed,
                prior: Prior {
                    spec: ResourceSpec { requests: Requests { cpu, memory: mem, gpu: gpu_shape, ..Default::default() }, limits: Default::default() },
                    defaulted: AxisSet::default(),
                    qos: None,
                },
                constraints,
                distributed: false,
            }],
            skip: None,
        })
    }

    async fn render(&self, native: &Native, decisions: &[(UnitId, ResourceSpec)]) -> Result<Patch, PluginError> {
        if decisions.is_empty() {
            return Ok(Patch::None);
        }
        let doc = parse_native_value(native)?;
        if doc.get("serviceRequestPayload").and_then(Value::as_str).is_some() {
            let sm = SageMakerAdapter::new(SageMakerSettings::default());
            return sm.render(native, decisions).await;
        }

        if let Native::Document { bytes, .. } = native {
            let text = String::from_utf8(bytes.clone()).map_err(|e| PluginError::Parse(e.to_string()))?;
            let mut edits = Vec::new();
            let mut cursor = 0usize;
            for (uid, spec) in decisions {
                if let Some(idx_s) = uid.0.strip_prefix("eks.containers[").and_then(|s| s.strip_suffix(']'))
                    && let Ok(idx) = idx_s.parse::<usize>()
                    && let Some(c) = doc
                        .pointer("/eksPropertiesOverride/podProperties/containers")
                        .or_else(|| doc.pointer("/eksProperties/podProperties/containers"))
                        .and_then(Value::as_array)
                        .and_then(|arr| arr.get(idx))
                {
                    let (old_req, old_lim) = parse_eks_container(c);
                    let req_anchor = text[cursor..].find("\"requests\"").or_else(|| text[cursor..].find("requests:")).map(|o| cursor + o).unwrap_or(cursor);
                    let lim_anchor = text[cursor..].find("\"limits\"").or_else(|| text[cursor..].find("limits:")).map(|o| cursor + o).unwrap_or(req_anchor);
                    let mut c_edits = Vec::new();
                    let mut max_end = cursor;
                    if let (Some(oc), Some(nc)) = (old_req.cpu, spec.requests.cpu) {
                        let old_s = c.pointer("/resources/requests/cpu").and_then(Value::as_str).map(str::to_string).unwrap_or_else(|| format_vcpu_str(oc));
                        let new_s = format_vcpu_str(nc);
                        if old_s != new_s
                            && let Some((ed, next)) = replace_scalar(&text, &["cpu"], &old_s, &new_s, req_anchor)
                        {
                            c_edits.push(ed);
                            max_end = max_end.max(next);
                            // If CPU request grows above existing CPU limit, raise limit too so validate passes.
                            if let Some(ol) = old_lim.cpu
                                && nc > ol
                                && let Some(old_lim_s) = c.pointer("/resources/limits/cpu").and_then(Value::as_str)
                                && let Some((ed_l, next_l)) = replace_scalar(&text, &["cpu"], old_lim_s, &new_s, lim_anchor)
                            {
                                c_edits.push(ed_l);
                                max_end = max_end.max(next_l);
                            }
                        }
                    }
                    if let (Some(om), Some(nm)) = (old_req.memory, spec.requests.memory) {
                        let new_s = format!("{}Mi", nm.0.div_ceil(MIB));
                        if let Some(old_req_s) = c.pointer("/resources/requests/memory").and_then(Value::as_str)
                            && old_req_s != new_s
                            && let Some((ed, next)) = replace_scalar(&text, &["memory"], old_req_s, &new_s, req_anchor)
                        {
                            c_edits.push(ed);
                            max_end = max_end.max(next);
                        }
                        if old_lim.memory.is_some()
                            && let Some(old_lim_s) = c.pointer("/resources/limits/memory").and_then(Value::as_str)
                            && old_lim_s != new_s
                            && let Some((ed, next)) = replace_scalar(&text, &["memory"], old_lim_s, &new_s, lim_anchor)
                        {
                            c_edits.push(ed);
                            max_end = max_end.max(next);
                        }
                        let _ = om;
                    }
                    c_edits.sort_by_key(|e| e.start);
                    edits.extend(c_edits);
                    cursor = max_end;
                    continue;
                }

                // Locate the container JSON for this unit (containerOverrides overlaid on containerProperties, or nodeOverrides[i]).
                let (old_cpu, old_mem) = if let Some(idx_s) = uid.0.strip_prefix("nodeOverrides[").and_then(|s| s.strip_suffix(']'))
                    && let Ok(idx) = idx_s.parse::<usize>()
                {
                    let co = doc
                        .pointer("/nodeOverrides/nodePropertyOverrides")
                        .and_then(Value::as_array)
                        .and_then(|a| a.get(idx))
                        .and_then(|n| n.get("containerOverrides"));
                    let (c, m, _) = parse_resource_reqs(co);
                    (c, m)
                } else {
                    let (bc, bm, _) = parse_resource_reqs(doc.get("containerProperties"));
                    let (oc, om, _) = parse_resource_reqs(doc.get("containerOverrides"));
                    (oc.or(bc), om.or(bm))
                };

                if let (Some(oc), Some(nc)) = (old_cpu, spec.requests.cpu) {
                    let old_s = format_vcpu_str(oc);
                    let new_s = format_vcpu_str(nc);
                    if old_s != new_s
                        && let Some((ed, _)) = replace_batch_req_value(&text, "VCPU", &old_s, &new_s, cursor)
                    {
                        edits.push(ed);
                    }
                }
                if let (Some(om), Some(nm)) = (old_mem, spec.requests.memory) {
                    let old_mib = (om.0 / MIB).to_string();
                    let new_mib = nm.0.div_ceil(MIB).to_string();
                    if old_mib != new_mib
                        && let Some((ed, next)) = replace_batch_req_value(&text, "MEMORY", &old_mib, &new_mib, cursor)
                    {
                        edits.push(ed);
                        cursor = next;
                    }
                }
            }
            return Ok(if edits.is_empty() { Patch::None } else { Patch::TextEdits { edits } });
        }

        let mut options = Map::new();
        for (uid, spec) in decisions {
            let mut rr = Vec::new();
            if let Some(c) = spec.requests.cpu {
                rr.push(serde_json::json!({"type": "VCPU", "value": format_vcpu_str(c)}));
            }
            if let Some(m) = spec.requests.memory {
                rr.push(serde_json::json!({"type": "MEMORY", "value": m.0.div_ceil(MIB).to_string()}));
            }
            options.insert(uid.0.clone(), Value::Array(rr));
        }
        Ok(Patch::Options { options })
    }

    async fn validate(&self, native: &Native, patch: &Patch, env: &AdapterEnv) -> Result<(), Rejection> {
        let Ok(doc) = parse_native_value(native) else {
            return Ok(());
        };
        if doc.get("serviceRequestPayload").and_then(Value::as_str).is_some() {
            let sm = SageMakerAdapter::new(SageMakerSettings::from_env(env));
            return sm.validate(native, patch, env).await;
        }
        let s = self.effective_settings(env);
        let pt = detect_platform_type(&doc, s.platform_type.as_deref());
        let min_linux = min_linux_memory_mib(doc.get("containerProperties")).max(min_linux_memory_mib(doc.get("containerOverrides")));

        match patch {
            Patch::None => Ok(()),
            Patch::Options { options } => {
                for val in options.values() {
                    self.validate_resource_reqs(&doc, &pt, min_linux, val)?;
                }
                Ok(())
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
                    let mutated_doc = parse_native_value(&Native::Document { media_type: "application/json".into(), bytes: mutated.into_bytes() })
                        .map_err(|e| Rejection { reason: "invalid_mutated_document".into(), detail: Some(e.to_string()), field: None })?;
                    if pt == "EKS" {
                        self.validate_eks_containers(&mutated_doc)?;
                        return Ok(());
                    }
                    if let Some(rr) = mutated_doc
                        .pointer("/containerOverrides/resourceRequirements")
                        .or_else(|| mutated_doc.pointer("/containerProperties/resourceRequirements"))
                    {
                        self.validate_resource_reqs(&mutated_doc, &pt, min_linux, rr)?;
                    }
                    if let Some(ranges) = mutated_doc.pointer("/nodeOverrides/nodePropertyOverrides").and_then(Value::as_array) {
                        for nr in ranges {
                            let ml = min_linux_memory_mib(nr.get("containerOverrides"));
                            if let Some(rr) = nr.pointer("/containerOverrides/resourceRequirements") {
                                self.validate_resource_reqs(&mutated_doc, &pt, ml, rr)?;
                            }
                        }
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl PlatformModel for AwsBatchAdapter {
    fn reference(&self, unit: &Unit) -> PlatformRef {
        if extra_str(&unit.seed.manifest.extra, "job_kind").is_some() {
            return SageMakerAdapter::new(SageMakerSettings::default()).reference(unit);
        }
        let same_size = extra_u64(&unit.seed.manifest.extra, "same_size_retries").unwrap_or(0) as u32;
        let walltime_s = extra_u64(&unit.seed.manifest.extra, "walltime_s");
        let mut p = PlatformRef::new("aws-batch");
        p.memory_enforced = true;
        p.retry = PlatformRetry { same_size, ladder: None };
        p.walltime_s = walltime_s;
        p.cpu_window_s = 60;
        p
    }

    async fn state(&self, _tenant: &Tenant, env: &AdapterEnv) -> Result<PlatformState, PluginError> {
        let s = self.effective_settings(env);
        let shapes: Vec<NodeShape> = s
            .ec2_catalog()
            .into_iter()
            .map(|sh| NodeShape {
                name: Some(sh.name.clone()),
                cpu: sh.cpu,
                memory: sh.usable(),
                gpu: sh.gpu,
                price_per_hour: sh.price_for(Some("standard")),
                host_per_gpu: None,
            })
            .collect();
        Ok(PlatformState { shapes, request_model: RequestModel::Free, price: PriceModel::Packed, ..Default::default() })
    }

    fn accelerators(&self) -> &rightsizer_plugin::AcceleratorMap {
        &self.accels
    }
}
