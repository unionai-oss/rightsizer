//! Managed ML platforms: Google Vertex AI, Azure Machine Learning and Databricks
//! (managed-ml.md).
//!
//! - Pure-Rust `rsz apply -p <vertex|azureml|databricks>` (feature `managed`):
//!   extract → decide → render → validate, applying increases only unless
//!   `--reconcile` is passed (deploy-time safety, managed-ml.md §1.2, §4).
//! - `rsz audit <platform> [--since 30d] [--format text|json|html] [--from-jsonl FILE]`:
//!   read-only waste & risk replay report over the platform's history (SPEC §12.3).
//! - `rsz <vertex|azureml|databricks> …` and `rsz history import <platform> …`:
//!   delegated to `python -m rightsizer.<platform>.cli`, mirroring `flyte.rs` and `ray.rs`.

use std::path::{Path, PathBuf};
use std::process::Command;

use rightsizer_core::{Mode, RunRecord};
use rightsizer_engine::store::Role;
use rightsizer_engine::{Config, ContextInput, DecideRequest, Policy, ReplayOptions};
#[cfg(feature = "managed")]
use rightsizer_managed::{
    AwsBatchAdapter, AwsBatchSettings, AzureMlAdapter, AzureMlSettings, DatabricksAdapter, DatabricksSettings, DstackAdapter, DstackSettings, SageMakerAdapter,
    SageMakerSettings, SkyPilotAdapter, SkyPilotSettings, VertexAdapter, VertexSettings,
};
#[cfg(feature = "managed")]
use rightsizer_plugin::{Adapter, AdapterEnv, Native, Patch, PlatformModel};

use crate::{Fail, Format, ReportFormat, Res};

/// Managed / Python-integrated platform canonical name.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ManagedPlatform {
    Vertex,
    AzureMl,
    Databricks,
    Aws,
    AwsBatch,
    Modal,
    SkyPilot,
    Dstack,
    Metaflow,
    Airflow,
}

impl ManagedPlatform {
    /// Parse a CLI platform name or alias.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "vertex" | "vertexai" | "gcp" => Some(Self::Vertex),
            "azureml" | "azure" => Some(Self::AzureMl),
            "databricks" => Some(Self::Databricks),
            "aws" | "sagemaker" | "aws-sagemaker" => Some(Self::Aws),
            "aws-batch" | "batch" => Some(Self::AwsBatch),
            "modal" => Some(Self::Modal),
            "skypilot" | "sky" => Some(Self::SkyPilot),
            "dstack" => Some(Self::Dstack),
            "metaflow" => Some(Self::Metaflow),
            "airflow" => Some(Self::Airflow),
            _ => None,
        }
    }

    /// Whether this platform has a pure-Rust document `Adapter` for `rsz recommend|explain|apply -p`.
    pub fn has_rust_adapter(self) -> bool {
        matches!(self, Self::Vertex | Self::AzureMl | Self::Databricks | Self::Aws | Self::AwsBatch | Self::SkyPilot | Self::Dstack)
    }

    /// Python submodule name under `rightsizer.<module>.cli`.
    pub fn py_module(self) -> &'static str {
        match self {
            Self::Vertex => "vertex",
            Self::AzureMl => "azureml",
            Self::Databricks => "databricks",
            Self::Aws | Self::AwsBatch => "aws",
            Self::Modal => "modal",
            Self::SkyPilot => "skypilot",
            Self::Dstack => "dstack",
            Self::Metaflow => "metaflow",
            Self::Airflow => "airflow",
        }
    }

    /// Canonical platform label for JSON reports.
    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::AwsBatch => "aws-batch",
            other => other.py_module(),
        }
    }

    /// Pip extra name for install hints.
    pub fn py_extra(self) -> &'static str {
        self.py_module()
    }

    /// WorkloadKey platform scheme.
    pub fn key_platform(self) -> &'static str {
        match self {
            Self::Vertex => "gcp",
            Self::AzureMl => "azure",
            Self::Databricks => "databricks",
            Self::Aws | Self::AwsBatch => "aws",
            Self::Modal => "modal",
            Self::SkyPilot => "sky",
            Self::Dstack => "dstack",
            Self::Metaflow => "metaflow",
            Self::Airflow => "airflow",
        }
    }

    /// Configured interpreter override, if any.
    pub fn configured_python(self, cfg: &Config) -> Option<&Path> {
        match self {
            Self::Vertex => cfg.vertex.python.as_deref(),
            Self::AzureMl => cfg.azureml.python.as_deref(),
            Self::Databricks => cfg.databricks.python.as_deref(),
            Self::Aws | Self::AwsBatch => cfg.aws.python.as_deref(),
            Self::Modal => cfg.modal.python.as_deref(),
            Self::SkyPilot => cfg.skypilot.python.as_deref(),
            Self::Dstack => cfg.dstack.python.as_deref(),
            Self::Metaflow => cfg.metaflow.python.as_deref(),
            Self::Airflow => cfg.airflow.python.as_deref(),
        }
    }

    /// Short integration tier summary printed in audit headers.
    pub fn tier_note(self) -> &'static str {
        match self {
            Self::Vertex => {
                "Vertex AI (CustomJobs: A/R/E via Catalog; KFP v2: A/R via inexact Snap; Batch: A/R; Cloud Monitoring 60s -> fast path: python -m rightsizer.run)"
            }
            Self::AzureMl => {
                "Azure ML (Command/Pipeline/Parallel/K8s: A/R/E via Catalog; Azure Monitor 60s CPU memory conflicting-bounds -> fast path: python -m rightsizer.run)"
            }
            Self::Databricks => {
                "Databricks (Single-node & GPU job clusters: A/R/E via Catalog + cluster policies; Multi-node Spark: advisories only; Serverless: skipped unless serverless GPU)"
            }
            Self::Aws => {
                "AWS SageMaker AI (Training/Processing/Transform/Pipelines: A/R/E via botocore hook + Catalog; CloudWatch 60s -> fast path: python -m rightsizer.run; caller ladder via rs.aws.sagemaker.run)"
            }
            Self::AwsBatch => {
                "AWS Batch (EC2: Free+Packed; Fargate: Combos+Linear; EKS: 0.25 vCPU step; SubmitJob/SubmitServiceJob botocore hook; caller ladder via rsz aws batch submit --wait)"
            }
            Self::Modal => {
                "Modal (Serverless Functions & Classes: rs.modal.sized proxy via with_options; UsageFloor pricing; coarse grid + max_variants cap; @rs.modal.measure in-container sampler)"
            }
            Self::SkyPilot => {
                "SkyPilot (AdminPolicy: rightsizer.skypilot.Policy; Snap over cloud catalog; Kubernetes/Slurm/cloud outcome paths; client-side recommend-only)"
            }
            Self::Dstack => {
                "dstack (ApplyPolicy server plugin via dstack.plugins entry point; range-min mutation clamped to user max; native working_set_bytes importer)"
            }
            Self::Metaflow => {
                "Metaflow (@rightsize via metaflow-rightsizer extension; Kubernetes/Batch/Argo/Step Functions; snapshot-and-restore per attempt; in-task sampler)"
            }
            Self::Airflow => {
                "Airflow (pod_mutation_hook for KPO/KubernetesExecutor; worker listener plugin sets AttemptContext for retry ladders; mapped task groups)"
            }
        }
    }
}

/// Whether `rsz <name>` delegates to a managed / Python platform CLI.
pub fn handles(args: &[String]) -> bool {
    args.first().and_then(|s| ManagedPlatform::parse(s)).is_some()
}

/// Interpreter resolved for a managed platform (`[<platform>].python`, else `$RIGHTSIZER_PYTHON`, else `python3`).
pub fn python(cfg: &Config, p: ManagedPlatform) -> PathBuf {
    if let Some(path) = p.configured_python(cfg) {
        return path.to_path_buf();
    }
    match std::env::var_os("RIGHTSIZER_PYTHON") {
        Some(path) if !path.is_empty() => PathBuf::from(path),
        _ => PathBuf::from("python3"),
    }
}

/// Check, without importing cloud SDKs or rightsizer, that `rightsizer.<mod>.cli` exists.
pub fn available(py: &Path, p: ManagedPlatform) -> bool {
    let module = p.py_module();
    let probe = format!(
        "import importlib.util as u, os, sys\n\
         s = u.find_spec('rightsizer')\n\
         ok = bool(s and s.submodule_search_locations)\n\
         ok = ok and any(os.path.exists(os.path.join(p, '{module}', 'cli.py')) for p in s.submodule_search_locations)\n\
         sys.exit(0 if ok else 3)\n"
    );
    Command::new(py).args(["-c", &probe]).output().map(|o| o.status.success()).unwrap_or(false)
}

fn command(cfg: &Config, p: ManagedPlatform, config_path: Option<&Path>, store: Option<&str>) -> Result<(Command, PathBuf), Fail> {
    let py = python(cfg, p);
    if !available(&py, p) {
        let extra = p.py_extra();
        return Err(Fail {
            code: 2,
            msg: format!(
                "rsz {extra} needs the Python package with its extra: pip install 'rightsizer[{extra}]' \
                 (or set [{extra}] python / RIGHTSIZER_PYTHON to an interpreter that has it; interpreter: {})",
                py.display()
            ),
        });
    }
    let mut cmd = Command::new(&py);
    cmd.args(["-m", &format!("rightsizer.{}.cli", p.py_module())]);
    if let Some(path) = config_path {
        cmd.env(rightsizer_engine::config::CONFIG_ENV, path);
    }
    if let Some(s) = store {
        cmd.env("RIGHTSIZER__HISTORY__URI", s);
    }
    Ok((cmd, py))
}

/// Delegate `rsz <platform> ARGS…`.
pub fn platform(cfg: &Config, config_path: Option<&Path>, store: Option<&str>, args: Vec<String>) -> Res {
    let raw_cmd = args.first().map(String::as_str).unwrap_or("");
    let p = ManagedPlatform::parse(raw_cmd).ok_or_else(|| Fail::parse("unknown managed platform"))?;
    let (mut cmd, py) = command(cfg, p, config_path, store)?;
    let rest = &args[1..];
    let has_service_flag = rest.iter().any(|a| a == "--service" || a.starts_with("--service="));
    match raw_cmd {
        "aws-batch" | "batch" => match rest.first().map(String::as_str) {
            Some("submit") => {
                cmd.arg("batch");
                cmd.args(rest);
            }
            Some(sub @ ("catalog" | "import")) if !has_service_flag => {
                cmd.arg(sub);
                cmd.args(["--service", "batch"]);
                cmd.args(&rest[1..]);
            }
            _ => {
                cmd.args(rest);
            }
        },
        "sagemaker" | "aws-sagemaker" => match rest.first().map(String::as_str) {
            Some(sub @ ("catalog" | "import")) if !has_service_flag => {
                cmd.arg(sub);
                cmd.args(["--service", "sagemaker"]);
                cmd.args(&rest[1..]);
            }
            _ => {
                cmd.args(rest);
            }
        },
        _ => {
            cmd.args(rest);
        }
    }
    exec(cmd, &py, p)
}

/// Delegate `rsz history import <platform> ARGS…` → `… cli import ARGS`.
pub fn import(cfg: &Config, config_path: Option<&Path>, source: &str, args: Vec<String>) -> Res {
    let p = ManagedPlatform::parse(source).ok_or_else(|| Fail::parse(format!("unknown managed platform {source:?}")))?;
    let (mut cmd, py) = command(cfg, p, config_path, cfg.history.uri.as_deref())?;
    cmd.arg("import");
    let has_service_flag = args.iter().any(|a| a == "--service" || a.starts_with("--service="));
    if !has_service_flag {
        match source {
            "sagemaker" | "aws-sagemaker" => {
                cmd.args(["--service", "sagemaker"]);
            }
            "aws-batch" | "batch" => {
                cmd.args(["--service", "batch"]);
            }
            _ => {}
        }
    }
    cmd.args(&args);
    exec(cmd, &py, p)
}

#[cfg(unix)]
fn exec(mut cmd: Command, py: &Path, _p: ManagedPlatform) -> Res {
    use std::os::unix::process::CommandExt as _;
    let err = cmd.exec();
    Err(Fail::other(format!("cannot run {}: {err}", py.display())))
}

#[cfg(not(unix))]
fn exec(mut cmd: Command, py: &Path, p: ManagedPlatform) -> Res {
    let st = cmd.status().map_err(|e| Fail::other(format!("cannot run {}: {e}", py.display())))?;
    match st.code() {
        Some(0) => Ok(()),
        Some(c) => Err(Fail { code: c.clamp(1, 255) as u8, msg: format!("rightsizer.{}.cli exited with {c}", p.py_module()) }),
        None => Err(Fail::other(format!("rightsizer.{}.cli was terminated by a signal", p.py_module()))),
    }
}

/// Build an `AdapterEnv` from the platform's config section.
#[cfg(feature = "managed")]
pub fn adapter_env(cfg: &Config, p: ManagedPlatform) -> AdapterEnv {
    let val = match p {
        ManagedPlatform::Vertex => serde_json::to_value(&cfg.vertex),
        ManagedPlatform::AzureMl => serde_json::to_value(&cfg.azureml),
        ManagedPlatform::Databricks => serde_json::to_value(&cfg.databricks),
        ManagedPlatform::Aws | ManagedPlatform::AwsBatch => serde_json::to_value(&cfg.aws),
        ManagedPlatform::Modal => serde_json::to_value(&cfg.modal),
        ManagedPlatform::SkyPilot => serde_json::to_value(&cfg.skypilot),
        ManagedPlatform::Dstack => serde_json::to_value(&cfg.dstack),
        ManagedPlatform::Metaflow => serde_json::to_value(&cfg.metaflow),
        ManagedPlatform::Airflow => serde_json::to_value(&cfg.airflow),
    };
    let settings = val.ok().and_then(|v| v.as_object().cloned()).unwrap_or_default();
    let cluster = match p {
        ManagedPlatform::Vertex => cfg.vertex.project.clone(),
        ManagedPlatform::AzureMl => cfg.azureml.workspace.clone(),
        ManagedPlatform::Databricks => cfg.databricks.workspace.clone(),
        ManagedPlatform::Aws | ManagedPlatform::AwsBatch => cfg.aws.account.clone(),
        ManagedPlatform::Modal => cfg.modal.workspace.clone(),
        ManagedPlatform::SkyPilot => cfg.skypilot.workspace.clone(),
        ManagedPlatform::Dstack => cfg.dstack.project.clone(),
        ManagedPlatform::Metaflow => cfg.metaflow.namespace.clone(),
        ManagedPlatform::Airflow => cfg.airflow.deployment.clone(),
    };
    let principal = match p {
        ManagedPlatform::Vertex => cfg.vertex.principal.clone(),
        ManagedPlatform::AzureMl => cfg.azureml.principal.clone(),
        ManagedPlatform::Databricks => cfg.databricks.run_as.clone(),
        ManagedPlatform::Aws | ManagedPlatform::AwsBatch => cfg.aws.role.clone(),
        ManagedPlatform::Modal => cfg.modal.environment.clone(),
        ManagedPlatform::SkyPilot => cfg.skypilot.user.clone(),
        ManagedPlatform::Dstack => cfg.dstack.user.clone(),
        ManagedPlatform::Metaflow => None,
        ManagedPlatform::Airflow => None,
    };
    AdapterEnv { cluster, principal, settings, ..Default::default() }
}

/// Pure-Rust `rsz apply -p <platform> FILE [-f OUT] [--diff] [--reconcile]`.
#[cfg(feature = "managed")]
pub async fn apply(cfg: &Config, platform_name: &str, file: &str, out_path: Option<PathBuf>, diff: bool, reconcile: bool, out: Format) -> Res {
    let p = ManagedPlatform::parse(platform_name).ok_or_else(|| Fail::parse(format!("apply -p {platform_name:?}: unsupported platform")))?;
    if !p.has_rust_adapter() {
        return Err(Fail::parse(format!("apply -p {platform_name:?} is not a manifest-rewrite platform; use `rsz {}` or the Python SDK", p.py_module())));
    }
    let bytes = crate::read_input(file)?;
    let text = String::from_utf8(bytes.clone()).map_err(|e| Fail::parse(e.to_string()))?;
    let media_type = if file.ends_with(".json") { "application/json" } else { "application/yaml" }.into();
    let native = Native::Document { media_type, bytes };
    let env = adapter_env(cfg, p);

    let eng = crate::engine(cfg, Role::Client).await?;
    let policy = Policy { mode: Some(Mode::Enforce), ..Default::default() };

    let (patch, summary): (Patch, Vec<serde_json::Value>) = match p {
        ManagedPlatform::Vertex => {
            let a = VertexAdapter::new(VertexSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::AzureMl => {
            let a = AzureMlAdapter::new(AzureMlSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::Databricks => {
            let a = DatabricksAdapter::new(DatabricksSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::Aws => {
            let a = SageMakerAdapter::new(SageMakerSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::AwsBatch => {
            let a = AwsBatchAdapter::new(AwsBatchSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::SkyPilot => {
            let a = SkyPilotAdapter::new(SkyPilotSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::Dstack => {
            let a = DstackAdapter::new(DstackSettings::from_env(&env));
            apply_with_adapter(&a, |u| a.state_for_unit(u, &env), &native, &env, &eng, policy, reconcile).await?
        }
        ManagedPlatform::Modal | ManagedPlatform::Metaflow | ManagedPlatform::Airflow => unreachable!(),
    };
    eng.flush().await;

    let new_text = match &patch {
        Patch::TextEdits { edits } => rightsizer_plugin::apply_text_edits(&text, edits).map_err(|e| Fail::other(e.to_string()))?,
        _ => text.clone(),
    };

    if out == Format::Json && !diff && out_path.is_none() {
        let payload = serde_json::json!({
            "platform": p.canonical_name(),
            "reconcile": reconcile,
            "changed": new_text != text,
            "units": summary,
            "document": new_text,
        });
        println!("{}", serde_json::to_string_pretty(&payload).unwrap_or_default());
        return Ok(());
    }

    if diff {
        print!("{}", unified_diff(&text, &new_text, file));
    } else if let Some(dest) = out_path {
        std::fs::write(&dest, &new_text).map_err(|e| Fail::other(format!("{}: {e}", dest.display())))?;
    } else {
        print!("{new_text}");
    }
    Ok(())
}

#[cfg(feature = "managed")]
async fn apply_with_adapter<A, F>(
    adapter: &A,
    state_for: F,
    native: &Native,
    env: &AdapterEnv,
    eng: &rightsizer_engine::Engine,
    policy: Policy,
    reconcile: bool,
) -> Result<(Patch, Vec<serde_json::Value>), Fail>
where
    A: Adapter + PlatformModel,
    F: Fn(&rightsizer_plugin::Unit) -> rightsizer_core::PlatformState,
{
    let ex = adapter
        .extract(native, env)
        .await
        .map_err(|e| if matches!(e, rightsizer_plugin::PluginError::InvalidNative(_)) { Fail::parse(e.to_string()) } else { Fail::other(e.to_string()) })?;
    if let Some(skip) = &ex.skip {
        eprintln!("rsz: {}: skipped ({})", adapter.kind(), serde_json::to_string(skip).unwrap_or_default());
        return Ok((Patch::None, vec![]));
    }

    // Group units by `u.group` and decide each group via `decide_group`, matching `adapters.rs` + `main.rs`.
    let mut groups: std::collections::BTreeMap<String, Vec<(usize, DecideRequest)>> = std::collections::BTreeMap::new();
    for (idx, u) in ex.units.iter().enumerate() {
        let key = u.workload_key(adapter.kind(), &ex.tenant).map_err(Fail::parse)?;
        let req = DecideRequest {
            context: ContextInput::Seed {
                key,
                unit: u.id.clone(),
                group: u.group.clone(),
                seed: u.seed.clone(),
                prior: u.prior.clone(),
                platform: adapter.reference(u),
            },
            constraints: u.constraints.clone(),
            state: state_for(u),
            policy: policy.clone(),
            budget_ms: None,
            dry_run: false,
        };
        let gkey = u.group.as_ref().map(|g| format!("g:{}", g.0)).unwrap_or_else(|| format!("u:{idx}"));
        groups.entry(gkey).or_default().push((idx, req));
    }

    let mut decisions_by_idx: Vec<Option<rightsizer_core::Decision>> = vec![None; ex.units.len()];
    for (_, group_items) in groups {
        let (indices, reqs): (Vec<usize>, Vec<DecideRequest>) = group_items.into_iter().unzip();
        let ds = if reqs.len() > 1 { eng.decide_group(reqs).await } else { vec![eng.decide(reqs.into_iter().next().expect("non-empty group")).await] };
        for (idx, d) in indices.into_iter().zip(ds) {
            decisions_by_idx[idx] = Some(d);
        }
    }

    let mut applied_pairs = Vec::new();
    let mut summary = Vec::new();
    for (u, d_opt) in ex.units.iter().zip(decisions_by_idx) {
        let d = d_opt.expect("every unit decided");
        let reduced = rightsizer_managed::is_reduction(&u.prior.spec.requests, &d.applied.requests);
        let apply_change = d.mode == Mode::Enforce && (reconcile || !reduced);
        let status = if apply_change && d.applied != u.prior.spec {
            applied_pairs.push((u.id.clone(), d.applied.clone()));
            "resized"
        } else if d.mode == Mode::Enforce && reduced && !reconcile {
            "held_deploy_time_reduction"
        } else {
            "kept"
        };
        eprintln!("rsz: {} {}: {} (mode={}, shape={})", d.key, u.id, status, d.mode, d.shape.as_deref().unwrap_or("-"));
        summary.push(serde_json::json!({
            "key": d.key.to_string(),
            "unit": u.id.0,
            "mode": d.mode,
            "shape": d.shape,
            "status": status,
        }));
    }

    let patch = adapter.render(native, &applied_pairs).await.map_err(|e| Fail::other(e.to_string()))?;
    adapter.validate(native, &patch, env).await.map_err(|rej| Fail::other(format!("patch rejected ({}): {}", rej.reason, rej.detail.unwrap_or_default())))?;
    Ok((patch, summary))
}

#[cfg(feature = "managed")]
fn unified_diff(a: &str, b: &str, name: &str) -> String {
    let (x, y): (Vec<&str>, Vec<&str>) = (a.lines().collect(), b.lines().collect());
    let (n, m) = (x.len(), y.len());
    let mut l = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            l[i][j] = if x[i] == y[j] { l[i + 1][j + 1] + 1 } else { l[i + 1][j].max(l[i][j + 1]) };
        }
    }
    let mut out = format!("--- a/{name}\n+++ b/{name}\n");
    let (mut i, mut j) = (0, 0);
    while i < n || j < m {
        if i < n && j < m && x[i] == y[j] {
            out.push_str(&format!(" {}\n", x[i]));
            i += 1;
            j += 1;
        } else if j < m && (i == n || l[i][j + 1] >= l[i + 1][j]) {
            out.push_str(&format!("+{}\n", y[j]));
            j += 1;
        } else {
            out.push_str(&format!("-{}\n", x[i]));
            i += 1;
        }
    }
    out
}

/// `rsz audit <platform> [--since 30d] [--format text|json|html] [--from-jsonl FILE]` (SPEC §12.3).
pub async fn audit(cfg: &Config, platform_name: &str, since: &str, format: Option<ReportFormat>, from_jsonl: Option<String>, out: Format) -> Res {
    let window = crate::parse_since(since)?;
    let managed = ManagedPlatform::parse(platform_name);
    let key_platform = managed.map(ManagedPlatform::key_platform).unwrap_or(platform_name);
    let eng = crate::engine(cfg, Role::Client).await?;

    let matches_key = |k: &rightsizer_core::WorkloadKey| -> bool {
        if platform_name == "all" {
            return true;
        }
        if k.platform != key_platform {
            return false;
        }
        match platform_name {
            "sagemaker" | "aws-sagemaker" => !k.suffix.starts_with("batch/"),
            "aws-batch" | "batch" => k.suffix.starts_with("batch/"),
            _ => true,
        }
    };

    let mut records: Vec<RunRecord> = Vec::new();
    if let Some(path) = from_jsonl {
        let text = String::from_utf8(crate::read_input(&path)?).map_err(|e| Fail::parse(e.to_string()))?;
        for (i, line) in text.lines().enumerate().filter(|(_, l)| !l.trim().is_empty()) {
            let r: RunRecord = serde_json::from_str(line).map_err(|e| Fail::parse(format!("{path}:{}: {e}", i + 1)))?;
            if matches_key(&r.key) {
                records.push(r);
            }
        }
    } else {
        let keys = eng.keys().await.map_err(Fail::other)?;
        for k in keys {
            if matches_key(&k) {
                records.extend(eng.store().runs(&k, 100_000).await.map_err(Fail::other)?);
            }
        }
    }

    if records.is_empty() {
        eprintln!(
            "rsz audit {platform_name}: no history records found for platform {key_platform:?}; \
             import history first (`rsz history import {platform_name} --since {since}`) or pass `--from-jsonl FILE`"
        );
    }

    let now = eng.now();
    let opts = ReplayOptions { since: Some(now - chrono::Duration::from_std(window).unwrap_or_default()), per_run: false, ..Default::default() };
    let report = eng.replay(records, &opts).await;
    let title = format!("rsz audit {platform_name}");
    let fmt = format.unwrap_or(match out {
        Format::Json => ReportFormat::Json,
        _ => ReportFormat::Text,
    });
    match (fmt, out) {
        (ReportFormat::Html, _) => print!("{}", rightsizer_engine::report::html(&report, &title)),
        (ReportFormat::Json, _) => {
            let mut v = serde_json::to_value(&report).unwrap_or_default();
            if let Some(obj) = v.as_object_mut() {
                obj.insert("platform".into(), serde_json::Value::String(platform_name.into()));
                if let Some(m) = managed {
                    obj.insert("tier_note".into(), serde_json::Value::String(m.tier_note().into()));
                }
            }
            println!("{}", serde_json::to_string_pretty(&v).unwrap_or_default());
        }
        (ReportFormat::Text, Format::Yaml) => print!("{}", serde_norway::to_string(&report).unwrap_or_default()),
        (ReportFormat::Text, _) => {
            if let Some(m) = managed {
                println!("# {}", m.tier_note());
            }
            print!("{}", rightsizer_engine::report::text(&report));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_managed_platforms_only() {
        assert!(handles(&["vertex".into(), "import".into()]));
        assert!(handles(&["gcp".into()]));
        assert!(handles(&["azureml".into(), "catalog".into()]));
        assert!(handles(&["azure".into()]));
        assert!(handles(&["databricks".into(), "bundle".into()]));
        assert!(handles(&["aws".into(), "import".into()]));
        assert!(handles(&["sagemaker".into()]));
        assert!(handles(&["aws-batch".into()]));
        assert!(handles(&["modal".into(), "import".into()]));
        assert!(handles(&["skypilot".into()]));
        assert!(handles(&["sky".into()]));
        assert!(handles(&["dstack".into()]));
        assert!(handles(&["metaflow".into(), "reconcile".into()]));
        assert!(handles(&["airflow".into(), "check".into()]));
        assert!(!handles(&["flyte".into()]));
        assert!(!handles(&["k8s".into()]));
    }

    #[test]
    fn missing_interpreter_prints_install_hints() {
        let mut cfg = Config::default();
        let fake = PathBuf::from("/nonexistent/python-for-rsz-managed-test");
        cfg.vertex.python = Some(fake.clone());
        cfg.azureml.python = Some(fake.clone());
        cfg.databricks.python = Some(fake.clone());
        cfg.aws.python = Some(fake.clone());
        cfg.modal.python = Some(fake.clone());
        cfg.skypilot.python = Some(fake.clone());
        cfg.dstack.python = Some(fake.clone());
        cfg.metaflow.python = Some(fake.clone());
        cfg.airflow.python = Some(fake);

        let e1 = platform(&cfg, None, None, vec!["vertex".into(), "import".into()]).unwrap_err();
        assert_eq!(e1.code, 2);
        assert!(e1.msg.contains("rightsizer[vertex]"), "{}", e1.msg);

        let e2 = platform(&cfg, None, None, vec!["azureml".into(), "import".into()]).unwrap_err();
        assert_eq!(e2.code, 2);
        assert!(e2.msg.contains("rightsizer[azureml]"), "{}", e2.msg);

        let e3 = import(&cfg, None, "databricks", vec!["--since".into(), "7d".into()]).unwrap_err();
        assert_eq!(e3.code, 2);
        assert!(e3.msg.contains("rightsizer[databricks]"), "{}", e3.msg);

        for (p, extra) in [
            ("aws", "rightsizer[aws]"),
            ("modal", "rightsizer[modal]"),
            ("skypilot", "rightsizer[skypilot]"),
            ("dstack", "rightsizer[dstack]"),
            ("metaflow", "rightsizer[metaflow]"),
            ("airflow", "rightsizer[airflow]"),
        ] {
            let e = platform(&cfg, None, None, vec![p.into(), "status".into()]).unwrap_err();
            assert_eq!(e.code, 2);
            assert!(e.msg.contains(extra), "platform {p}: {}", e.msg);
        }
    }
}
