//! Adapter dispatch for `rsz recommend -p PLATFORM` / `rsz explain -p`,
//! through `rightsizer_plugin::Adapter` (+ `PlatformModel` where the adapter
//! has one). Adapters are compiled in by cargo features (`k8s`, `slurm`).
//!
//! Both built-in adapters pass their `PlatformModel`. Slurm's is built from
//! the `[slurm]` config section only: unlike the daemon (`rsz serve`), the
//! CLI does not refresh the live inventory, so node shapes and association
//! limits are empty unless the config carries them.

use std::collections::BTreeMap;

use rightsizer_core::{PlatformRef, PlatformState};
use rightsizer_engine::{Config, ContextInput, DecideRequest, Policy};
#[allow(unused_imports)]
use rightsizer_plugin::{Adapter, AdapterEnv, Extracted, Native, PlatformModel};

use crate::Fail;

fn media_type(file: &str, platform: &str) -> String {
    match platform {
        "slurm" => "text/x-shellscript".into(),
        _ if file.ends_with(".json") => "application/json".into(),
        _ => "application/yaml".into(),
    }
}

/// Requests per group (a unit without a group is its own group).
#[allow(dead_code)]
async fn units(
    adapter: &dyn Adapter,
    model: Option<&dyn PlatformModel>,
    platform: &str,
    native: Native,
    env: AdapterEnv,
) -> Result<Vec<Vec<DecideRequest>>, Fail> {
    let ex: Extracted = adapter.extract(&native, &env).await.map_err(|e| {
        let msg = format!("{platform} adapter: {e}");
        if matches!(e, rightsizer_plugin::PluginError::InvalidNative(_)) { Fail::parse(msg) } else { Fail::other(msg) }
    })?;
    if let Some(skip) = &ex.skip {
        eprintln!("rsz: {platform}: submission skipped: {}", serde_json::to_string(skip).unwrap_or_default());
        return Ok(vec![]);
    }
    let state = match model {
        Some(m) => m.state(&ex.tenant, &env).await.unwrap_or_else(|e| {
            eprintln!("rsz: {platform}: platform state unavailable ({e}); using defaults");
            PlatformState::default()
        }),
        None => PlatformState::default(),
    };
    let mut groups: BTreeMap<String, Vec<DecideRequest>> = BTreeMap::new();
    for (i, u) in ex.units.into_iter().enumerate() {
        // The unit's full key when the adapter set one (Flyte task pods), else `{kind}://{tenant}/{suffix}`.
        let key = u.workload_key(platform, &ex.tenant).map_err(Fail::parse)?;
        let pref = model.map(|m| m.reference(&u)).unwrap_or_else(|| PlatformRef::new(platform));
        let g = u.group.as_ref().map(|g| format!("g:{}", g.0)).unwrap_or_else(|| format!("u:{i}"));
        groups.entry(g).or_default().push(DecideRequest {
            context: ContextInput::Seed { key, unit: u.id, group: u.group, seed: u.seed, prior: u.prior, platform: pref },
            constraints: u.constraints,
            state: state.clone(),
            policy: Policy::default(),
            budget_ms: None,
            dry_run: false,
        });
    }
    Ok(groups.into_values().collect())
}

/// Requests per group with a per-unit `PlatformState` builder (used by managed ML
/// adapters so e.g. KFP v2 pipelines use inexact `Snap` while CustomJobs use per-unit
/// filtered `Catalog`).
#[cfg(feature = "managed")]
async fn units_with_state<A, F>(adapter: &A, state_for: F, platform: &str, native: Native, env: &AdapterEnv) -> Result<Vec<Vec<DecideRequest>>, Fail>
where
    A: Adapter + PlatformModel,
    F: Fn(&rightsizer_plugin::Unit) -> PlatformState,
{
    let ex: Extracted = adapter.extract(&native, env).await.map_err(|e| {
        let msg = format!("{platform} adapter: {e}");
        if matches!(e, rightsizer_plugin::PluginError::InvalidNative(_)) { Fail::parse(msg) } else { Fail::other(msg) }
    })?;
    if let Some(skip) = &ex.skip {
        eprintln!("rsz: {platform}: submission skipped: {}", serde_json::to_string(skip).unwrap_or_default());
        return Ok(vec![]);
    }
    let mut groups: BTreeMap<String, Vec<DecideRequest>> = BTreeMap::new();
    for (i, u) in ex.units.into_iter().enumerate() {
        let key = u.workload_key(adapter.kind(), &ex.tenant).map_err(Fail::parse)?;
        let pref = adapter.reference(&u);
        let state = state_for(&u);
        let g = u.group.as_ref().map(|g| format!("g:{}", g.0)).unwrap_or_else(|| format!("u:{i}"));
        groups.entry(g).or_default().push(DecideRequest {
            context: ContextInput::Seed { key, unit: u.id, group: u.group, seed: u.seed, prior: u.prior, platform: pref },
            constraints: u.constraints,
            state,
            policy: Policy::default(),
            budget_ms: None,
            dry_run: false,
        });
    }
    Ok(groups.into_values().collect())
}

/// Extract decision requests from a native submission.
#[allow(unused_variables)]
pub async fn extract(platform: &str, file: &str, bytes: Vec<u8>, cfg: &Config) -> Result<Vec<Vec<DecideRequest>>, Fail> {
    let native = Native::Document { media_type: media_type(file, platform), bytes };
    match platform {
        #[cfg(feature = "k8s")]
        "k8s" | "kubernetes" => {
            let env = AdapterEnv {
                cluster: cfg.k8s.cluster.clone(),
                // `[k8s]` plus `[k8s.adapter]` pass-through (flyte, overhead, shapes, …).
                settings: rightsizer_k8s::runtime::settings_map(&cfg.k8s),
                ..Default::default()
            };
            let a = rightsizer_k8s::K8sAdapter::new(Default::default());
            units(&a, Some(&a), "k8s", native, env).await
        }
        #[cfg(feature = "slurm")]
        "slurm" => {
            let settings = serde_json::to_value(&cfg.slurm).ok().and_then(|v| v.as_object().cloned()).unwrap_or_default();
            let env = AdapterEnv { cluster: cfg.slurm.cluster.clone(), settings, ..Default::default() };
            // Same pairing as the daemon (`rightsizer_slurm::service`): adapter + platform model over one settings value.
            let s = rightsizer_slurm::SlurmSettings::from_env(&env);
            let a = rightsizer_slurm::SlurmAdapter::new(s.clone());
            let m = rightsizer_slurm::SlurmPlatform::new(s);
            units(&a, Some(&m), "slurm", native, env).await
        }
        #[cfg(feature = "managed")]
        "vertex" | "vertexai" | "gcp" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::Vertex);
            let a = rightsizer_managed::VertexAdapter::new(rightsizer_managed::VertexSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "vertex", native, &env).await
        }
        #[cfg(feature = "managed")]
        "azureml" | "azure" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::AzureMl);
            let a = rightsizer_managed::AzureMlAdapter::new(rightsizer_managed::AzureMlSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "azureml", native, &env).await
        }
        #[cfg(feature = "managed")]
        "databricks" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::Databricks);
            let a = rightsizer_managed::DatabricksAdapter::new(rightsizer_managed::DatabricksSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "databricks", native, &env).await
        }
        #[cfg(feature = "managed")]
        "aws" | "sagemaker" | "aws-sagemaker" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::Aws);
            let a = rightsizer_managed::SageMakerAdapter::new(rightsizer_managed::SageMakerSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "sagemaker", native, &env).await
        }
        #[cfg(feature = "managed")]
        "aws-batch" | "batch" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::AwsBatch);
            let a = rightsizer_managed::AwsBatchAdapter::new(rightsizer_managed::AwsBatchSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "aws-batch", native, &env).await
        }
        #[cfg(feature = "managed")]
        "skypilot" | "sky" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::SkyPilot);
            let a = rightsizer_managed::SkyPilotAdapter::new(rightsizer_managed::SkyPilotSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "skypilot", native, &env).await
        }
        #[cfg(feature = "managed")]
        "dstack" => {
            let env = crate::managed::adapter_env(cfg, crate::managed::ManagedPlatform::Dstack);
            let a = rightsizer_managed::DstackAdapter::new(rightsizer_managed::DstackSettings::from_env(&env));
            units_with_state(&a, |u| a.state_for_unit(u, &env), "dstack", native, &env).await
        }
        other => Err(Fail::parse(format!("no adapter for platform {other:?} in this build (compiled in: {})", compiled().join(", ")))),
    }
}

fn compiled() -> Vec<&'static str> {
    #[allow(unused_mut)]
    let mut v = vec!["json"];
    #[cfg(feature = "k8s")]
    v.push("k8s");
    #[cfg(feature = "slurm")]
    v.push("slurm");
    #[cfg(feature = "managed")]
    v.extend(["vertex", "azureml", "databricks", "sagemaker", "aws-batch", "skypilot", "dstack"]);
    v
}
