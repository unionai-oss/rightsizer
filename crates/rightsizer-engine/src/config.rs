//! `rightsizer.toml` (ARCHITECTURE.md §5; SPEC §12.1): one [`Config`] shared
//! by every surface (CLI, daemon, webhook, Python).
//!
//! **Search order** (first found wins): `$RIGHTSIZER_CONFIG` (an error if it
//! names a missing file), `./rightsizer.toml`,
//! `$XDG_CONFIG_HOME/rightsizer/config.toml` (XDG default `~/.config`), then
//! `/etc/rightsizer/config.toml`. No file is fine: defaults apply.
//!
//! **Overrides**: any key can be set with `RIGHTSIZER__SECTION__KEY=value`
//! (nested: `RIGHTSIZER__ESTIMATOR__MEMBERS__GBT__PATH`). Segments are
//! lower-cased; values are parsed as TOML literals (`5`, `true`,
//! `["a","b"]`, `"x"`), a bare comma-separated list becomes an array of
//! strings, anything else a string. Keys containing `-` cannot be addressed
//! from the environment.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rightsizer_core::{AcceleratorId, Mode, Penalties, RiskName, RiskProfile};
use serde::{Deserialize, Serialize};

/// Environment variable naming the config file.
pub const CONFIG_ENV: &str = "RIGHTSIZER_CONFIG";
/// Prefix of override variables.
pub const OVERRIDE_PREFIX: &str = "RIGHTSIZER__";

/// Configuration errors (exit code 2, SPEC §12.1).
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// `$RIGHTSIZER_CONFIG` names a file that does not exist.
    #[error("{CONFIG_ENV}={0} does not exist")]
    Missing(PathBuf),
    /// The file could not be read.
    #[error("reading {path}: {source}")]
    Io {
        /// Path.
        path: PathBuf,
        /// Cause.
        source: std::io::Error,
    },
    /// TOML syntax or schema error.
    #[error("{origin}: {message}")]
    Parse {
        /// File path or `"environment"`.
        origin: String,
        /// Message.
        message: String,
    },
    /// A semantically invalid value.
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

/// The whole configuration.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Fail on configuration errors instead of running inert (CI; SPEC §2.3 S1).
    pub strict: bool,
    /// Mode and safety policy.
    pub policy: PolicyConfig,
    /// Risk profile (SPEC §7.3).
    pub risk: RiskConfig,
    /// Decision-rule tunables (SPEC §5.5, §7).
    pub decision: DecisionConfig,
    /// History store (SPEC §8).
    pub history: HistoryConfig,
    /// Estimator chain (SPEC §6).
    pub estimator: EstimatorConfig,
    /// What remote estimators may see (SPEC §11).
    pub privacy: PrivacyConfig,
    /// Breaker thresholds (SPEC §2.3 S5).
    pub breaker: BreakerConfig,
    /// Input metadata reading (SPEC §9).
    pub features: FeaturesConfig,
    /// Kubernetes adapter (kubernetes.md).
    pub k8s: K8sConfig,
    /// Slurm adapter (slurm.md).
    pub slurm: SlurmConfig,
    /// Flyte integration (flyte.md).
    pub flyte: FlyteConfig,
    /// Ray integration (ray.md).
    pub ray: RayConfig,
    /// Google Vertex AI integration (managed-ml.md §1).
    pub vertex: VertexConfig,
    /// Azure Machine Learning integration (managed-ml.md §3).
    pub azureml: AzureMlConfig,
    /// Databricks integration (managed-ml.md §4).
    pub databricks: DatabricksConfig,
    /// AWS SageMaker AI and AWS Batch integration (aws.md).
    pub aws: AwsConfig,
    /// Modal integration (modal.md).
    pub modal: ModalConfig,
    /// SkyPilot launcher integration (launchers.md §1).
    pub skypilot: SkyPilotConfig,
    /// dstack launcher integration (launchers.md §2).
    pub dstack: DstackConfig,
    /// Metaflow orchestrator integration (orchestrators.md §2).
    pub metaflow: MetaflowConfig,
    /// Apache Airflow orchestrator integration (orchestrators.md §3).
    pub airflow: AirflowConfig,
    /// Daemon (`rsz serve`, plugins.md §3).
    pub serve: ServeConfig,
    /// Out-of-process plugins by kind (plugins.md §3.4).
    pub plugins: BTreeMap<String, PluginConfig>,
}

/// `[policy]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PolicyConfig {
    /// Requested mode.
    pub mode: Mode,
    /// Highest mode any surface may use.
    pub max_mode: Mode,
    /// Enforce on units with no prior (SPEC §7.4).
    pub enforce_without_prior: bool,
    /// Allow GPU type changes (SPEC §5.4).
    pub allow_gpu_type_change: bool,
    /// Allowed accelerators when type changes are allowed.
    pub allowed_accelerators: Option<Vec<AcceleratorId>>,
    /// Exploration ε (≤ 0.05; SPEC §7.6).
    pub exploration: f32,
    /// S3(b) measured successes needed.
    pub min_history: u32,
    /// Trust region width, cells.
    pub max_step_down: u32,
    /// Unclassified failures count as caused after this (SPEC §2.3 S5).
    #[serde(with = "humantime_serde")]
    pub classification_window: Duration,
    /// Ladder lease TTL past the failure (SPEC §7.2).
    #[serde(with = "humantime_serde")]
    pub lease_ttl: Duration,
    /// Decision budget, ms (expiry → prior).
    pub budget_ms: u32,
}

impl Default for PolicyConfig {
    fn default() -> Self {
        PolicyConfig {
            mode: Mode::Recommend,
            max_mode: Mode::Enforce,
            enforce_without_prior: false,
            allow_gpu_type_change: false,
            allowed_accelerators: None,
            exploration: 0.0,
            min_history: 3,
            max_step_down: 2,
            classification_window: Duration::from_secs(3600),
            lease_ttl: Duration::from_secs(15 * 60),
            budget_ms: 2000,
        }
    }
}

/// `[risk]`: a named profile, optionally with overridden penalties.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RiskConfig {
    /// Named profile; `None` = per platform (`averse` without ladder or retries).
    pub profile: Option<RiskName>,
    /// Override `oom_penalty`.
    pub oom_penalty: Option<f64>,
    /// Override `delay_penalty`.
    pub delay_penalty: Option<f64>,
    /// Override `neighbour_penalty`.
    pub neighbour_penalty: Option<f64>,
}

impl RiskConfig {
    /// The resolved profile; `None` = choose per platform.
    pub fn profile(&self) -> Option<RiskProfile> {
        let base = self.profile.map(RiskProfile::Named);
        if self.oom_penalty.is_none() && self.delay_penalty.is_none() && self.neighbour_penalty.is_none() {
            return base;
        }
        let p = base.unwrap_or_default().penalties();
        Some(RiskProfile::Custom(Penalties {
            oom_penalty: self.oom_penalty.unwrap_or(p.oom_penalty),
            delay_penalty: self.delay_penalty.unwrap_or(p.delay_penalty),
            neighbour_penalty: self.neighbour_penalty.unwrap_or(p.neighbour_penalty),
        }))
    }
}

/// `[decision]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DecisionConfig {
    /// Grid id.
    pub grid: String,
    /// Headroom on demand + overhead (1.05).
    pub need_headroom: f64,
    /// σ for point estimates (0.35).
    pub point_sigma: f64,
    /// Same-key history records in a context (32).
    pub history_limit: usize,
    /// Distinct decisions computed at once (64); more wait within their budget.
    pub max_concurrent_decisions: usize,
    /// Memo entry lifetime (10 min); outcomes for a key invalidate it sooner.
    #[serde(with = "humantime_serde")]
    pub memo_ttl: Duration,
    /// Memo entries kept (10,000).
    pub memo_capacity: usize,
}

impl Default for DecisionConfig {
    fn default() -> Self {
        DecisionConfig {
            grid: "rs-grid-v1".into(),
            need_headroom: 1.05,
            point_sigma: 0.35,
            history_limit: 32,
            max_concurrent_decisions: 64,
            memo_ttl: Duration::from_secs(600),
            memo_capacity: 10_000,
        }
    }
}

/// History backends.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HistoryBackend {
    /// Object store (default for Flyte, Ray, Slurm and multi-host use).
    ObjectStore,
    /// sqlite (single-user CLI).
    Sqlite,
    /// postgres (webhook / watcher).
    Postgres,
}

/// `[history]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HistoryConfig {
    /// Store URI (`s3://bucket/prefix`, `file:///var/lib/rightsizer`, `sqlite:///…`, `postgres://…`).
    pub uri: Option<String>,
    /// Backend; `None` = inferred from the URI scheme.
    pub backend: Option<HistoryBackend>,
    /// Wire version written (SPEC §13.2).
    pub write_version: u16,
    /// Admit `Unverified` records for floors, anchors and S3(b) (SPEC §8.2).
    pub allow_unverified_for_reductions: bool,
    /// Per-key history cache TTL (SPEC §8.4).
    #[serde(with = "humantime_serde")]
    pub cache_ttl: Duration,
    /// Clusters whose histories are merged (SPEC §8.5).
    pub share: Vec<String>,
    /// This cluster's name (records always carry it).
    pub cluster: Option<String>,
    /// Records kept per key in pointers (64).
    pub keep_last: usize,
    /// Shard retention.
    #[serde(with = "humantime_serde")]
    pub max_age: Duration,
    /// Write buffer bound when the store is unreachable (10k).
    pub buffer: usize,
    /// Treat the store as durable (overrides detection; e.g. a local
    /// `file://` store on a single login node). `None` = detect.
    pub durable: Option<bool>,
    /// Treat the store as shared by every writer (overrides detection; a
    /// local store is shared when one host runs every surface). `None` = detect.
    pub shared: Option<bool>,
    /// The highest trust `Engine::outcome` stores (SPEC §8.2): a record
    /// claiming more is written at this level. `None` = by role: `authenticated`
    /// for client engines, `verified` for operator engines and the engines of
    /// trusted importers (the K8s watcher, `rsz history import slurm`), which
    /// set it explicitly (`EngineBuilder::max_ingest_trust`).
    pub max_ingest_trust: Option<rightsizer_core::Trust>,
    /// Revalidate a cached key's history against the store when its last
    /// check is older than this many seconds (30; 0 = never: only
    /// `cache_ttl` refreshes). A check is one LIST / one indexed query and
    /// never holds a decision past its budget.
    pub revalidate_s: u64,
    /// Object-store options for `s3://`, `gs://`, `az://` stores
    /// (`[history.storage_options]`: credentials, endpoint, region, …; SPEC
    /// §10.3). Integrations pass the options they resolved instead of
    /// exporting environment variables. Redacted when the config is printed
    /// or serialized.
    #[serde(default, skip_serializing_if = "rightsizer_history::factory::StoreOptions::is_empty")]
    pub storage_options: rightsizer_history::factory::StoreOptions,
}

impl Default for HistoryConfig {
    fn default() -> Self {
        HistoryConfig {
            uri: None,
            backend: None,
            write_version: 1,
            allow_unverified_for_reductions: false,
            cache_ttl: Duration::from_secs(600),
            share: Vec::new(),
            cluster: None,
            keep_last: 64,
            max_age: Duration::from_secs(90 * 86_400),
            buffer: 10_000,
            durable: None,
            shared: None,
            max_ingest_trust: None,
            revalidate_s: 30,
            storage_options: Default::default(),
        }
    }
}

impl HistoryConfig {
    /// The backend, explicit or inferred from the URI scheme.
    pub fn resolved_backend(&self) -> Option<HistoryBackend> {
        if let Some(b) = self.backend {
            return Some(b);
        }
        let uri = self.uri.as_deref()?;
        Some(if uri.starts_with("sqlite:") {
            HistoryBackend::Sqlite
        } else if uri.starts_with("postgres:") || uri.starts_with("postgresql:") {
            HistoryBackend::Postgres
        } else {
            HistoryBackend::ObjectStore
        })
    }
}

/// `[estimator]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EstimatorConfig {
    /// Top-down chain; the first non-declining answer wins (SPEC §6.5).
    pub chain: Vec<String>,
    /// Members by name: built-ins configured, remotes, pools, gates.
    pub members: BTreeMap<String, MemberConfig>,
}

impl Default for EstimatorConfig {
    fn default() -> Self {
        EstimatorConfig { chain: vec!["rules-sized".into(), "history-peak".into(), "prior".into()], members: BTreeMap::new() }
    }
}

/// One `[estimator.members.NAME]` table. Which keys apply depends on the member.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemberConfig {
    /// Built-in kind when the name is not one (`"gbt"`, `"remote"`, `"pool"`, `"gate"`).
    pub kind: Option<String>,
    /// Estimator Protocol v1 base URL.
    pub url: Option<String>,
    /// Env var holding a bearer token.
    pub token_env: Option<String>,
    /// File holding a bearer token.
    pub token_file: Option<PathBuf>,
    /// Per-call timeout, ms.
    pub timeout_ms: Option<u64>,
    /// mTLS client certificate (PEM).
    pub client_cert: Option<PathBuf>,
    /// mTLS client key (PEM).
    pub client_key: Option<PathBuf>,
    /// Extra CA certificate (PEM).
    pub ca_cert: Option<PathBuf>,
    /// Cap on the server's `max_batch`.
    pub max_batch: Option<u32>,
    /// Coalescing window, ms (20).
    pub coalesce_ms: Option<u64>,
    /// Largest response body accepted from a remote estimator, bytes (8 MiB).
    pub max_body_bytes: Option<u64>,
    /// Built-in parameter overrides (`RulesSizedParams`, `HistoryPeakParams`).
    pub params: Option<serde_json::Value>,
    /// `rightsizer-trees/1` model file (gbt).
    pub path: Option<PathBuf>,
    /// `rightsizer-novelty/1` companion (gbt).
    pub novelty: Option<PathBuf>,
    /// Pool operator (`"log-linear"`).
    pub op: Option<String>,
    /// Pool / gate members.
    pub members: Option<Vec<String>>,
    /// Pool weights.
    pub weights: Option<Vec<f64>>,
    /// Gate signal source.
    pub signal_from: Option<String>,
    /// Gate threshold (an ECDF value).
    pub threshold: Option<f64>,
    /// Gate: familiar branch.
    pub familiar: Option<String>,
    /// Gate: novel branch.
    pub novel: Option<String>,
    /// Gate: when the signal is missing (`"novel"`).
    pub on_missing_signal: Option<String>,
}

/// `[privacy]` (SPEC §11).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivacyConfig {
    /// Send full source to remote estimators.
    pub send_source: bool,
    /// Extra fields to send (`"columns"`, `"labels:team"`).
    pub send: Vec<String>,
    /// Fields to redact.
    pub redact: Vec<String>,
    /// History records sent.
    pub history_limit: usize,
    /// Env var holding the URI-hash salt.
    pub salt_env: Option<String>,
    /// Labels allowed into contexts.
    pub labels: Vec<String>,
}

impl Default for PrivacyConfig {
    fn default() -> Self {
        PrivacyConfig { send_source: false, send: Vec::new(), redact: Vec::new(), history_limit: 32, salt_env: None, labels: Vec::new() }
    }
}

/// `[breaker]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BreakerConfig {
    /// Shadow fits before a per-workload breaker goes half-open (5).
    pub recovery_shadow_fits: u32,
    /// Breaker / control cache (60 s).
    #[serde(with = "humantime_serde")]
    pub cache_ttl: Duration,
    /// Per-estimator-version rate (0.02).
    pub estimator_rate: f64,
    /// Per-estimator-version minimum decisions (50).
    pub estimator_min: usize,
    /// Fleet fast-burn rate (0.05).
    pub fast_rate: f64,
    /// Fleet fast-burn minimum failures (20).
    pub fast_min_failures: usize,
    /// Fleet slow-burn rate (0.005).
    pub slow_rate: f64,
    /// Fleet slow-burn minimum invocations (200).
    pub slow_min_invocations: usize,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        BreakerConfig {
            recovery_shadow_fits: 5,
            cache_ttl: Duration::from_secs(60),
            estimator_rate: 0.02,
            estimator_min: 50,
            fast_rate: 0.05,
            fast_min_failures: 20,
            slow_rate: 0.005,
            slow_min_invocations: 200,
        }
    }
}

/// `[features]` (SPEC §9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FeaturesConfig {
    /// Per-context read budget, ms (1000).
    pub budget_ms: u32,
    /// Bytes read per input (1 MiB).
    pub max_input_bytes: u64,
    /// Hosts HTTP(S) readers may reach despite private addresses.
    pub allow_hosts: Vec<String>,
    /// Local paths (bare paths and `file://` URIs) input readers may open,
    /// as directory prefixes. Local inputs are read with the reading
    /// process's own credentials, so a server must not open whatever a
    /// submitter names. `None` (default): any path for in-process use (CLI,
    /// Python), none for servers (webhook, daemon). `[]`: none.
    pub local_paths: Option<Vec<std::path::PathBuf>>,
}

impl Default for FeaturesConfig {
    fn default() -> Self {
        FeaturesConfig { budget_ms: 1000, max_input_bytes: 1 << 20, allow_hosts: Vec::new(), local_paths: None }
    }
}

/// `[k8s]` (kubernetes.md).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct K8sConfig {
    /// Cluster name (tenant prefix).
    pub cluster: Option<String>,
    /// Node label carrying the GPU product.
    pub gpu_product_label: String,
    /// Namespaces sized (empty = all not excluded).
    pub namespaces: Vec<String>,
    /// Namespaces never sized.
    pub exclude_namespaces: Vec<String>,
    /// Webhook listen address.
    pub webhook_listen: String,
    /// TLS certificate.
    pub tls_cert: Option<PathBuf>,
    /// TLS key.
    pub tls_key: Option<PathBuf>,
    /// Webhook internal deadline, ms (shorter than the API server's).
    pub webhook_timeout_ms: u32,
    /// HMAC key file for the signed prior annotation.
    pub signing_key_file: Option<PathBuf>,
    /// Prometheus URL for the importer.
    pub prometheus_url: Option<String>,
    /// The webhook's internal per-request deadline, ms (kubernetes.md §3.2:
    /// 1 s, below the apiserver's `timeoutSeconds`). Additive (rightsizer-k8s).
    pub webhook_deadline_ms: u32,
    /// `[k8s.inputs]`: the prefetcher's per-namespace allowlist (kubernetes.md §4.3).
    pub inputs: K8sInputsConfig,
    /// Namespace holding the watcher's leader-election Lease.
    pub lease_namespace: Option<String>,
    /// Extra adapter settings passed through to `rightsizer_k8s::K8sSettings`
    /// (`flyte`, `overhead`, `shapes`, `prices`, `autopilot`, `accelerators`, …).
    pub adapter: toml::Table,
}

/// `[k8s.inputs]`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct K8sInputsConfig {
    /// Namespace (or `"*"`) → URI prefixes whose metadata the prefetcher may read.
    pub allow: BTreeMap<String, Vec<String>>,
}

impl Default for K8sConfig {
    fn default() -> Self {
        K8sConfig {
            cluster: None,
            gpu_product_label: "nvidia.com/gpu.product".into(),
            namespaces: Vec::new(),
            exclude_namespaces: vec!["kube-system".into()],
            webhook_listen: "0.0.0.0:8443".into(),
            tls_cert: None,
            tls_key: None,
            webhook_timeout_ms: 2000,
            signing_key_file: None,
            prometheus_url: None,
            webhook_deadline_ms: 1000,
            inputs: K8sInputsConfig::default(),
            lease_namespace: None,
            adapter: toml::Table::new(),
        }
    }
}

/// `[slurm]` (slurm.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SlurmConfig {
    /// Cluster name (tenant prefix).
    pub cluster: Option<String>,
    /// HMAC token key file.
    pub token_key_file: Option<PathBuf>,
    /// `sacct` binary.
    pub sacct: Option<PathBuf>,
    /// `sbatch` binary.
    pub sbatch: Option<PathBuf>,
    /// Canonical accelerator → gres name (`"A100-80G" = "gpu:a100_80g"`).
    pub gres: BTreeMap<String, String>,
    /// Whether `ConstrainRAMSpace` is on (memory enforced).
    pub constrain_ram_space: Option<bool>,
    /// `squeue` binary (`rsz slurm sbatch --watch`).
    pub squeue: Option<PathBuf>,
    /// `scontrol` binary (inventory refresh).
    pub scontrol: Option<PathBuf>,
    /// `sacctmgr` binary (inventory refresh, associations).
    pub sacctmgr: Option<PathBuf>,
    /// `JobAcctGatherFrequency` task interval, s (default: from `scontrol show config`).
    pub job_acct_gather_frequency: Option<u32>,
    /// Default account when a submission names none and the user has no default association.
    pub default_account: Option<String>,
    /// Slurm version (default: from `scontrol show config`).
    pub version: Option<String>,
    /// Ladder memory factor for `rsz slurm sbatch --watch` (2.0).
    pub ladder_memory_factor: Option<f32>,
    /// Ladder steps for `rsz slurm sbatch --watch` (2).
    pub ladder_max_steps: Option<u32>,
    /// Price per node-hour by partition (`"default"` as fallback).
    pub prices: BTreeMap<String, f64>,
    /// Submitters (user names) whose jobs are already sized (launchers.md §1.4).
    pub presized_submitters: Vec<String>,
    /// Inventory refresh interval (5 min).
    #[serde(with = "humantime_serde::option", skip_serializing_if = "Option::is_none")]
    pub inventory_refresh: Option<Duration>,
    /// Token lifetime, s (600).
    pub token_ttl_s: Option<u64>,
}

/// `[flyte]` (flyte.md).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FlyteConfig {
    /// Flyte endpoint for `flyte.remote` backfill.
    pub endpoint: Option<String>,
    /// Python interpreter for `rsz flyte …` delegation.
    pub python: Option<PathBuf>,
    /// Whether a scalar `memory=` (request only) is memory-enforced by the
    /// backend (flyte.md §4.2, SPEC §16 open question 5). The Flyte v2
    /// devbox sets limit = request, so the default is `true`; set `false`
    /// for deployments whose platform defaults leave the limit unset.
    pub scalar_memory_enforced: bool,
    /// In local mode, record measured peaks (`platform = flyte-local`,
    /// `requested = None`; learning excludes them) (flyte.md §4.5).
    pub observe_local: bool,
    /// Schedulable node shapes for `PlatformState` (flyte.md §6.4). Empty:
    /// increases are clamped to the definition ceiling, or held.
    pub shapes: Vec<rightsizer_core::NodeShape>,
}

impl Default for FlyteConfig {
    fn default() -> Self {
        FlyteConfig { endpoint: None, python: None, scalar_memory_enforced: true, observe_local: false, shapes: Vec::new() }
    }
}

/// `[ray]` (ray.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RayConfig {
    /// Deployment-configured tenant (`"team-a/cluster-1"`).
    pub tenant: Option<String>,
    /// Ray dashboard / state API address.
    pub address: Option<String>,
    /// Python interpreter for `rsz ray …` delegation.
    pub python: Option<PathBuf>,
    /// Schedulable node shapes for `PlatformState` when the cluster has no
    /// autoscaler node types (ray.md §2 "Platform state"). Empty and no
    /// autoscaler: increases are clamped to the definition ceiling, or held.
    pub shapes: Vec<rightsizer_core::NodeShape>,
    /// The operator labelled nodes with `A100-40G` / `A100-80G` accelerator
    /// types (ray.md §2 "Rendering"); otherwise only Ray's automatic
    /// constants are rendered into `accelerator_type`.
    pub labelled_accelerators: bool,
    /// In-task records are written with credentials whose write access is
    /// limited to this tenant's prefix, so they are `Authenticated`
    /// (ray.md §8, SPEC §8.2). The operator asserts it; default `Unverified`.
    pub tenant_scoped_credentials: bool,
}

/// `[vertex]` (managed-ml.md §1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct VertexConfig {
    /// GCP project id (tenant segment 1: `gcp://{project}/{principal}`).
    pub project: Option<String>,
    /// Vertex AI region (e.g. `"us-central1"`).
    pub location: Option<String>,
    /// Default principal (service account / user email) when credentials do not provide one.
    pub principal: Option<String>,
    /// Python interpreter for `rsz vertex …` / `rsz history import vertex` delegation.
    pub python: Option<PathBuf>,
    /// Allowed machine families for cross-family moves (empty = same family only).
    pub families: Vec<String>,
    /// Explicit allow-list of machine types (Org Policy / quota backstop).
    pub allowed_machine_types: Option<Vec<String>>,
    /// Local catalog JSON override.
    pub catalog_path: Option<PathBuf>,
    /// Per-submission decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
    /// Default scheduling strategy (`"STANDARD"`, `"SPOT"`, `"FLEX_START"`).
    pub strategy: Option<String>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<rightsizer_core::Shape>,
}

/// `[azureml]` (managed-ml.md §3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AzureMlConfig {
    /// Azure subscription id (`azure://{subscription}/{workspace}/{principal}`).
    pub subscription: Option<String>,
    /// Azure resource group.
    pub resource_group: Option<String>,
    /// Azure ML workspace name.
    pub workspace: Option<String>,
    /// Default principal when credentials do not provide one.
    pub principal: Option<String>,
    /// Python interpreter for `rsz azureml …` / `rsz history import azureml` delegation.
    pub python: Option<PathBuf>,
    /// Allowed VM families for cross-family moves (empty = same family only).
    pub families: Vec<String>,
    /// Explicit allow-list of instance types (Azure Policy / quota backstop).
    pub allowed_instance_types: Option<Vec<String>>,
    /// Local catalog JSON override.
    pub catalog_path: Option<PathBuf>,
    /// Per-submission decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
    /// Default serverless job tier (`"Standard"`, `"Spot"`).
    pub job_tier: Option<String>,
    /// Additional or overridden catalog shapes (including Kubernetes `InstanceType` CR shapes).
    pub shapes: Vec<rightsizer_core::Shape>,
}

/// `[databricks]` (managed-ml.md §4).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DatabricksConfig {
    /// Databricks workspace identifier (`databricks://{workspace}/{run_as}`).
    pub workspace: Option<String>,
    /// Workspace host URL (e.g. `"https://adb-12345.azuredatabricks.net"`).
    pub host: Option<String>,
    /// Default `run_as` principal when not in the bundle/job.
    pub run_as: Option<String>,
    /// SQL warehouse id used to query `system.compute.*` and `system.lakeflow.*`.
    pub warehouse_id: Option<String>,
    /// Underlying cloud (`"aws"`, `"azure"`, `"gcp"`): selects the default node-type catalog.
    pub cloud: Option<String>,
    /// Python interpreter for `rsz databricks …` / `rsz history import databricks` delegation.
    pub python: Option<PathBuf>,
    /// Allowed node-type families for cross-family moves (empty = same family only).
    pub families: Vec<String>,
    /// Explicit allow-list of node types.
    pub allowed_node_types: Option<Vec<String>>,
    /// Local catalog JSON override.
    pub catalog_path: Option<PathBuf>,
    /// Per-submission decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<rightsizer_core::Shape>,
}

/// `[aws]` (aws.md §9).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AwsConfig {
    /// AWS regions to inspect / size (default: `["us-west-2"]` at runtime).
    pub regions: Vec<String>,
    /// Fallback AWS account id when STS is unavailable offline.
    pub account: Option<String>,
    /// Fallback IAM role name when STS is unavailable offline.
    pub role: Option<String>,
    /// Python interpreter for `rsz aws …` / `rsz history import aws` delegation.
    pub python: Option<PathBuf>,
    /// Per-submission decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
    /// Mirror of the IAM `sagemaker:InstanceTypes` allow-list, if any.
    pub allowed_instance_types: Option<Vec<String>>,
    /// Tagging policy: `"off"` (default) or `"auto"` (after `iam:SimulatePrincipalPolicy`).
    pub tag: Option<String>,
    /// Default AWS Batch compute platform (`"EC2"`, `"FARGATE"`, `"EKS"`).
    pub platform_type: Option<String>,
    /// Local catalog JSON override.
    pub catalog_path: Option<PathBuf>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<rightsizer_core::Shape>,
    /// `[aws.sagemaker]` settings.
    pub sagemaker: AwsSageMakerConfig,
    /// `[aws.audit]` settings.
    pub audit: AwsAuditConfig,
}

/// `[aws.sagemaker]` (aws.md §9).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AwsSageMakerConfig {
    /// CPU families a type may move between (GPU families need `allow_gpu_type_change`).
    pub families: Vec<String>,
}

/// `[aws.audit]` (aws.md §8, §9).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AwsAuditConfig {
    /// Derive tenant identity from CloudTrail `userIdentity` (`Verified` records).
    pub cloudtrail: bool,
}

/// `[modal]` (modal.md).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModalConfig {
    /// Modal workspace name (`modal://{workspace}/{environment}`).
    pub workspace: Option<String>,
    /// Modal environment name.
    pub environment: Option<String>,
    /// Python interpreter for `rsz modal …` / `rsz history import modal` delegation.
    pub python: Option<PathBuf>,
    /// Maximum distinct variant shapes per function per 24 h (4).
    pub max_variants: Option<u32>,
    /// Maximum acceptable importer lag before reductions become recommend-only (30m).
    #[serde(with = "humantime_serde::option", skip_serializing_if = "Option::is_none")]
    pub import_max_lag: Option<Duration>,
    /// Allow CPU/memory changes on functions with a GPU fallback list (default false).
    pub allow_fallback_collapse: bool,
    /// Per-call decision budget, ms.
    pub decide_budget_ms: Option<u32>,
}

/// `[skypilot]` (launchers.md §1).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SkyPilotConfig {
    /// SkyPilot workspace (`sky://{workspace}/{user}`).
    pub workspace: Option<String>,
    /// Fallback SkyPilot user name for offline CLI runs.
    pub user: Option<String>,
    /// Python interpreter for `rsz skypilot …` delegation.
    pub python: Option<PathBuf>,
    /// Per-request decision budget, ms (1000).
    pub decide_budget_ms: Option<u32>,
    /// Backends that have a verified outcome path and may enforce reductions.
    pub enforce_backends: Vec<String>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<rightsizer_core::Shape>,
}

/// `[dstack]` (launchers.md §2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DstackConfig {
    /// dstack server URL.
    pub server_url: Option<String>,
    /// Environment variable holding the dstack API token.
    pub token_env: Option<String>,
    /// dstack project (`dstack://{project}/{user}`).
    pub project: Option<String>,
    /// Fallback dstack user name for offline CLI runs.
    pub user: Option<String>,
    /// Python interpreter for `rsz dstack …` / `rsz history import dstack` delegation.
    pub python: Option<PathBuf>,
    /// Per-request decision budget, ms (1000).
    pub decide_budget_ms: Option<u32>,
    /// Additional or overridden catalog shapes.
    pub shapes: Vec<rightsizer_core::Shape>,
}

/// `[metaflow]` (orchestrators.md §2).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetaflowConfig {
    /// Deployment-configured tenant namespace (`metaflow://{namespace}`).
    pub namespace: Option<String>,
    /// Default compute backend (`"kubernetes"` or `"batch"`).
    pub backend: Option<String>,
    /// Python interpreter for `rsz metaflow …` delegation.
    pub python: Option<PathBuf>,
    /// Per-attempt decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
}

/// `[airflow]` (orchestrators.md §3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AirflowConfig {
    /// Deployment-configured tenant (`airflow://{deployment}`).
    pub deployment: Option<String>,
    /// Python interpreter for `rsz airflow …` delegation.
    pub python: Option<PathBuf>,
    /// Per-pod decision budget, ms (500).
    pub decide_budget_ms: Option<u32>,
}

/// `[serve]` (plugins.md §3).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServeConfig {
    /// Unix socket path.
    pub socket: Option<PathBuf>,
    /// HTTP listen address.
    pub listen: Option<String>,
    /// uid → tenants a caller may act for (`SO_PEERCRED`).
    pub tenants_by_uid: BTreeMap<String, Vec<String>>,
    /// Prometheus metrics listen address.
    pub metrics_listen: Option<String>,
    /// Socket file mode (octal string, default `"0666"`: callers are
    /// authenticated by `SO_PEERCRED`, not by file permissions).
    pub socket_mode: Option<String>,
    /// Also let a uid act for the Slurm accounts it has associations with
    /// (`sacctmgr`, cached 5 min) besides `tenants_by_uid` (default true).
    pub slurm_associations: Option<bool>,
    /// Requests served concurrently per connection (default 64).
    pub max_concurrent_requests: Option<usize>,
    /// Graceful-shutdown grace period for in-flight requests (10 s).
    #[serde(with = "humantime_serde::option", skip_serializing_if = "Option::is_none")]
    pub shutdown_grace: Option<Duration>,
}

/// `[plugins.KIND]` (plugins.md §3.4).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginConfig {
    /// Absolute path (required in server modes).
    pub path: PathBuf,
    /// Pinned SHA-256 of the binary.
    pub sha256: Option<String>,
    /// Extra arguments.
    pub args: Vec<String>,
    /// Extra environment.
    pub env: BTreeMap<String, String>,
    /// Per-request deadline, ms.
    pub deadline_ms: Option<u32>,
    /// Conformance fixtures directory (`rsz plugin check`).
    pub fixtures: Option<PathBuf>,
}

/// The process environment, injectable for tests.
#[derive(Clone, Debug, Default)]
pub struct ConfigEnv {
    /// Environment variables.
    pub vars: BTreeMap<String, String>,
    /// Working directory.
    pub cwd: PathBuf,
    /// System config root (`/etc`).
    pub etc: PathBuf,
}

impl ConfigEnv {
    /// The real process environment.
    pub fn from_process() -> Self {
        ConfigEnv { vars: std::env::vars().collect(), cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")), etc: PathBuf::from("/etc") }
    }

    /// Candidate config paths, in search order.
    pub fn candidates(&self) -> Vec<PathBuf> {
        let mut v = vec![self.cwd.join("rightsizer.toml")];
        let xdg = self
            .vars
            .get("XDG_CONFIG_HOME")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(|| self.vars.get("HOME").filter(|s| !s.is_empty()).map(|h| Path::new(h).join(".config")));
        if let Some(x) = xdg {
            v.push(x.join("rightsizer").join("config.toml"));
        }
        v.push(self.etc.join("rightsizer").join("config.toml"));
        v
    }
}

/// A loaded configuration and where it came from.
#[derive(Clone, Debug, PartialEq)]
pub struct Loaded {
    /// The configuration.
    pub config: Config,
    /// The file read, if any.
    pub source: Option<PathBuf>,
    /// Override variables applied, sorted.
    pub overrides: Vec<String>,
}

/// The config file to read (SPEC §12.1 search order).
pub fn find_config_file(env: &ConfigEnv) -> Result<Option<PathBuf>, ConfigError> {
    if let Some(p) = env.vars.get(CONFIG_ENV).filter(|s| !s.is_empty()) {
        let p = if Path::new(p).is_absolute() { PathBuf::from(p) } else { env.cwd.join(p) };
        return if p.is_file() { Ok(Some(p)) } else { Err(ConfigError::Missing(p)) };
    }
    Ok(env.candidates().into_iter().find(|p| p.is_file()))
}

/// JSON → TOML (`null` has no TOML form: `None`).
fn json_to_toml(v: serde_json::Value) -> Option<toml::Value> {
    Some(match v {
        serde_json::Value::Null => return None,
        serde_json::Value::Bool(b) => toml::Value::Boolean(b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => toml::Value::Integer(i),
            None => toml::Value::Float(n.as_f64()?),
        },
        serde_json::Value::String(s) => toml::Value::String(s),
        serde_json::Value::Array(a) => toml::Value::Array(a.into_iter().map(json_to_toml).collect::<Option<_>>()?),
        serde_json::Value::Object(o) => toml::Value::Table(o.into_iter().map(|(k, v)| json_to_toml(v).map(|v| (k, v))).collect::<Option<_>>()?),
    })
}

/// Parse an override value: a TOML literal, else JSON (objects and arrays,
/// as the Python side parses them), else a bare comma list, else a string.
fn parse_override_value(raw: &str) -> toml::Value {
    let doc = format!("v = {raw}");
    if let Ok(t) = doc.parse::<toml::Table>()
        && let Some(v) = t.get("v")
    {
        return v.clone();
    }
    if let Ok(j) = serde_json::from_str::<serde_json::Value>(raw)
        && let Some(v) = json_to_toml(j)
    {
        return v;
    }
    if raw.contains(',') {
        return toml::Value::Array(raw.split(',').map(|s| toml::Value::String(s.trim().to_string())).filter(|v| v.as_str() != Some("")).collect());
    }
    toml::Value::String(raw.to_string())
}

/// Apply `RIGHTSIZER__A__B=v` overrides to a TOML table; returns the names applied.
pub fn apply_env_overrides(table: &mut toml::Table, vars: &BTreeMap<String, String>) -> Result<Vec<String>, ConfigError> {
    let mut applied = Vec::new();
    for (name, raw) in vars {
        let Some(rest) = name.strip_prefix(OVERRIDE_PREFIX) else { continue };
        let path: Vec<String> = rest.split("__").map(|s| s.to_ascii_lowercase()).collect();
        if path.iter().any(|s| s.is_empty()) {
            return Err(ConfigError::Parse { origin: "environment".into(), message: format!("{name}: empty key segment") });
        }
        let mut cur = &mut *table;
        for seg in &path[..path.len() - 1] {
            let entry = cur.entry(seg.clone()).or_insert_with(|| toml::Value::Table(toml::Table::new()));
            cur = match entry {
                toml::Value::Table(t) => t,
                _ => {
                    return Err(ConfigError::Parse { origin: "environment".into(), message: format!("{name}: {seg} is not a table") });
                }
            };
        }
        cur.insert(path[path.len() - 1].clone(), parse_override_value(raw));
        applied.push(name.clone());
    }
    Ok(applied)
}

impl Config {
    /// Parse a TOML document (no overrides).
    pub fn from_toml_str(s: &str) -> Result<Config, ConfigError> {
        let table: toml::Table = s.parse().map_err(|e: toml::de::Error| ConfigError::Parse { origin: "<string>".into(), message: e.to_string() })?;
        Self::from_table(table, "<string>")
    }

    fn from_table(table: toml::Table, origin: &str) -> Result<Config, ConfigError> {
        let c: Config =
            toml::Value::Table(table).try_into().map_err(|e: toml::de::Error| ConfigError::Parse { origin: origin.into(), message: e.to_string() })?;
        c.validate()?;
        Ok(c)
    }

    /// Load from the process environment (search order + overrides).
    pub fn load() -> Result<Loaded, ConfigError> {
        Self::load_with(&ConfigEnv::from_process())
    }

    /// Load from an explicit environment.
    pub fn load_with(env: &ConfigEnv) -> Result<Loaded, ConfigError> {
        let source = find_config_file(env)?;
        let mut table = match &source {
            Some(p) => {
                let text = std::fs::read_to_string(p).map_err(|e| ConfigError::Io { path: p.clone(), source: e })?;
                text.parse::<toml::Table>().map_err(|e| ConfigError::Parse { origin: p.display().to_string(), message: e.to_string() })?
            }
            None => toml::Table::new(),
        };
        let overrides = apply_env_overrides(&mut table, &env.vars)?;
        let origin = match (&source, overrides.is_empty()) {
            (Some(p), true) => p.display().to_string(),
            (Some(p), false) => format!("{} + environment", p.display()),
            (None, _) => "environment".into(),
        };
        let config = Self::from_table(table, &origin)?;
        Ok(Loaded { config, source, overrides })
    }

    /// Semantic validation (`rsz config validate`).
    pub fn validate(&self) -> Result<(), ConfigError> {
        let bad = |m: String| Err(ConfigError::Invalid(m));
        if !(0.0..=0.05).contains(&self.policy.exploration) {
            return bad(format!("policy.exploration must be in [0, 0.05], got {}", self.policy.exploration));
        }
        if self.policy.min_history == 0 {
            return bad("policy.min_history must be ≥ 1".into());
        }
        if self.decision.need_headroom.is_nan() || self.decision.need_headroom < 1.0 {
            return bad(format!("decision.need_headroom must be ≥ 1, got {}", self.decision.need_headroom));
        }
        if self.decision.point_sigma.is_nan() || self.decision.point_sigma <= 0.0 {
            return bad("decision.point_sigma must be > 0".into());
        }
        if rightsizer_core::Grid::by_id(&self.decision.grid).is_none() {
            return bad(format!("decision.grid: unknown grid {:?}", self.decision.grid));
        }
        for p in [self.risk.oom_penalty, self.risk.delay_penalty, self.risk.neighbour_penalty].into_iter().flatten() {
            if p.is_nan() || p < 0.0 {
                return bad(format!("risk penalties must be ≥ 0, got {p}"));
            }
        }
        if self.estimator.chain.is_empty() {
            return bad("estimator.chain must not be empty".into());
        }
        for (name, m) in &self.estimator.members {
            if let (Some(ms), Some(ws)) = (&m.members, &m.weights)
                && ms.len() != ws.len()
            {
                return bad(format!("estimator.members.{name}: {} members but {} weights", ms.len(), ws.len()));
            }
        }
        if self.history.resolved_backend() == Some(HistoryBackend::Postgres) && self.history.uri.is_none() {
            return bad("history.backend = postgres needs history.uri".into());
        }
        for (kind, p) in &self.plugins {
            if p.path.as_os_str().is_empty() {
                return bad(format!("plugins.{kind}.path is required"));
            }
        }
        if let Some(ref tag) = self.aws.tag
            && !matches!(tag.as_str(), "off" | "auto")
        {
            return bad(format!("aws.tag must be \"off\" or \"auto\", got {tag:?}"));
        }
        Ok(())
    }

    /// Plugins usable in server modes: only absolute paths (plugins.md §3.4).
    pub fn server_plugins(&self) -> impl Iterator<Item = (&String, &PluginConfig)> {
        self.plugins.iter().filter(|(_, p)| p.path.is_absolute())
    }

    /// Render as TOML (`rsz config show`).
    pub fn to_toml(&self) -> String {
        toml::to_string_pretty(self).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(dir: &Path, vars: &[(&str, &str)]) -> ConfigEnv {
        ConfigEnv { vars: vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(), cwd: dir.join("cwd"), etc: dir.join("etc") }
    }

    fn write(p: &Path, s: &str) {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, s).unwrap();
    }

    #[test]
    fn defaults_without_any_file() {
        let d = tempfile::tempdir().unwrap();
        let l = Config::load_with(&env(d.path(), &[])).unwrap();
        assert_eq!(l.source, None);
        assert_eq!(l.config, Config::default());
        assert_eq!(l.config.policy.mode, Mode::Recommend);
        assert_eq!(l.config.estimator.chain, vec!["rules-sized", "history-peak", "prior"]);
        assert_eq!(l.config.history.cache_ttl, Duration::from_secs(600));
    }

    #[test]
    fn search_order() {
        let d = tempfile::tempdir().unwrap();
        let etc = d.path().join("etc/rightsizer/config.toml");
        let xdg = d.path().join("xdg/rightsizer/config.toml");
        let home = d.path().join("home/.config/rightsizer/config.toml");
        let cwd = d.path().join("cwd/rightsizer.toml");
        let explicit = d.path().join("explicit.toml");
        write(&etc, "[policy]\nmin_history = 11\n");
        let e = env(d.path(), &[("HOME", d.path().join("home").to_str().unwrap())]);
        assert_eq!(Config::load_with(&e).unwrap().config.policy.min_history, 11);
        write(&home, "[policy]\nmin_history = 12\n");
        assert_eq!(Config::load_with(&e).unwrap().config.policy.min_history, 12, "XDG default ~/.config");
        write(&xdg, "[policy]\nmin_history = 13\n");
        let e = env(d.path(), &[("HOME", d.path().join("home").to_str().unwrap()), ("XDG_CONFIG_HOME", d.path().join("xdg").to_str().unwrap())]);
        assert_eq!(Config::load_with(&e).unwrap().config.policy.min_history, 13);
        write(&cwd, "[policy]\nmin_history = 14\n");
        assert_eq!(Config::load_with(&e).unwrap().config.policy.min_history, 14);
        write(&explicit, "[policy]\nmin_history = 15\n");
        let mut e2 = e.clone();
        e2.vars.insert(CONFIG_ENV.into(), explicit.to_str().unwrap().into());
        let l = Config::load_with(&e2).unwrap();
        assert_eq!(l.config.policy.min_history, 15);
        assert_eq!(l.source.as_deref(), Some(explicit.as_path()));
        e2.vars.insert(CONFIG_ENV.into(), d.path().join("nope.toml").to_str().unwrap().into());
        assert!(matches!(Config::load_with(&e2), Err(ConfigError::Missing(_))));
    }

    #[test]
    fn env_overrides() {
        let d = tempfile::tempdir().unwrap();
        write(&d.path().join("cwd/rightsizer.toml"), "[policy]\nmode = \"observe\"\n[history]\nuri = \"s3://b/p\"\n");
        let e = env(
            d.path(),
            &[
                ("RIGHTSIZER__POLICY__MODE", "enforce"),
                ("RIGHTSIZER__POLICY__MIN_HISTORY", "5"),
                ("RIGHTSIZER__HISTORY__CACHE_TTL", "5m"),
                ("RIGHTSIZER__HISTORY__SHARE", "a,b"),
                ("RIGHTSIZER__HISTORY__ALLOW_UNVERIFIED_FOR_REDUCTIONS", "true"),
                ("RIGHTSIZER__ESTIMATOR__CHAIN", "[\"gbt\", \"prior\"]"),
                ("RIGHTSIZER__ESTIMATOR__MEMBERS__GBT__PATH", "/models/trees.json"),
                ("RIGHTSIZER__RISK__PROFILE", "averse"),
                ("RIGHTSIZER__STRICT", "true"),
                ("RIGHTSIZER_CONFIG_UNRELATED", "x"),
            ],
        );
        let l = Config::load_with(&e).unwrap();
        let c = &l.config;
        assert_eq!(c.policy.mode, Mode::Enforce);
        assert_eq!(c.policy.min_history, 5);
        assert_eq!(c.history.cache_ttl, Duration::from_secs(300));
        assert_eq!(c.history.share, vec!["a", "b"]);
        assert!(c.history.allow_unverified_for_reductions);
        assert_eq!(c.history.uri.as_deref(), Some("s3://b/p"), "file values survive");
        assert_eq!(c.estimator.chain, vec!["gbt", "prior"]);
        assert_eq!(c.estimator.members["gbt"].path.as_deref(), Some(Path::new("/models/trees.json")));
        assert_eq!(c.risk.profile(), Some(RiskProfile::AVERSE));
        assert!(c.strict);
        assert_eq!(l.overrides.len(), 9);
        // JSON objects (as the Python side writes them), not a comma split.
        assert_eq!(
            parse_override_value(r#"{"m6i.xlarge": 0.192, "g5": 1}"#),
            toml::Value::Table(toml::toml! { "m6i.xlarge" = 0.192
            g5 = 1 })
        );
        assert_eq!(parse_override_value("a, b"), toml::Value::Array(vec!["a".into(), "b".into()]));
    }

    #[test]
    fn errors() {
        assert!(matches!(Config::from_toml_str("[policy]\nmood = \"x\"\n"), Err(ConfigError::Parse { .. })), "unknown keys are errors");
        assert!(matches!(Config::from_toml_str("[policy]\nmode = \"turbo\"\n"), Err(ConfigError::Parse { .. })));
        assert!(matches!(Config::from_toml_str("[policy]\nexploration = 0.5\n"), Err(ConfigError::Invalid(_))));
        assert!(matches!(Config::from_toml_str("[decision]\ngrid = \"nope\"\n"), Err(ConfigError::Invalid(_))));
        assert!(matches!(Config::from_toml_str("[history]\nbackend = \"postgres\"\n"), Err(ConfigError::Invalid(_))));
        assert!(Config::from_toml_str("[estimator.members.pool]\nmembers = [\"a\", \"b\"]\nweights = [1.0]\n").is_err());
        let d = tempfile::tempdir().unwrap();
        let e = env(d.path(), &[("RIGHTSIZER__POLICY__MIN_HISTORY", "lots")]);
        assert!(Config::load_with(&e).is_err());
        let e = env(d.path(), &[("RIGHTSIZER__POLICY____X", "1")]);
        assert!(Config::load_with(&e).is_err());
    }

    #[test]
    fn full_document_round_trips() {
        let doc = r#"
strict = false
[policy]
mode = "enforce"
classification_window = "2h"
allowed_accelerators = ["A100-80G", "H100-80G"]
[risk]
profile = "lean"
oom_penalty = 2.5
[history]
uri = "sqlite:///tmp/rs.db"
[estimator]
chain = ["gate", "rules-sized", "history-peak", "prior"]
[estimator.members.decision]
url = "https://rightsizer-model.internal/v1"
[estimator.members.pool]
op = "log-linear"
members = ["gbt", "decision"]
weights = [0.7, 0.3]
[estimator.members.gate]
signal_from = "gbt"
threshold = 0.95
familiar = "pool"
novel = "rules-sized"
on_missing_signal = "novel"
[plugins.nomad]
path = "/opt/rightsizer/plugins/rsz-plugin-nomad"
sha256 = "9f2c"
[slurm.gres]
"A100-80G" = "gpu:a100_80g"
"#;
        let c = Config::from_toml_str(doc).unwrap();
        assert_eq!(c.policy.classification_window, Duration::from_secs(7200));
        assert_eq!(c.history.resolved_backend(), Some(HistoryBackend::Sqlite));
        assert_eq!(c.risk.profile().unwrap().penalties().oom_penalty, 2.5);
        assert_eq!(c.server_plugins().count(), 1);
        assert_eq!(c.estimator.members["gate"].threshold, Some(0.95));
        let again = Config::from_toml_str(&c.to_toml()).unwrap();
        assert_eq!(again, c);
    }
    #[test]
    fn keys_other_crates_read_are_accepted() {
        // Estimators (mTLS, batching, params), the K8s adapter pass-through
        // and the Slurm adapter keys must not trip `deny_unknown_fields`.
        let c = Config::from_toml_str(
            r#"
[estimator.members.svc]
kind = "remote"
url = "https://est.example"
client_cert = "/etc/rsz/c.pem"
client_key = "/etc/rsz/k.pem"
ca_cert = "/etc/rsz/ca.pem"
max_batch = 32
coalesce_ms = 10
params = { margin = 1.2 }
[k8s.adapter]
cpu_window_s = 30
prices = { "m6i.xlarge" = 0.192 }
[slurm]
presized_submitters = ["launcher"]
default_account = "ml"
squeue = "/usr/bin/squeue"
"#,
        )
        .unwrap();
        let m = &c.estimator.members["svc"];
        assert_eq!((m.max_batch, m.coalesce_ms), (Some(32), Some(10)));
        assert!(m.client_cert.is_some() && m.client_key.is_some() && m.ca_cert.is_some() && m.params.is_some());
        assert_eq!(c.k8s.adapter.get("cpu_window_s").and_then(|v| v.as_integer()), Some(30));
        assert_eq!(c.slurm.presized_submitters, vec!["launcher".to_string()]);
        // Typos are still errors.
        assert!(Config::from_toml_str("[k8s]\nwebhook_listn = \"x\"\n").is_err());
    }

    #[test]
    fn flyte_section_keys() {
        // Scalar memory is enforced by default (the devbox sets limit = request).
        assert!(Config::default().flyte.scalar_memory_enforced);
        let c = Config::from_toml_str(
            r#"
[flyte]
scalar_memory_enforced = false
observe_local = true
shapes = [{ name = "devbox", cpu = 8000, memory = 8589934592, price_per_hour = 0.4 }]
"#,
        )
        .unwrap();
        assert!(!c.flyte.scalar_memory_enforced && c.flyte.observe_local);
        assert_eq!(c.flyte.shapes.len(), 1);
        assert_eq!(c.flyte.shapes[0].memory.0, 8 << 30);
    }

    #[test]
    fn ray_section_keys() {
        let c = Config::from_toml_str(
            r#"
[ray]
tenant = "team-a/cluster-1"
labelled_accelerators = true
tenant_scoped_credentials = true
shapes = [{ name = "cpu-16", cpu = 16000, memory = 68719476736, price_per_hour = 0.8 }]
"#,
        )
        .unwrap();
        assert_eq!(c.ray.tenant.as_deref(), Some("team-a/cluster-1"));
        assert!(c.ray.labelled_accelerators && c.ray.tenant_scoped_credentials);
        assert_eq!(c.ray.shapes[0].memory.0, 64 << 30);
        assert!(!Config::default().ray.tenant_scoped_credentials);
    }

    #[test]
    fn managed_ml_section_keys() {
        let c = Config::from_toml_str(
            r#"
[vertex]
project = "my-gcp-proj"
location = "us-central1"
principal = "trainer@my-gcp-proj.iam.gserviceaccount.com"
families = ["n2-standard", "n2-highmem"]
allowed_machine_types = ["n2-standard-4", "n2-standard-8"]
strategy = "SPOT"

[azureml]
subscription = "sub-123"
resource_group = "ml-rg"
workspace = "ml-ws"
job_tier = "Spot"
allowed_instance_types = ["Standard_NC24ads_A100_v4"]

[databricks]
workspace = "adb-12345"
run_as = "ml-bot"
cloud = "aws"
warehouse_id = "wh-01"
allowed_node_types = ["m5.xlarge", "m5.2xlarge"]
"#,
        )
        .unwrap();
        assert_eq!(c.vertex.project.as_deref(), Some("my-gcp-proj"));
        assert_eq!(c.vertex.strategy.as_deref(), Some("SPOT"));
        assert_eq!(c.vertex.families, vec!["n2-standard", "n2-highmem"]);
        assert_eq!(c.azureml.workspace.as_deref(), Some("ml-ws"));
        assert_eq!(c.azureml.job_tier.as_deref(), Some("Spot"));
        assert_eq!(c.databricks.workspace.as_deref(), Some("adb-12345"));
        assert_eq!(c.databricks.cloud.as_deref(), Some("aws"));
        let again = Config::from_toml_str(&c.to_toml()).unwrap();
        assert_eq!(again, c);
    }

    #[test]
    fn m5_m6_platform_section_keys() {
        let c = Config::from_toml_str(
            r#"
[aws]
regions = ["us-west-2", "us-east-1"]
decide_budget_ms = 500
allowed_instance_types = ["ml.m5.xlarge", "ml.g5.2xlarge"]
tag = "auto"

[aws.sagemaker]
families = ["ml.m5", "ml.c5", "ml.r5"]

[aws.audit]
cloudtrail = true

[modal]
workspace = "acme"
environment = "prod"
max_variants = 4
import_max_lag = "30m"
allow_fallback_collapse = true

[skypilot]
workspace = "ml-workspace"
user = "alice"
decide_budget_ms = 1000
enforce_backends = ["kubernetes", "slurm"]

[dstack]
server_url = "https://dstack.internal"
project = "ml"
user = "bob"
decide_budget_ms = 1000

[metaflow]
namespace = "ml-prod"
backend = "batch"
decide_budget_ms = 500

[airflow]
deployment = "prod-eks"
decide_budget_ms = 500
"#,
        )
        .unwrap();
        assert_eq!(c.aws.regions, vec!["us-west-2", "us-east-1"]);
        assert_eq!(c.aws.sagemaker.families, vec!["ml.m5", "ml.c5", "ml.r5"]);
        assert!(c.aws.audit.cloudtrail);
        assert_eq!(c.aws.tag.as_deref(), Some("auto"));
        assert_eq!(c.modal.workspace.as_deref(), Some("acme"));
        assert_eq!(c.modal.import_max_lag, Some(Duration::from_secs(1800)));
        assert!(c.modal.allow_fallback_collapse);
        assert_eq!(c.skypilot.decide_budget_ms, Some(1000));
        assert_eq!(c.skypilot.enforce_backends, vec!["kubernetes", "slurm"]);
        assert_eq!(c.dstack.project.as_deref(), Some("ml"));
        assert_eq!(c.metaflow.namespace.as_deref(), Some("ml-prod"));
        assert_eq!(c.airflow.deployment.as_deref(), Some("prod-eks"));
        let again = Config::from_toml_str(&c.to_toml()).unwrap();
        assert_eq!(again, c);
    }
}
