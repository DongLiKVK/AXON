//! Strict, secret-free TOML configuration for the pure-Rust AXON compute pool.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::io::Write;
use std::net::{IpAddr, Ipv6Addr};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::PoolError;
use crate::http::parse_endpoint_url;

pub use axon_router::{BillingKind, EffortLevel, PoolTier, PrivacyMode, RoutingObjective, RunMode};

pub const POOL_CONFIG_SCHEMA_VERSION: u32 = 1;
pub const HARD_MAX_BEST_OF_N: usize = 3;

const BLOCKED_ENV_EXACT: &[&str] = &["PATH", "DATABASE_URL"];
const BLOCKED_ENV_PREFIXES: &[&str] = &[
    "AWS_",
    "SSH_",
    "DATABASE_",
    "GITHUB_",
    "GH_",
    "NPM_",
    "DOCKER_",
    "STRIPE_",
    "SLACK_",
    "AZURE_",
    "GCP_",
    "KUBE",
    "PG",
    "MYSQL_",
    "REDIS_",
    "MONGO_",
    "PRIVATE_",
    "SESSION_",
    "COOKIE_",
    "JWT_",
    "SIGNING_",
];
const ALLOWED_ENV_PREFIXES: &[&str] = &[
    "AXON_",
    "OPENAI_",
    "OPENROUTER_",
    "DEEPSEEK_",
    "GEMINI_",
    "GOOGLE_",
    "ANTHROPIC_",
    "XAI_",
    "GROK_",
    "LLM_",
];
const ALLOWED_ENV_SUFFIXES: &[&str] = &["_API_KEY", "_TOKEN"];

const CLOUD_METADATA_HOSTS: &[&str] = &[
    "169.254.169.254",
    "metadata.google.internal",
    "metadata.goog",
    "fd00:ec2::254",
];

const SENSITIVE_HEADER_EXACT: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "api-key",
    "x-goog-api-key",
    "x-auth-token",
];

/// Strictly ordered cost tier; higher tiers are never entered implicitly.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CostTier {
    #[default]
    FreePool,
    PaidLow,
    PaidMid,
    PaidHigh,
}

impl CostTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FreePool => "free_pool",
            Self::PaidLow => "paid_low",
            Self::PaidMid => "paid_mid",
            Self::PaidHigh => "paid_high",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "free_pool" | "free" => Some(Self::FreePool),
            "paid_low" => Some(Self::PaidLow),
            "paid_mid" => Some(Self::PaidMid),
            "paid_high" => Some(Self::PaidHigh),
            _ => None,
        }
    }
}

fn default_schema_version() -> u32 {
    POOL_CONFIG_SCHEMA_VERSION
}
fn default_max_global_concurrency() -> usize {
    6
}
fn default_max_cli_concurrency() -> usize {
    6
}
fn default_max_http_writer_turns() -> usize {
    8
}
fn default_cli_account_max_concurrency() -> usize {
    2
}
fn default_max_queue_depth() -> usize {
    32
}
fn default_queue_wait_ms() -> u64 {
    120_000
}
fn default_best_of_n() -> usize {
    1
}
fn default_max_best_of_n() -> usize {
    HARD_MAX_BEST_OF_N
}
fn default_true() -> bool {
    true
}
fn default_endpoint_max_concurrency() -> usize {
    2
}
fn default_endpoint_timeout_ms() -> u64 {
    60_000
}
fn default_isolation() -> String {
    "worktree".to_string()
}
fn default_host_max_cpu_percent() -> u8 {
    90
}
fn default_host_max_memory_percent() -> u8 {
    90
}
fn default_host_min_free_memory_mb() -> u64 {
    1024
}
fn default_host_resume_hysteresis_percent() -> u8 {
    8
}
fn default_host_probe_interval_ms() -> u64 {
    2000
}
fn default_host_writer_ram_mb() -> u64 {
    1024
}
fn default_daily_budget_units() -> u64 {
    1000
}

/// Mission-level routing, privacy, and budget preferences for v4.1 scheduling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MissionConfig {
    pub run_mode: RunMode,
    pub privacy_mode: PrivacyMode,
    pub daily_budget_units: u64,
    pub fast_lane_reserved_slots: Option<usize>,
}

impl Default for MissionConfig {
    fn default() -> Self {
        Self {
            run_mode: RunMode::Auto,
            privacy_mode: PrivacyMode::Standard,
            daily_budget_units: default_daily_budget_units(),
            fast_lane_reserved_slots: None,
        }
    }
}

/// Preferred slot/model hints for planner and reviewer roles.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RolesConfig {
    pub planner_preferred: Vec<String>,
    pub reviewer_preferred: Vec<String>,
}

/// Global scheduling and safety policy for the Rust compute pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolPolicy {
    pub max_cost_tier: CostTier,
    pub default_cost_tier: Option<CostTier>,
    pub routing_objective: RoutingObjective,
    pub allow_paid_race: bool,
    pub default_hedge_after_ms: Option<u64>,
    pub max_global_concurrency: usize,
    pub max_cli_concurrency: usize,
    pub allow_external_writer: bool,
    pub dynamic_cli_model: bool,
    pub cli_allowed_models: Vec<String>,
    pub outbound_secret_policy: axon_security::l0_redact::OutboundSecretPolicy,
    pub default_best_of_n: usize,
    pub max_best_of_n: usize,
    pub max_queue_depth: usize,
    pub queue_wait_ms: u64,
    pub max_http_writer_turns: usize,
    pub max_writer_concurrency: Option<usize>,
    pub host_guard_enabled: bool,
    pub host_max_cpu_percent: u8,
    pub host_max_memory_percent: u8,
    pub host_min_free_memory_mb: u64,
    pub host_resume_hysteresis_percent: u8,
    pub host_probe_interval_ms: u64,
    pub host_writer_ram_mb: u64,
}

impl Default for PoolPolicy {
    fn default() -> Self {
        Self {
            max_cost_tier: CostTier::FreePool,
            default_cost_tier: None,
            routing_objective: RoutingObjective::CostFirst,
            allow_paid_race: false,
            default_hedge_after_ms: None,
            max_global_concurrency: default_max_global_concurrency(),
            max_cli_concurrency: default_max_cli_concurrency(),
            allow_external_writer: false,
            dynamic_cli_model: false,
            cli_allowed_models: Vec::new(),
            outbound_secret_policy: axon_security::l0_redact::OutboundSecretPolicy::Block,
            default_best_of_n: default_best_of_n(),
            max_best_of_n: default_max_best_of_n(),
            max_queue_depth: default_max_queue_depth(),
            queue_wait_ms: default_queue_wait_ms(),
            max_http_writer_turns: default_max_http_writer_turns(),
            max_writer_concurrency: None,
            host_guard_enabled: true,
            host_max_cpu_percent: default_host_max_cpu_percent(),
            host_max_memory_percent: default_host_max_memory_percent(),
            host_min_free_memory_mb: default_host_min_free_memory_mb(),
            host_resume_hysteresis_percent: default_host_resume_hysteresis_percent(),
            host_probe_interval_ms: default_host_probe_interval_ms(),
            host_writer_ram_mb: default_host_writer_ram_mb(),
        }
    }
}

impl PoolPolicy {
    /// Return the default cost tier applied when a caller omits `maxCostTier`,
    /// always clamped to `max_cost_tier`.
    pub fn effective_default_cost_tier(&self) -> CostTier {
        self.default_cost_tier
            .unwrap_or(CostTier::FreePool)
            .min(self.max_cost_tier)
    }

    /// Build the runtime [`crate::host_guard::HostGuardPolicy`] derived from this pool policy.
    pub fn host_guard_policy(&self) -> crate::host_guard::HostGuardPolicy {
        crate::host_guard::HostGuardPolicy {
            enabled: self.host_guard_enabled,
            max_cpu_percent: self.host_max_cpu_percent,
            max_memory_percent: self.host_max_memory_percent,
            min_free_memory_mb: self.host_min_free_memory_mb,
            resume_hysteresis_percent: self.host_resume_hysteresis_percent,
            writer_ram_mb: self.host_writer_ram_mb,
        }
    }
}

/// Configuration for one OpenAI-compatible HTTP/HTTPS endpoint.
///
/// Never stores secret key values — only the allowlisted environment variable name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointConfig {
    pub id: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub family: String,
    pub base_url: String,
    #[serde(default)]
    pub api_key_env: Option<String>,
    pub model: String,
    #[serde(default)]
    pub allowed_models: Vec<String>,
    #[serde(default)]
    pub cost_tier: CostTier,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub rank: i32,
    #[serde(default = "default_endpoint_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "default_endpoint_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub allow_private_network: bool,
    #[serde(default)]
    pub supports_tools: bool,
    #[serde(default)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub pool_tier: Option<PoolTier>,
    #[serde(default)]
    pub billing: Option<BillingKind>,
    #[serde(default)]
    pub effort_tiers: BTreeMap<String, String>,
    #[serde(default)]
    pub is_relay: bool,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
}

impl Default for EndpointConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            display_name: String::new(),
            enabled: default_true(),
            family: String::new(),
            base_url: String::new(),
            api_key_env: None,
            model: String::new(),
            allowed_models: Vec::new(),
            cost_tier: CostTier::default(),
            capabilities: Vec::new(),
            rank: 0,
            max_concurrency: default_endpoint_max_concurrency(),
            timeout_ms: default_endpoint_timeout_ms(),
            allow_private_network: false,
            supports_tools: false,
            max_output_tokens: None,
            headers: BTreeMap::new(),
            pool_tier: None,
            billing: None,
            effort_tiers: BTreeMap::new(),
            is_relay: false,
            stream: false,
            reasoning_effort: None,
        }
    }
}

impl EndpointConfig {
    /// Return true when this endpoint is enabled and advertises tool-calling support for constrained writers.
    pub fn writer_capable(&self) -> bool {
        self.enabled && self.supports_tools
    }

    /// Return the explicit `pool_tier` or derive a compatible tier from legacy `cost_tier`.
    pub fn effective_pool_tier(&self) -> PoolTier {
        self.pool_tier.unwrap_or(match self.cost_tier {
            CostTier::FreePool | CostTier::PaidLow => PoolTier::Workhorse,
            CostTier::PaidMid => PoolTier::Reasoning,
            CostTier::PaidHigh => PoolTier::Apex,
        })
    }

    /// Return the explicit `billing` or derive a compatible billing kind from legacy `cost_tier`.
    pub fn effective_billing(&self) -> BillingKind {
        self.billing.unwrap_or(match self.cost_tier {
            CostTier::FreePool => BillingKind::FreeCredits,
            CostTier::PaidLow | CostTier::PaidMid | CostTier::PaidHigh => BillingKind::Payg,
        })
    }

    /// Return the model family identifier for this endpoint.
    pub fn effective_family(&self) -> &str {
        &self.family
    }

    /// Return sorted `(EffortLevel, model)` entries for this endpoint.
    pub fn effort_tier_entries(&self) -> Vec<(EffortLevel, String)> {
        parse_effort_tier_entries(&self.effort_tiers, &self.model)
    }
}

/// Non-secret metadata for a CLI account slot (wired in Phase 2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliAccountConfig {
    pub account: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub model: String,
    #[serde(default)]
    pub rank: i32,
    #[serde(default = "default_isolation")]
    pub isolation: String,
    #[serde(default = "default_cli_account_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub pool_tier: Option<PoolTier>,
    #[serde(default)]
    pub billing: Option<BillingKind>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub effort_tiers: BTreeMap<String, String>,
}

impl Default for CliAccountConfig {
    fn default() -> Self {
        Self {
            account: String::new(),
            display_name: String::new(),
            enabled: default_true(),
            model: String::new(),
            rank: 0,
            isolation: default_isolation(),
            max_concurrency: default_cli_account_max_concurrency(),
            max_output_tokens: None,
            family: None,
            pool_tier: None,
            billing: None,
            capabilities: Vec::new(),
            effort_tiers: BTreeMap::new(),
        }
    }
}

impl CliAccountConfig {
    /// Return the explicit `pool_tier` or default to `PoolTier::Workhorse`.
    pub fn effective_pool_tier(&self) -> PoolTier {
        self.pool_tier.unwrap_or(PoolTier::Workhorse)
    }

    /// Return the explicit `billing` or default to `BillingKind::FreeCredits`.
    pub fn effective_billing(&self) -> BillingKind {
        self.billing.unwrap_or(BillingKind::FreeCredits)
    }

    /// Return the explicit non-empty `family`, or infer a provider family from `model`.
    pub fn effective_family(&self) -> &str {
        if let Some(family) = self
            .family
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return family;
        }
        let lower = self.model.to_ascii_lowercase();
        if lower.contains("gemini") {
            "gemini"
        } else if lower.contains("claude") {
            "anthropic"
        } else if lower.contains("gpt")
            || lower.contains("codex")
            || lower.contains("o1")
            || lower.contains("o3")
            || lower.contains("o4")
        {
            "openai"
        } else if lower.contains("deepseek") {
            "deepseek"
        } else {
            "cli"
        }
    }

    /// Return sorted `(EffortLevel, model)` entries for this CLI account.
    pub fn effort_tier_entries(&self) -> Vec<(EffortLevel, String)> {
        parse_effort_tier_entries(&self.effort_tiers, &self.model)
    }
}

fn parse_effort_tier_entries(
    effort_tiers: &BTreeMap<String, String>,
    default_model: &str,
) -> Vec<(EffortLevel, String)> {
    if effort_tiers.is_empty() {
        return vec![(EffortLevel::Medium, default_model.to_owned())];
    }
    let mut entries = effort_tiers
        .iter()
        .filter_map(|(k, v)| {
            let effort = EffortLevel::parse(k)?;
            let trimmed = v.trim();
            if trimmed.is_empty() {
                return None;
            }
            Some((effort, trimmed.to_owned()))
        })
        .collect::<Vec<_>>();
    entries.sort_by_key(|(effort, _)| *effort);
    entries
}

/// Root configuration document stored at `~/.axon-rs/pool.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolConfig {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub policy: PoolPolicy,
    #[serde(default)]
    pub mission: MissionConfig,
    #[serde(default)]
    pub roles: RolesConfig,
    #[serde(default)]
    pub endpoints: Vec<EndpointConfig>,
    #[serde(default)]
    pub cli_accounts: Vec<CliAccountConfig>,
    #[serde(default)]
    pub cli_dispatch_script: Option<String>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            schema_version: POOL_CONFIG_SCHEMA_VERSION,
            policy: PoolPolicy::default(),
            mission: MissionConfig::default(),
            roles: RolesConfig::default(),
            endpoints: Vec::new(),
            cli_accounts: Vec::new(),
            cli_dispatch_script: None,
        }
    }
}

impl PoolConfig {
    /// Validate schema version, uniqueness, URL SSRF guards, env allowlist, and header hygiene.
    pub fn validate(&self) -> Result<(), PoolError> {
        if self.schema_version != POOL_CONFIG_SCHEMA_VERSION {
            return Err(PoolError::InvalidConfig(format!(
                "unsupported schema_version {}, expected {POOL_CONFIG_SCHEMA_VERSION}",
                self.schema_version
            )));
        }
        validate_pool_policy(&self.policy)?;

        let mut seen_eps = BTreeSet::new();
        for ep in &self.endpoints {
            let id = ep.id.trim();
            if id.is_empty() || id != ep.id {
                return Err(PoolError::InvalidConfig(
                    "endpoint id must be non-empty without edge whitespace".into(),
                ));
            }
            if !seen_eps.insert(id.to_ascii_lowercase()) {
                return Err(PoolError::InvalidConfig(format!(
                    "duplicate endpoint id `{id}`"
                )));
            }
            if ep.family.trim().is_empty() {
                return Err(PoolError::InvalidConfig(format!(
                    "endpoint `{id}` family must not be empty"
                )));
            }
            if ep.model.trim().is_empty() {
                return Err(PoolError::InvalidConfig(format!(
                    "endpoint `{id}` model must not be empty"
                )));
            }
            if ep.max_concurrency == 0 {
                return Err(PoolError::InvalidConfig(format!(
                    "endpoint `{id}` max_concurrency must be >= 1"
                )));
            }
            if ep.timeout_ms < 50 {
                return Err(PoolError::InvalidConfig(format!(
                    "endpoint `{id}` timeout_ms must be >= 50"
                )));
            }
            if ep.max_output_tokens == Some(0) {
                return Err(PoolError::InvalidConfig(format!(
                    "endpoint `{id}` max_output_tokens must be >= 1"
                )));
            }
            if let Some(ref eff) = ep.reasoning_effort {
                let norm = eff.trim().to_ascii_lowercase();
                if !matches!(
                    norm.as_str(),
                    "none" | "minimal" | "low" | "medium" | "high"
                ) {
                    return Err(PoolError::InvalidConfig(format!(
                        "endpoint `{id}` has invalid reasoning_effort `{eff}`"
                    )));
                }
            }
            validate_endpoint_url(&ep.base_url, ep.allow_private_network)
                .map_err(|msg| PoolError::InvalidConfig(format!("endpoint `{id}`: {msg}")))?;
            if let Some(env_name) = &ep.api_key_env {
                validate_api_key_env_name(env_name)
                    .map_err(|msg| PoolError::InvalidConfig(format!("endpoint `{id}`: {msg}")))?;
            }
            for (k, v) in &ep.headers {
                validate_header(k, v)
                    .map_err(|msg| PoolError::InvalidConfig(format!("endpoint `{id}`: {msg}")))?;
            }
            for (k, v) in &ep.effort_tiers {
                if EffortLevel::parse(k).is_none() {
                    return Err(PoolError::InvalidConfig(format!(
                        "endpoint `{id}` has invalid effort_tiers key `{k}`"
                    )));
                }
                if v.trim().is_empty() {
                    return Err(PoolError::InvalidConfig(format!(
                        "endpoint `{id}` effort_tiers[{k}] model must not be empty"
                    )));
                }
            }
        }

        let mut seen_accounts = BTreeSet::new();
        for acc in &self.cli_accounts {
            let name = acc.account.trim();
            if name.is_empty() || name != acc.account {
                return Err(PoolError::InvalidConfig(
                    "cli account name must be non-empty without edge whitespace".into(),
                ));
            }
            if !seen_accounts.insert(name.to_ascii_lowercase()) {
                return Err(PoolError::InvalidConfig(format!(
                    "duplicate cli account `{name}`"
                )));
            }
            if acc.model.trim().is_empty() {
                return Err(PoolError::InvalidConfig(format!(
                    "cli account `{name}` model must not be empty"
                )));
            }
            if acc.max_concurrency == 0 {
                return Err(PoolError::InvalidConfig(format!(
                    "cli account `{name}` max_concurrency must be >= 1"
                )));
            }
            if acc.max_output_tokens == Some(0) {
                return Err(PoolError::InvalidConfig(format!(
                    "cli account `{name}` max_output_tokens must be >= 1"
                )));
            }
            for (k, v) in &acc.effort_tiers {
                if EffortLevel::parse(k).is_none() {
                    return Err(PoolError::InvalidConfig(format!(
                        "cli account `{name}` has invalid effort_tiers key `{k}`"
                    )));
                }
                if v.trim().is_empty() {
                    return Err(PoolError::InvalidConfig(format!(
                        "cli account `{name}` effort_tiers[{k}] model must not be empty"
                    )));
                }
            }
        }
        Ok(())
    }
}

fn validate_pool_policy(policy: &PoolPolicy) -> Result<(), PoolError> {
    if policy.max_global_concurrency == 0 {
        return Err(PoolError::InvalidConfig(
            "policy.max_global_concurrency must be >= 1".into(),
        ));
    }
    if policy.max_cli_concurrency == 0 {
        return Err(PoolError::InvalidConfig(
            "policy.max_cli_concurrency must be >= 1".into(),
        ));
    }
    if !(1..=32).contains(&policy.max_http_writer_turns) {
        return Err(PoolError::InvalidConfig(
            "policy.max_http_writer_turns must be in 1..=32".into(),
        ));
    }
    if policy.max_writer_concurrency == Some(0) {
        return Err(PoolError::InvalidConfig(
            "policy.max_writer_concurrency must be >= 1".into(),
        ));
    }
    if !(50..=98).contains(&policy.host_max_cpu_percent) {
        return Err(PoolError::InvalidConfig(
            "policy.host_max_cpu_percent must be in 50..=98".into(),
        ));
    }
    if !(50..=98).contains(&policy.host_max_memory_percent) {
        return Err(PoolError::InvalidConfig(
            "policy.host_max_memory_percent must be in 50..=98".into(),
        ));
    }
    if !(1..=25).contains(&policy.host_resume_hysteresis_percent) {
        return Err(PoolError::InvalidConfig(
            "policy.host_resume_hysteresis_percent must be in 1..=25".into(),
        ));
    }
    if !(500..=30_000).contains(&policy.host_probe_interval_ms) {
        return Err(PoolError::InvalidConfig(
            "policy.host_probe_interval_ms must be in 500..=30000".into(),
        ));
    }
    if policy.host_writer_ram_mb < 128 {
        return Err(PoolError::InvalidConfig(
            "policy.host_writer_ram_mb must be >= 128".into(),
        ));
    }
    if !(1..=HARD_MAX_BEST_OF_N).contains(&policy.default_best_of_n) {
        return Err(PoolError::InvalidConfig(format!(
            "policy.default_best_of_n must be in 1..={HARD_MAX_BEST_OF_N}"
        )));
    }
    if !(1..=HARD_MAX_BEST_OF_N).contains(&policy.max_best_of_n) {
        return Err(PoolError::InvalidConfig(format!(
            "policy.max_best_of_n must be in 1..={HARD_MAX_BEST_OF_N}"
        )));
    }
    if policy.default_best_of_n > policy.max_best_of_n {
        return Err(PoolError::InvalidConfig(
            "policy.default_best_of_n must be <= policy.max_best_of_n".into(),
        ));
    }
    if let Some(default_tier) = policy.default_cost_tier
        && default_tier > policy.max_cost_tier
    {
        return Err(PoolError::InvalidConfig(
            "policy.default_cost_tier must be <= policy.max_cost_tier".into(),
        ));
    }
    if let Some(ms) = policy.default_hedge_after_ms
        && ms != 0
        && !(50..=300_000).contains(&ms)
    {
        return Err(PoolError::InvalidConfig(
            "policy.default_hedge_after_ms must be 0 or in 50..=300000".into(),
        ));
    }
    Ok(())
}

/// Default config path: `~/.axon-rs/pool.toml`.
pub fn default_config_path() -> PathBuf {
    default_axon_rs_dir().join("pool.toml")
}

/// Default SQLite WAL ledger path: `~/.axon-rs/pool.db`.
pub fn default_ledger_path() -> PathBuf {
    default_axon_rs_dir().join("pool.db")
}

fn default_axon_rs_dir() -> PathBuf {
    env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".axon-rs")
}

/// Load and validate a `PoolConfig` from a TOML file.
pub fn load_config(path: &Path) -> Result<PoolConfig, PoolError> {
    let raw = fs::read_to_string(path)?;
    let cfg: PoolConfig = toml::from_str(&raw)?;
    cfg.validate()?;
    Ok(cfg)
}

/// Validate and atomically write a `PoolConfig` to a TOML file.
pub fn save_config(path: &Path, cfg: &PoolConfig) -> Result<(), PoolError> {
    cfg.validate()?;
    let encoded = toml::to_string_pretty(cfg)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(encoded.as_bytes())?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// Return true if a header name could carry credentials or session secrets.
pub fn is_sensitive_header_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    if SENSITIVE_HEADER_EXACT.contains(&lower.as_str()) {
        return true;
    }
    // Check hyphen/underscore-delimited tokens matching sensitive words.
    let mut token = String::new();
    let check_tok = |t: &str| {
        matches!(
            t,
            "apikey" | "token" | "secret" | "password" | "auth" | "credential" | "key"
        )
    };
    let mut prev_api = false;
    for ch in lower.chars() {
        if ch == '-' || ch == '_' {
            if !token.is_empty() {
                if check_tok(&token) && (token != "key" || prev_api) {
                    return true;
                }
                prev_api = token == "api";
                token.clear();
            }
        } else {
            token.push(ch);
        }
    }
    !token.is_empty() && check_tok(&token) && (token != "key" || prev_api)
}

/// Validate a header key and value against credential smuggling and CRLF injection.
pub fn validate_header(name: &str, value: &str) -> Result<(), String> {
    let key = name.trim();
    if key.is_empty()
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(format!("invalid header name `{name}`"));
    }
    if is_sensitive_header_name(key) {
        return Err(format!("sensitive header `{key}` is forbidden in config"));
    }
    if value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(format!("header `{key}` contains control characters"));
    }
    Ok(())
}

/// Validate an environment variable name holding an endpoint API key.
pub fn validate_api_key_env_name(raw: &str) -> Result<(), String> {
    let name = raw.trim();
    if name.is_empty() || name != raw {
        return Err("api_key_env must be non-empty without edge whitespace".into());
    }
    let mut bytes = name.bytes();
    let first = bytes.next().unwrap_or(b'0');
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(format!("invalid api_key_env identifier `{name}`"));
    }
    let upper = name.to_ascii_uppercase();
    if BLOCKED_ENV_EXACT.contains(&upper.as_str())
        || BLOCKED_ENV_PREFIXES.iter().any(|p| upper.starts_with(p))
    {
        return Err(format!("blocked api_key_env `{name}`"));
    }
    let allowed = ALLOWED_ENV_PREFIXES.iter().any(|p| upper.starts_with(p))
        || ALLOWED_ENV_SUFFIXES.iter().any(|s| upper.ends_with(s));
    if !allowed {
        return Err(format!(
            "api_key_env `{name}` is not in the allowlisted prefixes or suffixes"
        ));
    }
    Ok(())
}

/// Validate an endpoint base URL against scheme abuse, embedded credentials, and SSRF targets.
pub fn validate_endpoint_url(raw_url: &str, allow_private_network: bool) -> Result<(), String> {
    let parsed = parse_endpoint_url(raw_url)?;
    let host_unbracketed = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    if CLOUD_METADATA_HOSTS.contains(&host_unbracketed.as_str()) {
        return Err(format!(
            "cloud metadata host `{host_unbracketed}` is blocked"
        ));
    }
    if host_unbracketed == "localhost" {
        return Ok(());
    }
    if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
        if is_metadata_ip(ip) {
            return Err(format!("cloud metadata IP `{ip}` is blocked"));
        }
        if ip.is_loopback() {
            return Ok(());
        }
        if !allow_private_network && is_non_public_ip(ip) {
            return Err(format!(
                "private/link-local/unspecified IP `{ip}` requires allow_private_network = true"
            ));
        }
    }
    Ok(())
}

pub(crate) fn is_loopback_host(raw_url: &str) -> bool {
    let Ok(parsed) = parse_endpoint_url(raw_url) else {
        return false;
    };
    let h = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    h == "localhost" || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

pub(crate) fn is_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.octets() == [169, 254, 169, 254],
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return mapped.octets() == [169, 254, 169, 254];
            }
            v6 == "fd00:ec2::254".parse::<Ipv6Addr>().unwrap()
        }
    }
}

pub(crate) fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_documentation()
                || (v4.octets()[0] == 100 && (64..=127).contains(&v4.octets()[1]))
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_non_public_ip(IpAddr::V4(mapped));
            }
            v6.is_unspecified() || v6.is_unique_local() || v6.is_unicast_link_local()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_policy_defaults() {
        let policy = PoolPolicy::default();
        assert_eq!(policy.max_global_concurrency, 6);
        assert_eq!(policy.max_cli_concurrency, 6);
        assert_eq!(policy.max_queue_depth, 32);
        assert_eq!(policy.queue_wait_ms, 120_000);
        assert_eq!(policy.max_http_writer_turns, 8);
        assert!(policy.max_writer_concurrency.is_none());
        assert!(policy.host_guard_enabled);
        assert_eq!(policy.host_max_cpu_percent, 90);
        assert_eq!(policy.host_max_memory_percent, 90);
        assert_eq!(policy.host_min_free_memory_mb, 1024);
        assert_eq!(policy.host_resume_hysteresis_percent, 8);
        assert_eq!(policy.host_probe_interval_ms, 2000);
        assert_eq!(policy.host_writer_ram_mb, 1024);
    }

    #[test]
    fn host_guard_policy_validation_and_conversion() {
        let valid_toml = r#"
            [policy]
            host_guard_enabled = false
            host_max_cpu_percent = 85
            host_max_memory_percent = 88
            host_min_free_memory_mb = 2048
            host_resume_hysteresis_percent = 10
            host_probe_interval_ms = 5000
            host_writer_ram_mb = 512
        "#;
        let cfg: PoolConfig = toml::from_str(valid_toml).expect("parse valid host guard config");
        cfg.validate().expect("valid host guard policy should pass");

        assert_eq!(
            cfg.policy.host_guard_policy(),
            crate::host_guard::HostGuardPolicy {
                enabled: false,
                max_cpu_percent: 85,
                max_memory_percent: 88,
                min_free_memory_mb: 2048,
                resume_hysteresis_percent: 10,
                writer_ram_mb: 512,
            }
        );

        for bad_cpu in [49u8, 99] {
            let mut bad = cfg.clone();
            bad.policy.host_max_cpu_percent = bad_cpu;
            let err = bad
                .validate()
                .expect_err("out-of-range host_max_cpu_percent must fail");
            match err {
                PoolError::InvalidConfig(msg) => {
                    assert_eq!(msg, "policy.host_max_cpu_percent must be in 50..=98");
                }
                other => panic!("expected InvalidConfig, got {other:?}"),
            }
        }

        for bad_mem in [49u8, 99] {
            let mut bad = cfg.clone();
            bad.policy.host_max_memory_percent = bad_mem;
            let err = bad
                .validate()
                .expect_err("out-of-range host_max_memory_percent must fail");
            match err {
                PoolError::InvalidConfig(msg) => {
                    assert_eq!(msg, "policy.host_max_memory_percent must be in 50..=98");
                }
                other => panic!("expected InvalidConfig, got {other:?}"),
            }
        }

        for bad_hyst in [0u8, 26] {
            let mut bad = cfg.clone();
            bad.policy.host_resume_hysteresis_percent = bad_hyst;
            let err = bad
                .validate()
                .expect_err("out-of-range host_resume_hysteresis_percent must fail");
            match err {
                PoolError::InvalidConfig(msg) => {
                    assert_eq!(
                        msg,
                        "policy.host_resume_hysteresis_percent must be in 1..=25"
                    );
                }
                other => panic!("expected InvalidConfig, got {other:?}"),
            }
        }

        for bad_interval in [499u64, 30_001] {
            let mut bad = cfg.clone();
            bad.policy.host_probe_interval_ms = bad_interval;
            let err = bad
                .validate()
                .expect_err("out-of-range host_probe_interval_ms must fail");
            match err {
                PoolError::InvalidConfig(msg) => {
                    assert_eq!(msg, "policy.host_probe_interval_ms must be in 500..=30000");
                }
                other => panic!("expected InvalidConfig, got {other:?}"),
            }
        }

        let mut bad_ram = cfg.clone();
        bad_ram.policy.host_writer_ram_mb = 127;
        let err = bad_ram
            .validate()
            .expect_err("host_writer_ram_mb < 128 must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.host_writer_ram_mb must be >= 128");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    #[test]
    fn http_writer_policy_validation_and_endpoint_writer_capable() {
        let valid_toml = r#"
            [policy]
            max_http_writer_turns = 12
            max_writer_concurrency = 4

            [[endpoints]]
            id = "ep-ready"
            family = "openai"
            base_url = "https://api.example.com/v1"
            model = "gpt-5"
            supports_tools = true

            [[endpoints]]
            id = "ep-no-tools"
            family = "openai"
            base_url = "https://api.example.com/v1"
            model = "gpt-5"

            [[endpoints]]
            id = "ep-disabled"
            family = "openai"
            base_url = "https://api.example.com/v1"
            model = "gpt-5"
            enabled = false
            supports_tools = true
        "#;
        let cfg: PoolConfig = toml::from_str(valid_toml).expect("parse valid http writer config");
        assert_eq!(cfg.policy.max_http_writer_turns, 12);
        assert_eq!(cfg.policy.max_writer_concurrency, Some(4));
        cfg.validate()
            .expect("valid http writer policy should pass");

        assert!(cfg.endpoints[0].writer_capable());
        assert!(!cfg.endpoints[1].writer_capable());
        assert!(!cfg.endpoints[2].writer_capable());

        for bad_turns in [0usize, 33] {
            let mut bad = cfg.clone();
            bad.policy.max_http_writer_turns = bad_turns;
            let err = bad
                .validate()
                .expect_err("out-of-range max_http_writer_turns must fail");
            match err {
                PoolError::InvalidConfig(msg) => {
                    assert_eq!(msg, "policy.max_http_writer_turns must be in 1..=32");
                }
                other => panic!("expected InvalidConfig, got {other:?}"),
            }
        }

        let zero_concurrency_toml = r#"
            [policy]
            max_writer_concurrency = 0
        "#;
        let bad_conc: PoolConfig =
            toml::from_str(zero_concurrency_toml).expect("parse zero max_writer_concurrency");
        assert_eq!(bad_conc.policy.max_writer_concurrency, Some(0));
        let err = bad_conc
            .validate()
            .expect_err("max_writer_concurrency = 0 must fail");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "policy.max_writer_concurrency must be >= 1");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    #[test]
    fn cli_account_max_concurrency_toml_and_validation() {
        let default_toml = r#"
            [[cli_accounts]]
            account = "acct-default"
            model = "gemini-4-neon-low"
        "#;
        let cfg: PoolConfig = toml::from_str(default_toml).expect("parse default max_concurrency");
        assert_eq!(cfg.cli_accounts.len(), 1);
        assert_eq!(cfg.cli_accounts[0].max_concurrency, 2);
        cfg.validate()
            .expect("default max_concurrency should validate");

        let explicit_toml = r#"
            [[cli_accounts]]
            account = "acct-three"
            model = "gemini-4-neon-low"
            max_concurrency = 3
        "#;
        let cfg: PoolConfig =
            toml::from_str(explicit_toml).expect("parse explicit max_concurrency");
        assert_eq!(cfg.cli_accounts[0].max_concurrency, 3);
        cfg.validate().expect("max_concurrency = 3 should validate");

        let zero_toml = r#"
            [[cli_accounts]]
            account = "acct-zero"
            model = "gemini-4-neon-low"
            max_concurrency = 0
        "#;
        let cfg: PoolConfig = toml::from_str(zero_toml).expect("parse zero max_concurrency");
        assert_eq!(cfg.cli_accounts[0].max_concurrency, 0);
        let err = cfg
            .validate()
            .expect_err("max_concurrency = 0 must be rejected");
        match err {
            PoolError::InvalidConfig(msg) => {
                assert_eq!(msg, "cli account `acct-zero` max_concurrency must be >= 1");
            }
            other => panic!("expected InvalidConfig, got {other:?}"),
        }
    }

    #[test]
    fn v41_config_defaults_helpers_and_effort_tiers_validation() {
        let cfg = PoolConfig::default();
        assert_eq!(cfg.mission.run_mode, RunMode::Auto);
        assert_eq!(cfg.mission.privacy_mode, PrivacyMode::Standard);
        assert_eq!(cfg.mission.daily_budget_units, 1000);
        assert_eq!(cfg.mission.fast_lane_reserved_slots, None);
        assert!(cfg.roles.planner_preferred.is_empty());
        assert!(cfg.roles.reviewer_preferred.is_empty());

        let ep_default = EndpointConfig::default();
        assert!(ep_default.enabled);
        assert_eq!(ep_default.max_concurrency, 2);
        assert_eq!(ep_default.timeout_ms, 60_000);
        assert_eq!(ep_default.effective_pool_tier(), PoolTier::Workhorse);
        assert_eq!(ep_default.effective_billing(), BillingKind::FreeCredits);
        assert!(!ep_default.is_relay);

        let cli_default = CliAccountConfig::default();
        assert!(cli_default.enabled);
        assert_eq!(cli_default.isolation, "worktree");
        assert_eq!(cli_default.max_concurrency, 2);
        assert_eq!(cli_default.effective_pool_tier(), PoolTier::Workhorse);
        assert_eq!(cli_default.effective_billing(), BillingKind::FreeCredits);
        assert_eq!(cli_default.effective_family(), "cli");

        let toml_src = r#"
            [mission]
            run_mode = "economy"
            privacy_mode = "official_only_no_relay"
            daily_budget_units = 2500
            fast_lane_reserved_slots = 1

            [roles]
            planner_preferred = ["ep-apex"]
            reviewer_preferred = ["cli-claude"]

            [[endpoints]]
            id = "ep-apex"
            family = "openai"
            base_url = "https://api.example.com/v1"
            model = "gpt-5"
            cost_tier = "paid_high"
            is_relay = true
            [endpoints.effort_tiers]
            high = "gpt-5-high"
            low = "gpt-5-low"

            [[cli_accounts]]
            account = "cli-claude"
            model = "claude-sonnet-4"
            [cli_accounts.effort_tiers]
            max = "claude-opus-4"
            medium = "claude-sonnet-4"
        "#;
        let parsed: PoolConfig = toml::from_str(toml_src).expect("parse v4.1 config");
        parsed.validate().expect("valid v4.1 config");
        assert_eq!(parsed.mission.run_mode, RunMode::Economy);
        assert_eq!(
            parsed.mission.privacy_mode,
            PrivacyMode::OfficialOnlyNoRelay
        );
        assert_eq!(parsed.mission.daily_budget_units, 2500);
        assert_eq!(parsed.mission.fast_lane_reserved_slots, Some(1));
        assert_eq!(parsed.roles.planner_preferred, vec!["ep-apex"]);
        assert_eq!(parsed.roles.reviewer_preferred, vec!["cli-claude"]);

        let ep = &parsed.endpoints[0];
        assert_eq!(ep.effective_pool_tier(), PoolTier::Apex);
        assert_eq!(ep.effective_billing(), BillingKind::Payg);
        assert_eq!(ep.effective_family(), "openai");
        assert!(ep.is_relay);
        assert_eq!(
            ep.effort_tier_entries(),
            vec![
                (EffortLevel::Low, "gpt-5-low".to_owned()),
                (EffortLevel::High, "gpt-5-high".to_owned()),
            ]
        );

        let cli = &parsed.cli_accounts[0];
        assert_eq!(cli.effective_family(), "anthropic");
        assert_eq!(
            cli.effort_tier_entries(),
            vec![
                (EffortLevel::Medium, "claude-sonnet-4".to_owned()),
                (EffortLevel::Max, "claude-opus-4".to_owned()),
            ]
        );

        let mut bad_ep_key = parsed.clone();
        bad_ep_key.endpoints[0]
            .effort_tiers
            .insert("ultra".into(), "gpt-5".into());
        assert!(matches!(
            bad_ep_key.validate(),
            Err(PoolError::InvalidConfig(_))
        ));

        let mut bad_ep_val = parsed.clone();
        bad_ep_val.endpoints[0]
            .effort_tiers
            .insert("medium".into(), "   ".into());
        assert!(matches!(
            bad_ep_val.validate(),
            Err(PoolError::InvalidConfig(_))
        ));

        let mut bad_cli_key = parsed.clone();
        bad_cli_key.cli_accounts[0]
            .effort_tiers
            .insert("invalid".into(), "claude".into());
        assert!(matches!(
            bad_cli_key.validate(),
            Err(PoolError::InvalidConfig(_))
        ));

        let mut bad_cli_val = parsed;
        bad_cli_val.cli_accounts[0]
            .effort_tiers
            .insert("low".into(), "".into());
        assert!(matches!(
            bad_cli_val.validate(),
            Err(PoolError::InvalidConfig(_))
        ));
    }
}
