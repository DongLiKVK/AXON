//! Cost-capped, circuit-breaking scheduler for the pure-Rust AXON compute pool.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axon_core::{BudgetUnitSpec, Command, ExecutionStatus, sha256_hex};
use axon_provider::{
    BackpressureLimiter, ChatMessage, CircuitBreaker, CircuitState, PermitGuard, UsageReport,
};
use axon_router::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingDecision, OnlineRoutingPolicy,
    OnlineSlotCandidate, SlotHealthSnapshot, SlotObservationSample, SlotProfile,
    TASK_PROFILE_READONLY, TASK_PROFILE_WRITER_OTHER, build_slot_profile,
    build_slot_profile_from_split, normalize_task_profile_key, rank_online_slots,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::PoolError;
use crate::cli_driver::{
    CliAccountProbe, CliBudgetState, CliDriver, CliProgressCallback, CliProgressEvent,
    is_blocked_human_error, pick_effective_cli_model,
};
use crate::config::{
    CliAccountConfig, CostTier, EndpointConfig, HARD_MAX_BEST_OF_N, PoolConfig, is_loopback_host,
};
use crate::host_guard::{
    CpuTickSample, HostGuard, HostGuardStatus, HostPressureState, HostResourceSnapshot,
    probe_host_resources,
};
use crate::ledger::{
    DispatchFailureClass, DispatchFinish, DispatchStart, LedgerSummary, LogicalTaskDeliveryCost,
    PoolLedger, SlotHealth, StageTimings, StoredDispatchVerification, VerificationOutcome,
};

mod dispatch_exec;
mod kernel_bridge;
mod routing;
mod slot_exec;

use kernel_bridge::{circuit_state_str, from_online_tier};
pub(crate) use kernel_bridge::{
    classify_cli_failure_reason, classify_error, finalize_kernel_attempt, map_observations,
    release_kernel_attempt, reserve_kernel_attempt, to_health_snapshot, to_online_tier,
};

pub(super) const DEFAULT_FAILURE_THRESHOLD: u32 = 2;
pub(super) const DEFAULT_OPEN_DURATION_MS: u64 = 15_000;
pub(crate) const BASE_COOLDOWN_MS: u64 = 15_000;
pub(crate) const MAX_COOLDOWN_MS: u64 = 300_000;
pub(crate) const AUTH_COOLDOWN_MS: u64 = 300_000;
pub(crate) const RATE_LIMIT_BASE_COOLDOWN_MS: u64 = 20_000;
pub(super) const CLI_PROBE_TTL_MS: u64 = 60_000;
pub const DEFAULT_LOGICAL_BUDGET_UNIT: &str = "pool_logical_units";
pub const DEFAULT_LOGICAL_INITIAL_BUDGET: u64 = 100;
pub const DEFAULT_LOGICAL_RESERVE_AMOUNT: u64 = 10;

/// Optional kernel budget linkage separating total budget accounting from concurrency & cooldown windows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchBudgetSpec {
    pub run_id: String,
    pub logical_task_id: String,
    pub task_id: String,
    pub budget_unit: String,
    pub is_real_currency: bool,
    pub initial_budget: u64,
    pub reserve_amount: u64,
}

impl DispatchBudgetSpec {
    /// Conservative non-currency logical budget spec for one standalone pool dispatch.
    pub fn logical_default(request_id: &str) -> Self {
        Self {
            run_id: format!("run_pool_{request_id}"),
            logical_task_id: format!("ltask_{request_id}"),
            task_id: format!("task_{request_id}"),
            budget_unit: DEFAULT_LOGICAL_BUDGET_UNIT.to_string(),
            is_real_currency: false,
            initial_budget: DEFAULT_LOGICAL_INITIAL_BUDGET,
            reserve_amount: DEFAULT_LOGICAL_RESERVE_AMOUNT,
        }
    }
}

/// Active kernel reservation minted immediately after concurrency/cooldown admission.
#[derive(Debug, Clone)]
pub(crate) struct ActiveKernelAttempt {
    pub(crate) run_id: String,
    pub(crate) logical_task_id: String,
    pub(crate) task_id: String,
    pub(crate) attempt_id: String,
    pub(crate) reservation_id: String,
    pub(crate) budget_unit: String,
    pub(crate) reserve_amount: u64,
    pub(crate) dispatched_at_ms: u64,
}

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms() -> u64 {
    let ok = SystemTime::now().duration_since(UNIX_EPOCH);
    ok.map_or(0, |d| d.as_millis() as u64)
}

/// Request submitted to [`PoolScheduler::dispatch_openai`] or [`PoolScheduler::dispatch_readonly`].
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub request_id: String,
    pub messages: Vec<ChatMessage>,
    pub model: Option<String>,
    pub family: Option<String>,
    pub slot_id: Option<String>,
    pub required_capabilities: Vec<String>,
    pub max_cost_tier: CostTier,
    pub max_tokens: Option<u32>,
    pub min_output_tokens: Option<u32>,
    pub allow_truncated: bool,
    pub exclude_slots: Vec<String>,
    pub exclude_models: Vec<String>,
    pub exclude_families: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub logical_task_id: Option<String>,
    pub budget: Option<DispatchBudgetSpec>,
    pub task_profile_key: Option<String>,
    pub best_of_n: usize,
}

impl DispatchRequest {
    pub fn simple(prompt: impl Into<String>, max_cost_tier: CostTier) -> Self {
        Self {
            request_id: format!("req_{}", Uuid::new_v4().simple()),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: prompt.into(),
            }],
            model: None,
            family: None,
            slot_id: None,
            required_capabilities: Vec::new(),
            max_cost_tier,
            max_tokens: None,
            min_output_tokens: None,
            allow_truncated: false,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            timeout_ms: None,
            logical_task_id: None,
            budget: None,
            task_profile_key: None,
            best_of_n: 1,
        }
    }

    /// Construct a request with an explicit frozen system prefix separated from the mutable suffix.
    pub fn with_frozen_prefix(
        frozen_prefix: impl Into<String>,
        mutable_suffix: impl Into<String>,
        max_cost_tier: CostTier,
    ) -> Self {
        Self {
            request_id: format!("req_{}", Uuid::new_v4().simple()),
            messages: vec![
                ChatMessage {
                    role: "system".into(),
                    content: frozen_prefix.into(),
                },
                ChatMessage {
                    role: "user".into(),
                    content: mutable_suffix.into(),
                },
            ],
            model: None,
            family: None,
            slot_id: None,
            required_capabilities: Vec::new(),
            max_cost_tier,
            max_tokens: None,
            min_output_tokens: None,
            allow_truncated: false,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            timeout_ms: None,
            logical_task_id: None,
            budget: None,
            task_profile_key: None,
            best_of_n: 1,
        }
    }

    pub fn effective_task_profile_key(&self, default_key: &str) -> String {
        normalize_task_profile_key(self.task_profile_key.as_deref().unwrap_or(default_key))
    }

    /// Effective minimum output token requirement derived from `max_tokens` and `min_output_tokens`.
    pub fn required_output_tokens(&self) -> Option<u32> {
        match (self.max_tokens, self.min_output_tokens) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    pub fn effective_logical_task_id(&self) -> Option<&str> {
        self.logical_task_id
            .as_deref()
            .or_else(|| self.budget.as_ref().map(|b| b.logical_task_id.as_str()))
    }

    /// Extract canonical `(prefix_hash, prefix_bytes)` from leading `system` messages.
    pub fn frozen_prefix_digest(&self) -> (Option<String>, u64) {
        let mut prefix_parts = Vec::new();
        for msg in &self.messages {
            if msg.role.eq_ignore_ascii_case("system") {
                prefix_parts.push(msg.content.as_str());
            } else {
                break;
            }
        }
        if prefix_parts.is_empty() {
            return (None, 0);
        }
        let joined = prefix_parts.join("\n\n");
        let bytes = joined.len() as u64;
        (Some(sha256_hex(joined.as_bytes())), bytes)
    }

    fn prompt_text(&self) -> String {
        if self.messages.len() == 1 {
            return self.messages[0].content.clone();
        }
        self.messages
            .iter()
            .map(|m| format!("{}: {}", m.role, m.content))
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}

/// Live execution transition emitted while a dispatch is running.
#[derive(Debug, Clone)]
pub enum DispatchLiveEvent {
    Stage {
        stage: &'static str,
        detail: Option<String>,
    },
    SlotSelected {
        slot_id: String,
        display_name: String,
        family: String,
        model: String,
        cost_tier: CostTier,
        backend_kind: &'static str,
    },
    Progress(CliProgressEvent),
}

/// Thread-safe callback invoked live while a dispatch executes (never called under ledger mutex).
pub type DispatchLiveCallback = Arc<dyn Fn(DispatchLiveEvent) + Send + Sync>;

/// Verified receipt returned after one successful dispatch.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchReceipt {
    pub request_id: String,
    pub slot_id: String,
    pub family: String,
    pub model: String,
    pub cost_tier: CostTier,
    pub text: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_hash: Option<String>,
    #[serde(default)]
    pub prefix_bytes: u64,
    #[serde(default)]
    pub redaction_hits: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redaction_categories: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_snapshot_sha256: Option<String>,
    #[serde(default)]
    pub timings: StageTimings,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_turns: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_passed: Option<bool>,
}

/// Request submitted to the constrained writer scheduler (HTTP tool-calling or CLI writer).
#[derive(Debug, Clone)]
pub struct WriterDispatchRequest {
    pub request_id: String,
    pub prompt: String,
    pub owned_files: Vec<String>,
    pub max_cost_tier: CostTier,
    pub model: Option<String>,
    pub family: Option<String>,
    pub max_tokens: Option<u32>,
    pub min_output_tokens: Option<u32>,
    pub exclude_slots: Vec<String>,
    pub exclude_models: Vec<String>,
    pub exclude_families: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub verify_command: Option<String>,
    pub verify_timeout_ms: Option<u64>,
    pub cargo_target_dir: Option<std::path::PathBuf>,
    pub max_turns: Option<usize>,
    pub logical_task_id: Option<String>,
    pub budget: Option<DispatchBudgetSpec>,
    pub task_profile_key: Option<String>,
}

impl WriterDispatchRequest {
    pub fn simple(
        request_id: impl Into<String>,
        prompt: impl Into<String>,
        owned_files: Vec<String>,
        max_cost_tier: CostTier,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            prompt: prompt.into(),
            owned_files,
            max_cost_tier,
            model: None,
            family: None,
            max_tokens: None,
            min_output_tokens: None,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            timeout_ms: None,
            verify_command: None,
            verify_timeout_ms: None,
            cargo_target_dir: None,
            max_turns: None,
            logical_task_id: None,
            budget: None,
            task_profile_key: None,
        }
    }

    pub fn to_filter_request(&self) -> DispatchRequest {
        DispatchRequest {
            request_id: self.request_id.clone(),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: self.prompt.clone(),
            }],
            model: self.model.clone(),
            family: self.family.clone(),
            slot_id: None,
            required_capabilities: Vec::new(),
            max_cost_tier: self.max_cost_tier,
            max_tokens: self.max_tokens,
            min_output_tokens: self.min_output_tokens,
            allow_truncated: false,
            exclude_slots: self.exclude_slots.clone(),
            exclude_models: self.exclude_models.clone(),
            exclude_families: self.exclude_families.clone(),
            timeout_ms: self.timeout_ms,
            logical_task_id: self.logical_task_id.clone(),
            budget: self.budget.clone(),
            task_profile_key: self.task_profile_key.clone(),
            best_of_n: 1,
        }
    }

    pub fn effective_task_profile_key(&self) -> String {
        normalize_task_profile_key(
            self.task_profile_key
                .as_deref()
                .unwrap_or_else(|| axon_router::infer_writer_task_profile_key(&self.owned_files)),
        )
    }

    pub fn effective_logical_task_id(&self) -> Option<&str> {
        self.logical_task_id
            .as_deref()
            .or_else(|| self.budget.as_ref().map(|b| b.logical_task_id.as_str()))
    }
}

/// Admission and slot-selection plan for bounded same-tier Best-of-N execution.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BestOfNPlan {
    pub requested_n: usize,
    pub effective_n: usize,
    pub degraded_to_single: bool,
    pub reason: String,
    pub selected_slots: Vec<String>,
    pub cost_tier: Option<CostTier>,
}

/// Verification outcome produced by a caller-supplied verifier inside Best-of-N execution.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BestOfNCandidateOutcome {
    pub outcome: VerificationOutcome,
    pub failure_signature: Option<String>,
    pub tests_run: Option<u32>,
    pub baseline_tests_run: Option<u32>,
    pub verify_ms: Option<u64>,
}

/// Summary of one candidate attempt inside [`BestOfNResult`].
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BestOfNAttemptSummary {
    pub request_id: String,
    pub slot_id: String,
    pub won: bool,
    pub cancelled: bool,
    pub generation_ok: bool,
    pub verification_outcome: VerificationOutcome,
    pub error: Option<String>,
    pub worktree_retained: bool,
}

/// Aggregated result of a bounded Best-of-N dispatch including all loser costs.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BestOfNResult {
    pub plan: BestOfNPlan,
    pub logical_task_id: String,
    pub winner_receipt: Option<DispatchReceipt>,
    pub winner_worktree_path: Option<PathBuf>,
    pub attempts: Vec<BestOfNAttemptSummary>,
    pub delivery_cost: LogicalTaskDeliveryCost,
}

/// Scheduling strategy selection (default `OnlineFeedback`; `LegacyStatic` is for A/B eval).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolSchedulingMode {
    #[default]
    OnlineFeedback,
    LegacyStatic,
}

/// Sanitized readiness snapshot for one OpenAI-compatible endpoint slot.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EndpointSlotStatus {
    pub id: String,
    pub display_name: String,
    pub enabled: bool,
    pub family: String,
    pub model: String,
    pub cost_tier: CostTier,
    pub host_kind: &'static str,
    pub key_env: Option<String>,
    pub key_present: bool,
    pub in_flight: usize,
    pub max_concurrency: usize,
    pub circuit_state: &'static str,
    pub consecutive_failures: u32,
    pub cooldown_until_ms: u64,
    pub eligible_under_policy: bool,
    pub skip_reason: Option<String>,
    #[serde(default)]
    pub writer_capable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<SlotProfile>,
}

/// Sanitized readiness snapshot for a configured CLI account (`dispatch.mjs`).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CliSlotStatus {
    pub account: String,
    pub display_name: String,
    pub enabled: bool,
    pub model: String,
    pub isolation: String,
    pub driver_state: &'static str,
    pub writer_capable: bool,
    pub in_flight: usize,
    pub max_concurrency: usize,
    pub budget_state: Option<String>,
    pub min_remaining: Option<f64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub remaining: BTreeMap<String, f64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reset_at: BTreeMap<String, String>,
    pub models_count: usize,
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<SlotProfile>,
}

/// Read-only status report emitted by `axon pool status --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolStatusReport {
    pub mode: &'static str,
    pub schema_version: u32,
    pub max_cost_tier: CostTier,
    pub max_global_concurrency: usize,
    pub global_in_flight: usize,
    pub max_cli_concurrency: usize,
    pub cli_in_flight: usize,
    pub ready_for_dispatch: bool,
    pub eligible_openai_slots: usize,
    #[serde(default)]
    pub eligible_http_writer_slots: usize,
    pub eligible_cli_readonly_slots: usize,
    pub eligible_cli_writer_slots: usize,
    pub cli_dispatch_script_found: bool,
    pub endpoints: Vec<EndpointSlotStatus>,
    pub cli_accounts: Vec<CliSlotStatus>,
    pub ledger: LedgerSummary,
    #[serde(default)]
    pub scheduling_mode: PoolSchedulingMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub online_routing: Option<OnlineRoutingDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_guard: Option<HostGuardStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionCheck {
    ReadyNow,
    BusyWaitable,
    PermanentUnavailable(String),
}

#[derive(Debug)]
pub(crate) struct SlotNotifyGuard<'a>(pub(crate) &'a PoolScheduler);

impl Drop for SlotNotifyGuard<'_> {
    fn drop(&mut self) {
        self.0.notify_all_waiters();
    }
}

#[derive(Debug)]
pub struct ReadonlyPermit<'a> {
    pub(super) _global_permit: PermitGuard<'a>,
    pub(super) _notify: SlotNotifyGuard<'a>,
}

#[derive(Debug)]
pub struct WriterPermits<'a> {
    pub(crate) _global_permit: PermitGuard<'a>,
    pub(crate) _writer_permit: PermitGuard<'a>,
    pub(crate) _batch_permit: Option<PermitGuard<'a>>,
    pub(crate) cli_global_permit: Option<PermitGuard<'a>>,
    pub(crate) _notify: SlotNotifyGuard<'a>,
}

#[derive(Debug)]
pub(crate) struct SlotGuards {
    pub(crate) limiter: BackpressureLimiter,
    pub(crate) breaker: CircuitBreaker,
}

#[derive(Debug, Default)]
pub(crate) struct CliProbeCache {
    pub(crate) probes: BTreeMap<String, CliAccountProbe>,
    pub(crate) probed_at_ms: u64,
}

#[derive(Debug)]
pub(super) enum ReadonlyCandidate<'a> {
    OpenAi(&'a EndpointConfig),
    Cli(&'a CliAccountConfig),
}

/// Cost-capped scheduler managing OpenAI-compatible endpoints, multi-account CLI pool, and SQLite ledger.
#[derive(Debug)]
pub struct PoolScheduler {
    pub(crate) config: PoolConfig,
    pub(crate) ledger: Mutex<PoolLedger>,
    pub(crate) global_limiter: BackpressureLimiter,
    pub(crate) writer_limiter: BackpressureLimiter,
    pub(crate) batch_limiter: BackpressureLimiter,
    pub(crate) fast_lane_reserved: usize,
    pub(crate) cli_global_limiter: BackpressureLimiter,
    pub(crate) guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_driver: CliDriver,
    pub(crate) cli_probes: Mutex<CliProbeCache>,
    pub(crate) secret_store: Arc<crate::secrets::SecretStore>,
    pub(crate) scheduling_mode: PoolSchedulingMode,
    pub(crate) online_policy: OnlineRoutingPolicy,
    pub(crate) host_guard: Mutex<HostGuard>,
    pub(super) admission_lock: Mutex<()>,
    pub(super) slot_notify_epoch: Mutex<u64>,
    pub(super) slot_notify_cv: Condvar,
}

impl PoolScheduler {
    pub fn new(config: PoolConfig, ledger: PoolLedger) -> Result<Self, PoolError> {
        let driver = CliDriver::discover(config.cli_dispatch_script.as_deref());
        Self::with_cli_driver(config, ledger, driver)
    }

    pub fn with_cli_driver(
        config: PoolConfig,
        ledger: PoolLedger,
        cli_driver: CliDriver,
    ) -> Result<Self, PoolError> {
        config.validate()?;
        let global_limiter = BackpressureLimiter::new(config.policy.max_global_concurrency);
        let max_g = config.policy.max_global_concurrency.max(1);
        let default_reserved = if max_g >= 4 {
            2
        } else if max_g >= 2 {
            1
        } else {
            0
        };
        let fast_lane_reserved = config
            .mission
            .fast_lane_reserved_slots
            .unwrap_or(default_reserved)
            .min(max_g.saturating_sub(1));
        let batch_cap = max_g.saturating_sub(fast_lane_reserved).max(1);
        let batch_limiter = BackpressureLimiter::new(batch_cap);
        let writer_cap = config
            .policy
            .max_writer_concurrency
            .unwrap_or(config.policy.max_global_concurrency)
            .max(1);
        let writer_limiter = BackpressureLimiter::new(writer_cap);
        let cli_global_limiter = BackpressureLimiter::new(config.policy.max_cli_concurrency);
        let host_guard = Mutex::new(HostGuard::new(
            config.policy.host_guard_policy(),
            config.policy.max_global_concurrency,
            writer_cap,
            config.policy.max_cli_concurrency,
            HostResourceSnapshot::static_only(wall_now_ms()),
        ));
        let mut guards = BTreeMap::new();
        for ep in &config.endpoints {
            guards.insert(
                ep.id.clone(),
                SlotGuards {
                    limiter: BackpressureLimiter::new(ep.max_concurrency),
                    breaker: CircuitBreaker::new(
                        DEFAULT_FAILURE_THRESHOLD,
                        DEFAULT_OPEN_DURATION_MS,
                    ),
                },
            );
        }
        let mut cli_guards = BTreeMap::new();
        for acc in &config.cli_accounts {
            cli_guards.insert(
                acc.account.clone(),
                SlotGuards {
                    limiter: BackpressureLimiter::new(acc.max_concurrency),
                    breaker: CircuitBreaker::new(
                        DEFAULT_FAILURE_THRESHOLD,
                        DEFAULT_OPEN_DURATION_MS,
                    ),
                },
            );
        }
        Ok(Self {
            config,
            ledger: Mutex::new(ledger),
            global_limiter,
            writer_limiter,
            batch_limiter,
            fast_lane_reserved,
            cli_global_limiter,
            guards,
            cli_guards,
            cli_driver,
            cli_probes: Mutex::new(CliProbeCache::default()),
            secret_store: Arc::new(crate::secrets::SecretStore::empty()),
            scheduling_mode: PoolSchedulingMode::OnlineFeedback,
            online_policy: OnlineRoutingPolicy::default(),
            host_guard,
            admission_lock: Mutex::new(()),
            slot_notify_epoch: Mutex::new(0),
            slot_notify_cv: Condvar::new(),
        })
    }

    /// Override scheduling mode (e.g., `LegacyStatic` for controlled A/B comparison tests).
    pub fn with_scheduling_mode(mut self, mode: PoolSchedulingMode) -> Self {
        self.scheduling_mode = mode;
        self
    }

    /// Override online feedback routing policy (window size, demotion thresholds, paid escalation).
    pub fn with_online_policy(mut self, policy: OnlineRoutingPolicy) -> Self {
        self.online_policy = policy;
        self
    }

    /// Sweep abandoned writer worktrees under `worktree_dir` via the unified store ledger.
    pub fn reap_abandoned_worktrees(
        &self,
        worktree_dir: &Path,
        now_ms: u64,
    ) -> Result<Vec<crate::worktree::ReaperOutcome>, PoolError> {
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        crate::worktree::sweep_abandoned_writer_worktrees(
            ledger.store_mut(),
            worktree_dir,
            std::process::id(),
            now_ms,
        )
    }

    pub fn online_policy(&self) -> &OnlineRoutingPolicy {
        &self.online_policy
    }

    pub fn scheduling_mode(&self) -> PoolSchedulingMode {
        self.scheduling_mode
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn effective_fast_lane_reserved(&self) -> usize {
        self.fast_lane_reserved
    }

    pub fn effective_batch_in_flight(&self) -> usize {
        self.batch_limiter.in_flight()
    }

    pub fn effective_batch_cap(&self) -> usize {
        self.config
            .policy
            .max_global_concurrency
            .max(1)
            .saturating_sub(self.fast_lane_reserved)
            .max(1)
    }

    pub fn effective_cli_concurrency(
        &self,
        account: &str,
        health: &BTreeMap<String, SlotHealth>,
    ) -> usize {
        let base = self
            .config
            .cli_accounts
            .iter()
            .find(|a| a.account == account)
            .map(|a| a.max_concurrency.max(1))
            .unwrap_or(1);
        let slot_id = format!("cli:{account}");
        if let Some(cap) = health.get(&slot_id).and_then(|h| h.aimd_concurrency_cap) {
            base.min(cap.max(1))
        } else {
            base
        }
    }

    /// Attach a shared [`crate::secrets::SecretStore`] used for endpoint key resolution.
    pub fn with_secret_store(mut self, store: Arc<crate::secrets::SecretStore>) -> Self {
        self.secret_store = store;
        self
    }

    pub fn secret_store(&self) -> &Arc<crate::secrets::SecretStore> {
        &self.secret_store
    }

    pub fn resolve_api_key(&self, env_name: &str) -> Option<String> {
        self.secret_store.resolve(env_name)
    }

    /// Return true when an endpoint API key is available in vault or process env.
    pub fn has_api_key(&self, env_name: &str) -> bool {
        self.secret_store.has_key(env_name)
    }

    /// Carry cached CLI probe results across scheduler hot-reloads.
    pub(crate) fn inherit_runtime_state_from(&self, prev: &PoolScheduler) {
        let prev_probes = prev.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let mut cur_probes = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        cur_probes.probes = prev_probes.probes.clone();
        cur_probes.probed_at_ms = prev_probes.probed_at_ms;
    }

    pub fn cli_driver(&self) -> &CliDriver {
        &self.cli_driver
    }

    pub fn notify_all_waiters(&self) {
        let mut epoch = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *epoch = epoch.wrapping_add(1);
        self.slot_notify_cv.notify_all();
    }

    pub fn slot_release_epoch(&self) -> u64 {
        *self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn wait_for_slot_release(&self, observed_epoch: u64, timeout: Duration) -> u64 {
        let guard = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .slot_notify_cv
            .wait_timeout_while(guard, timeout, |e| *e == observed_epoch)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }

    pub fn host_guard_status(&self) -> HostGuardStatus {
        self.host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .status()
    }

    pub fn update_host_snapshot(&self, snapshot: HostResourceSnapshot) -> HostGuardStatus {
        let (status, improved) = self
            .host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update(snapshot);
        if improved {
            self.notify_all_waiters();
        }
        status
    }

    pub fn start_host_monitor(
        self: &std::sync::Arc<Self>,
        shutdown: std::sync::Arc<AtomicBool>,
    ) -> Option<std::thread::JoinHandle<()>> {
        if !self.config.policy.host_guard_enabled {
            return None;
        }
        let scheduler = std::sync::Arc::clone(self);
        let interval_ms = self.config.policy.host_probe_interval_ms.max(100);
        std::thread::Builder::new()
            .name("axon-host-guard".into())
            .spawn(move || {
                let mut prev = CpuTickSample {
                    idle_ticks: 0,
                    total_ticks: 0,
                };
                while !shutdown.load(Ordering::Relaxed) {
                    let snapshot = probe_host_resources(Some(&mut prev), wall_now_ms());
                    let _ = scheduler.update_host_snapshot(snapshot);
                    let mut slept_ms = 0u64;
                    while slept_ms < interval_ms && !shutdown.load(Ordering::Relaxed) {
                        let step = (interval_ms - slept_ms).min(100);
                        std::thread::sleep(Duration::from_millis(step));
                        slept_ms = slept_ms.saturating_add(step);
                    }
                }
            })
            .ok()
    }

    pub(crate) fn cli_load_key(&self, acc: &CliAccountConfig) -> (bool, usize) {
        let cap = acc.max_concurrency.max(1);
        let in_flight = self
            .cli_guards
            .get(&acc.account)
            .map_or(0, |g| g.limiter.in_flight());
        (in_flight >= cap, in_flight.saturating_mul(1000) / cap)
    }

    pub(crate) fn openai_load_key(&self, ep: &EndpointConfig) -> (bool, usize) {
        let cap = ep.max_concurrency.max(1);
        let in_flight = self.guards.get(&ep.id).map_or(0, |g| g.limiter.in_flight());
        (in_flight >= cap, in_flight.saturating_mul(1000) / cap)
    }

    pub fn has_free_openai_readonly(&self, req: &DispatchRequest, now_ms: u64) -> bool {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused
            || self.global_limiter.in_flight() >= hg.effective_global_concurrency
        {
            return false;
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        self.config.endpoints.iter().any(|ep| {
            self.skip_reason_for(ep, ceiling, req, &health, now_ms)
                .is_none()
                && ep.max_concurrency > self.guards[&ep.id].limiter.in_flight()
        })
    }

    pub fn has_free_http_writer(&self, req: &WriterDispatchRequest, now_ms: u64) -> bool {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused
            || hg.effective_global_concurrency == 0
            || hg.effective_writer_concurrency == 0
            || self.global_limiter.in_flight() >= hg.effective_global_concurrency
            || self.writer_limiter.in_flight() >= hg.effective_writer_concurrency
        {
            return false;
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let filter_req = req.to_filter_request();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        self.config.endpoints.iter().any(|ep| {
            ep.writer_capable()
                && self
                    .skip_reason_for(ep, ceiling, &filter_req, &health, now_ms)
                    .is_none()
                && ep.max_concurrency > self.guards[&ep.id].limiter.in_flight()
        })
    }

    fn check_pinned_cooldown_overflow(
        &self,
        ep_id: &str,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        now_ms: u64,
    ) -> Option<AdmissionCheck> {
        if req.slot_id.as_deref().is_some_and(|s| !s.trim().is_empty())
            && let Some(h) = health.get(ep_id)
        {
            let rem_ms = h.cooldown_until_ms.saturating_sub(now_ms);
            if rem_ms > self.config.policy.queue_wait_ms {
                return Some(AdmissionCheck::PermanentUnavailable(format!(
                    "pinned slot `{ep_id}` is in cooldown for {}s (exceeds queue_wait_ms={}s)",
                    rem_ms.div_ceil(1000),
                    self.config.policy.queue_wait_ms.div_ceil(1000)
                )));
            }
        }
        None
    }

    pub fn try_reserve_readonly_permit(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> Result<ReadonlyPermit<'_>, AdmissionCheck> {
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused || hg.effective_global_concurrency == 0 {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let global_in_flight = self.global_limiter.in_flight();
        let cli_global_in_flight = self.cli_global_limiter.in_flight();
        let sum_cli_in_flight: usize = self
            .config
            .cli_accounts
            .iter()
            .map(|acc| self.cli_guards[&acc.account].limiter.in_flight())
            .sum();
        let sum_ep_in_flight: usize = self
            .config
            .endpoints
            .iter()
            .map(|ep| self.guards[&ep.id].limiter.in_flight())
            .sum();
        let pending_cli = cli_global_in_flight.saturating_sub(sum_cli_in_flight);
        let pending_non_cli =
            global_in_flight.saturating_sub(cli_global_in_flight.saturating_add(sum_ep_in_flight));

        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let mut possible_openai = 0usize;
        let mut free_openai = 0usize;
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            match skip.as_deref() {
                None => {
                    possible_openai += 1;
                    let g = &self.guards[&ep.id];
                    let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
                    free_openai = free_openai.saturating_add(avail);
                }
                Some("cooldown") | Some("circuit_open") => {
                    if skip.as_deref() == Some("cooldown")
                        && let Some(err) =
                            self.check_pinned_cooldown_overflow(&ep.id, req, &health, now_ms)
                    {
                        return Err(err);
                    }
                    possible_openai += 1;
                }
                Some(_) => {}
            }
        }

        let mut possible_cli = 0usize;
        let mut free_cli = 0usize;
        if req.family.is_none()
            && req.required_capabilities.is_empty()
            && self.cli_driver.is_available()
        {
            for acc in &self.config.cli_accounts {
                if self.cli_account_statically_possible(acc, req, &probes) {
                    possible_cli += 1;
                }
                if self
                    .cli_skip_reason_for(acc, req, &health, &probes, now_ms)
                    .is_none()
                {
                    let g = &self.cli_guards[&acc.account];
                    let cap = self.effective_cli_concurrency(&acc.account, &health);
                    free_cli = free_cli.saturating_add(cap.saturating_sub(g.limiter.in_flight()));
                }
            }
        }

        let effective_free_openai = free_openai.saturating_sub(pending_non_cli);
        let overflow_non_cli = pending_non_cli.saturating_sub(free_openai);
        let effective_free_cli = free_cli
            .saturating_sub(pending_cli.saturating_add(overflow_non_cli))
            .min(
                hg.effective_cli_concurrency
                    .saturating_sub(cli_global_in_flight),
            );

        if possible_openai == 0 && possible_cli == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        if (effective_free_openai == 0 && effective_free_cli == 0)
            || global_in_flight >= hg.effective_global_concurrency
        {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        Ok(ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        })
    }

    pub fn try_reserve_writer_permit(
        &self,
        req: &WriterDispatchRequest,
        now_ms: u64,
    ) -> Result<WriterPermits<'_>, AdmissionCheck> {
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let cap = self.evaluate_writer_admission_capacity(
            req,
            now_ms,
            &health,
            &probes,
            hg.effective_cli_concurrency,
        );
        if cap.possible_total == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        let global_in_flight = self.global_limiter.in_flight();
        let writer_in_flight = self.writer_limiter.in_flight();
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        if hg.state == HostPressureState::Paused
            || eff_global == 0
            || eff_writer == 0
            || global_in_flight >= eff_global
            || writer_in_flight >= eff_writer
            || (cap.possible_healthy > 0 && cap.effective_free_healthy == 0)
            || (cap.possible_healthy == 0 && cap.effective_free_total == 0)
        {
            return Err(AdmissionCheck::BusyWaitable);
        }

        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let writer_permit = match self.writer_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        let batch_permit = match self.batch_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(writer_permit);
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        Ok(WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            _batch_permit: Some(batch_permit),
            cli_global_permit: None,
            _notify: SlotNotifyGuard(self),
        })
    }

    pub fn try_reserve_writer_permits(
        &self,
        now_ms: u64,
    ) -> Result<WriterPermits<'_>, AdmissionCheck> {
        if !self.cli_driver.is_available() {
            return Err(AdmissionCheck::PermanentUnavailable(
                "dispatch.mjs not found".into(),
            ));
        }
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let sum_cli_in_flight: usize = self
            .config
            .cli_accounts
            .iter()
            .map(|acc| self.cli_guards[&acc.account].limiter.in_flight())
            .sum();
        let cli_global_in_flight = self.cli_global_limiter.in_flight();
        let pending_cli = cli_global_in_flight.saturating_sub(sum_cli_in_flight);

        let mut possible = 0usize;
        let mut free_writer = 0usize;
        for acc in &self.config.cli_accounts {
            if acc.isolation.eq_ignore_ascii_case("readonly") {
                continue;
            }
            let probe_blocked = probes.get(&acc.account).is_some_and(|p| {
                matches!(
                    p.budget_state,
                    CliBudgetState::BlockedHuman
                        | CliBudgetState::Hold
                        | CliBudgetState::Unavailable
                )
            });
            if acc.enabled && !probe_blocked {
                possible += 1;
            }
            if self.cli_account_eligible(acc, &health, &probes, now_ms) {
                let g = &self.cli_guards[&acc.account];
                let cap = self.effective_cli_concurrency(&acc.account, &health);
                free_writer = free_writer.saturating_add(cap.saturating_sub(g.limiter.in_flight()));
            }
        }
        let effective_free = free_writer.saturating_sub(pending_cli);
        if possible == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(
                "no healthy writer-capable CLI account available".into(),
            ));
        }
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;
        if effective_free == 0
            || hg.state == HostPressureState::Paused
            || eff_global == 0
            || eff_writer == 0
            || eff_cli == 0
            || self.global_limiter.in_flight() >= eff_global
            || self.writer_limiter.in_flight() >= eff_writer
            || cli_global_in_flight >= eff_cli
        {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let writer_permit = match self.writer_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        let batch_permit = match self.batch_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(writer_permit);
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        let cli_global_permit = match self.cli_global_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(batch_permit);
                drop(writer_permit);
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        Ok(WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            _batch_permit: Some(batch_permit),
            cli_global_permit: Some(cli_global_permit),
            _notify: SlotNotifyGuard(self),
        })
    }

    /// Refresh CLI account quota/health cache via `dispatch.mjs report` when missing or stale.
    pub fn probe_cli_if_needed(&self, force: bool, cancel: &AtomicBool) -> Result<(), PoolError> {
        if !self.cli_driver.is_available() || self.config.cli_accounts.is_empty() {
            return Ok(());
        }
        let now = wall_now_ms();
        {
            let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
            if !force
                && cache.probed_at_ms > 0
                && now.saturating_sub(cache.probed_at_ms) < CLI_PROBE_TTL_MS
            {
                return Ok(());
            }
        }
        let probes = self.cli_driver.probe_all(cancel)?;
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        cache.probes = probes;
        cache.probed_at_ms = wall_now_ms();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scheduler_with_pinned_cooldown(
        queue_wait_ms: u64,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> PoolScheduler {
        let mut config = PoolConfig::default();
        config.policy.queue_wait_ms = queue_wait_ms;
        config.policy.host_guard_enabled = false;
        config.endpoints.push(EndpointConfig {
            id: "ep_pinned".into(),
            family: "openai".into(),
            base_url: "http://127.0.0.1:8080/v1".into(),
            model: "gpt-test".into(),
            cost_tier: CostTier::FreePool,
            ..EndpointConfig::default()
        });
        let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
        ledger
            .record_slot_failure("ep_pinned", "http_429", cooldown_until_ms, now_ms)
            .expect("record cooldown");
        PoolScheduler::new(config, ledger).expect("scheduler")
    }

    #[test]
    fn pinned_slot_cooldown_exceeding_queue_wait_returns_permanent_unavailable() {
        let now_ms = 1_000_000;
        let scheduler = scheduler_with_pinned_cooldown(10_000, now_ms + 30_000, now_ms);
        let mut req = DispatchRequest::simple("hello", CostTier::FreePool);
        req.slot_id = Some("ep_pinned".into());

        let err = scheduler
            .try_reserve_readonly_permit(&req, now_ms)
            .expect_err("expected PermanentUnavailable");
        match err {
            AdmissionCheck::PermanentUnavailable(msg) => {
                assert!(
                    msg.contains(
                        "pinned slot `ep_pinned` is in cooldown for 30s (exceeds queue_wait_ms=10s)"
                    ),
                    "unexpected message: {msg}"
                );
            }
            other => panic!("expected PermanentUnavailable, got {other:?}"),
        }
    }

    #[test]
    fn pinned_slot_cooldown_within_queue_wait_returns_busy_waitable() {
        let now_ms = 1_000_000;
        let scheduler = scheduler_with_pinned_cooldown(10_000, now_ms + 5_000, now_ms);
        let mut req = DispatchRequest::simple("hello", CostTier::FreePool);
        req.slot_id = Some("ep_pinned".into());

        let err = scheduler
            .try_reserve_readonly_permit(&req, now_ms)
            .expect_err("expected BusyWaitable");
        assert_eq!(err, AdmissionCheck::BusyWaitable);
    }
}
