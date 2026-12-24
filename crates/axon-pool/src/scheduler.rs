//! Cost-capped, circuit-breaking scheduler for the pure-Rust AXON compute pool.

use std::collections::BTreeMap;
use std::env;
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
use crate::http::post_openai_chat;
use crate::ledger::{
    DispatchFailureClass, DispatchFinish, DispatchStart, LedgerSummary, LogicalTaskDeliveryCost,
    PoolLedger, SlotHealth, StageTimings, StoredDispatchVerification, VerificationOutcome,
};

const DEFAULT_FAILURE_THRESHOLD: u32 = 2;
const DEFAULT_OPEN_DURATION_MS: u64 = 15_000;
pub(crate) const BASE_COOLDOWN_MS: u64 = 15_000;
pub(crate) const MAX_COOLDOWN_MS: u64 = 300_000;
pub(crate) const AUTH_COOLDOWN_MS: u64 = 300_000;
pub(crate) const RATE_LIMIT_BASE_COOLDOWN_MS: u64 = 20_000;
const CLI_PROBE_TTL_MS: u64 = 60_000;
pub const DEFAULT_LOGICAL_BUDGET_UNIT: &str = "pool_logical_units";
pub const DEFAULT_LOGICAL_INITIAL_BUDGET: u64 = 100;
pub const DEFAULT_LOGICAL_RESERVE_AMOUNT: u64 = 10;

/// Optional kernel budget linkage for a pool dispatch.
///
/// Separates total budget accounting (`axon-core::BudgetAccount`) from concurrency & cooldown windows.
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
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Request submitted to [`PoolScheduler::dispatch_openai`] or [`PoolScheduler::dispatch_readonly`].
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub request_id: String,
    pub messages: Vec<ChatMessage>,
    pub model: Option<String>,
    pub family: Option<String>,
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
    _global_permit: PermitGuard<'a>,
    _notify: SlotNotifyGuard<'a>,
}

#[derive(Debug)]
pub struct WriterPermits<'a> {
    pub(crate) _global_permit: PermitGuard<'a>,
    pub(crate) _writer_permit: PermitGuard<'a>,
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
enum ReadonlyCandidate<'a> {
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
    pub(crate) cli_global_limiter: BackpressureLimiter,
    pub(crate) guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_driver: CliDriver,
    pub(crate) cli_probes: Mutex<CliProbeCache>,
    pub(crate) scheduling_mode: PoolSchedulingMode,
    pub(crate) online_policy: OnlineRoutingPolicy,
    pub(crate) host_guard: Mutex<HostGuard>,
    admission_lock: Mutex<()>,
    slot_notify_epoch: Mutex<u64>,
    slot_notify_cv: Condvar,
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
            cli_global_limiter,
            guards,
            cli_guards,
            cli_driver,
            cli_probes: Mutex::new(CliProbeCache::default()),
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

    /// Current online routing policy.
    pub fn online_policy(&self) -> &OnlineRoutingPolicy {
        &self.online_policy
    }

    /// Current scheduling mode.
    pub fn scheduling_mode(&self) -> PoolSchedulingMode {
        self.scheduling_mode
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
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
                    free_cli = free_cli
                        .saturating_add(acc.max_concurrency.saturating_sub(g.limiter.in_flight()));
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

        let filter_req = req.to_filter_request();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let mut possible_http = 0usize;
        let mut free_http = 0usize;
        for ep in &self.config.endpoints {
            if !ep.writer_capable() {
                continue;
            }
            let skip = self.skip_reason_for(ep, ceiling, &filter_req, &health, now_ms);
            match skip.as_deref() {
                None => {
                    possible_http += 1;
                    let g = &self.guards[&ep.id];
                    free_http = free_http
                        .saturating_add(ep.max_concurrency.saturating_sub(g.limiter.in_flight()));
                }
                Some("cooldown") | Some("circuit_open") => {
                    possible_http += 1;
                }
                Some(_) => {}
            }
        }

        let mut possible_cli = 0usize;
        let mut free_cli = 0usize;
        let family_allows_cli = req
            .family
            .as_deref()
            .is_none_or(|f| f.eq_ignore_ascii_case("gemini"));
        if family_allows_cli && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                if self.cli_account_statically_possible(acc, &filter_req, &probes) {
                    possible_cli += 1;
                }
                if self
                    .cli_skip_reason_for(acc, &filter_req, &health, &probes, now_ms)
                    .is_none()
                {
                    let g = &self.cli_guards[&acc.account];
                    free_cli = free_cli
                        .saturating_add(acc.max_concurrency.saturating_sub(g.limiter.in_flight()));
                }
            }
        }

        if possible_http == 0 && possible_cli == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let global_in_flight = self.global_limiter.in_flight();
        let writer_in_flight = self.writer_limiter.in_flight();
        let cli_global_in_flight = self.cli_global_limiter.in_flight();
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;

        if hg.state == HostPressureState::Paused
            || eff_global == 0
            || eff_writer == 0
            || global_in_flight >= eff_global
            || writer_in_flight >= eff_writer
        {
            return Err(AdmissionCheck::BusyWaitable);
        }

        let effective_free_cli = free_cli.min(eff_cli.saturating_sub(cli_global_in_flight));
        if free_http == 0 && effective_free_cli == 0 {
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
        Ok(WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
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
                free_writer = free_writer
                    .saturating_add(acc.max_concurrency.saturating_sub(g.limiter.in_flight()));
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
        let cli_global_permit = match self.cli_global_limiter.try_acquire() {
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

    /// Record post-execution verification outcome without mutating dispatch status, cost, or latency.
    pub fn record_verification(
        &self,
        request_id: &str,
        update: &StoredDispatchVerification<'_>,
    ) -> Result<bool, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.record_verification(request_id, update)
    }

    /// Summarize cumulative delivery cost across all attempts of `logical_task_id`.
    pub fn summarize_logical_task_cost(
        &self,
        logical_task_id: &str,
    ) -> Result<LogicalTaskDeliveryCost, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.summarize_logical_task_cost(logical_task_id)
    }

    /// Compute the deterministic online routing decision snapshot for OpenAI endpoints (read-only).
    pub fn evaluate_online_openai_routing(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> OnlineRoutingDecision {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health().unwrap_or_default();
            let (scoped, global) = ledger
                .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            let bctx = req.budget.as_ref().map(|spec| {
                let mut avail = spec.initial_budget;
                let mut unk = 0u64;
                if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                    && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
                {
                    avail = row.available;
                    unk = row.unknown_pending_count;
                }
                OnlineBudgetContext {
                    available_budget: avail,
                    unknown_pending_count: unk,
                    estimated_reserve: spec.reserve_amount,
                }
            });
            (health, scoped, global, total, bctx)
        };
        let mut cands = Vec::with_capacity(self.config.endpoints.len());
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            let scoped_samples = map_observations(scoped_obs.get(&ep.id));
            let global_samples = map_observations(global_obs.get(&ep.id));
            let hs = to_health_snapshot(health.get(&ep.id));
            let profile = build_slot_profile_from_split(
                &ep.id,
                Some(&profile_key),
                to_online_tier(ep.cost_tier),
                ep.rank,
                &scoped_samples,
                &global_samples,
                &hs,
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: skip.is_none(),
                skip_reason: skip,
            });
        }
        rank_online_slots(
            &cands,
            to_online_tier(req.max_cost_tier),
            to_online_tier(self.config.policy.max_cost_tier),
            budget_ctx.as_ref(),
            total_dispatches,
            &self.online_policy,
        )
    }

    /// Build a bounded, same-tier, budget-gated Best-of-N execution plan without dispatching.
    pub fn plan_best_of_n(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> Result<(BestOfNPlan, OnlineRoutingDecision), PoolError> {
        if req.best_of_n == 0 || req.best_of_n > HARD_MAX_BEST_OF_N {
            return Err(PoolError::InvalidRequest(format!(
                "best_of_n={} out of bounds (must be in 1..={HARD_MAX_BEST_OF_N})",
                req.best_of_n
            )));
        }
        let capped_n = req.best_of_n.min(self.config.policy.max_best_of_n);
        let decision = self.evaluate_online_openai_routing(req, now_ms);
        if decision.ranked.is_empty() {
            let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        let top_tier = decision.ranked[0].cost_tier;
        let same_tier: Vec<String> = decision
            .ranked
            .iter()
            .filter(|r| r.cost_tier == top_tier)
            .map(|r| r.slot_id.clone())
            .collect();
        let cost_tier = Some(from_online_tier(top_tier));
        if capped_n == 1 {
            let degraded = req.best_of_n > 1;
            let reason = if degraded {
                "best_of_n_capped_by_policy"
            } else {
                "single_dispatch"
            };
            return Ok((
                BestOfNPlan {
                    requested_n: req.best_of_n,
                    effective_n: 1,
                    degraded_to_single: degraded,
                    reason: reason.to_string(),
                    selected_slots: vec![same_tier[0].clone()],
                    cost_tier,
                },
                decision,
            ));
        }
        if same_tier.len() < 2 {
            return Ok((
                BestOfNPlan {
                    requested_n: req.best_of_n,
                    effective_n: 1,
                    degraded_to_single: true,
                    reason: "best_of_n_degraded_insufficient_slots".to_string(),
                    selected_slots: vec![same_tier[0].clone()],
                    cost_tier,
                },
                decision,
            ));
        }
        let (effective_n, degraded_to_single, reason) = if let Some(spec) = &req.budget {
            let (available, unknown_pending) = {
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut avail = spec.initial_budget;
                let mut unk = 0u64;
                if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                    && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
                {
                    avail = row.available;
                    unk = row.unknown_pending_count;
                }
                (avail, unk)
            };
            if available < spec.reserve_amount {
                return Err(PoolError::NoEligibleEndpoint(
                    "insufficient budget for even single reservation".into(),
                ));
            }
            if unknown_pending > 0 {
                (1, true, "best_of_n_degraded_unknown_pending")
            } else {
                let affordable_n = (available / spec.reserve_amount.max(1)) as usize;
                let target_n = capped_n.min(same_tier.len());
                if affordable_n < target_n {
                    if affordable_n >= 2 {
                        (affordable_n, false, "best_of_n_reduced_budget")
                    } else {
                        (1, true, "best_of_n_degraded_insufficient_budget")
                    }
                } else {
                    (target_n, false, "best_of_n_active")
                }
            }
        } else {
            (1, true, "best_of_n_degraded_missing_budget")
        };
        Ok((
            BestOfNPlan {
                requested_n: req.best_of_n,
                effective_n,
                degraded_to_single,
                reason: reason.to_string(),
                selected_slots: same_tier.into_iter().take(effective_n).collect(),
                cost_tier,
            },
            decision,
        ))
    }

    /// Execute a bounded, same-tier Best-of-N race across OpenAI endpoints with early loser
    /// cancellation, optional isolated worktrees, persisted verification outcomes, and full cost
    /// accounting (including cancelled/discarded attempts).
    pub fn dispatch_best_of_n<V>(
        &self,
        req: &DispatchRequest,
        repo_root: Option<&Path>,
        worktree_base_dir: Option<&Path>,
        owned_files: &[String],
        cancel: &AtomicBool,
        verifier: V,
    ) -> Result<BestOfNResult, PoolError>
    where
        V: Fn(&DispatchReceipt, Option<&Path>) -> BestOfNCandidateOutcome + Sync,
    {
        let now_ms = wall_now_ms();
        let (mut plan, decision) = self.plan_best_of_n(req, now_ms)?;
        let logical_task_id = req
            .effective_logical_task_id()
            .map(str::to_string)
            .unwrap_or_else(|| format!("ltask_{}", req.request_id));

        let mut permits = Vec::with_capacity(plan.effective_n);
        for _ in 0..plan.effective_n {
            match self.global_limiter.try_acquire() {
                Ok(p) => permits.push(p),
                Err(_) => break,
            }
        }
        if permits.is_empty() {
            return Err(PoolError::NoEligibleEndpoint(
                "global concurrency limit reached".into(),
            ));
        }
        if permits.len() < plan.effective_n {
            plan.effective_n = permits.len();
            plan.selected_slots.truncate(plan.effective_n);
            if plan.effective_n == 1 {
                plan.degraded_to_single = true;
            }
            plan.reason = "best_of_n_reduced_concurrency".to_string();
        }

        let group_cancel = AtomicBool::new(cancel.load(Ordering::Acquire));
        let winner_claimed = AtomicBool::new(false);
        let use_multi_suffix = plan.effective_n >= 2;

        type BestOfNThreadOutcome = (
            BestOfNAttemptSummary,
            Option<(DispatchReceipt, Option<PathBuf>)>,
        );
        let outcomes: Vec<BestOfNThreadOutcome> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(plan.effective_n);
            for (k, slot_id) in plan.selected_slots.iter().enumerate() {
                let mut cand_req = req.clone();
                cand_req.logical_task_id = Some(logical_task_id.clone());
                if use_multi_suffix {
                    cand_req.request_id = format!("{}_bon{}", req.request_id, k + 1);
                    if let Some(ref mut spec) = cand_req.budget {
                        spec.task_id = format!("{}_bon{}", spec.task_id, k + 1);
                        spec.logical_task_id = logical_task_id.clone();
                    }
                } else if let Some(ref mut spec) = cand_req.budget {
                    spec.logical_task_id = logical_task_id.clone();
                }
                let ep_opt = self.config.endpoints.iter().find(|e| e.id == *slot_id);
                let route_owned = decision
                    .ranked
                    .iter()
                    .find(|r| r.slot_id == *slot_id)
                    .map(|r| {
                        (
                            r.reason.clone(),
                            decision.snapshot_sha256.clone(),
                            decision.compact_event_tag.clone(),
                        )
                    });
                let logical_task_ref = &logical_task_id;
                let group_cancel_ref = &group_cancel;
                let winner_claimed_ref = &winner_claimed;
                let verifier_ref = &verifier;
                handles.push(scope.spawn(move || {
                    let Some(ep) = ep_opt else {
                        return (
                            BestOfNAttemptSummary {
                                request_id: cand_req.request_id,
                                slot_id: slot_id.clone(),
                                won: false,
                                cancelled: false,
                                generation_ok: false,
                                verification_outcome: VerificationOutcome::Unverified,
                                error: Some("slot_not_found".into()),
                                worktree_retained: false,
                            },
                            None,
                        );
                    };
                    let mut wt = if let (Some(repo), Some(wt_base)) = (repo_root, worktree_base_dir)
                        && !owned_files.is_empty()
                    {
                        match crate::worktree::IsolatedWorktree::create_for_attempt(
                            repo,
                            wt_base,
                            owned_files,
                            logical_task_ref,
                            &cand_req.request_id,
                            cand_req.budget.as_ref().map(|b| b.run_id.as_str()),
                            None,
                            Some(&ep.id),
                            wall_now_ms(),
                        ) {
                            Ok(w) => {
                                if let Err(e) = w.assert_clean_fresh() {
                                    w.cleanup();
                                    return (
                                        BestOfNAttemptSummary {
                                            request_id: cand_req.request_id,
                                            slot_id: ep.id.clone(),
                                            won: false,
                                            cancelled: false,
                                            generation_ok: false,
                                            verification_outcome: VerificationOutcome::Unverified,
                                            error: Some(e.to_string()),
                                            worktree_retained: false,
                                        },
                                        None,
                                    );
                                }
                                let mut w = w;
                                let _ = w.mark_dispatched(Some(&ep.id));
                                Some(w)
                            }
                            Err(e) => {
                                return (
                                    BestOfNAttemptSummary {
                                        request_id: cand_req.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: false,
                                        generation_ok: false,
                                        verification_outcome: VerificationOutcome::Unverified,
                                        error: Some(e.to_string()),
                                        worktree_retained: false,
                                    },
                                    None,
                                );
                            }
                        }
                    } else {
                        None
                    };

                    let route_meta = route_owned
                        .as_ref()
                        .map(|(r, s, t)| (r.as_str(), s.as_str(), t.as_str()));
                    let call = self.try_openai_slot_with_route(
                        ep,
                        &cand_req,
                        0,
                        now_ms,
                        0,
                        group_cancel_ref,
                        route_meta,
                        None,
                    );
                    match call {
                        Ok(Some(receipt)) => {
                            if group_cancel_ref.load(Ordering::Acquire) {
                                if let Some(w) = wt.take() {
                                    w.cleanup();
                                }
                                return (
                                    BestOfNAttemptSummary {
                                        request_id: receipt.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: true,
                                        generation_ok: true,
                                        verification_outcome: VerificationOutcome::Unverified,
                                        error: Some("cancelled_after_winner".into()),
                                        worktree_retained: false,
                                    },
                                    None,
                                );
                            }
                            let wt_path = wt.as_ref().map(|w| w.worktree_path());
                            let v_out = verifier_ref(&receipt, wt_path);
                            let _ = self.record_verification(
                                &receipt.request_id,
                                &StoredDispatchVerification {
                                    outcome: v_out.outcome,
                                    failure_signature: v_out.failure_signature.as_deref(),
                                    tests_run: v_out.tests_run,
                                    baseline_tests_run: v_out.baseline_tests_run,
                                    verify_ms: v_out.verify_ms,
                                },
                            );
                            if v_out.outcome == VerificationOutcome::VerifiedOk {
                                if winner_claimed_ref
                                    .compare_exchange(
                                        false,
                                        true,
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                    )
                                    .is_ok()
                                {
                                    group_cancel_ref.store(true, Ordering::Release);
                                    let (retained, winner_wt_path) = match wt.take() {
                                        Some(mut w) => {
                                            let ok = w.mark_retained_completed().is_ok();
                                            let p = w.worktree_path().to_path_buf();
                                            (ok, Some(p))
                                        }
                                        None => (false, None),
                                    };
                                    (
                                        BestOfNAttemptSummary {
                                            request_id: receipt.request_id.clone(),
                                            slot_id: ep.id.clone(),
                                            won: true,
                                            cancelled: false,
                                            generation_ok: true,
                                            verification_outcome: v_out.outcome,
                                            error: None,
                                            worktree_retained: retained,
                                        },
                                        Some((receipt, winner_wt_path)),
                                    )
                                } else {
                                    if let Some(w) = wt.take() {
                                        w.cleanup();
                                    }
                                    (
                                        BestOfNAttemptSummary {
                                            request_id: receipt.request_id,
                                            slot_id: ep.id.clone(),
                                            won: false,
                                            cancelled: true,
                                            generation_ok: true,
                                            verification_outcome: v_out.outcome,
                                            error: Some("lost_race_after_verify".into()),
                                            worktree_retained: false,
                                        },
                                        None,
                                    )
                                }
                            } else {
                                if let Some(w) = wt.take() {
                                    w.cleanup();
                                }
                                (
                                    BestOfNAttemptSummary {
                                        request_id: receipt.request_id,
                                        slot_id: ep.id.clone(),
                                        won: false,
                                        cancelled: false,
                                        generation_ok: true,
                                        verification_outcome: v_out.outcome,
                                        error: v_out.failure_signature,
                                        worktree_retained: false,
                                    },
                                    None,
                                )
                            }
                        }
                        Ok(None) => {
                            if let Some(w) = wt.take() {
                                w.cleanup();
                            }
                            (
                                BestOfNAttemptSummary {
                                    request_id: cand_req.request_id,
                                    slot_id: ep.id.clone(),
                                    won: false,
                                    cancelled: false,
                                    generation_ok: false,
                                    verification_outcome: VerificationOutcome::Unverified,
                                    error: Some("slot_busy_or_circuit_open".into()),
                                    worktree_retained: false,
                                },
                                None,
                            )
                        }
                        Err(err) => {
                            if let Some(w) = wt.take() {
                                w.cleanup();
                            }
                            let is_cancelled = matches!(err, PoolError::Cancelled);
                            (
                                BestOfNAttemptSummary {
                                    request_id: cand_req.request_id,
                                    slot_id: ep.id.clone(),
                                    won: false,
                                    cancelled: is_cancelled,
                                    generation_ok: false,
                                    verification_outcome: VerificationOutcome::Unverified,
                                    error: Some(err.to_string()),
                                    worktree_retained: false,
                                },
                                None,
                            )
                        }
                    }
                }));
            }
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(res) => res,
                    Err(_) => (
                        BestOfNAttemptSummary {
                            request_id: String::new(),
                            slot_id: String::new(),
                            won: false,
                            cancelled: false,
                            generation_ok: false,
                            verification_outcome: VerificationOutcome::Unverified,
                            error: Some("candidate_thread_panicked".into()),
                            worktree_retained: false,
                        },
                        None,
                    ),
                })
                .collect()
        });
        drop(permits);

        let mut attempts = Vec::with_capacity(outcomes.len());
        let mut winner_receipt = None;
        let mut winner_worktree_path = None;
        for (summary, maybe_win) in outcomes {
            if let Some((rec, wt_path)) = maybe_win {
                winner_receipt = Some(rec);
                winner_worktree_path = wt_path;
            }
            attempts.push(summary);
        }
        let delivery_cost = self.summarize_logical_task_cost(&logical_task_id)?;
        Ok(BestOfNResult {
            plan,
            logical_task_id,
            winner_receipt,
            winner_worktree_path,
            attempts,
            delivery_cost,
        })
    }

    /// Return eligible enabled OpenAI endpoints under the strict cost ceiling.
    /// In `OnlineFeedback` mode, uses capability-only profiles, exploration protection, and
    /// budget-gated escalation; in `LegacyStatic` mode, orders by `(cost_tier, rank, id)`.
    pub fn select_candidates(&self, req: &DispatchRequest, now_ms: u64) -> Vec<&EndpointConfig> {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let health = self
            .ledger
            .lock()
            .ok()
            .and_then(|l| l.load_slot_health().ok())
            .unwrap_or_default();
        if self.scheduling_mode == PoolSchedulingMode::OnlineFeedback {
            let decision = self.evaluate_online_openai_routing(req, now_ms);
            let mut out = Vec::with_capacity(decision.ranked.len());
            for item in &decision.ranked {
                if let Some(ep) = self.config.endpoints.iter().find(|e| e.id == item.slot_id) {
                    out.push(ep);
                }
            }
            return out;
        }
        let mut out: Vec<&EndpointConfig> = self
            .config
            .endpoints
            .iter()
            .filter(|ep| {
                self.skip_reason_for(ep, ceiling, req, &health, now_ms)
                    .is_none()
            })
            .collect();
        out.sort_by(|a, b| {
            a.cost_tier
                .cmp(&b.cost_tier)
                .then_with(|| a.rank.cmp(&b.rank))
                .then_with(|| a.id.cmp(&b.id))
        });
        out
    }

    /// Return `(free_readonly_idle, free_writer_idle)` for `axon_status` under `free_pool`.
    pub fn free_lane_counts(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<(u64, u64), PoolError> {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused {
            return Ok((0, 0));
        }
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;

        let global_free = eff_global.saturating_sub(self.global_limiter.in_flight());
        if global_free == 0 {
            return Ok((0, 0));
        }
        let writer_free = eff_writer.saturating_sub(self.writer_limiter.in_flight());

        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut openai_free = 0usize;
        let mut http_write_free = 0usize;
        for ep in &self.config.endpoints {
            if self
                .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                .is_some()
            {
                continue;
            }
            let g = &self.guards[&ep.id];
            let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
            openai_free = openai_free.saturating_add(avail);
            if allow_writer && ep.supports_tools {
                http_write_free = http_write_free.saturating_add(avail);
            }
        }

        let cli_global_free = eff_cli.saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_read_free = 0usize;
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if !self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                let avail = acc.max_concurrency.saturating_sub(g.limiter.in_flight());
                if avail > 0 {
                    cli_read_free = cli_read_free.saturating_add(avail);
                    if allow_writer && !acc.isolation.eq_ignore_ascii_case("readonly") {
                        cli_write_free = cli_write_free.saturating_add(avail);
                    }
                }
            }
        }
        let cli_read_capped = cli_read_free.min(cli_global_free);
        let cli_write_capped = cli_write_free.min(cli_global_free);

        let total_read = openai_free.saturating_add(cli_read_capped).min(global_free);
        let total_write = http_write_free
            .saturating_add(cli_write_capped)
            .min(writer_free)
            .min(global_free);
        Ok((total_read as u64, total_write as u64))
    }

    /// Dispatch a read-only request across free OpenAI endpoints and CLI accounts (and paid tiers only if authorized).
    pub fn dispatch_readonly(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let permit = ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_readonly_with_permit(req, permit, 0, cancel)
    }

    /// Dispatch a read-only request using a pre-reserved [`ReadonlyPermit`].
    pub fn dispatch_readonly_with_permit(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_readonly_with_permit_and_observer(req, permit, queue_wait_ms, cancel, None)
    }

    /// Dispatch a read-only request using a pre-reserved [`ReadonlyPermit`] and an optional live observer.
    pub fn dispatch_readonly_with_permit_and_observer(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
    ) -> Result<DispatchReceipt, PoolError> {
        if req.family.is_some() || !req.required_capabilities.is_empty() {
            return self.dispatch_openai_with_permit_and_observer(
                req,
                permit,
                queue_wait_ms,
                cancel,
                observer,
            );
        }
        if let Some(ref cb) = observer {
            cb(DispatchLiveEvent::Stage {
                stage: "probing_slots",
                detail: None,
            });
        }
        // Opportunistically refresh CLI probe cache once per TTL; never block OpenAI fallback on probe error.
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut cands: Vec<OnlineSlotCandidate> = Vec::new();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (scoped_obs, global_obs) = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
            .unwrap_or_default();
        let total_dispatches = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .summary_counts()
            .map(|s| s.total_dispatches)
            .unwrap_or(0);
        let budget_ctx = req.budget.as_ref().map(|spec| {
            let mut avail = spec.initial_budget;
            let mut unk = 0u64;
            if let Ok(ledger) = self.ledger.lock()
                && let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
            {
                avail = row.available;
                unk = row.unknown_pending_count;
            }
            OnlineBudgetContext {
                available_budget: avail,
                unknown_pending_count: unk,
                estimated_reserve: spec.reserve_amount,
            }
        });

        let mut free_candidates: Vec<(i32, u8, u8, String, ReadonlyCandidate<'_>)> = Vec::new();
        let mut paid_candidates: Vec<(CostTier, i32, String, &EndpointConfig)> = Vec::new();
        let mut ep_by_id: BTreeMap<String, &EndpointConfig> = BTreeMap::new();
        let mut cli_by_id: BTreeMap<String, &CliAccountConfig> = BTreeMap::new();
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            ep_by_id.insert(ep.id.clone(), ep);
            let profile = build_slot_profile_from_split(
                &ep.id,
                Some(&profile_key),
                to_online_tier(ep.cost_tier),
                ep.rank,
                &map_observations(scoped_obs.get(&ep.id)),
                &map_observations(global_obs.get(&ep.id)),
                &to_health_snapshot(health.get(&ep.id)),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            cands.push(OnlineSlotCandidate {
                profile,
                eligible_now: skip.is_none(),
                skip_reason: skip.clone(),
            });
            if skip.is_some() {
                continue;
            }
            if ep.cost_tier == CostTier::FreePool {
                free_candidates.push((ep.rank, 0, 0, ep.id.clone(), ReadonlyCandidate::OpenAi(ep)));
            } else {
                paid_candidates.push((ep.cost_tier, ep.rank, ep.id.clone(), ep));
            }
        }
        if self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                let slot_id = format!("cli:{}", acc.account);
                let cli_skip =
                    self.cli_skip_reason_for(acc, req, &health, &probes_snapshot, now_ms);
                let eligible = cli_skip.is_none();
                cli_by_id.insert(slot_id.clone(), acc);
                let profile = build_slot_profile_from_split(
                    &slot_id,
                    Some(&profile_key),
                    OnlineCostTier::FreePool,
                    acc.rank,
                    &map_observations(scoped_obs.get(&slot_id)),
                    &map_observations(global_obs.get(&slot_id)),
                    &to_health_snapshot(health.get(&slot_id)),
                    now_ms,
                    &self.online_policy,
                )
                .with_max_output_tokens(acc.max_output_tokens);
                cands.push(OnlineSlotCandidate {
                    profile,
                    eligible_now: eligible,
                    skip_reason: cli_skip,
                });
                if !eligible {
                    continue;
                }
                let conserve_rank = probes_snapshot
                    .get(&acc.account)
                    .is_some_and(|p| p.budget_state == CliBudgetState::Conserve)
                    as u8;
                free_candidates.push((
                    acc.rank,
                    conserve_rank,
                    1,
                    acc.account.clone(),
                    ReadonlyCandidate::Cli(acc),
                ));
            }
        }
        free_candidates.sort_by(|a, b| (a.0, a.1, a.2, &a.3).cmp(&(b.0, b.1, b.2, &b.3)));
        paid_candidates.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));

        let decision_opt =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &cands,
                    to_online_tier(req.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    budget_ctx.as_ref(),
                    total_dispatches,
                    &self.online_policy,
                )
            });

        let demoted_by_id: BTreeMap<String, bool> = cands
            .iter()
            .map(|c| (c.profile.slot_id.clone(), c.profile.capability_demoted))
            .collect();

        type RouteMeta = (String, String, String);
        let mut ordered: Vec<(ReadonlyCandidate<'_>, Option<RouteMeta>)> =
            if let Some(ref dec) = decision_opt {
                dec.ranked
                    .iter()
                    .filter_map(|r| {
                        let meta = (
                            r.reason.clone(),
                            dec.snapshot_sha256.clone(),
                            dec.compact_event_tag.clone(),
                        );
                        if let Some(ep) = ep_by_id.get(&r.slot_id) {
                            Some((ReadonlyCandidate::OpenAi(ep), Some(meta)))
                        } else {
                            cli_by_id
                                .get(&r.slot_id)
                                .map(|acc| (ReadonlyCandidate::Cli(acc), Some(meta)))
                        }
                    })
                    .collect()
            } else {
                free_candidates
                    .into_iter()
                    .map(|x| (x.4, None))
                    .chain(
                        paid_candidates
                            .into_iter()
                            .map(|x| (ReadonlyCandidate::OpenAi(x.3), None)),
                    )
                    .collect()
            };

        ordered.sort_by_key(|(candidate, _)| match candidate {
            ReadonlyCandidate::OpenAi(ep) => (
                demoted_by_id.get(&ep.id).copied().unwrap_or(false),
                ep.cost_tier,
                self.openai_load_key(ep),
            ),
            ReadonlyCandidate::Cli(acc) => {
                let slot_id = format!("cli:{}", acc.account);
                (
                    demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                    CostTier::FreePool,
                    self.cli_load_key(acc),
                )
            }
        });

        if ordered.is_empty() {
            drop(permit);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        let mut attempt_idx = 0usize;

        for (candidate, route_owned) in ordered {
            let route_meta = route_owned
                .as_ref()
                .map(|(r, s, t)| (r.as_str(), s.as_str(), t.as_str()));
            match candidate {
                ReadonlyCandidate::OpenAi(ep) => {
                    let res = self.try_openai_slot_with_route(
                        ep,
                        req,
                        attempt_idx,
                        now_ms,
                        queue_wait_ms,
                        cancel,
                        route_meta,
                        observer.as_ref(),
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => {
                            drop(permit);
                            return Ok(receipt);
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            let stop = matches!(
                                err,
                                PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                            );
                            last_err = Some(err);
                            if stop {
                                break;
                            }
                        }
                    }
                }
                ReadonlyCandidate::Cli(acc) => {
                    let res = self.try_cli_readonly_slot(
                        acc,
                        req,
                        &probes_snapshot,
                        attempt_idx,
                        queue_wait_ms,
                        cancel,
                        route_meta,
                        observer.as_ref(),
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => {
                            drop(permit);
                            return Ok(receipt);
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            // Never silently forward secret-rejected prompts to another backend.
                            let stop = matches!(
                                err,
                                PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                            ) || matches!(&err, PoolError::InvalidRequest(m) if m.contains("secret"));
                            last_err = Some(err);
                            if stop {
                                break;
                            }
                        }
                    }
                }
            }
        }
        drop(permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints and CLI accounts are busy".into())
        }))
    }

    /// Execute an isolated workspace writer turn on the best eligible CLI account.
    pub fn dispatch_cli_writer(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_cli_writer_with_context(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            None,
            None,
            0,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn while persisting kernel task/budget spine context.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_context(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_cli_writer_with_profile(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            logical_task_id,
            budget,
            worktree_ms,
            None,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn under a 2D task profile key, using online
    /// feedback ranking when enabled and persisting spine/routing metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_profile(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        task_profile_key: Option<&str>,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        if !self.cli_driver.is_available() {
            return Err(PoolError::NoEligibleEndpoint(
                "dispatch.mjs not found".into(),
            ));
        }
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let writer_permit = self.writer_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("writer concurrency limit reached".into())
        })?;
        let cli_global_permit = self
            .cli_global_limiter
            .try_acquire()
            .map_err(|_| PoolError::NoEligibleEndpoint("CLI concurrency limit reached".into()))?;
        let permits = WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            cli_global_permit: Some(cli_global_permit),
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_cli_writer_with_permits(
            request_id,
            prompt,
            worktree_path,
            model_override,
            timeout_ms,
            logical_task_id,
            budget,
            worktree_ms,
            task_profile_key,
            permits,
            0,
            cancel,
        )
    }

    /// Execute an isolated workspace writer turn using pre-reserved [`WriterPermits`].
    #[allow(clippy::too_many_arguments)]
    pub fn dispatch_cli_writer_with_permits(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        logical_task_id: Option<&str>,
        budget: Option<&DispatchBudgetSpec>,
        worktree_ms: u64,
        task_profile_key: Option<&str>,
        permits: WriterPermits<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let queue_t0 = Instant::now();
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let profile_key =
            normalize_task_profile_key(task_profile_key.unwrap_or(TASK_PROFILE_WRITER_OTHER));
        let (health, scoped_obs, global_obs, total_dispatches, budget_ctx) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let (scoped, global) = ledger
                .load_scoped_slot_observations(&profile_key, self.online_policy.window_size, None)
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            let bctx = budget.map(|spec| {
                let mut avail = spec.initial_budget;
                let mut unk = 0u64;
                if let Ok(rows) = ledger.store().query_budget_rows(&spec.run_id)
                    && let Some(row) = rows.iter().find(|r| r.unit == spec.budget_unit)
                {
                    avail = row.available;
                    unk = row.unknown_pending_count;
                }
                OnlineBudgetContext {
                    available_budget: avail,
                    unknown_pending_count: unk,
                    estimated_reserve: spec.reserve_amount,
                }
            });
            (health, scoped, global, total, bctx)
        };
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        type RouteMeta = (String, String, String);
        let mut demoted_by_id: BTreeMap<String, bool> = BTreeMap::new();
        let mut ordered_accounts: Vec<(&CliAccountConfig, Option<RouteMeta>)> = if self
            .scheduling_mode
            == PoolSchedulingMode::OnlineFeedback
        {
            let mut cli_by_id: BTreeMap<String, &CliAccountConfig> = BTreeMap::new();
            let mut online_cands: Vec<OnlineSlotCandidate> = Vec::new();
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                let slot_id = format!("cli:{}", acc.account);
                cli_by_id.insert(slot_id.clone(), acc);
                let eligible = self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms);
                let profile = build_slot_profile_from_split(
                    &slot_id,
                    Some(&profile_key),
                    OnlineCostTier::FreePool,
                    acc.rank,
                    &map_observations(scoped_obs.get(&slot_id)),
                    &map_observations(global_obs.get(&slot_id)),
                    &to_health_snapshot(health.get(&slot_id)),
                    now_ms,
                    &self.online_policy,
                )
                .with_max_output_tokens(acc.max_output_tokens);
                online_cands.push(OnlineSlotCandidate {
                    profile,
                    eligible_now: eligible,
                    skip_reason: (!eligible).then(|| "ineligible".to_string()),
                });
            }
            for c in &online_cands {
                demoted_by_id.insert(c.profile.slot_id.clone(), c.profile.capability_demoted);
            }
            let decision = rank_online_slots(
                &online_cands,
                OnlineCostTier::FreePool,
                to_online_tier(self.config.policy.max_cost_tier),
                budget_ctx.as_ref(),
                total_dispatches,
                &self.online_policy,
            );
            decision
                .ranked
                .iter()
                .filter_map(|r| {
                    cli_by_id.get(&r.slot_id).map(|acc| {
                        (
                            *acc,
                            Some((
                                r.reason.clone(),
                                decision.snapshot_sha256.clone(),
                                decision.compact_event_tag.clone(),
                            )),
                        )
                    })
                })
                .collect()
        } else {
            let mut candidates: Vec<(u8, i32, i64, &CliAccountConfig)> = Vec::new();
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly") {
                    continue;
                }
                if !self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms) {
                    continue;
                }
                let probe = probes_snapshot.get(&acc.account);
                let conserve_rank =
                    probe.is_some_and(|p| p.budget_state == CliBudgetState::Conserve) as u8;
                let rem_score = probe
                    .and_then(|p| p.min_remaining)
                    .map(|v| -(v * 1000.0) as i64)
                    .unwrap_or(0);
                candidates.push((conserve_rank, acc.rank, rem_score, acc));
            }
            candidates
                .sort_by(|a, b| (a.0, a.1, a.2, &a.3.account).cmp(&(b.0, b.1, b.2, &b.3.account)));
            candidates.into_iter().map(|x| (x.3, None)).collect()
        };

        ordered_accounts.sort_by_key(|(acc, _)| {
            let slot_id = format!("cli:{}", acc.account);
            (
                demoted_by_id.get(&slot_id).copied().unwrap_or(false),
                self.cli_load_key(acc),
            )
        });

        if ordered_accounts.is_empty() {
            drop(permits);
            return Err(PoolError::NoEligibleEndpoint(
                "no healthy writer-capable CLI account available".into(),
            ));
        }

        let effective_ltask = logical_task_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| budget.map(|b| b.logical_task_id.as_str()));

        let mut last_err: Option<PoolError> = None;
        for (idx, (acc, route_owned)) in ordered_accounts.into_iter().enumerate() {
            let route_reason_opt = route_owned.as_ref().map(|m| m.0.as_str());
            let route_snap_opt = route_owned.as_ref().map(|m| m.1.as_str());
            let route_event_tag = route_owned.as_ref().map(|m| m.2.as_str()).unwrap_or("");
            let _slot_notify = SlotNotifyGuard(self);
            let guards = &self.cli_guards[&acc.account];
            let Ok(slot_permit) = guards.limiter.try_acquire() else {
                continue;
            };
            let Ok(is_probe) = guards.breaker.before_call() else {
                drop(slot_permit);
                continue;
            };
            let total_queue_wait_ms =
                queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
            let probe = probes_snapshot.get(&acc.account);
            let budget_state = probe
                .map(|p| p.budget_state)
                .unwrap_or(CliBudgetState::Unknown);
            let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
            let preferred = model_override.unwrap_or(&acc.model);
            let model = pick_effective_cli_model(preferred, live_models, budget_state, true);
            let attempt_id = if idx == 0 {
                request_id.to_string()
            } else {
                format!("{request_id}-cli-{}", acc.account)
            };
            let slot_id = format!("cli:{}", acc.account);
            let secret_policy = self.config.policy.outbound_secret_policy;
            let scan = axon_security::l0_redact::scan_outbound_text(prompt, secret_policy);
            let redaction_hits = scan.hits as u32;
            let redaction_cats: Vec<String> =
                scan.categories.iter().map(|c| c.to_string()).collect();
            let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
            if redaction_hits > 0
                && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
            {
                let now_block = wall_now_ms();
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut start = DispatchStart::minimal(
                    &attempt_id,
                    "cli_account",
                    &slot_id,
                    "gemini",
                    &model,
                    CostTier::FreePool.as_str(),
                    now_block,
                );
                start.logical_task_id = effective_ltask;
                start.redaction_hits = redaction_hits;
                start.redaction_categories = redaction_cats_csv.as_deref();
                start.routing_reason = route_reason_opt;
                start.routing_snapshot_sha256 = route_snap_opt;
                start.task_profile_key = Some(profile_key.as_str());
                let _ = ledger.record_start(&start);
                let mut fin = DispatchFinish::minimal(&attempt_id, "blocked_l0", 0, now_block);
                fin.error_code = Some("l0_secret_blocked");
                fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
                fin.failure_reason = Some("l0_rejected");
                fin.timings.queue_wait_ms = total_queue_wait_ms;
                fin.timings.worktree_ms = worktree_ms;
                fin.redaction_hits = Some(redaction_hits);
                fin.redaction_categories = redaction_cats_csv.as_deref();
                fin.routing_reason = route_reason_opt;
                fin.routing_snapshot_sha256 = route_snap_opt;
                let _ = ledger.record_finish(&fin);
                drop(ledger);
                drop(slot_permit);
                drop(permits);
                return Err(PoolError::L0SecretBlocked {
                    hit_count: scan.hits,
                    categories: redaction_cats,
                });
            }
            let effective_prompt = scan.redacted_text.as_deref().unwrap_or(prompt);
            let kernel_attempt = if let Some(spec) = budget {
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                Some(reserve_kernel_attempt(
                    &mut ledger,
                    spec,
                    &attempt_id,
                    wall_now_ms(),
                )?)
            } else {
                None
            };
            let start_ms = wall_now_ms();
            {
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut start = DispatchStart::minimal(
                    &attempt_id,
                    "cli_account",
                    &slot_id,
                    "gemini",
                    &model,
                    CostTier::FreePool.as_str(),
                    start_ms,
                );
                if let Some(ref ka) = kernel_attempt {
                    start.run_id = Some(&ka.run_id);
                    start.logical_task_id = Some(&ka.logical_task_id);
                    start.task_id = Some(&ka.task_id);
                    start.attempt_id = Some(&ka.attempt_id);
                    start.reservation_id = Some(&ka.reservation_id);
                } else {
                    start.logical_task_id = effective_ltask;
                }
                start.redaction_hits = redaction_hits;
                start.redaction_categories = redaction_cats_csv.as_deref();
                start.routing_reason = route_reason_opt;
                start.routing_snapshot_sha256 = route_snap_opt;
                start.task_profile_key = Some(profile_key.as_str());
                ledger.record_start(&start)?;
            }

            let llm_t0 = Instant::now();
            let call = self.cli_driver.run_writer(
                &acc.account,
                &model,
                worktree_path,
                effective_prompt,
                timeout_ms.unwrap_or(270_000),
                cancel,
            );
            let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
            let finish_ms = wall_now_ms();
            let timings = StageTimings {
                queue_wait_ms: total_queue_wait_ms,
                worktree_ms,
                llm_wait_ms,
                ..StageTimings::default()
            };
            match call {
                Ok(res) if res.ok && !res.text.trim().is_empty() => {
                    guards.breaker.record_success();
                    self.update_cli_probe_after_run(&acc.account, &res);
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let mut fin = DispatchFinish::minimal(
                        &attempt_id,
                        "completed",
                        res.elapsed_ms,
                        finish_ms,
                    );
                    fin.timings = timings;
                    fin.routing_reason = route_reason_opt;
                    fin.routing_snapshot_sha256 = route_snap_opt;
                    ledger.record_finish(&fin)?;
                    if let Some(ref ka) = kernel_attempt {
                        let summary = if route_event_tag.is_empty() {
                            "cli writer dispatch completed".to_string()
                        } else {
                            format!("cli writer dispatch completed {route_event_tag}")
                        };
                        finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Succeeded,
                            None,
                            None,
                            &summary,
                            finish_ms,
                        )?;
                    }
                    ledger.record_slot_ok(&slot_id, finish_ms)?;
                    drop(ledger);
                    drop(slot_permit);
                    drop(permits);
                    return Ok(DispatchReceipt {
                        request_id: attempt_id,
                        slot_id,
                        family: "gemini".into(),
                        model: res.model,
                        cost_tier: CostTier::FreePool,
                        text: res.text,
                        finish_reason: "stop".into(),
                        usage: UsageReport::unknown(
                            "CLI subscription quota; token billing unknown",
                        ),
                        latency_ms: res.elapsed_ms,
                        run_id: kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
                        logical_task_id: kernel_attempt
                            .as_ref()
                            .map(|ka| ka.logical_task_id.clone())
                            .or_else(|| effective_ltask.map(str::to_string)),
                        attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
                        reservation_id: kernel_attempt.as_ref().map(|ka| ka.reservation_id.clone()),
                        prefix_hash: None,
                        prefix_bytes: 0,
                        redaction_hits,
                        redaction_categories: redaction_cats_csv,
                        routing_reason: route_reason_opt.map(str::to_string),
                        routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                        timings,
                        writer_turns: None,
                        verify_passed: None,
                    });
                }
                Ok(res) if res.ok => {
                    let err_code = "empty_receipt";
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        "empty_output",
                        err_code,
                        false,
                        res.elapsed_ms,
                        finish_ms,
                        true,
                        Some(DispatchFailureClass::Capability),
                        Some("empty_receipt"),
                        timings,
                    );
                    if let Some(ref ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let summary = if route_event_tag.is_empty() {
                            "empty receipt from cli writer slot".to_string()
                        } else {
                            format!("empty receipt from cli writer slot {route_event_tag}")
                        };
                        let _ = finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Failed,
                            None,
                            None,
                            &summary,
                            finish_ms,
                        );
                    }
                    last_err = Some(PoolError::EmptyOutput { slot_id });
                    drop(slot_permit);
                    if res.submitted {
                        break;
                    }
                }
                Ok(res) => {
                    let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
                    let is_human = is_blocked_human_error(&err_code);
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        "failed",
                        &err_code,
                        is_human || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                        res.elapsed_ms,
                        finish_ms,
                        false,
                        Some(DispatchFailureClass::Transient),
                        Some(classify_cli_failure_reason(&err_code)),
                        timings,
                    );
                    if let Some(ref ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let summary = if route_event_tag.is_empty() {
                            format!("cli writer error: {err_code}")
                        } else {
                            format!("cli writer error: {err_code} {route_event_tag}")
                        };
                        let _ = finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Failed,
                            None,
                            None,
                            &summary,
                            finish_ms,
                        );
                    }
                    if is_human {
                        self.mark_probe_blocked_human(&acc.account, &err_code);
                    }
                    let submitted = res.submitted;
                    last_err = Some(PoolError::CliDriver(format!("{}: {err_code}", acc.account)));
                    drop(slot_permit);
                    // Never resubmit a writer turn on a second account if the turn was already submitted.
                    if submitted {
                        break;
                    }
                }
                Err(err) => {
                    if matches!(err, PoolError::InvalidRequest(_)) {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let mut fin = DispatchFinish::minimal(
                            &attempt_id,
                            "failed",
                            finish_ms.saturating_sub(start_ms),
                            finish_ms,
                        );
                        fin.error_code = Some("invalid_request");
                        fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
                        fin.failure_reason = Some("l0_rejected");
                        fin.timings = timings;
                        fin.routing_reason = route_reason_opt;
                        fin.routing_snapshot_sha256 = route_snap_opt;
                        let _ = ledger.record_finish(&fin);
                        if let Some(ref ka) = kernel_attempt {
                            let summary = if route_event_tag.is_empty() {
                                "cli_invalid_request".to_string()
                            } else {
                                format!("cli_invalid_request {route_event_tag}")
                            };
                            let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
                        }
                        drop(slot_permit);
                        drop(permits);
                        return Err(err);
                    }
                    let (status_label, err_code, _, fc, fr) = classify_error(&err);
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        status_label,
                        &err_code,
                        false,
                        finish_ms.saturating_sub(start_ms),
                        finish_ms,
                        false,
                        Some(fc),
                        Some(fr),
                        timings,
                    );
                    if let Some(ref ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let summary = if route_event_tag.is_empty() {
                            format!("cli writer failed: {err_code}")
                        } else {
                            format!("cli writer failed: {err_code} {route_event_tag}")
                        };
                        let _ = finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Failed,
                            None,
                            None,
                            &summary,
                            finish_ms,
                        );
                    }
                    let stop = matches!(err, PoolError::Cancelled | PoolError::Timeout);
                    last_err = Some(err);
                    drop(slot_permit);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(permits);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all writer-capable CLI accounts are busy".into())
        }))
    }

    /// Dispatch a single OpenAI-compatible request with hard cost gating and circuit failover.
    pub fn dispatch_openai(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let permit = ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        };
        self.dispatch_openai_with_permit(req, permit, 0, cancel)
    }

    /// Dispatch a single OpenAI-compatible request using a pre-reserved [`ReadonlyPermit`].
    pub fn dispatch_openai_with_permit(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        self.dispatch_openai_with_permit_and_observer(req, permit, queue_wait_ms, cancel, None)
    }

    /// Dispatch a single OpenAI-compatible request using a pre-reserved [`ReadonlyPermit`] and an optional live observer.
    pub fn dispatch_openai_with_permit_and_observer(
        &self,
        req: &DispatchRequest,
        permit: ReadonlyPermit<'_>,
        queue_wait_ms: u64,
        cancel: &AtomicBool,
        observer: Option<DispatchLiveCallback>,
    ) -> Result<DispatchReceipt, PoolError> {
        let now_ms = wall_now_ms();
        let decision_opt = (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback)
            .then(|| self.evaluate_online_openai_routing(req, now_ms));
        let candidates: Vec<&EndpointConfig> = if let Some(ref dec) = decision_opt {
            dec.ranked
                .iter()
                .filter_map(|item| self.config.endpoints.iter().find(|e| e.id == item.slot_id))
                .collect()
        } else {
            self.select_candidates(req, now_ms)
        };
        if candidates.is_empty() {
            drop(permit);
            let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        for (idx, ep) in candidates.into_iter().enumerate() {
            let route_meta = decision_opt.as_ref().and_then(|dec| {
                dec.ranked.iter().find(|r| r.slot_id == ep.id).map(|r| {
                    (
                        r.reason.as_str(),
                        dec.snapshot_sha256.as_str(),
                        dec.compact_event_tag.as_str(),
                    )
                })
            });
            match self.try_openai_slot_with_route(
                ep,
                req,
                idx,
                now_ms,
                queue_wait_ms,
                cancel,
                route_meta,
                observer.as_ref(),
            ) {
                Ok(Some(receipt)) => {
                    drop(permit);
                    return Ok(receipt);
                }
                Ok(None) => continue,
                Err(err) => {
                    let stop = matches!(
                        err,
                        PoolError::Cancelled | PoolError::L0SecretBlocked { .. }
                    );
                    last_err = Some(err);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints are currently busy".into())
        }))
    }

    /// Return the most recent persisted dispatch log entries from the ledger.
    pub fn recent_dispatches(
        &self,
        limit: usize,
    ) -> Result<Vec<crate::ledger::DispatchLogEntry>, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.recent_dispatches(limit)
    }

    /// Build a sanitized status report with zero secret values (uses cached CLI probes).
    pub fn status(&self, now_ms: u64) -> Result<PoolStatusReport, PoolError> {
        self.status_with_probe(now_ms, false)
    }

    /// Build a sanitized status report, optionally live-probing CLI accounts via `dispatch.mjs`.
    pub fn status_with_probe(
        &self,
        now_ms: u64,
        probe_cli: bool,
    ) -> Result<PoolStatusReport, PoolError> {
        if probe_cli {
            let _ = self.probe_cli_if_needed(true, &AtomicBool::new(false));
        }
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let health = ledger.load_slot_health()?;
        let observations = ledger
            .load_slot_observations(self.online_policy.window_size, None)
            .unwrap_or_default();
        let summary = ledger.summary_counts()?;
        drop(ledger);

        let hg = self.host_guard_status();
        let dummy = DispatchRequest::simple("", self.config.policy.max_cost_tier);
        let mut eligible_openai_slots = 0usize;
        let mut eligible_http_writer_slots = 0usize;
        let mut endpoints = Vec::with_capacity(self.config.endpoints.len());
        let mut online_cands = Vec::with_capacity(self.config.endpoints.len());
        for ep in &self.config.endpoints {
            let guards = &self.guards[&ep.id];
            let slot_health = health.get(&ep.id);
            let skip_reason = self.skip_reason_for(
                ep,
                self.config.policy.max_cost_tier,
                &dummy,
                &health,
                now_ms,
            );
            let eligible = skip_reason.is_none();
            if eligible {
                eligible_openai_slots += 1;
                if ep.writer_capable() {
                    eligible_http_writer_slots =
                        eligible_http_writer_slots.saturating_add(ep.max_concurrency);
                }
            }
            let key_present = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| env::var_os(name).is_some_and(|v| !v.is_empty()));
            let samples = map_observations(observations.get(&ep.id));
            let hs = to_health_snapshot(slot_health);
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &samples,
                &hs,
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(ep.max_output_tokens);
            online_cands.push(OnlineSlotCandidate {
                profile: profile.clone(),
                eligible_now: eligible,
                skip_reason: skip_reason.clone(),
            });
            endpoints.push(EndpointSlotStatus {
                id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                enabled: ep.enabled,
                family: ep.family.clone(),
                model: ep.model.clone(),
                cost_tier: ep.cost_tier,
                host_kind: if is_loopback_host(&ep.base_url) {
                    "loopback"
                } else {
                    "remote"
                },
                key_env: ep.api_key_env.clone(),
                key_present,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: ep.max_concurrency,
                circuit_state: circuit_state_str(guards.breaker.state()),
                consecutive_failures: slot_health.map_or(0, |h| h.consecutive_failures),
                cooldown_until_ms: slot_health.map_or(0, |h| h.cooldown_until_ms),
                eligible_under_policy: eligible,
                skip_reason,
                writer_capable: ep.writer_capable(),
                max_output_tokens: ep.max_output_tokens,
                profile: Some(profile),
            });
        }
        let online_routing =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &online_cands,
                    to_online_tier(self.config.policy.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    None,
                    summary.total_dispatches,
                    &self.online_policy,
                )
            });

        let script_found = self.cli_driver.is_available();
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let mut eligible_cli_readonly_slots = 0usize;
        let mut eligible_cli_writer_slots = 0usize;
        let mut cli_accounts = Vec::with_capacity(self.config.cli_accounts.len());
        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let guards = &self.cli_guards[&acc.account];
            let slot_health = health.get(&slot_id);
            let probe = cache.probes.get(&acc.account);
            let writer_capable = acc.enabled && !acc.isolation.eq_ignore_ascii_case("readonly");
            let driver_state = if !acc.enabled {
                "disabled"
            } else if !script_found {
                "script_missing"
            } else if slot_health.is_some_and(|h| h.cooldown_until_ms > now_ms) {
                "cooldown"
            } else if let Some(p) = probe {
                match p.budget_state {
                    CliBudgetState::BlockedHuman => "blocked_human",
                    CliBudgetState::Hold => "hold",
                    CliBudgetState::Conserve => "conserve",
                    CliBudgetState::Normal => "ready",
                    CliBudgetState::Unavailable => "unavailable",
                    CliBudgetState::Unknown => "unprobed",
                }
            } else {
                "unprobed"
            };
            if self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                eligible_cli_readonly_slots =
                    eligible_cli_readonly_slots.saturating_add(acc.max_concurrency);
                if writer_capable {
                    eligible_cli_writer_slots =
                        eligible_cli_writer_slots.saturating_add(acc.max_concurrency);
                }
            }
            let cli_profile = build_slot_profile(
                &slot_id,
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(observations.get(&slot_id)),
                &to_health_snapshot(slot_health),
                now_ms,
                &self.online_policy,
            )
            .with_max_output_tokens(acc.max_output_tokens);
            cli_accounts.push(CliSlotStatus {
                account: acc.account.clone(),
                display_name: acc.display_name.clone(),
                enabled: acc.enabled,
                model: acc.model.clone(),
                isolation: acc.isolation.clone(),
                driver_state,
                writer_capable,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: acc.max_concurrency,
                budget_state: probe.map(|p| p.budget_state.as_str().to_string()),
                min_remaining: probe.and_then(|p| p.min_remaining),
                models_count: probe.map_or(0, |p| p.models.len()),
                last_error: probe
                    .and_then(|p| p.error.clone())
                    .or_else(|| slot_health.and_then(|h| h.last_error_code.clone())),
                max_output_tokens: acc.max_output_tokens,
                profile: Some(cli_profile),
            });
        }
        let eligible_cli_readonly_slots =
            eligible_cli_readonly_slots.min(self.config.policy.max_cli_concurrency);
        let eligible_cli_writer_slots =
            eligible_cli_writer_slots.min(self.config.policy.max_cli_concurrency);
        let writer_cap = if hg.enabled {
            hg.effective_writer_concurrency
        } else {
            self.config
                .policy
                .max_writer_concurrency
                .unwrap_or(self.config.policy.max_global_concurrency)
                .max(1)
        };
        let eligible_http_writer_slots = eligible_http_writer_slots.min(writer_cap);

        Ok(PoolStatusReport {
            mode: "rust_pool",
            schema_version: self.config.schema_version,
            max_cost_tier: self.config.policy.max_cost_tier,
            max_global_concurrency: self.config.policy.max_global_concurrency,
            global_in_flight: self.global_limiter.in_flight(),
            max_cli_concurrency: self.config.policy.max_cli_concurrency,
            cli_in_flight: self.cli_global_limiter.in_flight(),
            ready_for_dispatch: eligible_openai_slots > 0 || eligible_cli_readonly_slots > 0,
            eligible_openai_slots,
            eligible_http_writer_slots,
            eligible_cli_readonly_slots,
            eligible_cli_writer_slots,
            cli_dispatch_script_found: script_found,
            endpoints,
            cli_accounts,
            ledger: summary,
            scheduling_mode: self.scheduling_mode,
            online_routing,
            host_guard: Some(hg),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn try_openai_slot_with_route(
        &self,
        ep: &EndpointConfig,
        req: &DispatchRequest,
        attempt_idx: usize,
        now_ms: u64,
        base_queue_wait_ms: u64,
        cancel: &AtomicBool,
        route_meta: Option<(&str, &str, &str)>,
        observer: Option<&DispatchLiveCallback>,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let route_reason_opt = route_meta.map(|m| m.0);
        let route_snap_opt = route_meta.map(|m| m.1);
        let route_event_tag = route_meta.map(|m| m.2).unwrap_or("");
        let queue_t0 = Instant::now();
        let _slot_notify = SlotNotifyGuard(self);
        let guards = &self.guards[&ep.id];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            return Ok(None);
        };
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);

        let model = req.model.as_deref().unwrap_or(&ep.model);
        let timeout_ms = req.timeout_ms.unwrap_or(ep.timeout_ms).max(50);
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-{}", req.request_id, ep.id)
        };
        let logical_task_id = req.effective_logical_task_id();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();

        // L0 outbound credential gate BEFORE reserving budget or opening any socket.
        let secret_policy = self.config.policy.outbound_secret_policy;
        let mut outgoing_messages = req.messages.clone();
        let mut redaction_hits: u32 = 0;
        let mut redaction_cats: Vec<String> = Vec::new();
        for msg in &mut outgoing_messages {
            let scan = axon_security::l0_redact::scan_outbound_text(&msg.content, secret_policy);
            if scan.hits > 0 {
                redaction_hits = redaction_hits.saturating_add(scan.hits as u32);
                for c in scan.categories {
                    let s = c.to_string();
                    if !redaction_cats.contains(&s) {
                        redaction_cats.push(s);
                    }
                }
                if let Some(redacted) = scan.redacted_text {
                    msg.content = redacted;
                }
            }
        }
        redaction_cats.sort();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));

        if redaction_hits > 0
            && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
        {
            let now_block = wall_now_ms();
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let _ = ledger.record_start(&DispatchStart {
                request_id: &attempt_id,
                backend_kind: "openai_compat",
                slot_id: &ep.id,
                family: &ep.family,
                model,
                cost_tier: ep.cost_tier.as_str(),
                created_at_ms: now_block,
                run_id: None,
                logical_task_id,
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: prefix_hash.as_deref(),
                prefix_bytes,
                redaction_hits,
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some(profile_key.as_str()),
            });
            let _ = ledger.record_finish(&DispatchFinish {
                request_id: &attempt_id,
                status: "blocked_l0",
                prompt_tokens: None,
                completion_tokens: None,
                total_tokens: None,
                cached_prompt_tokens: None,
                finish_reason: None,
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 0,
                error_code: Some("l0_secret_blocked"),
                finished_at_ms: now_block,
                empty_output: false,
                failure_class: Some(DispatchFailureClass::Capability.as_str()),
                failure_reason: Some("l0_rejected"),
                timings: StageTimings {
                    queue_wait_ms,
                    ..StageTimings::default()
                },
                redaction_hits: Some(redaction_hits),
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: None,
                routing_snapshot_sha256: None,
            });
            drop(ledger);
            drop(slot_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: redaction_hits as usize,
                categories: redaction_cats,
            });
        }

        // Reserve kernel budget strictly AFTER concurrency/cooldown & L0 admission.
        let kernel_attempt = if let Some(spec) = &req.budget {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            Some(reserve_kernel_attempt(
                &mut ledger,
                spec,
                &attempt_id,
                wall_now_ms(),
            )?)
        } else {
            None
        };

        let api_key = match &ep.api_key_env {
            Some(env_name) => match env::var(env_name) {
                Ok(v) if !v.is_empty() => Some(v),
                _ => {
                    guards.breaker.record_failure(is_probe, false);
                    if let Some(ref ka) = kernel_attempt {
                        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = release_kernel_attempt(
                            &mut ledger,
                            ka,
                            "missing required API key env var before send",
                            wall_now_ms(),
                        );
                    }
                    drop(slot_permit);
                    return Err(PoolError::MissingEnvVar(env_name.clone()));
                }
            },
            None => None,
        };

        {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.record_start(&DispatchStart {
                request_id: &attempt_id,
                backend_kind: "openai_compat",
                slot_id: &ep.id,
                family: &ep.family,
                model,
                cost_tier: ep.cost_tier.as_str(),
                created_at_ms: wall_now_ms(),
                run_id: kernel_attempt.as_ref().map(|k| k.run_id.as_str()),
                logical_task_id,
                task_id: kernel_attempt.as_ref().map(|k| k.task_id.as_str()),
                attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.as_str()),
                reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.as_str()),
                prefix_hash: prefix_hash.as_deref(),
                prefix_bytes,
                redaction_hits,
                redaction_categories: redaction_cats_csv.as_deref(),
                routing_reason: route_reason_opt,
                routing_snapshot_sha256: route_snap_opt,
                task_profile_key: Some(profile_key.as_str()),
            })?;
        }

        if let Some(cb) = observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                family: ep.family.clone(),
                model: model.to_string(),
                cost_tier: ep.cost_tier,
                backend_kind: "openai_http",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }

        let llm_t0 = Instant::now();
        let call = post_openai_chat(
            &ep.base_url,
            api_key.as_deref(),
            &ep.headers,
            model,
            &outgoing_messages,
            req.max_tokens,
            timeout_ms,
            cancel,
        );
        let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
        drop(api_key);
        let finish_ms = wall_now_ms();
        let timings = StageTimings {
            queue_wait_ms,
            llm_wait_ms,
            ..StageTimings::default()
        };

        match call {
            Ok(res) => {
                let (cost_known, cost_unit, cost_amount) = match &res.usage.cost {
                    axon_provider::CostVisibility::Known { unit, amount } => {
                        (true, Some(unit.as_str()), Some(*amount))
                    }
                    axon_provider::CostVisibility::Unknown { .. } => (false, None, None),
                };
                if res.text.trim().is_empty() {
                    guards.breaker.record_failure(is_probe, true);
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: "empty_output",
                        prompt_tokens: res.usage.prompt_tokens,
                        completion_tokens: res.usage.completion_tokens,
                        total_tokens: res.usage.total_tokens,
                        cached_prompt_tokens: res.usage.cached_tokens,
                        finish_reason: Some(res.finish_reason.as_str()),
                        cost_known,
                        cost_unit,
                        cost_amount,
                        latency_ms: res.latency_ms,
                        error_code: Some("empty_output"),
                        finished_at_ms: finish_ms,
                        empty_output: true,
                        failure_class: Some(DispatchFailureClass::Capability.as_str()),
                        failure_reason: Some("empty_receipt"),
                        timings,
                        redaction_hits: None,
                        redaction_categories: None,
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        let summary = if route_event_tag.is_empty() {
                            "empty receipt from slot".to_string()
                        } else {
                            format!("empty receipt from slot {route_event_tag}")
                        };
                        let _ = finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Failed,
                            cost_unit,
                            cost_amount,
                            &summary,
                            finish_ms,
                        );
                    }
                    let prev_failures = ledger
                        .load_slot_health()
                        .ok()
                        .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                        .unwrap_or(0);
                    let cooldown_ms = BASE_COOLDOWN_MS
                        .saturating_mul(1u64 << prev_failures.min(5))
                        .min(MAX_COOLDOWN_MS);
                    let _ = ledger.record_slot_failure(
                        &ep.id,
                        "empty_output",
                        finish_ms.saturating_add(cooldown_ms),
                        finish_ms,
                    );
                    drop(ledger);
                    drop(slot_permit);
                    return Err(PoolError::EmptyOutput {
                        slot_id: ep.id.clone(),
                    });
                }
                if res.finish_reason.eq_ignore_ascii_case("length") && !req.allow_truncated {
                    // Fail-closed: truncated output is a capability failure, never a success or
                    // transient cooldown trigger, so online routing demotes short-output slots.
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: "truncated",
                        prompt_tokens: res.usage.prompt_tokens,
                        completion_tokens: res.usage.completion_tokens,
                        total_tokens: res.usage.total_tokens,
                        cached_prompt_tokens: res.usage.cached_tokens,
                        finish_reason: Some(res.finish_reason.as_str()),
                        cost_known,
                        cost_unit,
                        cost_amount,
                        latency_ms: res.latency_ms,
                        error_code: Some("output_truncated"),
                        finished_at_ms: finish_ms,
                        empty_output: false,
                        failure_class: Some(DispatchFailureClass::Capability.as_str()),
                        failure_reason: Some("output_truncated"),
                        timings,
                        redaction_hits: None,
                        redaction_categories: None,
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        let summary = if route_event_tag.is_empty() {
                            "output truncated (finish_reason=length)".to_string()
                        } else {
                            format!("output truncated (finish_reason=length) {route_event_tag}")
                        };
                        let _ = finalize_kernel_attempt(
                            &mut ledger,
                            ka,
                            ExecutionStatus::Failed,
                            cost_unit,
                            cost_amount,
                            &summary,
                            finish_ms,
                        );
                    }
                    drop(ledger);
                    drop(slot_permit);
                    return Err(PoolError::OutputTruncated {
                        slot_id: ep.id.clone(),
                    });
                }

                guards.breaker.record_success();
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                ledger.record_finish(&DispatchFinish {
                    request_id: &attempt_id,
                    status: "completed",
                    prompt_tokens: res.usage.prompt_tokens,
                    completion_tokens: res.usage.completion_tokens,
                    total_tokens: res.usage.total_tokens,
                    cached_prompt_tokens: res.usage.cached_tokens,
                    finish_reason: Some(res.finish_reason.as_str()),
                    cost_known,
                    cost_unit,
                    cost_amount,
                    latency_ms: res.latency_ms,
                    error_code: None,
                    finished_at_ms: finish_ms,
                    empty_output: false,
                    failure_class: None,
                    failure_reason: None,
                    timings,
                    redaction_hits: None,
                    redaction_categories: None,
                    routing_reason: route_reason_opt,
                    routing_snapshot_sha256: route_snap_opt,
                })?;
                if let Some(ref ka) = kernel_attempt {
                    let summary = if route_event_tag.is_empty() {
                        "pool dispatch completed".to_string()
                    } else {
                        format!("pool dispatch completed {route_event_tag}")
                    };
                    finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Succeeded,
                        cost_unit,
                        cost_amount,
                        &summary,
                        finish_ms,
                    )?;
                }
                ledger.record_slot_ok(&ep.id, finish_ms)?;
                drop(ledger);
                drop(slot_permit);
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id: ep.id.clone(),
                    family: ep.family.clone(),
                    model: res.model,
                    cost_tier: ep.cost_tier,
                    text: res.text,
                    finish_reason: res.finish_reason,
                    usage: res.usage,
                    latency_ms: res.latency_ms,
                    run_id: kernel_attempt.as_ref().map(|k| k.run_id.clone()),
                    logical_task_id: logical_task_id.map(str::to_string),
                    attempt_id: kernel_attempt.as_ref().map(|k| k.attempt_id.clone()),
                    reservation_id: kernel_attempt.as_ref().map(|k| k.reservation_id.clone()),
                    prefix_hash,
                    prefix_bytes,
                    redaction_hits,
                    redaction_categories: redaction_cats_csv,
                    routing_reason: route_reason_opt.map(str::to_string),
                    routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                    timings,
                    writer_turns: None,
                    verify_passed: None,
                }))
            }
            Err(err) => {
                let (status_label, err_code, is_auth, failure_class, failure_reason) =
                    classify_error(&err);
                guards
                    .breaker
                    .record_failure(is_probe, status_label != "cancelled");
                {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: status_label,
                        prompt_tokens: None,
                        completion_tokens: None,
                        total_tokens: None,
                        cached_prompt_tokens: None,
                        finish_reason: None,
                        cost_known: false,
                        cost_unit: None,
                        cost_amount: None,
                        latency_ms: finish_ms.saturating_sub(now_ms),
                        error_code: Some(&err_code),
                        finished_at_ms: finish_ms,
                        empty_output: false,
                        failure_class: Some(failure_class.as_str()),
                        failure_reason: Some(failure_reason),
                        timings,
                        redaction_hits: None,
                        redaction_categories: None,
                        routing_reason: route_reason_opt,
                        routing_snapshot_sha256: route_snap_opt,
                    });
                    if let Some(ref ka) = kernel_attempt {
                        if failure_reason == "rate_limited_429" {
                            let summary = if route_event_tag.is_empty() {
                                "upstream rate_limited_429 (unbilled rejection; safe to fail over)"
                                    .to_string()
                            } else {
                                format!(
                                    "upstream rate_limited_429 (unbilled rejection; safe to fail over) {route_event_tag}"
                                )
                            };
                            let _ = release_kernel_attempt(&mut ledger, ka, &summary, finish_ms);
                        } else {
                            let exec_status = if matches!(err, PoolError::Timeout) {
                                ExecutionStatus::TimedOut
                            } else if matches!(err, PoolError::Cancelled) {
                                ExecutionStatus::Cancelled
                            } else {
                                ExecutionStatus::Failed
                            };
                            let summary = if route_event_tag.is_empty() {
                                format!("upstream error: {err_code}")
                            } else {
                                format!("upstream error: {err_code} {route_event_tag}")
                            };
                            let _ = finalize_kernel_attempt(
                                &mut ledger,
                                ka,
                                exec_status,
                                None,
                                None,
                                &summary,
                                finish_ms,
                            );
                        }
                    }
                    if status_label != "cancelled" {
                        let prev_failures = ledger
                            .load_slot_health()
                            .ok()
                            .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                            .unwrap_or(0);
                        let cooldown_ms = if is_auth {
                            AUTH_COOLDOWN_MS
                        } else if failure_reason == "rate_limited_429" {
                            RATE_LIMIT_BASE_COOLDOWN_MS
                                .saturating_mul(1u64 << prev_failures.min(4))
                                .min(MAX_COOLDOWN_MS)
                        } else {
                            BASE_COOLDOWN_MS
                                .saturating_mul(1u64 << prev_failures.min(5))
                                .min(MAX_COOLDOWN_MS)
                        };
                        let _ = ledger.record_slot_failure(
                            &ep.id,
                            &err_code,
                            finish_ms.saturating_add(cooldown_ms),
                            finish_ms,
                        );
                    }
                }
                drop(slot_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_cli_readonly_slot(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        probes_snapshot: &BTreeMap<String, CliAccountProbe>,
        attempt_idx: usize,
        base_queue_wait_ms: u64,
        cancel: &AtomicBool,
        route_meta: Option<(&str, &str, &str)>,
        observer: Option<&DispatchLiveCallback>,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let route_reason_opt = route_meta.map(|m| m.0);
        let route_snap_opt = route_meta.map(|m| m.1);
        let route_event_tag = route_meta.map(|m| m.2).unwrap_or("");
        let queue_t0 = Instant::now();
        let _slot_notify = SlotNotifyGuard(self);
        let Ok(cli_permit) = self.cli_global_limiter.try_acquire() else {
            return Ok(None);
        };
        let guards = &self.cli_guards[&acc.account];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            drop(cli_permit);
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        };
        let queue_wait_ms =
            base_queue_wait_ms.saturating_add(queue_t0.elapsed().as_millis() as u64);
        let prompt = req.prompt_text();
        let probe = probes_snapshot.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        let attempt_id = if attempt_idx == 0 {
            req.request_id.clone()
        } else {
            format!("{}-cli-{}", req.request_id, acc.account)
        };
        let slot_id = format!("cli:{}", acc.account);
        let logical_task_id = req.effective_logical_task_id();
        let profile_key = req.effective_task_profile_key(TASK_PROFILE_READONLY);
        let (prefix_hash, prefix_bytes) = req.frozen_prefix_digest();
        let secret_policy = self.config.policy.outbound_secret_policy;
        let scan = axon_security::l0_redact::scan_outbound_text(&prompt, secret_policy);
        let redaction_hits = scan.hits as u32;
        let redaction_cats: Vec<String> = scan.categories.iter().map(|c| c.to_string()).collect();
        let redaction_cats_csv = (!redaction_cats.is_empty()).then(|| redaction_cats.join(","));
        if redaction_hits > 0
            && secret_policy == axon_security::l0_redact::OutboundSecretPolicy::Block
        {
            let now_block = wall_now_ms();
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut start = DispatchStart::minimal(
                &attempt_id,
                "cli_account",
                &slot_id,
                "gemini",
                &model,
                CostTier::FreePool.as_str(),
                now_block,
            );
            start.logical_task_id = logical_task_id;
            start.prefix_hash = prefix_hash.as_deref();
            start.prefix_bytes = prefix_bytes;
            start.redaction_hits = redaction_hits;
            start.redaction_categories = redaction_cats_csv.as_deref();
            start.routing_reason = route_reason_opt;
            start.routing_snapshot_sha256 = route_snap_opt;
            start.task_profile_key = Some(profile_key.as_str());
            let _ = ledger.record_start(&start);
            let mut fin = DispatchFinish::minimal(&attempt_id, "blocked_l0", 0, now_block);
            fin.error_code = Some("l0_secret_blocked");
            fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
            fin.failure_reason = Some("l0_rejected");
            fin.timings.queue_wait_ms = queue_wait_ms;
            fin.redaction_hits = Some(redaction_hits);
            fin.redaction_categories = redaction_cats_csv.as_deref();
            fin.routing_reason = route_reason_opt;
            fin.routing_snapshot_sha256 = route_snap_opt;
            let _ = ledger.record_finish(&fin);
            drop(ledger);
            drop(slot_permit);
            drop(cli_permit);
            return Err(PoolError::L0SecretBlocked {
                hit_count: scan.hits,
                categories: redaction_cats,
            });
        }
        let effective_prompt = scan.redacted_text.as_deref().unwrap_or(&prompt);
        let kernel_attempt = if let Some(spec) = &req.budget {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            Some(reserve_kernel_attempt(
                &mut ledger,
                spec,
                &attempt_id,
                wall_now_ms(),
            )?)
        } else {
            None
        };
        let start_ms = wall_now_ms();
        {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let mut start = DispatchStart::minimal(
                &attempt_id,
                "cli_account",
                &slot_id,
                "gemini",
                &model,
                CostTier::FreePool.as_str(),
                start_ms,
            );
            if let Some(ref ka) = kernel_attempt {
                start.run_id = Some(&ka.run_id);
                start.logical_task_id = Some(&ka.logical_task_id);
                start.task_id = Some(&ka.task_id);
                start.attempt_id = Some(&ka.attempt_id);
                start.reservation_id = Some(&ka.reservation_id);
            } else {
                start.logical_task_id = logical_task_id;
            }
            start.prefix_hash = prefix_hash.as_deref();
            start.prefix_bytes = prefix_bytes;
            start.redaction_hits = redaction_hits;
            start.redaction_categories = redaction_cats_csv.as_deref();
            start.routing_reason = route_reason_opt;
            start.routing_snapshot_sha256 = route_snap_opt;
            start.task_profile_key = Some(profile_key.as_str());
            ledger.record_start(&start)?;
        }
        if let Some(cb) = observer {
            cb(DispatchLiveEvent::SlotSelected {
                slot_id: slot_id.clone(),
                display_name: acc.display_name.clone(),
                family: "gemini".into(),
                model: model.clone(),
                cost_tier: CostTier::FreePool,
                backend_kind: "cli_account",
            });
            cb(DispatchLiveEvent::Stage {
                stage: "running_model",
                detail: None,
            });
        }
        let progress_cb: Option<CliProgressCallback> = observer.cloned().map(|obs| {
            Arc::new(move |ev: CliProgressEvent| obs(DispatchLiveEvent::Progress(ev)))
                as CliProgressCallback
        });
        let llm_t0 = Instant::now();
        let call = self.cli_driver.run_readonly_with_progress(
            &acc.account,
            &model,
            effective_prompt,
            req.timeout_ms.unwrap_or(90_000),
            cancel,
            progress_cb,
        );
        let llm_wait_ms = llm_t0.elapsed().as_millis() as u64;
        let finish_ms = wall_now_ms();
        let timings = StageTimings {
            queue_wait_ms,
            llm_wait_ms,
            ..StageTimings::default()
        };
        match call {
            Ok(res) if res.ok && !res.text.trim().is_empty() => {
                guards.breaker.record_success();
                self.update_cli_probe_after_run(&acc.account, &res);
                let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                let mut fin =
                    DispatchFinish::minimal(&attempt_id, "completed", res.elapsed_ms, finish_ms);
                fin.timings = timings;
                ledger.record_finish(&fin)?;
                if let Some(ref ka) = kernel_attempt {
                    let summary = if route_event_tag.is_empty() {
                        "cli readonly dispatch completed".to_string()
                    } else {
                        format!("cli readonly dispatch completed {route_event_tag}")
                    };
                    finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Succeeded,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    )?;
                }
                ledger.record_slot_ok(&slot_id, finish_ms)?;
                drop(ledger);
                drop(slot_permit);
                drop(cli_permit);
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id,
                    family: "gemini".into(),
                    model: res.model,
                    cost_tier: CostTier::FreePool,
                    text: res.text,
                    finish_reason: "stop".into(),
                    usage: UsageReport::unknown("CLI subscription quota; token billing unknown"),
                    latency_ms: res.elapsed_ms,
                    run_id: kernel_attempt.as_ref().map(|ka| ka.run_id.clone()),
                    logical_task_id: kernel_attempt
                        .as_ref()
                        .map(|ka| ka.logical_task_id.clone())
                        .or_else(|| logical_task_id.map(str::to_string)),
                    attempt_id: kernel_attempt.as_ref().map(|ka| ka.attempt_id.clone()),
                    reservation_id: kernel_attempt.as_ref().map(|ka| ka.reservation_id.clone()),
                    prefix_hash,
                    prefix_bytes,
                    redaction_hits,
                    redaction_categories: redaction_cats_csv,
                    routing_reason: route_reason_opt.map(str::to_string),
                    routing_snapshot_sha256: route_snap_opt.map(str::to_string),
                    timings,
                    writer_turns: None,
                    verify_passed: None,
                }))
            }
            Ok(res) if res.ok => {
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    "empty_output",
                    "empty_receipt",
                    false,
                    res.elapsed_ms,
                    finish_ms,
                    true,
                    Some(DispatchFailureClass::Capability),
                    Some("empty_receipt"),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        "empty receipt from cli slot".to_string()
                    } else {
                        format!("empty receipt from cli slot {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(PoolError::EmptyOutput { slot_id })
            }
            Ok(res) => {
                let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
                let is_human = is_blocked_human_error(&err_code);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    "failed",
                    &err_code,
                    is_human || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                    res.elapsed_ms,
                    finish_ms,
                    false,
                    Some(DispatchFailureClass::Transient),
                    Some(classify_cli_failure_reason(&err_code)),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        format!("cli readonly error: {err_code}")
                    } else {
                        format!("cli readonly error: {err_code} {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                if is_human {
                    self.mark_probe_blocked_human(&acc.account, &err_code);
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(PoolError::CliDriver(format!("{}: {err_code}", acc.account)))
            }
            Err(err) => {
                if matches!(err, PoolError::InvalidRequest(_)) {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let mut fin = DispatchFinish::minimal(
                        &attempt_id,
                        "failed",
                        finish_ms.saturating_sub(start_ms),
                        finish_ms,
                    );
                    fin.error_code = Some("invalid_request");
                    fin.failure_class = Some(DispatchFailureClass::Capability.as_str());
                    fin.failure_reason = Some("l0_rejected");
                    fin.timings = timings;
                    let _ = ledger.record_finish(&fin);
                    if let Some(ref ka) = kernel_attempt {
                        let _ = release_kernel_attempt(
                            &mut ledger,
                            ka,
                            "cli_invalid_request",
                            finish_ms,
                        );
                    }
                    drop(slot_permit);
                    drop(cli_permit);
                    return Err(err);
                }
                let (status_label, err_code, _, fc, fr) = classify_error(&err);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    status_label,
                    &err_code,
                    false,
                    finish_ms.saturating_sub(start_ms),
                    finish_ms,
                    false,
                    Some(fc),
                    Some(fr),
                    timings,
                );
                if let Some(ref ka) = kernel_attempt {
                    let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let summary = if route_event_tag.is_empty() {
                        format!("cli readonly failed: {err_code}")
                    } else {
                        format!("cli readonly failed: {err_code} {route_event_tag}")
                    };
                    let _ = finalize_kernel_attempt(
                        &mut ledger,
                        ka,
                        ExecutionStatus::Failed,
                        None,
                        None,
                        &summary,
                        finish_ms,
                    );
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_cli_failure(
        &self,
        slot_id: &str,
        account: &str,
        attempt_id: &str,
        guards: &SlotGuards,
        is_probe: bool,
        status_label: &str,
        err_code: &str,
        long_cooldown: bool,
        latency_ms: u64,
        finish_ms: u64,
        empty_output: bool,
        failure_class: Option<DispatchFailureClass>,
        failure_reason: Option<&str>,
        timings: StageTimings,
    ) {
        guards
            .breaker
            .record_failure(is_probe, status_label != "cancelled");
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin = DispatchFinish::minimal(attempt_id, status_label, latency_ms, finish_ms);
        fin.error_code = Some(err_code);
        fin.empty_output = empty_output;
        fin.failure_class = failure_class.map(DispatchFailureClass::as_str);
        fin.failure_reason = failure_reason;
        fin.timings = timings;
        let _ = ledger.record_finish(&fin);
        if status_label != "cancelled" {
            let prev_failures = ledger
                .load_slot_health()
                .ok()
                .and_then(|m| m.get(slot_id).map(|h| h.consecutive_failures))
                .unwrap_or(0);
            let acc_max_conc = self
                .config
                .cli_accounts
                .iter()
                .find(|a| a.account == account)
                .map(|a| a.max_concurrency)
                .unwrap_or(1);
            let is_rate_limit =
                err_code.eq_ignore_ascii_case("QUOTA_OR_RATE") || err_code.contains("429");
            let is_isolated_timeout = !long_cooldown
                && !is_rate_limit
                && acc_max_conc > 1
                && prev_failures == 0
                && (err_code.eq_ignore_ascii_case("TIMEOUT") || status_label == "timeout");
            if is_isolated_timeout {
                let _ = ledger.record_slot_failure(slot_id, err_code, 0, finish_ms);
            } else {
                let cooldown_ms = if long_cooldown {
                    AUTH_COOLDOWN_MS
                } else if is_rate_limit {
                    RATE_LIMIT_BASE_COOLDOWN_MS
                        .saturating_mul(1u64 << prev_failures.min(5))
                        .min(MAX_COOLDOWN_MS)
                } else {
                    BASE_COOLDOWN_MS
                        .saturating_mul(1u64 << prev_failures.min(5))
                        .min(MAX_COOLDOWN_MS)
                };
                let _ = ledger.record_slot_failure(
                    slot_id,
                    err_code,
                    finish_ms.saturating_add(cooldown_ms),
                    finish_ms,
                );
            }
        }
    }

    pub(crate) fn update_cli_probe_after_run(
        &self,
        account: &str,
        res: &crate::cli_driver::CliDriverRunResult,
    ) {
        if res.remaining.is_empty() {
            return;
        }
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.remaining = res.remaining.clone();
            p.budget_state = res.budget_state;
            p.min_remaining = res.min_remaining;
            p.error = None;
        }
    }

    pub(crate) fn mark_probe_blocked_human(&self, account: &str, err_code: &str) {
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.ok = false;
            p.budget_state = CliBudgetState::BlockedHuman;
            p.error = Some(err_code.to_string());
        }
    }

    pub(crate) fn cli_account_eligible(
        &self,
        acc: &CliAccountConfig,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if let Some(h) = health.get(&slot_id)
            && h.cooldown_until_ms > now_ms
        {
            return false;
        }
        if let Some(g) = self.cli_guards.get(&acc.account)
            && g.breaker.state() == CircuitState::Open
        {
            return false;
        }
        if let Some(p) = probes.get(&acc.account)
            && matches!(
                p.budget_state,
                CliBudgetState::Hold | CliBudgetState::BlockedHuman | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        true
    }

    fn cli_account_statically_possible(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        probes: &BTreeMap<String, CliAccountProbe>,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let probe = probes.get(&acc.account);
        if let Some(p) = probe
            && matches!(
                p.budget_state,
                CliBudgetState::BlockedHuman | CliBudgetState::Hold | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&slot_id) || s.eq_ignore_ascii_case(&acc.account))
        {
            return false;
        }
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return false;
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return false;
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return false;
        }
        true
    }

    pub(crate) fn cli_skip_reason_for(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> Option<String> {
        if !self.cli_account_eligible(acc, health, probes, now_ms) {
            return Some("ineligible".into());
        }
        let slot_id = format!("cli:{}", acc.account);
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&slot_id) || s.eq_ignore_ascii_case(&acc.account))
        {
            return Some("excluded_slot".into());
        }
        let probe = probes.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
        }
        None
    }

    pub(crate) fn skip_reason_for(
        &self,
        ep: &EndpointConfig,
        ceiling: CostTier,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        now_ms: u64,
    ) -> Option<String> {
        if !ep.enabled {
            return Some("disabled".into());
        }
        if ep.cost_tier > ceiling {
            return Some(format!(
                "cost_tier {} exceeds ceiling {}",
                ep.cost_tier.as_str(),
                ceiling.as_str()
            ));
        }
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&ep.id))
        {
            return Some("excluded_slot".into());
        }
        let effective_model = req.model.as_deref().unwrap_or(&ep.model);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(effective_model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case(&ep.family))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), ep.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
        }
        if let Some(fam) = req.family.as_deref()
            && !ep.family.eq_ignore_ascii_case(fam)
        {
            return Some("family_mismatch".into());
        }
        for cap in &req.required_capabilities {
            if !ep.capabilities.iter().any(|c| c.eq_ignore_ascii_case(cap)) {
                return Some(format!("missing_capability:{cap}"));
            }
        }
        if let Some(env_name) = ep.api_key_env.as_deref()
            && !env::var_os(env_name).is_some_and(|v| !v.is_empty())
        {
            return Some(format!("missing_env:{env_name}"));
        }
        if let Some(h) = health.get(&ep.id)
            && h.cooldown_until_ms > now_ms
        {
            return Some("cooldown".into());
        }
        if let Some(g) = self.guards.get(&ep.id)
            && g.breaker.state() == CircuitState::Open
        {
            return Some("circuit_open".into());
        }
        None
    }
}

pub(crate) fn reserve_kernel_attempt(
    ledger: &mut PoolLedger,
    spec: &DispatchBudgetSpec,
    attempt_id: &str,
    ts_ms: u64,
) -> Result<ActiveKernelAttempt, PoolError> {
    let store = ledger.store_mut();
    if !store.has_run(&spec.run_id)? {
        store.execute_command(
            &spec.run_id,
            Some(&format!("init-{}", spec.run_id)),
            ts_ms,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: spec.budget_unit.clone(),
                    is_real_currency: spec.is_real_currency,
                    initial: spec.initial_budget,
                }],
            },
        )?;
    }
    let existing_events = store.load_events(&spec.run_id, 0)?;
    let replay_state = axon_core::replay_events(None, &existing_events)
        .map_err(|e| PoolError::Daemon(format!("replay before reserve failed: {e}")))?;
    if !replay_state.tasks.contains_key(&spec.task_id) {
        let title = format!("pool task {}", spec.logical_task_id);
        store.execute_command(
            &spec.run_id,
            Some(&format!("task-{}", spec.task_id)),
            ts_ms,
            Command::CreateTask {
                task_id: spec.task_id.clone(),
                title,
            },
        )?;
    }
    let res_id = format!("res_{attempt_id}");
    store.execute_command(
        &spec.run_id,
        Some(&format!("res-{attempt_id}")),
        ts_ms,
        Command::ReserveBudget {
            reservation_id: res_id.clone(),
            task_id: spec.task_id.clone(),
            unit: spec.budget_unit.clone(),
            amount: spec.reserve_amount,
        },
    )?;
    store.execute_command(
        &spec.run_id,
        Some(&format!("disp-{attempt_id}")),
        ts_ms,
        Command::DispatchAttempt {
            task_id: spec.task_id.clone(),
            attempt_id: attempt_id.to_string(),
            reservation_id: res_id.clone(),
            baseline_commit: "pool-readonly".to_string(),
        },
    )?;
    Ok(ActiveKernelAttempt {
        run_id: spec.run_id.clone(),
        logical_task_id: spec.logical_task_id.clone(),
        task_id: spec.task_id.clone(),
        attempt_id: attempt_id.to_string(),
        reservation_id: res_id,
        budget_unit: spec.budget_unit.clone(),
        reserve_amount: spec.reserve_amount,
        dispatched_at_ms: ts_ms,
    })
}

pub(crate) fn release_kernel_attempt(
    ledger: &mut PoolLedger,
    ka: &ActiveKernelAttempt,
    reason: &str,
    ts_ms: u64,
) -> Result<(), PoolError> {
    let ts = ts_ms.max(ka.dispatched_at_ms);
    let store = ledger.store_mut();
    let _ = store.execute_command(
        &ka.run_id,
        Some(&format!("fin-rel-{}", ka.attempt_id)),
        ts,
        Command::FinishExecution {
            task_id: ka.task_id.clone(),
            attempt_id: ka.attempt_id.clone(),
            status: ExecutionStatus::Failed,
            summary: reason.to_string(),
        },
    )?;
    let _ = store.execute_command(
        &ka.run_id,
        Some(&format!("set0-{}", ka.attempt_id)),
        ts,
        Command::SettleBudget {
            reservation_id: ka.reservation_id.clone(),
            actual_amount: 0,
            note: Some(reason.to_string()),
        },
    )?;
    let _ = store.save_checkpoint(&ka.run_id, ts);
    let _ = store.checkpoint_wal();
    Ok(())
}

pub(crate) fn finalize_kernel_attempt(
    ledger: &mut PoolLedger,
    ka: &ActiveKernelAttempt,
    exec_status: ExecutionStatus,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    summary: &str,
    ts_ms: u64,
) -> Result<(), PoolError> {
    let ts = ts_ms.max(ka.dispatched_at_ms);
    let store = ledger.store_mut();
    let fin_out = store.execute_command(
        &ka.run_id,
        Some(&format!("fin-{}", ka.attempt_id)),
        ts,
        Command::FinishExecution {
            task_id: ka.task_id.clone(),
            attempt_id: ka.attempt_id.clone(),
            status: exec_status,
            summary: summary.to_string(),
        },
    )?;
    let available = fin_out
        .state
        .budgets
        .get(&ka.budget_unit)
        .map_or(0, |b| b.available);
    let capacity = ka.reserve_amount.saturating_add(available);
    match (cost_unit, cost_amount) {
        (Some(unit), Some(amount)) if unit == ka.budget_unit && amount <= capacity => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("set-{}", ka.attempt_id)),
                ts,
                Command::SettleBudget {
                    reservation_id: ka.reservation_id.clone(),
                    actual_amount: amount,
                    note: Some(summary.to_string()),
                },
            )?;
        }
        (Some(unit), Some(amount)) if unit != ka.budget_unit => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "cost unit mismatch: expected `{}`, upstream reported `{unit}` ({amount})",
                        ka.budget_unit
                    ),
                },
            )?;
        }
        (Some(_), Some(amount)) => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "cost overrun ({amount} > capacity {capacity}) in unit `{}`",
                        ka.budget_unit
                    ),
                },
            )?;
        }
        _ => {
            store.execute_command(
                &ka.run_id,
                Some(&format!("unk-{}", ka.attempt_id)),
                ts,
                Command::MarkBudgetUnknown {
                    reservation_id: ka.reservation_id.clone(),
                    reason: format!(
                        "missing upstream billing cost for logical_task_id={}; holding unknown_pending",
                        ka.logical_task_id
                    ),
                },
            )?;
        }
    }
    let _ = store.save_checkpoint(&ka.run_id, ts);
    let _ = store.checkpoint_wal();
    Ok(())
}

pub(crate) fn classify_cli_failure_reason(code: &str) -> &'static str {
    let upper = code.to_ascii_uppercase();
    if upper.contains("429") || upper.contains("RATE") || upper.contains("QUOTA") {
        "rate_limited_429"
    } else if upper.contains("TIMEOUT") {
        "timeout"
    } else if upper.contains("KILL") || upper.contains("CANCEL") {
        "killed"
    } else {
        "transient_error"
    }
}

pub(crate) fn classify_error(
    err: &PoolError,
) -> (
    &'static str,
    String,
    bool,
    DispatchFailureClass,
    &'static str,
) {
    match err {
        PoolError::Cancelled => (
            "cancelled",
            "cancelled".into(),
            false,
            DispatchFailureClass::Transient,
            "killed",
        ),
        PoolError::Timeout => (
            "timeout",
            "timeout".into(),
            false,
            DispatchFailureClass::Transient,
            "timeout",
        ),
        PoolError::EmptyOutput { .. } => (
            "empty_output",
            "empty_output".into(),
            false,
            DispatchFailureClass::Capability,
            "empty_receipt",
        ),
        PoolError::OutputTruncated { .. } => (
            "truncated",
            "output_truncated".into(),
            false,
            DispatchFailureClass::Capability,
            "output_truncated",
        ),
        PoolError::L0SecretBlocked { .. } => (
            "blocked_l0",
            "l0_secret_blocked".into(),
            false,
            DispatchFailureClass::Capability,
            "l0_rejected",
        ),
        PoolError::InvalidResponse(_) => (
            "failed",
            "invalid_response".into(),
            false,
            DispatchFailureClass::Capability,
            "invalid_response",
        ),
        PoolError::Http {
            status: Some(429), ..
        } => (
            "failed",
            "http_429".into(),
            false,
            DispatchFailureClass::Transient,
            "rate_limited_429",
        ),
        PoolError::Http {
            status: Some(401), ..
        } => (
            "failed",
            "http_401".into(),
            true,
            DispatchFailureClass::Transient,
            "auth_error",
        ),
        PoolError::Http {
            status: Some(403), ..
        } => (
            "failed",
            "http_403".into(),
            true,
            DispatchFailureClass::Transient,
            "auth_error",
        ),
        PoolError::Http {
            status: Some(code), ..
        } => (
            "failed",
            format!("http_{code}"),
            false,
            DispatchFailureClass::Transient,
            "http_error",
        ),
        PoolError::Http { status: None, .. } => (
            "failed",
            "network_error".into(),
            false,
            DispatchFailureClass::Transient,
            "network_error",
        ),
        PoolError::Tls(_) => (
            "failed",
            "tls_error".into(),
            false,
            DispatchFailureClass::Transient,
            "network_error",
        ),
        PoolError::MissingEnvVar(_) => (
            "failed",
            "missing_env".into(),
            true,
            DispatchFailureClass::Transient,
            "missing_env",
        ),
        _ => (
            "failed",
            "provider_error".into(),
            false,
            DispatchFailureClass::Transient,
            "provider_error",
        ),
    }
}

pub(crate) fn to_online_tier(tier: CostTier) -> OnlineCostTier {
    match tier {
        CostTier::FreePool => OnlineCostTier::FreePool,
        CostTier::PaidLow => OnlineCostTier::PaidLow,
        CostTier::PaidMid => OnlineCostTier::PaidMid,
        CostTier::PaidHigh => OnlineCostTier::PaidHigh,
    }
}

fn from_online_tier(tier: OnlineCostTier) -> CostTier {
    match tier {
        OnlineCostTier::FreePool => CostTier::FreePool,
        OnlineCostTier::PaidLow => CostTier::PaidLow,
        OnlineCostTier::PaidMid => CostTier::PaidMid,
        OnlineCostTier::PaidHigh => CostTier::PaidHigh,
    }
}

pub(crate) fn to_health_snapshot(h: Option<&SlotHealth>) -> SlotHealthSnapshot {
    match h {
        Some(h) => SlotHealthSnapshot {
            consecutive_failures: h.consecutive_failures,
            cooldown_until_ms: h.cooldown_until_ms,
            last_error_code: h.last_error_code.clone(),
        },
        None => SlotHealthSnapshot::default(),
    }
}

pub(crate) fn map_observations(
    obs: Option<&Vec<crate::ledger::SlotObservation>>,
) -> Vec<SlotObservationSample> {
    let Some(list) = obs else {
        return Vec::new();
    };
    list.iter()
        .map(|o| {
            let failure_class = match o.failure_class.as_deref() {
                Some("capability") => Some(FailureClass::Capability),
                Some("transient") => Some(FailureClass::Transient),
                _ if o.empty_output || o.status == "empty_output" || o.status == "truncated" => {
                    Some(FailureClass::Capability)
                }
                _ if o.status == "failed" || o.status == "timeout" => Some(FailureClass::Transient),
                _ => None,
            };
            SlotObservationSample {
                completed_ok: o.status == "completed" && !o.empty_output,
                empty_output: o.empty_output || o.status == "empty_output",
                failure_class,
                failure_reason: o.failure_reason.clone().or_else(|| o.error_code.clone()),
                latency_ms: o.latency_ms,
                cost_known: o.cost_known,
                created_at_ms: o.created_at_ms,
                verification_outcome: axon_router::VerificationOutcome::parse(
                    &o.verification_outcome,
                )
                .unwrap_or_default(),
                task_profile_key: o.task_profile_key.clone(),
            }
        })
        .collect()
}

fn circuit_state_str(s: CircuitState) -> &'static str {
    match s {
        CircuitState::Closed => "closed",
        CircuitState::Open => "open",
        CircuitState::HalfOpen => "half_open",
    }
}
