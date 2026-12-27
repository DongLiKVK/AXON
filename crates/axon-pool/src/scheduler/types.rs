//! Data structures, enums, constants, and permit/guard types for [`PoolScheduler`].

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axon_core::sha256_hex;
use axon_provider::{BackpressureLimiter, ChatMessage, CircuitBreaker, PermitGuard, UsageReport};
use axon_router::{OnlineRoutingDecision, SlotProfile, normalize_task_profile_key};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::cli_driver::{CliAccountProbe, CliProgressEvent};
use crate::config::{CliAccountConfig, CostTier, EndpointConfig};
use crate::host_guard::HostGuardStatus;
use crate::ledger::{LedgerSummary, LogicalTaskDeliveryCost, StageTimings, VerificationOutcome};

use super::PoolScheduler;

pub(crate) const DEFAULT_FAILURE_THRESHOLD: u32 = 2;
pub(crate) const DEFAULT_OPEN_DURATION_MS: u64 = 15_000;
pub(crate) const BASE_COOLDOWN_MS: u64 = 15_000;
pub(crate) const MAX_COOLDOWN_MS: u64 = 300_000;
pub(crate) const AUTH_COOLDOWN_MS: u64 = 300_000;
pub(crate) const RATE_LIMIT_BASE_COOLDOWN_MS: u64 = 20_000;
pub(crate) const CLI_PROBE_TTL_MS: u64 = 60_000;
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
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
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
    pub task_kind: Option<String>,
    pub min_capability: Option<crate::scheduler::TaskCapabilityTier>,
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
            task_kind: None,
            min_capability: None,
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
            task_kind: None,
            min_capability: None,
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

    pub(crate) fn prompt_text(&self) -> String {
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
    PrefillHeartbeat {
        elapsed_ms: u64,
        estimated_context_tokens: u64,
        prompt_bytes: usize,
        model: String,
    },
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
    pub explorer_turns: Option<usize>,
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
    pub slot_id: Option<String>,
    pub max_tokens: Option<u32>,
    pub min_output_tokens: Option<u32>,
    pub exclude_slots: Vec<String>,
    pub exclude_models: Vec<String>,
    pub exclude_families: Vec<String>,
    pub timeout_ms: Option<u64>,
    pub verify_command: Option<String>,
    pub verify_timeout_ms: Option<u64>,
    pub cargo_target_dir: Option<std::path::PathBuf>,
    pub reference_files: Vec<String>,
    pub max_turns: Option<usize>,
    pub logical_task_id: Option<String>,
    pub budget: Option<DispatchBudgetSpec>,
    pub task_profile_key: Option<String>,
    pub task_kind: Option<String>,
    pub min_capability: Option<crate::scheduler::TaskCapabilityTier>,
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
    pub(crate) _global_permit: PermitGuard<'a>,
    pub(crate) _notify: SlotNotifyGuard<'a>,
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
pub(crate) enum ReadonlyCandidate<'a> {
    OpenAi(&'a EndpointConfig),
    Cli(&'a CliAccountConfig),
}
