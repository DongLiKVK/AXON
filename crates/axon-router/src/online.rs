//! Pure deterministic, zero-IO online observation-driven slot routing engine.
//!
//! Enforces strict separation between:
//! - Capability outcomes (`completed_ok`, `empty_receipt`, `l0_rejected`, `verify_failed`, `invalid_response`),
//!   which update capability rates and demotion decisions inside a sliding window with a minimum sample gate;
//! - Transient outcomes (`rate_limited_429`, `timeout`, `killed`, `http_error`, `network_error`),
//!   which drive backoff cooldown only and NEVER corrupt a slot's capability score;
//! - Hard cost ceiling (`req_max_tier.min(policy_max_tier)`) and budget-gated paid escalation.
//!
//! Produces a canonical SHA-256 `snapshot_sha256` digest so `axon replay` can cross-check the exact
//! routing decision stored in the immutable event stream without re-evaluating mutable live profiles.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Strictly ordered cost tier mirroring `axon_pool::CostTier`.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum OnlineCostTier {
    #[default]
    FreePool,
    PaidLow,
    PaidMid,
    PaidHigh,
}

impl OnlineCostTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FreePool => "free_pool",
            Self::PaidLow => "paid_low",
            Self::PaidMid => "paid_mid",
            Self::PaidHigh => "paid_high",
        }
    }
}

/// Failure taxonomy separating model/output capability from transient infrastructure errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureClass {
    Capability,
    Transient,
}

/// Ground-truth verification status separating generation completion from verified task outcome.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationOutcome {
    #[default]
    Unverified,
    VerifiedOk,
    VerifyFailed,
    RewardTamper,
    RollbackFailed,
}

impl VerificationOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unverified => "unverified",
            Self::VerifiedOk => "verified_ok",
            Self::VerifyFailed => "verify_failed",
            Self::RewardTamper => "reward_tamper",
            Self::RollbackFailed => "rollback_failed",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "unverified" => Some(Self::Unverified),
            "verified_ok" => Some(Self::VerifiedOk),
            "verify_failed" => Some(Self::VerifyFailed),
            "reward_tamper" => Some(Self::RewardTamper),
            "rollback_failed" => Some(Self::RollbackFailed),
            _ => None,
        }
    }

    pub fn is_verified_sample(self) -> bool {
        self != Self::Unverified
    }
}

pub const TASK_PROFILE_READONLY: &str = "readonly";
pub const TASK_PROFILE_WRITER_RUST: &str = "writer_rust";
pub const TASK_PROFILE_WRITER_JS: &str = "writer_js";
pub const TASK_PROFILE_WRITER_OTHER: &str = "writer_other";

/// Normalize a task profile key into lowercase ASCII `[a-z0-9_]` capped at 64 characters.
pub fn normalize_task_profile_key(raw: &str) -> String {
    let sanitized: String = raw
        .trim()
        .chars()
        .filter_map(|ch| {
            let lower = ch.to_ascii_lowercase();
            if lower.is_ascii_lowercase() || lower.is_ascii_digit() || lower == '_' {
                Some(lower)
            } else if lower.is_whitespace() || matches!(lower, '-' | '/') {
                Some('_')
            } else {
                None
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches('_');
    let capped = &trimmed[..trimmed.len().min(64)];
    match capped {
        "" => "unspecified".to_string(),
        TASK_PROFILE_READONLY => TASK_PROFILE_READONLY.to_string(),
        TASK_PROFILE_WRITER_RUST => TASK_PROFILE_WRITER_RUST.to_string(),
        TASK_PROFILE_WRITER_JS => TASK_PROFILE_WRITER_JS.to_string(),
        TASK_PROFILE_WRITER_OTHER => TASK_PROFILE_WRITER_OTHER.to_string(),
        other => other.to_string(),
    }
}

/// Infer the writer task profile key from owned file paths.
pub fn infer_writer_task_profile_key(owned_files: &[String]) -> &'static str {
    let mut has_js = false;
    for file in owned_files {
        let normalized = file.trim().replace('\\', "/").to_ascii_lowercase();
        let base = normalized.rsplit('/').next().unwrap_or(&normalized);
        if base.ends_with(".rs") || base == "cargo.toml" || base == "cargo.lock" {
            return TASK_PROFILE_WRITER_RUST;
        }
        if base.ends_with(".js")
            || base.ends_with(".mjs")
            || base.ends_with(".cjs")
            || base.ends_with(".jsx")
            || base.ends_with(".ts")
            || base.ends_with(".tsx")
            || base.ends_with(".mts")
            || base.ends_with(".cts")
        {
            has_js = true;
        }
    }
    if has_js {
        TASK_PROFILE_WRITER_JS
    } else {
        TASK_PROFILE_WRITER_OTHER
    }
}

fn default_profile_scope() -> String {
    "global".to_string()
}

/// Single recent terminal dispatch observation for one slot (newest first or arbitrary order).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotObservationSample {
    pub completed_ok: bool,
    pub empty_output: bool,
    pub failure_class: Option<FailureClass>,
    pub failure_reason: Option<String>,
    pub latency_ms: u64,
    pub cost_known: bool,
    pub created_at_ms: u64,
    #[serde(default)]
    pub verification_outcome: VerificationOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_profile_key: Option<String>,
}

/// Cooldown and consecutive-failure snapshot for one slot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotHealthSnapshot {
    pub consecutive_failures: u32,
    pub cooldown_until_ms: u64,
    pub last_error_code: Option<String>,
}

/// High-level optimization objective for slot selection within the hard cost ceiling.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingObjective {
    #[default]
    CostFirst,
    SpeedFirst,
}

/// Policy parameters governing sliding-window online profiling, exploration, and paid escalation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnlineRoutingPolicy {
    pub window_size: usize,
    pub min_samples_for_demotion: usize,
    pub demote_empty_rate_bps: u32,
    pub demote_failure_rate_bps: u32,
    pub explore_every_n_dispatches: u64,
    pub latency_penalty_step_ms: u64,
    pub max_latency_penalty: i64,
    pub allow_paid_escalation: bool,
    pub min_budget_for_escalation: u64,
    #[serde(default)]
    pub speed_first: bool,
    #[serde(default = "default_min_samples_for_tail_penalty")]
    pub min_samples_for_tail_penalty: usize,
    #[serde(default = "default_tail_latency_p95_threshold_ms")]
    pub tail_latency_p95_threshold_ms: u64,
    #[serde(default = "default_tail_latency_penalty_step_ms")]
    pub tail_latency_penalty_step_ms: u64,
    #[serde(default = "default_max_tail_latency_penalty")]
    pub max_tail_latency_penalty: i64,
    #[serde(default = "default_tail_timeout_rate_bps")]
    pub tail_timeout_rate_bps: u32,
    #[serde(default = "default_max_tail_timeout_penalty")]
    pub max_tail_timeout_penalty: i64,
    #[serde(default = "default_tail_recovery_probe_every_n_dispatches")]
    pub tail_recovery_probe_every_n_dispatches: u64,
}

fn default_min_samples_for_tail_penalty() -> usize {
    5
}
fn default_tail_latency_p95_threshold_ms() -> u64 {
    30_000
}
fn default_tail_latency_penalty_step_ms() -> u64 {
    5_000
}
fn default_max_tail_latency_penalty() -> i64 {
    3_000
}
fn default_tail_timeout_rate_bps() -> u32 {
    2_000
}
fn default_max_tail_timeout_penalty() -> i64 {
    2_500
}
fn default_tail_recovery_probe_every_n_dispatches() -> u64 {
    20
}

impl Default for OnlineRoutingPolicy {
    fn default() -> Self {
        Self {
            window_size: 50,
            min_samples_for_demotion: 3,
            demote_empty_rate_bps: 3_000, // >= 30% empty receipts triggers demotion
            demote_failure_rate_bps: 4_000, // >= 40% capability failures triggers demotion
            explore_every_n_dispatches: 10,
            latency_penalty_step_ms: 25,
            max_latency_penalty: 2_500,
            allow_paid_escalation: false,
            min_budget_for_escalation: 1,
            speed_first: false,
            min_samples_for_tail_penalty: default_min_samples_for_tail_penalty(),
            tail_latency_p95_threshold_ms: default_tail_latency_p95_threshold_ms(),
            tail_latency_penalty_step_ms: default_tail_latency_penalty_step_ms(),
            max_tail_latency_penalty: default_max_tail_latency_penalty(),
            tail_timeout_rate_bps: default_tail_timeout_rate_bps(),
            max_tail_timeout_penalty: default_max_tail_timeout_penalty(),
            tail_recovery_probe_every_n_dispatches: default_tail_recovery_probe_every_n_dispatches(
            ),
        }
    }
}

/// Live budget admission context checked before authorizing paid escalation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnlineBudgetContext {
    pub available_budget: u64,
    pub unknown_pending_count: u64,
    pub estimated_reserve: u64,
}

/// Deterministic capability & health profile built from a slot's sliding observation window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotProfile {
    pub slot_id: String,
    pub cost_tier: OnlineCostTier,
    pub base_rank: i32,
    pub sample_count: usize,
    pub capability_sample_count: usize,
    pub effective_completed_count: usize,
    pub empty_receipt_count: usize,
    pub capability_failure_count: usize,
    pub transient_failure_count: usize,
    /// Basis points (0..=10_000) computed strictly over capability samples.
    pub effective_completion_rate_bps: u32,
    pub empty_receipt_rate_bps: u32,
    pub capability_failure_rate_bps: u32,
    pub known_cost_coverage_bps: u32,
    /// `"known"` | `"partial"` | `"unknown"` (never coerces unknown cost to 0).
    pub cost_visibility: String,
    pub latency_p50_ms: Option<u64>,
    pub latency_p95_ms: Option<u64>,
    pub in_cooldown: bool,
    pub consecutive_failures: u32,
    pub exploration_protected: bool,
    pub capability_demoted: bool,
    pub generation_ok_rate_bps: u32,
    pub verified_sample_count: usize,
    pub verified_ok_count: usize,
    pub verify_failed_count: usize,
    pub reward_tamper_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_pass_rate_bps: Option<u32>,
    pub verification_grounded: bool,
    #[serde(default = "default_profile_scope")]
    pub profile_scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_profile_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub timeout_count: usize,
    #[serde(default)]
    pub timeout_rate_bps: u32,
    #[serde(default)]
    pub tail_demoted: bool,
}

impl SlotProfile {
    /// Attach an optional configured output token ceiling to this slot profile.
    pub fn with_max_output_tokens(mut self, max_output_tokens: Option<u32>) -> Self {
        self.max_output_tokens = max_output_tokens;
        self
    }
}

/// Candidate skipped during routing evaluation with its explicit skip reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedSlotDecision {
    pub slot_id: String,
    pub skip_reason: String,
}

/// Candidate handed into [`rank_online_slots`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineSlotCandidate {
    pub profile: SlotProfile,
    pub eligible_now: bool,
    pub skip_reason: Option<String>,
}

/// Routing disposition assigned to a ranked slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotRoutingAction {
    Prefer,
    Explore,
    Demoted,
    Escalated,
}

impl SlotRoutingAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prefer => "prefer",
            Self::Explore => "explore",
            Self::Demoted => "demoted",
            Self::Escalated => "escalated",
        }
    }
}

/// One ranked slot with deterministic score and human-readable reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RankedSlotDecision {
    pub slot_id: String,
    pub cost_tier: OnlineCostTier,
    pub action: SlotRoutingAction,
    pub score: i64,
    pub reason: String,
}

/// Complete deterministic routing decision + canonical SHA-256 snapshot digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnlineRoutingDecision {
    pub effective_ceiling: OnlineCostTier,
    pub ranked: Vec<RankedSlotDecision>,
    pub excluded_by_cost_tier: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<SkippedSlotDecision>,
    pub escalation_allowed: bool,
    pub escalation_reason: Option<String>,
    pub snapshot_sha256: String,
    pub compact_event_tag: String,
}

impl OnlineRoutingDecision {
    pub fn selected(&self) -> Option<&RankedSlotDecision> {
        self.ranked.first()
    }
}

struct WindowCounts {
    effective_completed: usize,
    empty_receipt: usize,
    capability_failure: usize,
    transient_failure: usize,
    timeout: usize,
    verified_sample: usize,
    verified_ok: usize,
    verify_failed: usize,
    reward_tamper: usize,
    known_cost: usize,
    latencies: Vec<u64>,
}

fn tally_window_samples(window: &[SlotObservationSample]) -> WindowCounts {
    let mut c = WindowCounts {
        effective_completed: 0,
        empty_receipt: 0,
        capability_failure: 0,
        transient_failure: 0,
        timeout: 0,
        verified_sample: 0,
        verified_ok: 0,
        verify_failed: 0,
        reward_tamper: 0,
        known_cost: 0,
        latencies: Vec::with_capacity(window.len()),
    };
    for s in window {
        if s.cost_known {
            c.known_cost += 1;
        }
        c.latencies.push(s.latency_ms);
        if !s.completed_ok
            && s.failure_reason
                .as_deref()
                .is_some_and(|r| r.to_ascii_lowercase().contains("timeout"))
        {
            c.timeout += 1;
        }
        let is_transient = !s.empty_output
            && !s.completed_ok
            && matches!(s.failure_class, Some(FailureClass::Transient) | None);
        if s.empty_output {
            c.empty_receipt += 1;
            c.capability_failure += 1;
        } else if s.completed_ok {
            c.effective_completed += 1;
        } else {
            match s.failure_class {
                Some(FailureClass::Capability) => c.capability_failure += 1,
                Some(FailureClass::Transient) | None => c.transient_failure += 1,
            }
        }
        if !is_transient && s.verification_outcome.is_verified_sample() {
            c.verified_sample += 1;
            match s.verification_outcome {
                VerificationOutcome::VerifiedOk => c.verified_ok += 1,
                VerificationOutcome::VerifyFailed | VerificationOutcome::RollbackFailed => {
                    c.verify_failed += 1;
                }
                VerificationOutcome::RewardTamper => c.reward_tamper += 1,
                VerificationOutcome::Unverified => {}
            }
        }
    }
    c.latencies.sort_unstable();
    c
}

/// Build a deterministic capability-only profile from one slot's recent observations.
///
/// Transient failures (`rate_limited_429`, `timeout`, `killed`, etc.) are counted separately in
/// `transient_failure_count` and NEVER penalize `effective_completion_rate_bps` or demote capability.
pub fn build_slot_profile(
    slot_id: &str,
    cost_tier: OnlineCostTier,
    base_rank: i32,
    samples: &[SlotObservationSample],
    health: &SlotHealthSnapshot,
    now_ms: u64,
    policy: &OnlineRoutingPolicy,
) -> SlotProfile {
    let window = &samples[..samples.len().min(policy.window_size.max(1))];
    let sample_count = window.len();
    let c = tally_window_samples(window);
    let capability_sample_count = c.effective_completed + c.capability_failure;
    let to_bps = |num: usize, den: usize| -> u32 {
        if den == 0 {
            0
        } else {
            ((num as u64 * 10_000) / den as u64) as u32
        }
    };
    let effective_completion_rate_bps = if capability_sample_count == 0 {
        10_000
    } else {
        to_bps(c.effective_completed, capability_sample_count)
    };
    let verified_pass_rate_bps =
        (c.verified_sample > 0).then(|| to_bps(c.verified_ok, c.verified_sample));
    let empty_receipt_rate_bps = to_bps(c.empty_receipt, capability_sample_count);
    let capability_failure_rate_bps = to_bps(c.capability_failure, capability_sample_count);
    let timeout_rate_bps = to_bps(c.timeout, sample_count);
    let known_cost_coverage_bps = to_bps(c.known_cost, sample_count);
    let cost_visibility = if sample_count == 0 || c.known_cost == 0 {
        "unknown"
    } else if c.known_cost == sample_count {
        "known"
    } else {
        "partial"
    }
    .to_string();

    let latency_p50_ms = percentile(&c.latencies, 50);
    let latency_p95_ms = percentile(&c.latencies, 95);
    let in_cooldown = health.cooldown_until_ms > now_ms;
    let tamper_demoted = c.reward_tamper >= 1;
    let verification_grounded =
        tamper_demoted || c.verified_sample >= policy.min_samples_for_demotion;
    let verified_fail_rate_bps = to_bps(
        c.verified_sample.saturating_sub(c.verified_ok),
        c.verified_sample,
    );
    let verified_demoted = c.verified_sample >= policy.min_samples_for_demotion
        && verified_fail_rate_bps >= policy.demote_failure_rate_bps;
    let gen_demoted = capability_sample_count >= policy.min_samples_for_demotion
        && (empty_receipt_rate_bps >= policy.demote_empty_rate_bps
            || capability_failure_rate_bps >= policy.demote_failure_rate_bps);
    let capability_demoted = tamper_demoted || verified_demoted || gen_demoted;
    let exploration_protected = !tamper_demoted
        && capability_sample_count < policy.min_samples_for_demotion
        && c.verified_sample < policy.min_samples_for_demotion;
    let tail_demoted = sample_count >= policy.min_samples_for_tail_penalty
        && (latency_p95_ms.is_some_and(|ms| ms >= policy.tail_latency_p95_threshold_ms)
            || timeout_rate_bps >= policy.tail_timeout_rate_bps);

    SlotProfile {
        slot_id: slot_id.to_string(),
        cost_tier,
        base_rank,
        sample_count,
        capability_sample_count,
        effective_completed_count: c.effective_completed,
        empty_receipt_count: c.empty_receipt,
        capability_failure_count: c.capability_failure,
        transient_failure_count: c.transient_failure,
        effective_completion_rate_bps,
        empty_receipt_rate_bps,
        capability_failure_rate_bps,
        known_cost_coverage_bps,
        cost_visibility,
        latency_p50_ms,
        latency_p95_ms,
        in_cooldown,
        consecutive_failures: health.consecutive_failures,
        exploration_protected,
        capability_demoted,
        generation_ok_rate_bps: effective_completion_rate_bps,
        verified_sample_count: c.verified_sample,
        verified_ok_count: c.verified_ok,
        verify_failed_count: c.verify_failed,
        reward_tamper_count: c.reward_tamper,
        verified_pass_rate_bps,
        verification_grounded,
        profile_scope: default_profile_scope(),
        task_profile_key: None,
        max_output_tokens: None,
        timeout_count: c.timeout,
        timeout_rate_bps,
        tail_demoted,
    }
}

/// Build a 2D slot profile from pre-split scoped and global observation windows,
/// falling back to global when the scoped window is too sparse (and has no reward tamper).
#[allow(clippy::too_many_arguments)]
pub fn build_slot_profile_from_split(
    slot_id: &str,
    task_profile_key: Option<&str>,
    cost_tier: OnlineCostTier,
    base_rank: i32,
    scoped_samples: &[SlotObservationSample],
    global_samples: &[SlotObservationSample],
    health: &SlotHealthSnapshot,
    now_ms: u64,
    policy: &OnlineRoutingPolicy,
) -> SlotProfile {
    let Some(raw_key) = task_profile_key else {
        return build_slot_profile(
            slot_id,
            cost_tier,
            base_rank,
            global_samples,
            health,
            now_ms,
            policy,
        );
    };
    let key = normalize_task_profile_key(raw_key);
    let mut scoped = build_slot_profile(
        slot_id,
        cost_tier,
        base_rank,
        scoped_samples,
        health,
        now_ms,
        policy,
    );
    if scoped
        .capability_sample_count
        .max(scoped.verified_sample_count)
        >= policy.min_samples_for_demotion
        || scoped.reward_tamper_count >= 1
    {
        scoped.profile_scope = "scoped".to_string();
        scoped.task_profile_key = Some(key);
        scoped
    } else {
        let mut global = build_slot_profile(
            slot_id,
            cost_tier,
            base_rank,
            global_samples,
            health,
            now_ms,
            policy,
        );
        global.profile_scope = "fallback_global".to_string();
        global.task_profile_key = Some(key);
        global
    }
}

/// Build a 2D slot profile for `task_profile_key` by filtering `all_samples`.
#[allow(clippy::too_many_arguments)]
pub fn build_slot_profile_for_task(
    slot_id: &str,
    task_profile_key: &str,
    cost_tier: OnlineCostTier,
    base_rank: i32,
    all_samples: &[SlotObservationSample],
    health: &SlotHealthSnapshot,
    now_ms: u64,
    policy: &OnlineRoutingPolicy,
) -> SlotProfile {
    let key = normalize_task_profile_key(task_profile_key);
    let scoped: Vec<SlotObservationSample> = all_samples
        .iter()
        .filter(|s| {
            s.task_profile_key
                .as_deref()
                .is_some_and(|raw| normalize_task_profile_key(raw) == key)
        })
        .cloned()
        .collect();
    build_slot_profile_from_split(
        slot_id,
        Some(&key),
        cost_tier,
        base_rank,
        &scoped,
        all_samples,
        health,
        now_ms,
        policy,
    )
}

/// Filter candidates whose configured `max_output_tokens` is strictly below `requested_output_tokens`.
pub fn apply_output_limit_gate(
    candidates: &mut [OnlineSlotCandidate],
    requested_output_tokens: Option<u32>,
) {
    let Some(requested) = requested_output_tokens else {
        return;
    };
    for c in candidates {
        if c.eligible_now
            && c.profile
                .max_output_tokens
                .is_some_and(|cap| cap < requested)
        {
            c.eligible_now = false;
            c.skip_reason = Some("output_limit_exceeded".into());
        }
    }
}

/// Rank eligible slots after applying the hard `max_output_tokens` gate.
pub fn rank_online_slots_with_output_limit(
    candidates: &[OnlineSlotCandidate],
    req_max_tier: OnlineCostTier,
    policy_max_tier: OnlineCostTier,
    budget_ctx: Option<&OnlineBudgetContext>,
    total_pool_dispatches: u64,
    policy: &OnlineRoutingPolicy,
    requested_output_tokens: Option<u32>,
) -> OnlineRoutingDecision {
    let mut gated = candidates.to_vec();
    apply_output_limit_gate(&mut gated, requested_output_tokens);
    rank_online_slots(
        &gated,
        req_max_tier,
        policy_max_tier,
        budget_ctx,
        total_pool_dispatches,
        policy,
    )
}

/// Rank eligible slots deterministically while enforcing hard `maxCostTier` ceilings,
/// capability-only scoring, bounded exploration, and budget-gated paid escalation.
pub fn rank_online_slots(
    candidates: &[OnlineSlotCandidate],
    req_max_tier: OnlineCostTier,
    policy_max_tier: OnlineCostTier,
    budget_ctx: Option<&OnlineBudgetContext>,
    total_pool_dispatches: u64,
    policy: &OnlineRoutingPolicy,
) -> OnlineRoutingDecision {
    let effective_ceiling = req_max_tier.min(policy_max_tier);
    let mut excluded_by_cost_tier = Vec::new();
    let mut skipped = Vec::new();
    let mut free_eligible = Vec::new();
    let mut paid_eligible = Vec::new();

    for c in candidates {
        if c.profile.cost_tier > effective_ceiling {
            excluded_by_cost_tier.push(c.profile.slot_id.clone());
            continue;
        }
        if !c.eligible_now || c.profile.in_cooldown {
            let reason = c.skip_reason.clone().unwrap_or_else(|| {
                if c.profile.in_cooldown {
                    "cooldown".into()
                } else {
                    "ineligible".into()
                }
            });
            skipped.push(SkippedSlotDecision {
                slot_id: c.profile.slot_id.clone(),
                skip_reason: reason,
            });
            continue;
        }
        if c.profile.cost_tier == OnlineCostTier::FreePool {
            free_eligible.push(c);
        } else {
            paid_eligible.push(c);
        }
    }
    excluded_by_cost_tier.sort();
    skipped.sort_by(|a, b| a.slot_id.cmp(&b.slot_id));

    let mut ranked_free: Vec<(i64, i32, String, RankedSlotDecision)> = free_eligible
        .iter()
        .map(|c| score_slot_entry(c, total_pool_dispatches, policy))
        .collect();
    ranked_free.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });

    let (ranked, escalation_allowed, escalation_reason) = if policy.speed_first {
        rank_speed_first_slots(
            &free_eligible,
            &paid_eligible,
            effective_ceiling,
            total_pool_dispatches,
            policy,
        )
    } else {
        rank_cost_first_slots(
            &free_eligible,
            &paid_eligible,
            ranked_free,
            effective_ceiling,
            budget_ctx,
            policy,
        )
    };

    // If paid escalation is NOT allowed, never silently include paid slots.
    let canonical_payload = build_canonical_snapshot_payload(
        effective_ceiling,
        escalation_allowed,
        total_pool_dispatches,
        &ranked,
        candidates,
    );
    let snapshot_sha256 = sha256_hex(canonical_payload.as_bytes());
    let snap_short = &snapshot_sha256[..16];
    let compact_event_tag = if let Some(top) = ranked.first() {
        let cap_info = candidates
            .iter()
            .find(|c| c.profile.slot_id == top.slot_id)
            .map(|c| {
                (
                    c.profile.capability_sample_count,
                    c.profile.effective_completion_rate_bps,
                )
            })
            .unwrap_or((0, 0));
        format!(
            "[route slot={} action={} score={} snap={} ceiling={} cap_n={} eff={}bps]",
            top.slot_id,
            top.action.as_str(),
            top.score,
            snap_short,
            effective_ceiling.as_str(),
            cap_info.0,
            cap_info.1
        )
    } else {
        format!(
            "[route slot=none snap={} ceiling={}]",
            snap_short,
            effective_ceiling.as_str()
        )
    };

    OnlineRoutingDecision {
        effective_ceiling,
        ranked,
        excluded_by_cost_tier,
        skipped,
        escalation_allowed,
        escalation_reason,
        snapshot_sha256,
        compact_event_tag,
    }
}

fn score_slot_entry(
    c: &OnlineSlotCandidate,
    total_pool_dispatches: u64,
    policy: &OnlineRoutingPolicy,
) -> (i64, i32, String, RankedSlotDecision) {
    let p = &c.profile;
    let score = compute_capability_score(p, policy);
    let is_explore_turn = policy.explore_every_n_dispatches > 0
        && total_pool_dispatches.is_multiple_of(policy.explore_every_n_dispatches)
        && p.exploration_protected
        && !p.capability_demoted;
    let is_tail_recovery_probe = policy.tail_recovery_probe_every_n_dispatches > 0
        && total_pool_dispatches > 0
        && total_pool_dispatches.is_multiple_of(policy.tail_recovery_probe_every_n_dispatches)
        && p.tail_demoted
        && !p.capability_demoted;
    let tail_pen = compute_tail_penalty(p, policy);
    let diag = format_profile_diag(p);
    let (adjusted_score, action, reason) = if p.capability_demoted {
        let tag = if p.reward_tamper_count >= 1 {
            "reward_tamper_demoted"
        } else {
            "capability_demoted"
        };
        (
            score - 5_000,
            SlotRoutingAction::Demoted,
            format!(
                "{tag} cap_n={} eff={}bps empty={}bps transient_ignored={} {diag}",
                p.capability_sample_count,
                p.effective_completion_rate_bps,
                p.empty_receipt_rate_bps,
                p.transient_failure_count
            ),
        )
    } else if is_explore_turn {
        (
            score + 1_500,
            SlotRoutingAction::Explore,
            format!(
                "cold_start_explore cap_n={} min_n={} transient_ignored={} {diag}",
                p.capability_sample_count,
                policy.min_samples_for_demotion,
                p.transient_failure_count
            ),
        )
    } else if is_tail_recovery_probe {
        (
            score + 1_200,
            SlotRoutingAction::Explore,
            format!(
                "tail_recovery_probe n={} p95={}ms timeout={}bps {diag}",
                p.sample_count,
                p.latency_p95_ms.unwrap_or(0),
                p.timeout_rate_bps
            ),
        )
    } else if p.tail_demoted {
        (
            score - tail_pen - 1_500,
            SlotRoutingAction::Prefer,
            format!(
                "tail_penalized n={} p95={}ms timeout={}bps pen={} {diag}",
                p.sample_count,
                p.latency_p95_ms.unwrap_or(0),
                p.timeout_rate_bps,
                tail_pen
            ),
        )
    } else {
        (
            score - tail_pen,
            SlotRoutingAction::Prefer,
            format!(
                "online_prefer cap_n={} eff={}bps p95={}ms cost={} transient_ignored={} {diag}",
                p.capability_sample_count,
                p.effective_completion_rate_bps,
                p.latency_p95_ms.unwrap_or(0),
                p.cost_visibility,
                p.transient_failure_count
            ),
        )
    };
    (
        adjusted_score,
        p.base_rank,
        p.slot_id.clone(),
        RankedSlotDecision {
            slot_id: p.slot_id.clone(),
            cost_tier: p.cost_tier,
            action,
            score: adjusted_score,
            reason,
        },
    )
}

fn rank_speed_first_slots(
    free_eligible: &[&OnlineSlotCandidate],
    paid_eligible: &[&OnlineSlotCandidate],
    effective_ceiling: OnlineCostTier,
    total_pool_dispatches: u64,
    policy: &OnlineRoutingPolicy,
) -> (Vec<RankedSlotDecision>, bool, Option<String>) {
    let mut unified: Vec<(i64, i32, String, RankedSlotDecision)> = free_eligible
        .iter()
        .chain(paid_eligible.iter())
        .map(|c| score_slot_entry(c, total_pool_dispatches, policy))
        .collect();
    unified.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let escalation_allowed = effective_ceiling > OnlineCostTier::FreePool;
    (
        unified.into_iter().map(|x| x.3).collect(),
        escalation_allowed,
        Some("speed_first_unified_pool".into()),
    )
}

fn rank_cost_first_slots(
    free_eligible: &[&OnlineSlotCandidate],
    paid_eligible: &[&OnlineSlotCandidate],
    ranked_free: Vec<(i64, i32, String, RankedSlotDecision)>,
    effective_ceiling: OnlineCostTier,
    budget_ctx: Option<&OnlineBudgetContext>,
    policy: &OnlineRoutingPolicy,
) -> (Vec<RankedSlotDecision>, bool, Option<String>) {
    let all_free_degraded_or_empty =
        free_eligible.is_empty() || free_eligible.iter().all(|c| c.profile.capability_demoted);
    let (escalation_allowed, escalation_reason) = if effective_ceiling == OnlineCostTier::FreePool {
        (false, Some("max_cost_tier_locked_free_pool".into()))
    } else if !policy.allow_paid_escalation {
        (false, Some("paid_escalation_disabled_by_policy".into()))
    } else if !all_free_degraded_or_empty {
        (false, Some("healthy_free_pool_available".into()))
    } else if let Some(b) = budget_ctx {
        if b.unknown_pending_count > 0 {
            (
                false,
                Some(format!(
                    "escalation_blocked_unknown_pending={}",
                    b.unknown_pending_count
                )),
            )
        } else {
            let needed = b.estimated_reserve.max(policy.min_budget_for_escalation);
            if b.available_budget < needed {
                (
                    false,
                    Some(format!(
                        "escalation_blocked_insufficient_budget avail={} needed={needed}",
                        b.available_budget
                    )),
                )
            } else {
                (
                    true,
                    Some(format!(
                        "escalated_free_degraded avail={} needed={needed}",
                        b.available_budget
                    )),
                )
            }
        }
    } else {
        (
            false,
            Some("escalation_blocked_missing_budget_context".into()),
        )
    };

    let mut ranked: Vec<RankedSlotDecision> = Vec::new();
    if escalation_allowed && !paid_eligible.is_empty() {
        let mut paid_ranked: Vec<(OnlineCostTier, i64, i32, String, RankedSlotDecision)> =
            paid_eligible
                .iter()
                .map(|c| {
                    let p = &c.profile;
                    let score = compute_capability_score(p, policy);
                    let esc_reason = escalation_reason
                        .clone()
                        .unwrap_or_else(|| "paid_escalation".into());
                    let diag = format_profile_diag(p);
                    (
                        p.cost_tier,
                        score,
                        p.base_rank,
                        p.slot_id.clone(),
                        RankedSlotDecision {
                            slot_id: p.slot_id.clone(),
                            cost_tier: p.cost_tier,
                            action: SlotRoutingAction::Escalated,
                            score,
                            reason: format!(
                                "{esc_reason} cap_n={} eff={}bps {diag}",
                                p.capability_sample_count, p.effective_completion_rate_bps
                            ),
                        },
                    )
                })
                .collect();
        paid_ranked.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.3.cmp(&b.3))
        });
        ranked.extend(paid_ranked.into_iter().map(|x| x.4));
    }
    ranked.extend(ranked_free.into_iter().map(|x| x.3));
    (ranked, escalation_allowed, escalation_reason)
}

fn format_profile_diag(p: &SlotProfile) -> String {
    let ver_str = match p.verified_pass_rate_bps {
        Some(bps) => format!("{bps}bps"),
        None => "unverified".to_string(),
    };
    let profile_part = match p.task_profile_key.as_deref() {
        Some(k) => format!("profile={k} "),
        None => String::new(),
    };
    format!(
        "{profile_part}profile_scope={} ver_n={} ver={ver_str} tamper={}",
        p.profile_scope, p.verified_sample_count, p.reward_tamper_count
    )
}

fn compute_tail_penalty(p: &SlotProfile, policy: &OnlineRoutingPolicy) -> i64 {
    if p.sample_count < policy.min_samples_for_tail_penalty {
        return 0;
    }
    let p95_pen = match p.latency_p95_ms {
        Some(ms) if ms > policy.tail_latency_p95_threshold_ms => {
            let step = policy.tail_latency_penalty_step_ms.max(1);
            (((ms - policy.tail_latency_p95_threshold_ms) / step + 1) as i64 * 250)
                .min(policy.max_tail_latency_penalty)
        }
        _ => 0,
    };
    let timeout_pen = ((p.timeout_rate_bps as i64 * policy.max_tail_timeout_penalty) / 10_000)
        .min(policy.max_tail_timeout_penalty);
    p95_pen + timeout_pen
}

fn compute_capability_score(p: &SlotProfile, policy: &OnlineRoutingPolicy) -> i64 {
    // Empirical-Bayes smoothed rate in basis points (prior 2/3 = 6667 bps).
    let (smoothed, tamper_penalty) = if p.verification_grounded {
        let s = ((p.verified_ok_count as i64 + 2) * 10_000) / (p.verified_sample_count as i64 + 3);
        let tp = (p.reward_tamper_count as i64) * 8_000;
        (s, tp)
    } else {
        let s = ((p.effective_completed_count as i64 + 2) * 10_000)
            / (p.capability_sample_count as i64 + 3);
        (s, 0)
    };
    // Empty receipts are strictly worse than neutral cold-start prior.
    let empty_penalty = if p.capability_sample_count >= policy.min_samples_for_demotion {
        p.empty_receipt_rate_bps as i64 / 2
    } else {
        0
    };
    let latency_penalty = p
        .latency_p95_ms
        .map(|ms| {
            if policy.speed_first {
                ((ms / 500) as i64 * 100).min(8_000)
            } else {
                let step = policy.latency_penalty_step_ms.max(1);
                ((ms / step) as i64 * 100).min(policy.max_latency_penalty)
            }
        })
        .unwrap_or(0);
    // Small deterministic tie-breaker favoring lower static rank.
    let rank_bonus = -(p.base_rank as i64);
    smoothed - tamper_penalty - empty_penalty - latency_penalty + rank_bonus
}

fn build_canonical_snapshot_payload(
    ceiling: OnlineCostTier,
    escalation_allowed: bool,
    total_pool_dispatches: u64,
    ranked: &[RankedSlotDecision],
    candidates: &[OnlineSlotCandidate],
) -> String {
    let mut parts = Vec::new();
    parts.push(format!("ceiling={}", ceiling.as_str()));
    parts.push(format!("esc={escalation_allowed}"));
    parts.push(format!("n={total_pool_dispatches}"));
    for r in ranked {
        parts.push(format!(
            "r:{}:{}:{}:{}",
            r.slot_id,
            r.cost_tier.as_str(),
            r.action.as_str(),
            r.score
        ));
    }
    let mut sorted_cands: Vec<&OnlineSlotCandidate> = candidates.iter().collect();
    sorted_cands.sort_by(|a, b| a.profile.slot_id.cmp(&b.profile.slot_id));
    for c in sorted_cands {
        let p = &c.profile;
        let profile_part = match p.task_profile_key.as_deref() {
            Some(k) => format!(":profile={k}"),
            None => String::new(),
        };
        parts.push(format!(
            "c:{}:cap={}/{}:empty={}:tr={}:to={}:cd={}:p95={}:ver={}/{}:tamper={}:scope={}{profile_part}",
            p.slot_id,
            p.effective_completed_count,
            p.capability_sample_count,
            p.empty_receipt_count,
            p.transient_failure_count,
            p.timeout_count,
            p.in_cooldown,
            p.latency_p95_ms.unwrap_or(0),
            p.verified_ok_count,
            p.verified_sample_count,
            p.reward_tamper_count,
            p.profile_scope,
        ));
    }
    parts.join("|")
}

fn percentile(sorted: &[u64], pct: usize) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len().saturating_sub(1)) * pct + 50) / 100;
    sorted.get(idx.min(sorted.len() - 1)).copied()
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
