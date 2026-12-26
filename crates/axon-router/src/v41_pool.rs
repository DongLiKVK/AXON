//! Axon v4.1 Phase 1 pure deterministic, zero-IO pool routing engine.
//!
//! Enforces:
//! - Pool tier (`Workhorse`, `Reasoning`, `Apex`) and billing kind (`FreeCredits`, `PackageCredits`, `Payg`)
//!   non-inverted priority ordering per `TaskRisk`.
//! - `RunMode` (`Economy`, `Auto`, `Max`) guardrails and approval gates for PAYG / Apex escalation.
//! - `PrivacyMode::OfficialOnlyNoRelay` filtering.
//! - Deterministic tie-breaking by `(priority_group, pref_idx, effort, active_in_flight, -base_rank, slot_id)`.
//! - Canonical SHA-256 `snapshot_sha256` digest for replay verification.
//! - AIMD concurrency soft-landing and additive recovery with EWMA latency spike detection.

use std::cmp::Reverse;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::online::OnlineCostTier;

pub const HARD_FAILURE_STREAK_THRESHOLD: u32 = 2;
pub const SHORT_HARD_FAILURE_COOLDOWN_MS: u64 = 900_000;
pub const QUOTA_EXHAUSTED_COOLDOWN_MS: u64 = 21_600_000;
pub const RISK_CONTROL_24H_COOLDOWN_MS: u64 = 86_400_000;
pub const CLI_LOW_WATERMARK_PCT: u8 = 15;
pub const CLI_AIMD_RECOVERY_MIN_PCT: u8 = 25;
pub const V41_TAIL_MIN_SAMPLES: usize = 5;
pub const V41_TAIL_P95_THRESHOLD_MS: u64 = 30_000;
pub const V41_TAIL_TIMEOUT_RATE_BPS: u32 = 2_000;
pub const V41_TAIL_RECOVERY_PROBE_EVERY_N: u64 = 20;

/// Capability pool tier ordered from lowest to highest capability.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PoolTier {
    #[default]
    Workhorse,
    Reasoning,
    Apex,
}

impl PoolTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Workhorse => "workhorse",
            Self::Reasoning => "reasoning",
            Self::Apex => "apex",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "workhorse" => Some(Self::Workhorse),
            "reasoning" => Some(Self::Reasoning),
            "apex" => Some(Self::Apex),
            _ => None,
        }
    }

    pub fn from_online_cost_tier(tier: OnlineCostTier) -> Self {
        match tier {
            OnlineCostTier::FreePool | OnlineCostTier::PaidLow => Self::Workhorse,
            OnlineCostTier::PaidMid => Self::Reasoning,
            OnlineCostTier::PaidHigh => Self::Apex,
        }
    }

    pub fn to_legacy_cost_tier(self, billing: BillingKind) -> OnlineCostTier {
        match (self, billing) {
            (_, BillingKind::FreeCredits) => OnlineCostTier::FreePool,
            (Self::Workhorse, BillingKind::PackageCredits | BillingKind::Payg) => {
                OnlineCostTier::PaidLow
            }
            (Self::Reasoning, BillingKind::PackageCredits | BillingKind::Payg) => {
                OnlineCostTier::PaidMid
            }
            (Self::Apex, BillingKind::PackageCredits | BillingKind::Payg) => {
                OnlineCostTier::PaidHigh
            }
        }
    }
}

/// Billing model for a slot candidate.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BillingKind {
    #[default]
    FreeCredits,
    PackageCredits,
    Payg,
}

impl BillingKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FreeCredits => "free_credits",
            Self::PackageCredits => "package_credits",
            Self::Payg => "payg",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "free_credits" | "free" => Some(Self::FreeCredits),
            "package_credits" | "package" => Some(Self::PackageCredits),
            "payg" => Some(Self::Payg),
            _ => None,
        }
    }

    pub fn is_quota_track(self) -> bool {
        matches!(self, Self::FreeCredits | Self::PackageCredits)
    }

    pub fn is_metered_payg(self) -> bool {
        matches!(self, Self::Payg)
    }

    pub fn from_online_cost_tier(tier: OnlineCostTier) -> Self {
        match tier {
            OnlineCostTier::FreePool => Self::FreeCredits,
            OnlineCostTier::PaidLow | OnlineCostTier::PaidMid | OnlineCostTier::PaidHigh => {
                Self::Payg
            }
        }
    }
}

/// Reasoning effort level ordered from lowest to highest.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EffortLevel {
    Low,
    #[default]
    Medium,
    High,
    Max,
}

impl EffortLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Max => "max",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "low" => Some(Self::Low),
            "medium" | "med" => Some(Self::Medium),
            "high" => Some(Self::High),
            "max" | "xhigh" | "extra" | "extra_high" => Some(Self::Max),
            _ => None,
        }
    }
}

/// Risk classification for the task being routed.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskRisk {
    #[default]
    Standard,
    HighRisk,
    Planner,
}

impl TaskRisk {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::HighRisk => "high_risk",
            Self::Planner => "planner",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "high_risk" => Some(Self::HighRisk),
            "planner" => Some(Self::Planner),
            _ => None,
        }
    }

    pub fn min_pool_tier(&self) -> PoolTier {
        match self {
            Self::Standard => PoolTier::Workhorse,
            Self::HighRisk | Self::Planner => PoolTier::Reasoning,
        }
    }
}

/// User-selected cost/escalation run mode.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Economy,
    #[default]
    Auto,
    Max,
}

impl RunMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Economy => "economy",
            Self::Auto => "auto",
            Self::Max => "max",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "economy" => Some(Self::Economy),
            "auto" | "balanced" => Some(Self::Auto),
            "max" => Some(Self::Max),
            _ => None,
        }
    }
}

/// Privacy posture controlling whether relay endpoints may be used.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrivacyMode {
    #[default]
    Standard,
    OfficialOnlyNoRelay,
}

impl PrivacyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::OfficialOnlyNoRelay => "official_only_no_relay",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "official_only_no_relay" | "official_only" => Some(Self::OfficialOnlyNoRelay),
            _ => None,
        }
    }
}

/// Reason a slot is currently in cooldown.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CooldownReason {
    #[default]
    None,
    ShortHardFailure,
    QuotaExhausted,
    RiskControl24h,
}

impl CooldownReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ShortHardFailure => "short_hard_failure",
            Self::QuotaExhausted => "quota_exhausted",
            Self::RiskControl24h => "risk_control_24h",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "none" => Some(Self::None),
            "short_hard_failure" => Some(Self::ShortHardFailure),
            "quota_exhausted" => Some(Self::QuotaExhausted),
            "risk_control_24h" | "account_risk_24h" => Some(Self::RiskControl24h),
            _ => None,
        }
    }
}

/// Candidate slot evaluated by the v4.1 routing engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct V41SlotCandidate {
    pub slot_id: String,
    pub family: String,
    pub model: String,
    pub effort: EffortLevel,
    pub pool_tier: PoolTier,
    pub billing: BillingKind,
    pub base_rank: i32,
    pub active_in_flight: usize,
    pub is_relay: bool,
    pub eligible_now: bool,
    pub in_cooldown: bool,
    #[serde(default)]
    pub cooldown_reason: CooldownReason,
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub tail_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_p95_ms: Option<u64>,
    #[serde(default)]
    pub timeout_rate_bps: u32,
}

/// Routing request inputs for the v4.1 deterministic selector.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct V41RoutingRequest {
    pub task_risk: TaskRisk,
    pub run_mode: RunMode,
    pub privacy_mode: PrivacyMode,
    pub required_capabilities: Vec<String>,
    pub preferred_models: Vec<String>,
    pub exclude_slots: Vec<String>,
    pub exclude_families: Vec<String>,
    pub payg_authorized: bool,
    pub apex_authorized: bool,
    #[serde(default)]
    pub total_dispatches: u64,
}

/// Ranked candidate slot in a v4.1 routing decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct V41SelectedSlot {
    pub slot_id: String,
    pub family: String,
    pub model: String,
    pub effort: EffortLevel,
    pub pool_tier: PoolTier,
    pub billing: BillingKind,
    pub priority_group: u8,
    pub requires_approval_gate: bool,
    pub reason: String,
}

/// Candidate slot skipped during v4.1 routing with an explicit reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct V41SkippedSlot {
    pub slot_id: String,
    pub model: String,
    pub effort: EffortLevel,
    pub reason: String,
}

/// Full deterministic routing decision produced by [`select_v41_slots`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct V41RoutingDecision {
    pub ranked: Vec<V41SelectedSlot>,
    pub skipped: Vec<V41SkippedSlot>,
    pub approval_gate_required: bool,
    pub approval_reason: Option<String>,
    pub snapshot_sha256: String,
}

impl V41RoutingDecision {
    pub fn selected(&self) -> Option<&V41SelectedSlot> {
        self.ranked.first()
    }
}

/// Compute the deterministic priority group for a `(TaskRisk, PoolTier, BillingKind)` triple.
///
/// Lower numbers indicate higher priority. Returns `None` when the pool tier is ineligible
/// for the requested task risk.
pub fn v41_priority_group(risk: TaskRisk, tier: PoolTier, billing: BillingKind) -> Option<u8> {
    match risk {
        TaskRisk::Standard => match (tier, billing) {
            (PoolTier::Workhorse, BillingKind::FreeCredits) => Some(0),
            (PoolTier::Workhorse, BillingKind::PackageCredits) => Some(1),
            (PoolTier::Reasoning, BillingKind::FreeCredits) => Some(2),
            (PoolTier::Reasoning, BillingKind::PackageCredits) => Some(3),
            (PoolTier::Workhorse | PoolTier::Reasoning, BillingKind::Payg) => Some(4),
            (PoolTier::Apex, BillingKind::FreeCredits) => Some(5),
            (PoolTier::Apex, BillingKind::PackageCredits) => Some(6),
            (PoolTier::Apex, BillingKind::Payg) => Some(7),
        },
        TaskRisk::HighRisk | TaskRisk::Planner => match (tier, billing) {
            (PoolTier::Workhorse, _) => None,
            (PoolTier::Reasoning, BillingKind::FreeCredits) => Some(0),
            (PoolTier::Reasoning, BillingKind::PackageCredits) => Some(1),
            (PoolTier::Reasoning, BillingKind::Payg) => Some(2),
            (PoolTier::Apex, BillingKind::FreeCredits) => Some(3),
            (PoolTier::Apex, BillingKind::PackageCredits) => Some(4),
            (PoolTier::Apex, BillingKind::Payg) => Some(5),
        },
    }
}

/// Compute `(tail_demoted_effective, tail_penalty, is_recovery_probe)` for a v4.1 candidate.
///
/// Cold-start candidates with fewer than [`V41_TAIL_MIN_SAMPLES`] observations are never penalized.
/// Slow slots receive a bounded periodic recovery probe every [`V41_TAIL_RECOVERY_PROBE_EVERY_N`]
/// dispatches so they cannot be permanently starved.
pub fn compute_v41_tail_penalty(c: &V41SlotCandidate, total_dispatches: u64) -> (bool, u32, bool) {
    if c.tail_samples < V41_TAIL_MIN_SAMPLES {
        return (false, 0, false);
    }
    let p95_pen = match c.latency_p95_ms {
        Some(ms) if ms > V41_TAIL_P95_THRESHOLD_MS => {
            let steps = (ms - V41_TAIL_P95_THRESHOLD_MS) / 5_000 + 1;
            steps.saturating_mul(150).min(3_000) as u32
        }
        _ => 0,
    };
    let timeout_pen = ((c.timeout_rate_bps as u64 * 2_500) / 10_000).min(2_500) as u32;
    let is_demoted = c
        .latency_p95_ms
        .is_some_and(|ms| ms >= V41_TAIL_P95_THRESHOLD_MS)
        || c.timeout_rate_bps >= V41_TAIL_TIMEOUT_RATE_BPS;
    let is_recovery_probe = is_demoted
        && total_dispatches > 0
        && total_dispatches.is_multiple_of(V41_TAIL_RECOVERY_PROBE_EVERY_N);
    if is_recovery_probe {
        (false, 0, true)
    } else {
        (is_demoted, p95_pen.saturating_add(timeout_pen), false)
    }
}

fn format_v41_slot_reason(
    priority_group: u8,
    c: &V41SlotCandidate,
    requires_approval_gate: bool,
    tail_demoted_eff: bool,
    tail_penalty: u32,
    is_recovery_probe: bool,
) -> String {
    let mut reason = if requires_approval_gate {
        format!(
            "group={priority_group},tier={},billing={},gated=true",
            c.pool_tier.as_str(),
            c.billing.as_str()
        )
    } else {
        format!(
            "group={priority_group},tier={},billing={}",
            c.pool_tier.as_str(),
            c.billing.as_str()
        )
    };
    if is_recovery_probe {
        reason.push_str(",tail_recovery_probe=true");
    } else if tail_demoted_eff {
        let _ = write!(
            &mut reason,
            ",tail_demoted=true,tail_penalty={tail_penalty}"
        );
    }
    reason
}

fn check_v41_skip_reason(c: &V41SlotCandidate, req: &V41RoutingRequest) -> Option<String> {
    if !c.eligible_now {
        return Some("not_eligible_now".to_string());
    }
    if c.in_cooldown {
        return Some(if c.cooldown_reason == CooldownReason::None {
            "in_cooldown".to_string()
        } else {
            format!("in_cooldown:{}", c.cooldown_reason.as_str())
        });
    }
    if req.privacy_mode == PrivacyMode::OfficialOnlyNoRelay && c.is_relay {
        return Some("privacy_official_only_no_relay".to_string());
    }
    if contains_ci(&req.exclude_slots, &c.slot_id) {
        return Some("excluded_slot".to_string());
    }
    if contains_ci(&req.exclude_families, &c.family) {
        return Some("excluded_family".to_string());
    }
    if let Some(missing) = find_missing_capability(&req.required_capabilities, &c.capabilities) {
        return Some(format!("missing_capability:{missing}"));
    }
    let min_tier = req.task_risk.min_pool_tier();
    if c.pool_tier < min_tier {
        return Some(format!(
            "below_min_pool_tier:required={}",
            min_tier.as_str()
        ));
    }
    if req.run_mode == RunMode::Economy
        && (c.billing.is_metered_payg() || c.pool_tier == PoolTier::Apex)
    {
        return Some("economy_mode_blocks_payg_or_apex".to_string());
    }
    None
}

/// Deterministically filter and rank v4.1 slot candidates for a routing request.
pub fn select_v41_slots(
    candidates: &[V41SlotCandidate],
    req: &V41RoutingRequest,
) -> V41RoutingDecision {
    let mut skipped = Vec::new();
    type V41SortKey = (
        u8,
        usize,
        EffortLevel,
        bool,
        bool,
        usize,
        u32,
        Reverse<i32>,
        String,
    );
    let mut eligible: Vec<(V41SortKey, V41SelectedSlot)> = Vec::new();
    let min_tier = req.task_risk.min_pool_tier();

    for c in candidates {
        if let Some(reason) = check_v41_skip_reason(c, req) {
            skipped.push(skipped_slot(c, reason));
            continue;
        }
        let Some(priority_group) = v41_priority_group(req.task_risk, c.pool_tier, c.billing) else {
            skipped.push(skipped_slot(
                c,
                format!("below_min_pool_tier:required={}", min_tier.as_str()),
            ));
            continue;
        };

        let pref_idx = preferred_model_index(&req.preferred_models, c);
        let needs_payg_gate = c.billing == BillingKind::Payg && !req.payg_authorized;
        let needs_apex_gate = c.pool_tier == PoolTier::Apex && !req.apex_authorized;
        let requires_approval_gate =
            req.run_mode == RunMode::Auto && (needs_payg_gate || needs_apex_gate);
        let (tail_demoted_eff, tail_penalty, is_recovery_probe) =
            compute_v41_tail_penalty(c, req.total_dispatches);
        let reason = format_v41_slot_reason(
            priority_group,
            c,
            requires_approval_gate,
            tail_demoted_eff,
            tail_penalty,
            is_recovery_probe,
        );
        let sort_key = (
            priority_group,
            pref_idx,
            c.effort,
            tail_demoted_eff,
            !is_recovery_probe,
            c.active_in_flight,
            tail_penalty,
            Reverse(c.base_rank),
            c.slot_id.clone(),
        );
        eligible.push((
            sort_key,
            V41SelectedSlot {
                slot_id: c.slot_id.clone(),
                family: c.family.clone(),
                model: c.model.clone(),
                effort: c.effort,
                pool_tier: c.pool_tier,
                billing: c.billing,
                priority_group,
                requires_approval_gate,
                reason,
            },
        ));
    }

    eligible.sort_by(|a, b| a.0.cmp(&b.0));
    let ranked: Vec<V41SelectedSlot> = eligible.into_iter().map(|(_, item)| item).collect();

    let (approval_gate_required, approval_reason) = match ranked.first() {
        Some(top) if top.requires_approval_gate => {
            let needs_payg = top.billing == BillingKind::Payg && !req.payg_authorized;
            let needs_apex = top.pool_tier == PoolTier::Apex && !req.apex_authorized;
            let detail = match (needs_payg, needs_apex) {
                (true, true) => "auto_mode_requires_approval:payg+apex",
                (true, false) => "auto_mode_requires_approval:payg",
                (false, true) => "auto_mode_requires_approval:apex",
                (false, false) => "auto_mode_requires_approval",
            };
            (true, Some(detail.to_string()))
        }
        _ => (false, None),
    };

    let snapshot_sha256 = compute_snapshot_sha256(req, &ranked, approval_gate_required);

    V41RoutingDecision {
        ranked,
        skipped,
        approval_gate_required,
        approval_reason,
        snapshot_sha256,
    }
}

/// Compute the AIMD concurrency cap for CLI/pool slots.
///
/// Soft-lands to `1` when remaining quota is at or below [`CLI_LOW_WATERMARK_PCT`] (15%)
/// or a rate-limit / latency spike is observed; additively recovers by `+1` up to
/// `max_concurrency.max(1)` on a healthy success when remaining quota is unknown or above
/// [`CLI_AIMD_RECOVERY_MIN_PCT`] (25%); otherwise preserves the clamped current cap.
pub fn compute_aimd_concurrency_cap(
    current_cap: Option<usize>,
    max_concurrency: usize,
    remaining_pct: Option<u8>,
    rate_limited_or_spike: bool,
    healthy_success: bool,
) -> usize {
    let max_cap = max_concurrency.max(1);
    if rate_limited_or_spike || remaining_pct.is_some_and(|pct| pct <= CLI_LOW_WATERMARK_PCT) {
        return 1;
    }

    let base = current_cap.unwrap_or(max_cap).clamp(1, max_cap);
    if healthy_success && remaining_pct.is_none_or(|pct| pct > CLI_AIMD_RECOVERY_MIN_PCT) {
        base.saturating_add(1).min(max_cap)
    } else {
        base
    }
}

/// Detect whether `latency_ms` exceeds 3x the positive EWMA baseline.
pub fn is_latency_spike(latency_ms: u64, ewma_ms: Option<u64>) -> bool {
    ewma_ms.is_some_and(|e| e > 0 && latency_ms > e.saturating_mul(3))
}

/// Update an integer millisecond EWMA with `alpha = 0.25`: `(prev * 3 + sample) / 4`.
pub fn update_ewma_ms(prev: Option<u64>, sample_ms: u64) -> u64 {
    match prev {
        None => sample_ms,
        Some(p) => p.saturating_mul(3).saturating_add(sample_ms) / 4,
    }
}

fn skipped_slot(c: &V41SlotCandidate, reason: String) -> V41SkippedSlot {
    V41SkippedSlot {
        slot_id: c.slot_id.clone(),
        model: c.model.clone(),
        effort: c.effort,
        reason,
    }
}

fn contains_ci(list: &[String], needle: &str) -> bool {
    let needle_trimmed = needle.trim();
    list.iter()
        .any(|entry| entry.trim().eq_ignore_ascii_case(needle_trimmed))
}

fn find_missing_capability(required: &[String], provided: &[String]) -> Option<String> {
    for req_cap in required {
        let trimmed = req_cap.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !provided
            .iter()
            .any(|cap| cap.trim().eq_ignore_ascii_case(trimmed))
        {
            return Some(trimmed.to_string());
        }
    }
    None
}

fn preferred_model_index(preferred_models: &[String], candidate: &V41SlotCandidate) -> usize {
    let model_at_effort = format!("{}@{}", candidate.model, candidate.effort.as_str());
    for (idx, pref) in preferred_models.iter().enumerate() {
        let trimmed = pref.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.eq_ignore_ascii_case(&model_at_effort)
            || trimmed.eq_ignore_ascii_case(&candidate.model)
            || trimmed.eq_ignore_ascii_case(&candidate.slot_id)
        {
            return idx;
        }
    }
    usize::MAX
}

fn compute_snapshot_sha256(
    req: &V41RoutingRequest,
    ranked: &[V41SelectedSlot],
    approval_gate_required: bool,
) -> String {
    let mut canonical = String::new();
    let _ = writeln!(
        &mut canonical,
        "v41|run_mode={}|privacy_mode={}|task_risk={}|approval_gate={}",
        req.run_mode.as_str(),
        req.privacy_mode.as_str(),
        req.task_risk.as_str(),
        approval_gate_required,
    );
    for item in ranked {
        let _ = writeln!(
            &mut canonical,
            "slot={}|model={}|effort={}|group={}",
            item.slot_id,
            item.model,
            item.effort.as_str(),
            item.priority_group,
        );
    }
    sha256_hex(canonical.as_bytes())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
