//! Pure decision policies for constrained writer dispatch across HTTP and CLI slots.
//!
//! This module extracts deterministic routing, cooldown, circuit-breaker, negative-result,
//! kernel-settlement, and failover policies from `scheduler_writer` so they can be reasoned
//! about and unit-tested without I/O, network calls, SQLite access, or wall-clock reads.

use axon_core::ExecutionStatus;
use axon_provider::{CostVisibility, UsageReport};
use axon_security::l0_redact::OutboundSecretPolicy;

use crate::PoolError;
use crate::config::CostTier;
use crate::http_writer::HttpWriterConfig;
use crate::ledger::DispatchFailureClass;
use crate::scheduler::{
    AUTH_COOLDOWN_MS, BASE_COOLDOWN_MS, MAX_COOLDOWN_MS, RATE_LIMIT_BASE_COOLDOWN_MS,
    classify_error,
};

/// Consecutive timeout count triggering fast cooldown circuit breaking.
pub const FAST_TIMEOUT_TRIP_THRESHOLD: u32 = 2;
/// Base cooldown window applied immediately on the 2nd consecutive timeout.
pub const FAST_TIMEOUT_COOLDOWN_MS: u64 = 45_000;
/// Maximum `ownedFiles` count eligible for the legacy HTTP writer fast lane preference.
pub const SCOPED_WRITER_MAX_FILES: usize = 3;
/// Maximum `ownedFiles` count eligible for the byte-bounded HTTP writer fast lane.
pub const FAST_LANE_MAX_FILES: usize = 6;
/// Maximum aggregate `ownedFiles` byte size eligible for the byte-bounded HTTP writer fast lane.
pub const FAST_LANE_MAX_TOTAL_BYTES: usize = 64 * 1024;

/// Circuit-breaker update directive produced after a writer attempt finishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerAction {
    /// Record a clean success on the slot breaker.
    RecordSuccess,
    /// Record a failure on the slot breaker.
    RecordFailure { counts_toward_trip: bool },
    /// Leave the circuit breaker unchanged (for example, on capability-only failures).
    Skip,
}

/// Kernel budget/execution settlement directive for an active writer attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KernelSettlementAction {
    /// Release the reserved budget unbilled (actual amount settled to zero).
    ReleaseUnbilled { summary: String },
    /// Finalize the kernel attempt with a terminal [`ExecutionStatus`] and summary.
    Finalize {
        status: ExecutionStatus,
        summary: String,
    },
}

/// Slot health cooldown directive after a writer failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CooldownAction {
    /// Do not record a slot-level cooldown penalty.
    None,
    /// Apply a cooldown window of `cooldown_ms` milliseconds to the slot.
    ApplyCooldown { cooldown_ms: u64 },
}

/// Negative-result recording directive for capability failures tied to a logical task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NegativeResultAction {
    /// Do not append a negative-result record.
    Skip,
    /// Append a negative-result record describing the capability failure.
    Record {
        failure_stage: &'static str,
        failure_class: &'static str,
        signature: String,
    },
}

/// Loop-control directive indicating whether the scheduler should try the next candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverDirective {
    /// Continue iterating to the next eligible writer candidate.
    ContinueNextCandidate,
    /// Stop candidate iteration immediately and return the current error.
    StopAndReturnError,
}

/// CLI probe state update directive after a CLI writer failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CliProbeAction {
    /// Leave the cached CLI probe state unchanged.
    None,
    /// Mark the CLI account probe as blocked requiring human intervention.
    MarkBlockedHuman,
}

/// Deterministic ascending sort key for ordering writer candidates.
///
/// Non-demoted candidates sort before demoted ones, lower cost tiers sort first, and
/// `load_key` breaks ties by slot load.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WriterCandidateSortKey {
    pub demoted: bool,
    pub cost_tier: CostTier,
    pub load_key: (bool, usize),
}

/// Efficiency and soft-degradation summary for a writer candidate slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriterSlotEfficiency {
    pub soft_degraded: bool,
    pub efficiency_score: i64,
    pub timeout_rate_bps: u32,
    pub total_samples: usize,
}

/// Deterministic ascending sort key prioritizing healthy, efficient writer slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WriterHealthSortKey {
    pub demoted: bool,
    pub soft_degraded: bool,
    pub cost_tier: CostTier,
    pub saturated: bool,
    pub lane_rank: u8,
    pub neg_efficiency_score: i64,
    pub load_permille: usize,
}

/// Deterministic ascending sort key favoring fast LAN/HTTP slots for readonly work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadonlyFastLaneSortKey {
    pub demoted: bool,
    pub soft_degraded: bool,
    pub cost_tier: CostTier,
    pub lane_tier: u8,
    pub tail_demoted: bool,
    pub load_permille: usize,
    pub neg_online_score: i64,
}

/// Return `true` when a scoped writer task (`1..=3` owned files) should prefer HTTP writers.
pub fn prefers_http_writer_fast_lane(owned_files_len: usize) -> bool {
    (1..=SCOPED_WRITER_MAX_FILES).contains(&owned_files_len)
}

/// Return `true` when a bounded writer task (`1..=6` files and `<= 64 KiB` total) should prefer HTTP writers.
pub fn prefers_http_writer_fast_lane_with_bytes(
    owned_files_len: usize,
    total_bytes: usize,
) -> bool {
    (1..=FAST_LANE_MAX_FILES).contains(&owned_files_len) && total_bytes <= FAST_LANE_MAX_TOTAL_BYTES
}

/// Compute readonly lane tier: `0` fast HTTP/LAN, `1` other HTTP, `2` CLI, `3` saturated.
pub fn readonly_lane_tier(is_http: bool, is_fast_http: bool, saturated: bool) -> u8 {
    if saturated {
        3
    } else if is_http && is_fast_http {
        0
    } else if is_http {
        1
    } else {
        2
    }
}

/// Return `1` to allow a single half-open recovery probe for a soft-degraded idle slot.
pub fn half_open_recovery_probe_slot(
    soft_degraded: bool,
    capability_demoted: bool,
    in_cooldown: bool,
    breaker_open: bool,
    in_flight: usize,
) -> usize {
    usize::from(
        soft_degraded && !capability_demoted && !in_cooldown && !breaker_open && in_flight == 0,
    )
}

/// Evaluate writer slot efficiency using task-profile-scoped observations when available.
pub fn evaluate_writer_slot_efficiency(
    profile: &axon_router::SlotProfile,
    scoped_samples: &[crate::ledger::SlotObservation],
    global_samples: &[crate::ledger::SlotObservation],
    consecutive_failures: u32,
) -> WriterSlotEfficiency {
    let samples = if scoped_samples.len() >= 3 {
        scoped_samples
    } else {
        global_samples
    };
    let total = samples.len();
    let timeouts = samples
        .iter()
        .filter(|obs| {
            !obs.status.eq_ignore_ascii_case("completed")
                && (obs
                    .failure_reason
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case("timeout"))
                    || obs
                        .error_code
                        .as_deref()
                        .is_some_and(|e| e.to_ascii_lowercase().contains("timeout")))
        })
        .count();
    let timeout_rate_bps = if total == 0 {
        0
    } else {
        ((timeouts as u64 * 10_000) / total as u64) as u32
    };
    let eff_rate_bps = profile
        .verified_pass_rate_bps
        .unwrap_or(profile.effective_completion_rate_bps);
    let soft_degraded = profile.capability_demoted
        || consecutive_failures >= 2
        || (total >= 3 && timeout_rate_bps >= 3_500)
        || (profile.capability_sample_count >= 3 && eff_rate_bps < 6_500);
    let base = if total < 3 {
        7_500i64
    } else {
        eff_rate_bps as i64
    };
    let timeout_penalty = (timeout_rate_bps as i64 * 8) / 10;
    let consec_penalty = (consecutive_failures.min(5) as i64) * 1_500;
    let p95_penalty = ((profile.latency_p95_ms.unwrap_or(0) / 5_000) as i64 * 120).min(3_600);
    let rank_bonus = -(profile.base_rank as i64);
    let efficiency_score = base - timeout_penalty - consec_penalty - p95_penalty + rank_bonus;
    WriterSlotEfficiency {
        soft_degraded,
        efficiency_score,
        timeout_rate_bps,
        total_samples: total,
    }
}

/// Complete pure failure decision for an HTTP tool-calling writer attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpWriterFailureDecision {
    pub status_label: &'static str,
    pub err_code: String,
    pub failure_class: DispatchFailureClass,
    pub failure_reason: &'static str,
    pub breaker: BreakerAction,
    pub cooldown: CooldownAction,
    pub negative_result: NegativeResultAction,
    pub kernel: KernelSettlementAction,
    pub failover: FailoverDirective,
}

/// Complete pure failure decision for a CLI writer attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliWriterFailureDecision {
    pub status_label: &'static str,
    pub err_code: String,
    pub failure_class: DispatchFailureClass,
    pub failure_reason: &'static str,
    pub counts_as_quota_or_human: bool,
    pub empty_output: bool,
    pub probe: CliProbeAction,
    pub kernel: KernelSettlementAction,
    pub failover: FailoverDirective,
}

/// Return `true` when the requested model family permits Gemini CLI writer accounts.
pub fn is_cli_family_allowed(family: Option<&str>) -> bool {
    family.is_none_or(|f| f.eq_ignore_ascii_case("gemini"))
}

/// Build the ledger attempt identifier for a candidate attempt.
///
/// The first attempt (`attempt_idx == 0`) reuses `request_id`; subsequent attempts append `"-{suffix}"`.
pub fn build_attempt_id(request_id: &str, attempt_idx: usize, suffix: &str) -> String {
    if attempt_idx == 0 {
        request_id.to_string()
    } else {
        format!("{request_id}-{suffix}")
    }
}

/// Return candidate indices stably sorted in ascending order of their keys.
pub fn rank_writer_candidate_indices<K: Ord>(keys: &[K]) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..keys.len()).collect();
    indices.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
    indices
}

/// Construct an [`HttpWriterConfig`] from request overrides, pool policy, and endpoint defaults.
#[allow(clippy::too_many_arguments)]
pub fn build_http_writer_config(
    req_max_turns: Option<u32>,
    policy_max_turns: u32,
    req_max_tokens: Option<u32>,
    req_timeout_ms: Option<u64>,
    ep_timeout_ms: u64,
    min_http_timeout_ms: u64,
    verify_command: Option<String>,
    verify_timeout_ms: u64,
    outbound_secret_policy: OutboundSecretPolicy,
) -> HttpWriterConfig {
    HttpWriterConfig {
        max_turns: req_max_turns.unwrap_or(policy_max_turns) as usize,
        max_tokens_per_turn: req_max_tokens,
        total_timeout_ms: req_timeout_ms.unwrap_or_else(|| ep_timeout_ms.max(min_http_timeout_ms)),
        verify_command,
        verify_timeout_ms,
        outbound_secret_policy,
        cargo_target_dir: None,
        reference_files: Vec::new(),
        reasoning_effort: None,
        ..HttpWriterConfig::default()
    }
}

/// Extract `(cost_known, cost_unit, cost_amount)` from a provider [`UsageReport`].
pub fn extract_cost_visibility(usage: &UsageReport) -> (bool, Option<&str>, Option<u64>) {
    match &usage.cost {
        CostVisibility::Known { unit, amount } => (true, Some(unit.as_str()), Some(*amount)),
        CostVisibility::Unknown { .. } => (false, None, None),
    }
}

/// Append a non-empty routing event tag to a kernel settlement summary string.
pub fn format_route_summary(base: &str, route_event_tag: &str) -> String {
    if route_event_tag.is_empty() {
        base.to_string()
    } else {
        format!("{base} {route_event_tag}")
    }
}

/// True for unbilled rejections safe to fail over without marking the task `ReconciliationPending`.
pub(crate) fn is_unbilled_failover_rejection(
    cost_tier: CostTier,
    failure_reason: &str,
    err_code: &str,
) -> bool {
    failure_reason == "rate_limited_429"
        || (cost_tier == CostTier::FreePool
            && matches!(
                err_code,
                "http_502" | "http_503" | "http_504" | "network_error" | "tls_error"
            ))
}

/// Format the kernel release summary for unbilled failover rejections.
pub(crate) fn unbilled_failover_summary(
    failure_reason: &str,
    err_code: &str,
    route_event_tag: &str,
) -> String {
    let base = if failure_reason == "rate_limited_429" {
        "upstream rate_limited_429 (unbilled rejection; safe to fail over)".to_string()
    } else {
        format!("upstream {err_code} (unbilled free_pool rejection; safe to fail over)")
    };
    format_route_summary(&base, route_event_tag)
}

const MAX_VERIFY_SIGNATURE_CHARS: usize = 200;

/// Return `true` when a trimmed verification output line is build or test-runner progress noise.
pub fn is_verify_progress_noise(line: &str) -> bool {
    const NOISE_PREFIXES: &[&str] = &[
        "Compiling ",
        "Checking ",
        "Finished ",
        "Running ",
        "Doc-tests ",
        "Blocking waiting",
        "running ",
        "warning: in the working copy",
        "--- stderr ---",
        "...[truncated]...",
    ];
    NOISE_PREFIXES.iter().any(|prefix| line.starts_with(prefix))
        || (line.starts_with("test ")
            && (line.ends_with(" ... ok") || line.ends_with(" ... ignored")))
        || line.starts_with("test result: ok.")
}

/// Return `true` when a trimmed verification output line is a non-noise error diagnostic.
pub fn is_verify_error_diagnostic(line: &str) -> bool {
    const DIAGNOSTIC_MARKERS: &[&str] = &[
        "error[E",
        "error:",
        "panicked at",
        "assertion ",
        "FAILED",
        "AssertionError",
        "SyntaxError",
        "TypeError",
        "Error:",
        "FAIL:",
        "✗",
        "✖",
        "not ok ",
    ];
    !is_verify_progress_noise(line)
        && DIAGNOSTIC_MARKERS
            .iter()
            .any(|marker| line.contains(marker))
}

/// Extract a concise single-line failure signature from redacted verification output.
///
/// Selection priority over trimmed non-empty lines:
/// 1. First line matching [`is_verify_error_diagnostic`].
/// 2. If `timed_out` is `true`, `"verify_timeout (last: <last_non_empty>)"` (or `"verify_timeout"` when empty).
/// 3. First line not matching [`is_verify_progress_noise`].
/// 4. First trimmed non-empty line, or `"verify_failed"` when empty.
///
/// The resulting signature is truncated cleanly to at most 200 Unicode characters.
pub fn extract_verify_failure_signature(redacted_output: &str, timed_out: bool) -> String {
    let mut first_non_empty: Option<&str> = None;
    let mut first_non_noise: Option<&str> = None;
    let mut last_non_empty: Option<&str> = None;

    for line in redacted_output
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
    {
        last_non_empty = Some(line);
        if is_verify_error_diagnostic(line) {
            return line.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect();
        }
        if first_non_empty.is_none() {
            first_non_empty = Some(line);
        }
        if first_non_noise.is_none() && !is_verify_progress_noise(line) {
            first_non_noise = Some(line);
        }
    }

    if timed_out {
        let msg = match last_non_empty {
            Some(last) => format!("verify_timeout (last: {last})"),
            None => "verify_timeout".to_string(),
        };
        return msg.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect();
    }
    let selected = first_non_noise
        .or(first_non_empty)
        .unwrap_or("verify_failed");
    selected.chars().take(MAX_VERIFY_SIGNATURE_CHARS).collect()
}

/// Compute slot cooldown honoring HTTP `Retry-After` hints and dead-model classification.
pub fn compute_error_cooldown_ms(
    err: &PoolError,
    is_auth: bool,
    failure_reason: &str,
    prev_failures: u32,
    is_cli: bool,
) -> u64 {
    compute_error_cooldown_ms_with_bounds(
        err,
        is_auth,
        failure_reason,
        prev_failures,
        is_cli,
        BASE_COOLDOWN_MS,
        MAX_COOLDOWN_MS,
    )
}

pub fn compute_error_cooldown_ms_with_bounds(
    err: &PoolError,
    is_auth: bool,
    failure_reason: &str,
    prev_failures: u32,
    is_cli: bool,
    base_cooldown_ms: u64,
    max_cooldown_ms: u64,
) -> u64 {
    if let Some(ms) = crate::retry_after::extract_retry_after_ms(err) {
        return ms;
    }
    if let PoolError::Http { status, message } = err
        && crate::retry_after::is_dead_model_http_error(*status, message)
    {
        return crate::retry_after::DEAD_MODEL_COOLDOWN_MS;
    }
    compute_fast_timeout_cooldown_ms_with_bounds(
        is_auth,
        failure_reason,
        prev_failures,
        is_cli,
        base_cooldown_ms,
        max_cooldown_ms,
    )
}

/// Compute slot cooldown with fast 2-consecutive-timeout tripping and exponential backoff.
///
/// For multi-concurrency CLI accounts, the first isolated timeout applies `0ms` cooldown so
/// the remaining concurrency lane stays usable; the 2nd consecutive timeout immediately trips
/// into [`FAST_TIMEOUT_COOLDOWN_MS`] (45s), scaling exponentially up to [`MAX_COOLDOWN_MS`].
pub fn compute_fast_timeout_cooldown_ms(
    is_auth: bool,
    failure_reason: &str,
    prev_failures: u32,
    is_multi_conc_cli: bool,
) -> u64 {
    compute_fast_timeout_cooldown_ms_with_bounds(
        is_auth,
        failure_reason,
        prev_failures,
        is_multi_conc_cli,
        BASE_COOLDOWN_MS,
        MAX_COOLDOWN_MS,
    )
}

pub fn compute_fast_timeout_cooldown_ms_with_bounds(
    is_auth: bool,
    failure_reason: &str,
    prev_failures: u32,
    is_multi_conc_cli: bool,
    base_cooldown_ms: u64,
    max_cooldown_ms: u64,
) -> u64 {
    let max_ms = max_cooldown_ms.max(base_cooldown_ms);
    if failure_reason == "timeout" {
        if prev_failures == 0 {
            if is_multi_conc_cli {
                0
            } else {
                base_cooldown_ms
            }
        } else {
            FAST_TIMEOUT_COOLDOWN_MS
                .max(base_cooldown_ms)
                .saturating_mul(1u64 << (prev_failures - 1).min(3))
                .min(max_ms)
        }
    } else {
        compute_slot_cooldown_ms_with_bounds(
            is_auth,
            failure_reason,
            prev_failures,
            base_cooldown_ms,
            max_ms,
        )
    }
}

/// Compute the slot cooldown duration in milliseconds after a non-capability failure.
pub fn compute_slot_cooldown_ms(is_auth: bool, failure_reason: &str, prev_failures: u32) -> u64 {
    compute_slot_cooldown_ms_with_bounds(
        is_auth,
        failure_reason,
        prev_failures,
        BASE_COOLDOWN_MS,
        MAX_COOLDOWN_MS,
    )
}

pub fn compute_slot_cooldown_ms_with_bounds(
    is_auth: bool,
    failure_reason: &str,
    prev_failures: u32,
    base_cooldown_ms: u64,
    max_cooldown_ms: u64,
) -> u64 {
    let max_ms = max_cooldown_ms.max(base_cooldown_ms);
    if is_auth {
        AUTH_COOLDOWN_MS
    } else if failure_reason == "rate_limited_429" {
        RATE_LIMIT_BASE_COOLDOWN_MS
            .max(base_cooldown_ms)
            .saturating_mul(1u64 << prev_failures.min(4))
            .min(max_ms)
    } else {
        base_cooldown_ms
            .saturating_mul(1u64 << prev_failures.min(5))
            .min(max_ms)
    }
}

/// Return `true` when an HTTP writer failure reason represents a capability failure
/// rather than a transient transport or provider outage.
pub fn is_http_capability_failure(failure_reason: &str) -> bool {
    matches!(
        failure_reason,
        "no_edits"
            | "verify_failed"
            | "max_turns_exceeded"
            | "output_truncated"
            | "l0_rejected"
            | "invalid_response"
    )
}

/// Map a [`PoolError`] to the corresponding terminal [`ExecutionStatus`] for kernel settlement.
fn execution_status_for_pool_error(err: &PoolError) -> ExecutionStatus {
    match err {
        PoolError::Timeout => ExecutionStatus::TimedOut,
        PoolError::Cancelled => ExecutionStatus::Cancelled,
        _ => ExecutionStatus::Failed,
    }
}

/// Decide all failure-handling actions for a failed HTTP tool-calling writer attempt.
///
/// Preserves the exact classification, breaker, cooldown, negative-result, kernel-settlement,
/// and failover semantics of `PoolScheduler::dispatch_writer_with_permits_and_observer`.
pub fn decide_http_writer_failure(
    werr_failure_reason: &'static str,
    werr_error: &PoolError,
    mutated_worktree: bool,
    has_logical_task: bool,
    failure_signature: Option<&str>,
    prev_failures: u32,
    route_event_tag: &str,
) -> HttpWriterFailureDecision {
    decide_http_writer_failure_with_cooldown(
        werr_failure_reason,
        werr_error,
        mutated_worktree,
        has_logical_task,
        failure_signature,
        prev_failures,
        route_event_tag,
        BASE_COOLDOWN_MS,
        MAX_COOLDOWN_MS,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn decide_http_writer_failure_with_cooldown(
    werr_failure_reason: &'static str,
    werr_error: &PoolError,
    mutated_worktree: bool,
    has_logical_task: bool,
    failure_signature: Option<&str>,
    prev_failures: u32,
    route_event_tag: &str,
    base_cooldown_ms: u64,
    max_cooldown_ms: u64,
) -> HttpWriterFailureDecision {
    let is_capability = is_http_capability_failure(werr_failure_reason);
    let (status_label, err_code, is_auth, base_fc, base_fr) = classify_error(werr_error);
    let (failure_class, failure_reason) = if is_capability {
        (DispatchFailureClass::Capability, werr_failure_reason)
    } else {
        (base_fc, base_fr)
    };

    let breaker = if is_capability {
        BreakerAction::Skip
    } else {
        BreakerAction::RecordFailure {
            counts_toward_trip: status_label != "cancelled",
        }
    };

    let negative_result = if has_logical_task
        && matches!(
            werr_failure_reason,
            "verify_failed" | "no_edits" | "max_turns_exceeded"
        ) {
        NegativeResultAction::Record {
            failure_stage: werr_failure_reason,
            failure_class: "capability",
            signature: failure_signature.unwrap_or(werr_failure_reason).to_string(),
        }
    } else {
        NegativeResultAction::Skip
    };

    let unbilled_transient = !mutated_worktree
        && matches!(
            failure_reason,
            "http_error" | "network_error" | "auth_error"
        );
    let kernel = if unbilled_transient
        || matches!(
            failure_reason,
            "rate_limited_429" | "l0_rejected" | "invalid_request"
        )
        || matches!(werr_error, PoolError::InvalidRequest(_))
    {
        let base = format!("http writer unbilled rejection: {failure_reason}");
        KernelSettlementAction::ReleaseUnbilled {
            summary: format_route_summary(&base, route_event_tag),
        }
    } else {
        let status = execution_status_for_pool_error(werr_error);
        let base = format!("http writer error: {err_code}");
        KernelSettlementAction::Finalize {
            status,
            summary: format_route_summary(&base, route_event_tag),
        }
    };

    let cooldown = if !is_capability && status_label != "cancelled" {
        CooldownAction::ApplyCooldown {
            cooldown_ms: compute_error_cooldown_ms_with_bounds(
                werr_error,
                is_auth,
                failure_reason,
                prev_failures,
                false,
                base_cooldown_ms,
                max_cooldown_ms,
            ),
        }
    } else {
        CooldownAction::None
    };

    let stop = mutated_worktree
        || matches!(
            werr_error,
            PoolError::Cancelled | PoolError::L0SecretBlocked { .. } | PoolError::InvalidRequest(_)
        );
    let failover = if stop {
        FailoverDirective::StopAndReturnError
    } else {
        FailoverDirective::ContinueNextCandidate
    };

    HttpWriterFailureDecision {
        status_label,
        err_code,
        failure_class,
        failure_reason,
        breaker,
        cooldown,
        negative_result,
        kernel,
        failover,
    }
}

/// Decide failure-handling actions when a CLI writer finishes cleanly without editing the worktree.
pub fn decide_cli_no_edits_result(route_event_tag: &str) -> CliWriterFailureDecision {
    let summary = format_route_summary("cli writer produced no edits", route_event_tag);
    CliWriterFailureDecision {
        status_label: "failed",
        err_code: "no_edits".to_string(),
        failure_class: DispatchFailureClass::Capability,
        failure_reason: "no_edits",
        counts_as_quota_or_human: false,
        empty_output: false,
        probe: CliProbeAction::None,
        kernel: KernelSettlementAction::ReleaseUnbilled { summary },
        failover: FailoverDirective::ContinueNextCandidate,
    }
}

/// Decide failure-handling actions when a CLI writer returns `ok: true` with empty output.
pub fn decide_cli_empty_receipt(
    submitted: bool,
    route_event_tag: &str,
) -> CliWriterFailureDecision {
    let summary = format_route_summary("empty receipt from cli writer slot", route_event_tag);
    let failover = if submitted {
        FailoverDirective::StopAndReturnError
    } else {
        FailoverDirective::ContinueNextCandidate
    };
    CliWriterFailureDecision {
        status_label: "empty_output",
        err_code: "empty_receipt".to_string(),
        failure_class: DispatchFailureClass::Capability,
        failure_reason: "empty_receipt",
        counts_as_quota_or_human: false,
        empty_output: true,
        probe: CliProbeAction::None,
        kernel: KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary,
        },
        failover,
    }
}

/// Decide failure-handling actions when a CLI writer returns `ok: false` with an error code.
pub fn decide_cli_error_result(
    err_code: &str,
    is_human: bool,
    submitted: bool,
    classified_reason: &'static str,
    route_event_tag: &str,
) -> CliWriterFailureDecision {
    let counts_as_quota_or_human = is_human || matches!(err_code, "QUOTA_RESERVE" | "QUOTA_EMPTY");
    let probe = if is_human {
        CliProbeAction::MarkBlockedHuman
    } else {
        CliProbeAction::None
    };
    let summary = format_route_summary(&format!("cli writer error: {err_code}"), route_event_tag);
    let failover = if submitted {
        FailoverDirective::StopAndReturnError
    } else {
        FailoverDirective::ContinueNextCandidate
    };
    CliWriterFailureDecision {
        status_label: "failed",
        err_code: err_code.to_string(),
        failure_class: DispatchFailureClass::Transient,
        failure_reason: classified_reason,
        counts_as_quota_or_human,
        empty_output: false,
        probe,
        kernel: KernelSettlementAction::Finalize {
            status: ExecutionStatus::Failed,
            summary,
        },
        failover,
    }
}

/// Decide failure-handling actions when invoking the CLI writer driver returns `Err(PoolError)`.
pub fn decide_cli_driver_error(err: &PoolError, route_event_tag: &str) -> CliWriterFailureDecision {
    if matches!(err, PoolError::InvalidRequest(_)) {
        return CliWriterFailureDecision {
            status_label: "failed",
            err_code: "invalid_request".to_string(),
            failure_class: DispatchFailureClass::Capability,
            failure_reason: "l0_rejected",
            counts_as_quota_or_human: false,
            empty_output: false,
            probe: CliProbeAction::None,
            kernel: KernelSettlementAction::ReleaseUnbilled {
                summary: format_route_summary("cli_invalid_request", route_event_tag),
            },
            failover: FailoverDirective::StopAndReturnError,
        };
    }

    let (status_label, err_code, _, failure_class, failure_reason) = classify_error(err);
    let status = execution_status_for_pool_error(err);
    let summary = format_route_summary(&format!("cli writer failed: {err_code}"), route_event_tag);
    let failover = if matches!(err, PoolError::Cancelled | PoolError::Timeout) {
        FailoverDirective::StopAndReturnError
    } else {
        FailoverDirective::ContinueNextCandidate
    };

    CliWriterFailureDecision {
        status_label,
        err_code,
        failure_class,
        failure_reason,
        counts_as_quota_or_human: false,
        empty_output: false,
        probe: CliProbeAction::None,
        kernel: KernelSettlementAction::Finalize { status, summary },
        failover,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_family_and_attempt_id_rules() {
        assert!(is_cli_family_allowed(None));
        assert!(is_cli_family_allowed(Some("gemini")));
        assert!(is_cli_family_allowed(Some("GeMiNi")));
        assert!(!is_cli_family_allowed(Some("openai")));

        assert_eq!(build_attempt_id("req-1", 0, "ep-a"), "req-1");
        assert_eq!(build_attempt_id("req-1", 1, "ep-a"), "req-1-ep-a");
        assert_eq!(build_attempt_id("req-1", 2, "cli-acc1"), "req-1-cli-acc1");
    }

    #[test]
    fn rank_candidates_preserves_order_for_equal_keys() {
        let keys = vec![
            WriterCandidateSortKey {
                demoted: true,
                cost_tier: CostTier::FreePool,
                load_key: (false, 0),
            },
            WriterCandidateSortKey {
                demoted: false,
                cost_tier: CostTier::PaidLow,
                load_key: (false, 1),
            },
            WriterCandidateSortKey {
                demoted: false,
                cost_tier: CostTier::FreePool,
                load_key: (false, 0),
            },
            WriterCandidateSortKey {
                demoted: false,
                cost_tier: CostTier::FreePool,
                load_key: (false, 0),
            },
        ];
        assert_eq!(rank_writer_candidate_indices(&keys), vec![2, 3, 1, 0]);
    }

    #[test]
    fn http_config_cost_and_verify_signature_helpers() {
        let cfg = build_http_writer_config(
            None,
            8,
            Some(2048),
            None,
            60_000,
            120_000,
            Some("cargo test".into()),
            60_000,
            OutboundSecretPolicy::Block,
        );
        assert_eq!(cfg.max_turns, 8);
        assert_eq!(cfg.max_tokens_per_turn, Some(2048));
        assert_eq!(cfg.total_timeout_ms, 120_000);
        assert_eq!(cfg.verify_command.as_deref(), Some("cargo test"));

        let known = UsageReport {
            cost: CostVisibility::Known {
                unit: "usd_micros".into(),
                amount: 42,
            },
            ..UsageReport::unknown("test")
        };
        assert_eq!(
            extract_cost_visibility(&known),
            (true, Some("usd_micros"), Some(42))
        );
        let unknown = UsageReport::unknown("none");
        assert_eq!(extract_cost_visibility(&unknown), (false, None, None));

        assert_eq!(format_route_summary("ok", ""), "ok");
        assert_eq!(format_route_summary("ok", "[r=1]"), "ok [r=1]");

        assert_eq!(
            extract_verify_failure_signature("\n  error: boom \nmore", false),
            "error: boom"
        );
        assert_eq!(
            extract_verify_failure_signature("   \n\t ", true),
            "verify_timeout"
        );
        assert_eq!(extract_verify_failure_signature("", false), "verify_failed");
    }

    #[test]
    fn cooldown_and_http_failure_decisions() {
        assert_eq!(
            compute_slot_cooldown_ms(true, "auth_error", 0),
            AUTH_COOLDOWN_MS
        );
        assert_eq!(
            compute_slot_cooldown_ms(false, "rate_limited_429", 0),
            RATE_LIMIT_BASE_COOLDOWN_MS
        );
        assert_eq!(
            compute_slot_cooldown_ms(false, "rate_limited_429", 10),
            MAX_COOLDOWN_MS
        );
        assert_eq!(
            compute_slot_cooldown_ms(false, "http_error", 1),
            BASE_COOLDOWN_MS * 2
        );

        assert!(is_http_capability_failure("verify_failed"));
        assert!(!is_http_capability_failure("rate_limited_429"));

        let cap = decide_http_writer_failure(
            "verify_failed",
            &PoolError::Worktree("test failed".into()),
            true,
            true,
            Some("assertion failed"),
            0,
            "tag1",
        );
        assert_eq!(cap.failure_class, DispatchFailureClass::Capability);
        assert_eq!(cap.failure_reason, "verify_failed");
        assert_eq!(cap.breaker, BreakerAction::Skip);
        assert_eq!(cap.cooldown, CooldownAction::None);
        assert_eq!(
            cap.negative_result,
            NegativeResultAction::Record {
                failure_stage: "verify_failed",
                failure_class: "capability",
                signature: "assertion failed".into(),
            }
        );
        assert_eq!(cap.failover, FailoverDirective::StopAndReturnError);

        let rl = decide_http_writer_failure(
            "http_error",
            &PoolError::Http {
                status: Some(429),
                message: "too many".into(),
            },
            false,
            false,
            None,
            1,
            "",
        );
        assert_eq!(rl.failure_class, DispatchFailureClass::Transient);
        assert_eq!(rl.failure_reason, "rate_limited_429");
        assert_eq!(
            rl.breaker,
            BreakerAction::RecordFailure {
                counts_toward_trip: true
            }
        );
        assert_eq!(
            rl.cooldown,
            CooldownAction::ApplyCooldown {
                cooldown_ms: RATE_LIMIT_BASE_COOLDOWN_MS * 2
            }
        );
        assert_eq!(
            rl.kernel,
            KernelSettlementAction::ReleaseUnbilled {
                summary: "http writer unbilled rejection: rate_limited_429".into()
            }
        );
        assert_eq!(rl.failover, FailoverDirective::ContinueNextCandidate);
    }

    #[test]
    fn cli_failure_decisions() {
        let empty = decide_cli_empty_receipt(true, "[r]");
        assert!(empty.empty_output);
        assert_eq!(empty.failover, FailoverDirective::StopAndReturnError);
        assert_eq!(
            empty.kernel,
            KernelSettlementAction::Finalize {
                status: ExecutionStatus::Failed,
                summary: "empty receipt from cli writer slot [r]".into(),
            }
        );

        let human = decide_cli_error_result("BLOCKED_HUMAN", true, false, "transient_error", "");
        assert!(human.counts_as_quota_or_human);
        assert_eq!(human.probe, CliProbeAction::MarkBlockedHuman);
        assert_eq!(human.failover, FailoverDirective::ContinueNextCandidate);

        let invalid = decide_cli_driver_error(&PoolError::InvalidRequest("bad".into()), "t");
        assert_eq!(invalid.failure_reason, "l0_rejected");
        assert_eq!(
            invalid.kernel,
            KernelSettlementAction::ReleaseUnbilled {
                summary: "cli_invalid_request t".into(),
            }
        );
        assert_eq!(invalid.failover, FailoverDirective::StopAndReturnError);

        let timeout = decide_cli_driver_error(&PoolError::Timeout, "");
        assert_eq!(
            timeout.kernel,
            KernelSettlementAction::Finalize {
                status: ExecutionStatus::TimedOut,
                summary: "cli writer failed: timeout".into(),
            }
        );
        assert_eq!(timeout.failover, FailoverDirective::StopAndReturnError);
    }

    #[test]
    fn verify_signature_timeout_and_noise_filtering() {
        assert!(is_verify_progress_noise("test a ... ok"));
        assert!(is_verify_progress_noise("test b ... ignored"));
        assert!(is_verify_progress_noise("test result: ok. 1 passed"));

        assert_eq!(
            extract_verify_failure_signature(
                "   Compiling foo v0.1.0\ntest output_fold::tests::detect_profiles ... ok\n",
                true,
            ),
            "verify_timeout (last: test output_fold::tests::detect_profiles ... ok)"
        );
        assert_eq!(
            extract_verify_failure_signature(
                "   Compiling foo v0.1.0\nerror[E0308]: bad\ntest a ... ok\n",
                true,
            ),
            "error[E0308]: bad"
        );
        assert_eq!(
            extract_verify_failure_signature("test a ... ok\ntest result: ok. 1 passed\n", false),
            "test a ... ok"
        );
    }

    #[test]
    fn http_transient_503_settlement_respects_worktree_mutation() {
        let err = PoolError::Http {
            status: Some(503),
            message: "unavailable".into(),
        };

        let unmutated = decide_http_writer_failure("http_error", &err, false, false, None, 0, "");
        assert_eq!(
            unmutated.kernel,
            KernelSettlementAction::ReleaseUnbilled {
                summary: "http writer unbilled rejection: http_error".into(),
            }
        );
        assert_eq!(unmutated.failover, FailoverDirective::ContinueNextCandidate);

        let mutated = decide_http_writer_failure("http_error", &err, true, false, None, 0, "");
        assert_eq!(
            mutated.kernel,
            KernelSettlementAction::Finalize {
                status: ExecutionStatus::Failed,
                summary: "http writer error: http_503".into(),
            }
        );
        assert_eq!(mutated.failover, FailoverDirective::StopAndReturnError);
    }

    #[test]
    fn cli_no_edits_decision_releases_unbilled_and_fails_over() {
        let decision = decide_cli_no_edits_result("[r]");
        assert_eq!(decision.status_label, "failed");
        assert_eq!(decision.err_code, "no_edits");
        assert_eq!(decision.failure_class, DispatchFailureClass::Capability);
        assert_eq!(decision.failure_reason, "no_edits");
        assert!(!decision.counts_as_quota_or_human);
        assert!(!decision.empty_output);
        assert_eq!(decision.probe, CliProbeAction::None);
        assert_eq!(
            decision.kernel,
            KernelSettlementAction::ReleaseUnbilled {
                summary: "cli writer produced no edits [r]".into(),
            }
        );
        assert_eq!(decision.failover, FailoverDirective::ContinueNextCandidate);
    }
}
