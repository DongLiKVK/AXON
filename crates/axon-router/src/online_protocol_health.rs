//! Sliding-window protocol/connectivity health tracking decoupled from model capability scores.
//!
//! Enforces v4.1 decoupling:
//! - Transport/upstream failures (`network_error`, `tls_error`, `http_5xx`, `timeout`, etc.)
//!   NEVER pollute `effective_completion_rate_bps` or `verified_pass_rate_bps`.
//! - Instead, they update an independent protocol availability window and consecutive-failure
//!   streak so persistently unreachable slots (e.g., 16 consecutive `network_error`/`http_5xx`
//!   failures) are surfaced as `protocol_unhealthy` and strongly penalized during ranking.

use serde::{Deserialize, Serialize};

use crate::online::{FailureClass, SlotObservationSample};

/// Consecutive hard protocol/connectivity failures (`network_error`, `http_5xx`, `tls_error`, etc.)
/// that mark a slot as protocol-unhealthy.
pub const PROTOCOL_UNHEALTHY_STREAK_THRESHOLD: u32 = 3;

/// Consecutive pure-timeout failures that mark a slot as protocol-unhealthy even if earlier
/// samples succeeded (avoids overriding tail-latency demotion on short 3-timeout bursts).
pub const PROTOCOL_TIMEOUT_UNHEALTHY_STREAK_THRESHOLD: u32 = 4;

/// Minimum protocol-tracked sample count before low window availability marks a slot unhealthy.
pub const PROTOCOL_AVAILABILITY_MIN_SAMPLES: usize = 4;

/// Window protocol availability below this threshold (50.00%) marks a slot unhealthy once
/// [`PROTOCOL_AVAILABILITY_MIN_SAMPLES`] is met.
pub const PROTOCOL_AVAILABILITY_DEMOTE_BPS: u32 = 5_000;

/// Base routing score penalty applied to a protocol-unhealthy slot.
pub const PROTOCOL_UNHEALTHY_PENALTY: i64 = 6_000;

/// Basis-point constant representing 100.00% availability.
pub(crate) const FULL_AVAILABILITY_BPS: u32 = 10_000;

pub(crate) fn default_availability_bps() -> u32 {
    FULL_AVAILABILITY_BPS
}

/// Independent sliding-window protocol/connectivity health summary for a single slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolHealthSummary {
    pub protocol_sample_count: usize,
    pub protocol_failure_count: usize,
    /// Basis points (0..=10_000) of non-protocol-failure responses over protocol-tracked samples.
    pub protocol_availability_bps: u32,
    pub consecutive_protocol_failures: u32,
    pub protocol_unhealthy: bool,
}

impl Default for ProtocolHealthSummary {
    fn default() -> Self {
        Self {
            protocol_sample_count: 0,
            protocol_failure_count: 0,
            protocol_availability_bps: FULL_AVAILABILITY_BPS,
            consecutive_protocol_failures: 0,
            protocol_unhealthy: false,
        }
    }
}

/// Return `true` when `reason` represents a transport, proxy, timeout, or upstream 5xx outage
/// rather than rate-limiting, auth/policy rejection, cancellation, or model capability failure.
pub fn is_protocol_failure_reason(reason: &str) -> bool {
    let lower = reason.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    if matches!(
        lower.as_str(),
        "rate_limited_429"
            | "auth_error"
            | "l0_rejected"
            | "invalid_request"
            | "cancelled"
            | "killed"
            | "verify_failed"
            | "empty_receipt"
            | "reward_tamper"
            | "rollback_failed"
    ) {
        return false;
    }
    if matches!(
        lower.as_str(),
        "network_error"
            | "tls_error"
            | "timeout"
            | "connect_timeout"
            | "connection_refused"
            | "connection_reset"
            | "upstream_http_error"
            | "http_error"
            | "http_5xx"
            | "bad_gateway"
            | "service_unavailable"
            | "gateway_timeout"
            | "dns_error"
            | "eof"
    ) {
        return true;
    }
    if is_http_5xx_tag(&lower) {
        return true;
    }
    [
        "timeout",
        "network_error",
        "connection_refused",
        "connection_reset",
        "tls_error",
        "upstream_http_error",
        "bad_gateway",
        "service_unavailable",
        "gateway_timeout",
        "http_5xx",
        "http_500",
        "http_502",
        "http_503",
        "http_504",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

fn is_http_5xx_tag(lower: &str) -> bool {
    let Some(rest) = lower.strip_prefix("http_") else {
        return false;
    };
    rest.len() == 3 && rest.starts_with('5') && rest.bytes().all(|b| b.is_ascii_digit())
}

/// Return `true` when `sample` represents a protocol/connectivity failure.
pub fn is_protocol_failure_sample(sample: &SlotObservationSample) -> bool {
    if sample.completed_ok || sample.empty_output {
        return false;
    }
    if matches!(sample.failure_class, Some(FailureClass::Capability)) {
        return false;
    }
    sample
        .failure_reason
        .as_deref()
        .is_some_and(is_protocol_failure_reason)
}

fn is_hard_protocol_failure_sample(sample: &SlotObservationSample) -> bool {
    if !is_protocol_failure_sample(sample) {
        return false;
    }
    sample
        .failure_reason
        .as_deref()
        .is_some_and(|r| !r.trim().to_ascii_lowercase().contains("timeout"))
}

/// Evaluate protocol availability and trailing consecutive failure streak over `window`.
///
/// Handles both newest-first windows (from SQLite `ORDER BY id DESC`) and oldest-first windows
/// (common in deterministic replays/tests) by ordering tracked samples newest-first using
/// `created_at_ms` and slice direction as a deterministic tie-breaker.
pub fn evaluate_protocol_health(window: &[SlotObservationSample]) -> ProtocolHealthSummary {
    let mut protocol_ok = 0usize;
    let mut protocol_fail = 0usize;
    let mut tracked_indices: Vec<usize> = Vec::new();

    for (idx, sample) in window.iter().enumerate() {
        if sample.completed_ok && !sample.empty_output {
            protocol_ok += 1;
            tracked_indices.push(idx);
        } else if is_protocol_failure_sample(sample) {
            protocol_fail += 1;
            tracked_indices.push(idx);
        }
    }

    let protocol_sample_count = protocol_ok + protocol_fail;
    let protocol_availability_bps = if protocol_sample_count == 0 {
        FULL_AVAILABILITY_BPS
    } else {
        ((protocol_ok as u64 * u64::from(FULL_AVAILABILITY_BPS)) / protocol_sample_count as u64)
            as u32
    };

    let ascending_input = match (window.first(), window.last()) {
        (Some(first), Some(last)) => first.created_at_ms <= last.created_at_ms,
        _ => false,
    };
    tracked_indices.sort_by(|&a, &b| {
        window[b]
            .created_at_ms
            .cmp(&window[a].created_at_ms)
            .then_with(|| {
                if ascending_input {
                    b.cmp(&a)
                } else {
                    a.cmp(&b)
                }
            })
    });

    let mut consecutive_protocol_failures = 0u32;
    let mut streak_has_hard_failure = false;
    for idx in tracked_indices {
        let sample = &window[idx];
        if is_protocol_failure_sample(sample) {
            consecutive_protocol_failures = consecutive_protocol_failures.saturating_add(1);
            if is_hard_protocol_failure_sample(sample) {
                streak_has_hard_failure = true;
            }
        } else {
            break;
        }
    }

    let streak_unhealthy = (streak_has_hard_failure
        && consecutive_protocol_failures >= PROTOCOL_UNHEALTHY_STREAK_THRESHOLD)
        || consecutive_protocol_failures >= PROTOCOL_TIMEOUT_UNHEALTHY_STREAK_THRESHOLD;
    let availability_unhealthy = protocol_sample_count >= PROTOCOL_AVAILABILITY_MIN_SAMPLES
        && protocol_availability_bps < PROTOCOL_AVAILABILITY_DEMOTE_BPS;

    ProtocolHealthSummary {
        protocol_sample_count,
        protocol_failure_count: protocol_fail,
        protocol_availability_bps,
        consecutive_protocol_failures,
        protocol_unhealthy: streak_unhealthy || availability_unhealthy,
    }
}

/// Deterministic ranking penalty applied when a slot's protocol health is marked unhealthy.
pub fn protocol_health_penalty(summary: ProtocolHealthSummary) -> i64 {
    if !summary.protocol_unhealthy {
        return 0;
    }
    let availability_deficit =
        i64::from(FULL_AVAILABILITY_BPS.saturating_sub(summary.protocol_availability_bps)) / 4;
    PROTOCOL_UNHEALTHY_PENALTY + availability_deficit
}
