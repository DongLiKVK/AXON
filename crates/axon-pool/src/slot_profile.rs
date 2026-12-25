//! Rolling per-`(slot_id, task_profile)` capability profiles over dispatch ledger rows.
//!
//! Pure aggregation over [`DispatchLogEntry`] rows: filters the rolling time window, folds
//! terminal rows into per-`(slot, task profile)` success/timeout/latency statistics, and
//! compacts the resulting profiles to a JSON byte budget before they are shipped onward.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ledger::DispatchLogEntry;

/// Default lookback window (7 days in milliseconds) used when profiling slots.
pub const DEFAULT_PROFILE_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// Latency ceiling (ms) defining low-latency fast-lane readonly slots.
pub const FAST_READONLY_P95_THRESHOLD_MS: u64 = 30_000;
/// Default upper bound on the number of ledger rows folded into one profile snapshot.
pub const DEFAULT_PROFILE_MAX_ROWS: usize = 200;
/// Default upper bound on the number of profiles retained when compacting for transport.
pub const DEFAULT_COMPACT_MAX_PROFILES: usize = 12;

/// Fallback task-profile bucket for rows without a usable `task_profile_key`.
const UNKNOWN_TASK_PROFILE: &str = "unknown";

/// Aggregated capability profile for one `(slot_id, task_profile)` pair.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotCapabilityProfile {
    pub slot_id: String,
    pub task_profile: String,
    pub samples: usize,
    pub success_rate: f64,
    pub timeout_rate: f64,
    pub p50_ms: u64,
    pub p95_ms: u64,
}

fn row_timestamp_ms(row: &DispatchLogEntry) -> u64 {
    row.finished_at_ms.unwrap_or(row.created_at_ms)
}

fn is_terminal_row(row: &DispatchLogEntry) -> bool {
    row.status != "running"
}

fn task_profile_of(row: &DispatchLogEntry) -> &str {
    row.task_profile_key
        .as_deref()
        .filter(|key| !key.trim().is_empty())
        .unwrap_or(UNKNOWN_TASK_PROFILE)
}

fn is_success_row(row: &DispatchLogEntry) -> bool {
    row.status == "completed"
        && !row.empty_output
        && !matches!(
            row.verification_outcome.as_str(),
            "verify_failed" | "reward_tamper" | "rollback_failed"
        )
}

fn is_timeout_row(row: &DispatchLogEntry) -> bool {
    row.status == "timeout"
        || row.error_code.as_deref() == Some("timeout")
        || row.failure_reason.as_deref() == Some("timeout")
}

fn rounded_rate(count: usize, samples: usize) -> f64 {
    if samples == 0 {
        return 0.0;
    }
    ((count as f64 / samples as f64) * 1000.0).round() / 1000.0
}

/// Nearest-rank percentile over an ascending latency slice.
fn nearest_rank_percentile(sorted: &[u64], percentile: usize) -> u64 {
    let n = sorted.len();
    if n == 0 {
        return 0;
    }
    let index = (n * percentile).div_ceil(100).saturating_sub(1).min(n - 1);
    sorted[index]
}

fn build_profile(
    slot_id: String,
    task_profile: String,
    group: &[&DispatchLogEntry],
) -> SlotCapabilityProfile {
    let samples = group.len();
    let mut successes = 0usize;
    let mut timeouts = 0usize;
    let mut latencies = Vec::with_capacity(samples);
    for row in group.iter().copied() {
        if is_success_row(row) {
            successes += 1;
        }
        if is_timeout_row(row) {
            timeouts += 1;
        }
        latencies.push(row.latency_ms);
    }
    latencies.sort_unstable();
    SlotCapabilityProfile {
        slot_id,
        task_profile,
        samples,
        success_rate: rounded_rate(successes, samples),
        timeout_rate: rounded_rate(timeouts, samples),
        p50_ms: nearest_rank_percentile(&latencies, 50),
        p95_ms: nearest_rank_percentile(&latencies, 95),
    }
}

/// Fold ledger rows inside the rolling window into per-slot capability profiles.
///
/// Rows that are still `running`, or whose completion timestamp predates
/// `now_ms.saturating_sub(window_ms)`, are ignored. At most `max_rows` newest terminal rows are
/// folded, and profiles come back ordered by `(samples DESC, slot_id ASC, task_profile ASC)`.
pub fn aggregate_slot_profiles(
    rows: &[DispatchLogEntry],
    now_ms: u64,
    window_ms: u64,
    max_rows: usize,
) -> Vec<SlotCapabilityProfile> {
    if max_rows == 0 {
        return Vec::new();
    }
    let cutoff_ms = now_ms.saturating_sub(window_ms);
    let mut recent: Vec<&DispatchLogEntry> = rows
        .iter()
        .filter(|row| is_terminal_row(row) && row_timestamp_ms(row) >= cutoff_ms)
        .collect();
    recent.sort_by_key(|left| std::cmp::Reverse(row_timestamp_ms(left)));
    recent.truncate(max_rows);

    let mut groups: BTreeMap<(String, String), Vec<&DispatchLogEntry>> = BTreeMap::new();
    for row in recent {
        let key = (row.slot_id.clone(), task_profile_of(row).to_string());
        groups.entry(key).or_default().push(row);
    }

    let mut profiles: Vec<SlotCapabilityProfile> = groups
        .into_iter()
        .map(|((slot_id, task_profile), group)| build_profile(slot_id, task_profile, &group))
        .collect();
    profiles.sort_by(|left, right| {
        right
            .samples
            .cmp(&left.samples)
            .then_with(|| left.slot_id.cmp(&right.slot_id))
            .then_with(|| left.task_profile.cmp(&right.task_profile))
    });
    profiles
}

fn serialized_len(profiles: &[SlotCapabilityProfile]) -> usize {
    serde_json::to_vec(profiles)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX)
}

/// Return `true` when latency fits the low-latency readonly fast lane (`p95 < 30s`).
///
/// Cold-start slots without latency observations qualify when they are local/loopback or LAN.
pub fn is_fast_readonly_latency(p95_ms: Option<u64>, is_local_or_lan: bool) -> bool {
    p95_ms.map_or(is_local_or_lan, |ms| ms < FAST_READONLY_P95_THRESHOLD_MS)
}

/// Return `true` when a populated capability profile qualifies for the fast readonly lane.
pub fn is_fast_readonly_profile(profile: &SlotCapabilityProfile) -> bool {
    profile.samples > 0
        && profile.p95_ms < FAST_READONLY_P95_THRESHOLD_MS
        && profile.timeout_rate < 0.35
}

/// Keep at most `max_items` profiles, dropping the lowest-ranked ones until the serialized JSON
/// payload fits inside `max_json_bytes`.
pub fn truncate_profiles_to_budget(
    profiles: Vec<SlotCapabilityProfile>,
    max_items: usize,
    max_json_bytes: usize,
) -> Vec<SlotCapabilityProfile> {
    let mut out = profiles;
    out.truncate(max_items);
    while !out.is_empty() && serialized_len(&out) > max_json_bytes {
        out.pop();
    }
    out
}
