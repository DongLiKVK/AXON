//! Canonical snapshot hashing, diagnostic formatting, and percentile helpers for `axon-router::online`.

use sha2::{Digest, Sha256};

use crate::online::{OnlineCostTier, OnlineSlotCandidate, RankedSlotDecision, SlotProfile};

pub(crate) fn format_profile_diag(p: &SlotProfile) -> String {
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

pub(crate) fn build_canonical_snapshot_payload(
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
            "c:{}:cap={}/{}:empty={}:tr={}:to={}:proto={}/{}:pstreak={}:punh={}:cd={}:p95={}:ver={}/{}:tamper={}:scope={}{profile_part}",
            p.slot_id,
            p.effective_completed_count,
            p.capability_sample_count,
            p.empty_receipt_count,
            p.transient_failure_count,
            p.timeout_count,
            p.protocol_failure_count,
            p.protocol_sample_count,
            p.consecutive_protocol_failures,
            p.protocol_unhealthy,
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

pub(crate) fn percentile(sorted: &[u64], pct: usize) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len().saturating_sub(1)) * pct + 50) / 100;
    sorted.get(idx.min(sorted.len() - 1)).copied()
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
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
