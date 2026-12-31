//! Lightweight `S*` comparative judge and `bon_pair` metadata builder for
//! `WriterBonStrategy::VerifyAndJudge`.

use std::sync::atomic::AtomicBool;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::scheduler::{DispatchReceipt, DispatchRequest, PoolScheduler, WriterDispatchRequest};
use axon_pool_transport::config::CostTier;
use axon_pool_worktree::worktree::IsolatedWorktree;
use axon_security::l0_redact::{OutboundSecretPolicy, scan_outbound_text};
use axon_store::worktree_git::git_bytes;

use super::WriterBestOfNAttempt;

const MAX_JUDGE_DIFF_BYTES: usize = 4096;

/// Strategy selecting the winning candidate in parallel writer Best-of-N.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterBonStrategy {
    #[default]
    FirstPass,
    VerifyAndJudge,
}

impl WriterBonStrategy {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "first_pass" => Some(Self::FirstPass),
            "verify_and_judge" => Some(Self::VerifyAndJudge),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::FirstPass => "first_pass",
            Self::VerifyAndJudge => "verify_and_judge",
        }
    }
}

/// Redacted winner/loser summary pair retained for `Cote` `Agent-RLVR` telemetry (zero secrets).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BonPairRecord {
    pub strategy: String,
    pub winner_request_id: String,
    pub winner_slot_id: String,
    pub winner_model: String,
    pub winner_turns: Option<usize>,
    pub winner_diff_lines: usize,
    pub loser_request_id: String,
    pub loser_slot_id: Option<String>,
    pub loser_model: Option<String>,
    pub loser_turns: Option<usize>,
    pub loser_verify_passed: Option<bool>,
    pub judge_reason: String,
}

pub(super) fn redacted_worktree_diff(wt: &IsolatedWorktree) -> String {
    let raw = git_bytes(wt.worktree_path(), &["diff"])
        .ok()
        .filter(|b| !b.is_empty())
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default();
    let scan = scan_outbound_text(&raw, OutboundSecretPolicy::TieredRedact);
    let safe = if scan.blocked {
        "[REDACTED_DIFF]".to_string()
    } else if scan.hits > 0 {
        scan.redacted_text.unwrap_or(raw)
    } else {
        raw
    };
    if safe.len() <= MAX_JUDGE_DIFF_BYTES {
        safe
    } else {
        let mut end = MAX_JUDGE_DIFF_BYTES;
        while end > 0 && !safe.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...\n[truncated]", &safe[..end])
    }
}

pub(super) fn count_diff_changed_lines(diff: &str) -> usize {
    diff.lines()
        .filter(|l| {
            (l.starts_with('+') && !l.starts_with("+++"))
                || (l.starts_with('-') && !l.starts_with("---"))
        })
        .count()
}

/// Compare two verified candidate diffs using one lightweight readonly `S*` judge call,
/// falling back deterministically to fewer changed lines then fewer turns.
/// Returns `(pick_b: bool, reason: String)`.
pub(super) fn judge_two_verified_candidates(
    sched: &PoolScheduler,
    req: &WriterDispatchRequest,
    receipt_a: &DispatchReceipt,
    diff_a: &str,
    receipt_b: &DispatchReceipt,
    diff_b: &str,
    cancel: &AtomicBool,
) -> (bool, String) {
    if diff_a == diff_b {
        let pick_b = (receipt_b.writer_turns.unwrap_or(usize::MAX), receipt_b.latency_ms)
            < (receipt_a.writer_turns.unwrap_or(usize::MAX), receipt_a.latency_ms);
        return (pick_b, "identical_verified_diff".to_string());
    }

    let lines_a = count_diff_changed_lines(diff_a);
    let lines_b = count_diff_changed_lines(diff_b);
    let prompt = format!(
        "Two candidate patches both passed verification for this task:\n{}\n\n\
         Candidate A diff ({lines_a} changed lines):\n```diff\n{diff_a}\n```\n\n\
         Candidate B diff ({lines_b} changed lines):\n```diff\n{diff_b}\n```\n\n\
         Compare edge-case safety, correctness, and minimality. Return ONLY strict JSON: \
         {{\"winner\":\"A\"|\"B\",\"reason\":\"short reason\"}}",
        req.prompt
    );
    let ceiling = req
        .max_cost_tier
        .min(sched.config.policy.max_cost_tier)
        .min(CostTier::FreePool);
    let mut jreq = DispatchRequest::simple(prompt, ceiling);
    jreq.request_id = format!("{}_judge", req.request_id);
    jreq.max_tokens = Some(256);
    jreq.timeout_ms = Some(30_000);
    if let Ok(resp) = sched.dispatch_readonly(&jreq, cancel)
        && let Some((pick_b, reason)) = parse_judge_json(&resp.text)
    {
        return (pick_b, reason);
    }

    let pick_b = (lines_b, receipt_b.writer_turns.unwrap_or(usize::MAX))
        < (lines_a, receipt_a.writer_turns.unwrap_or(usize::MAX));
    (pick_b, "deterministic_diff_tiebreak".to_string())
}

fn parse_judge_json(raw: &str) -> Option<(bool, String)> {
    let trimmed = raw.trim();
    let candidate = if let Some(s) = trimmed.find('{')
        && let Some(e) = trimmed.rfind('}')
        && e > s
    {
        &trimmed[s..=e]
    } else {
        trimmed
    };
    let val: Value = serde_json::from_str(candidate).ok()?;
    let winner = val.get("winner")?.as_str()?.trim().to_ascii_uppercase();
    let pick_b = match winner.as_str() {
        "A" => false,
        "B" => true,
        _ => return None,
    };
    let reason = val
        .get("reason")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            let mut end = s.len().min(160);
            while end > 0 && !s.is_char_boundary(end) {
                end -= 1;
            }
            s[..end].to_string()
        })
        .unwrap_or_else(|| "s_star_judge_selected".to_string());
    Some((pick_b, format!("s_star_judge: {reason}")))
}

pub(super) fn build_bon_pair_from_verified(
    strategy: WriterBonStrategy,
    winner: &DispatchReceipt,
    winner_diff_lines: usize,
    loser: &DispatchReceipt,
    judge_reason: String,
) -> BonPairRecord {
    BonPairRecord {
        strategy: strategy.as_str().to_string(),
        winner_request_id: winner.request_id.clone(),
        winner_slot_id: winner.slot_id.clone(),
        winner_model: winner.model.clone(),
        winner_turns: winner.writer_turns,
        winner_diff_lines,
        loser_request_id: loser.request_id.clone(),
        loser_slot_id: Some(loser.slot_id.clone()),
        loser_model: Some(loser.model.clone()),
        loser_turns: loser.writer_turns,
        loser_verify_passed: loser.verify_passed,
        judge_reason,
    }
}

pub(super) fn build_bon_pair_from_attempt(
    strategy: WriterBonStrategy,
    winner: &DispatchReceipt,
    winner_diff_lines: usize,
    loser: &WriterBestOfNAttempt,
    judge_reason: String,
) -> BonPairRecord {
    BonPairRecord {
        strategy: strategy.as_str().to_string(),
        winner_request_id: winner.request_id.clone(),
        winner_slot_id: winner.slot_id.clone(),
        winner_model: winner.model.clone(),
        winner_turns: winner.writer_turns,
        winner_diff_lines,
        loser_request_id: loser.request_id.clone(),
        loser_slot_id: loser.slot_id.clone(),
        loser_model: None,
        loser_turns: None,
        loser_verify_passed: loser.verify_passed,
        judge_reason,
    }
}
