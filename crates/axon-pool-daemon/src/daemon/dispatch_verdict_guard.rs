//! P0-06 empty-receipt rejection, anti-split-brain verification guard,
//! and dirty timeout worktree retention policy helpers.

use std::path::Path;

use axon_pool_scheduler::scheduler::DispatchReceipt;
use axon_pool_transport::PoolError;
use axon_pool_transport::ledger::VerificationOutcome;
use axon_pool_worktree::worktree::WorktreeChangeReport;
use serde_json::{Value, json};

use super::super::DaemonJob;

/// Strict terminal verdict for a writer dispatch receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WriterReceiptVerdict {
    Completed,
    VerifyFailed,
    EmptyReceipt,
}

/// Return `true` when receipt text has no non-whitespace content.
pub(super) fn is_empty_text(text: &str) -> bool {
    text.trim().is_empty()
}

/// Return `true` when a worktree change report contains any edited or untracked file.
pub(super) fn has_worktree_changes(report: &WorktreeChangeReport) -> bool {
    report.has_changes || !report.changed_files.is_empty() || !report.untracked_files.is_empty()
}

/// Return `true` when a writer receipt carries neither output text nor file edits.
pub(super) fn is_empty_writer_receipt(
    receipt: &DispatchReceipt,
    report: &WorktreeChangeReport,
) -> bool {
    is_empty_text(&receipt.text) && !has_worktree_changes(report)
}

/// Reject empty readonly receipts so they never transition a job to healthy `completed`.
pub(super) fn validate_readonly_receipt(receipt: &DispatchReceipt) -> Result<(), PoolError> {
    if is_empty_text(&receipt.text) {
        return Err(PoolError::EmptyOutput {
            slot_id: receipt.slot_id.clone(),
        });
    }
    Ok(())
}

/// Strictly distinguish `Completed`, `VerifyFailed`, and `EmptyReceipt` for writer dispatches.
pub(super) fn classify_writer_receipt(
    receipt: &DispatchReceipt,
    report: &WorktreeChangeReport,
) -> WriterReceiptVerdict {
    if is_empty_writer_receipt(receipt, report) {
        WriterReceiptVerdict::EmptyReceipt
    } else if receipt.verify_passed == Some(false) {
        WriterReceiptVerdict::VerifyFailed
    } else {
        WriterReceiptVerdict::Completed
    }
}

/// Apply a non-completed writer verdict (`EmptyReceipt` or `VerifyFailed`) onto `job`.
/// Returns `true` when the verdict was non-completed and applied.
pub(super) fn apply_non_completed_writer_verdict(
    job: &mut DaemonJob,
    verdict: WriterReceiptVerdict,
    receipt: &DispatchReceipt,
    report: &WorktreeChangeReport,
    usage: &Value,
) -> bool {
    let (stage, reason, err) = match verdict {
        WriterReceiptVerdict::Completed => return false,
        WriterReceiptVerdict::EmptyReceipt => (
            "failed",
            "empty_output",
            PoolError::EmptyOutput {
                slot_id: receipt.slot_id.clone(),
            }
            .to_string(),
        ),
        WriterReceiptVerdict::VerifyFailed => (
            "verify_failed",
            "verify_failed",
            "writer verification failed".to_string(),
        ),
    };
    job.status = "failed";
    job.stage = stage.to_string();
    job.error = Some(err.clone());
    job.last_event = Some(if reason == "empty_output" {
        "空回执被拒绝".into()
    } else {
        "验证失败".into()
    });
    job.result = Some(json!({
        "ok": false,
        "role": "writer",
        "slotId": receipt.slot_id,
        "family": receipt.family,
        "model": receipt.model,
        "failureReason": reason,
        "emptyOutput": reason == "empty_output",
        "verifyPassed": receipt.verify_passed,
        "error": err,
        "usage": usage,
        "worktree": report,
    }));
    true
}

/// Guard against recording `verified_ok` on any non-`completed` job status (`timeout`, `failed`,
/// `cancelled`, `running`, `queued`) to eliminate split-brain ledger rows.
pub(in crate::daemon) fn allow_verification_outcome_for_status(
    job_status: &str,
    outcome: VerificationOutcome,
) -> Result<(), String> {
    if outcome == VerificationOutcome::VerifiedOk && job_status != "completed" {
        return Err(format!(
            "invalid state transition: refusing verified_ok for non-completed job (status={job_status})"
        ));
    }
    Ok(())
}

/// Return `true` if `err` represents an anti-split-brain `InvalidStateTransition` store error.
pub(in crate::daemon) fn is_invalid_state_transition_error(err: &PoolError) -> bool {
    matches!(
        err,
        PoolError::Store(axon_store::StoreError::InvalidStateTransition { .. })
    )
}

/// Return `true` if a failure reason or error string represents a timeout/stall termination.
pub(super) fn is_timeout_like_failure(failure_reason: &str, err_msg: &str) -> bool {
    let contains_timeout = |raw: &str| {
        let lower = raw.trim().to_ascii_lowercase();
        lower.contains("timeout") || lower.contains("timed_out") || lower.contains("stalled")
    };
    contains_timeout(failure_reason) || contains_timeout(err_msg)
}

/// Return `true` if a worktree directory currently has uncommitted or untracked edits.
pub(super) fn is_worktree_dirty(wt_path: &Path) -> bool {
    axon_store::worktree_git::git_text(wt_path, &["status", "--porcelain"])
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
}

/// Decide whether a failed writer worktree should be retained for 24h instead of cleaned up.
///
/// Always retains `verify_failed`, `max_turns_exceeded`, and `write_receipt_indeterminate`.
/// For timeout/stall failures, retains dirty trees when `retain_dirty_timeout_artifacts` is
/// enabled and immediately releases clean/empty trees (`is_dirty == false`).
pub(in crate::daemon) fn should_retain_failed_worktree_for_policy(
    keep_failed_opt: Option<bool>,
    failure_reason: &str,
    err_msg: &str,
    is_dirty: bool,
    retain_dirty_timeout_artifacts: bool,
) -> bool {
    if let Some(explicit) = keep_failed_opt {
        return explicit;
    }
    if matches!(
        failure_reason,
        "verify_failed" | "max_turns_exceeded" | "write_receipt_indeterminate"
    ) {
        return true;
    }
    retain_dirty_timeout_artifacts && is_dirty && is_timeout_like_failure(failure_reason, err_msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_receipt(text: &str, verify_passed: Option<bool>) -> DispatchReceipt {
        DispatchReceipt {
            request_id: "r1".into(),
            slot_id: "slot-a".into(),
            family: "deepseek".into(),
            model: "deepseek-chat".into(),
            cost_tier: axon_pool_transport::config::CostTier::FreePool,
            text: text.into(),
            finish_reason: "stop".into(),
            usage: axon_provider::UsageReport::unknown("test"),
            latency_ms: 10,
            run_id: None,
            logical_task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
            timings: Default::default(),
            writer_turns: None,
            explorer_turns: None,
            verify_passed,
        }
    }

    fn sample_report(has_changes: bool) -> WorktreeChangeReport {
        WorktreeChangeReport {
            ok: true,
            has_changes,
            worktree_path: "/tmp/wt".into(),
            base_head: "abc1234".into(),
            changed_files: if has_changes {
                vec!["a.rs".into()]
            } else {
                Vec::new()
            },
            untracked_files: Vec::new(),
            overlay_uncommitted: false,
            diff_preview: None,
            diff_brief: None,
        }
    }

    #[test]
    fn rejects_empty_receipts_and_distinguishes_verify_failed() {
        let empty_r = sample_receipt("   \n ", None);
        assert!(validate_readonly_receipt(&empty_r).is_err());
        assert_eq!(
            classify_writer_receipt(&empty_r, &sample_report(false)),
            WriterReceiptVerdict::EmptyReceipt
        );
        assert_eq!(
            classify_writer_receipt(&empty_r, &sample_report(true)),
            WriterReceiptVerdict::Completed
        );
        assert_eq!(
            classify_writer_receipt(&sample_receipt("done", Some(false)), &sample_report(true)),
            WriterReceiptVerdict::VerifyFailed
        );
        assert_eq!(
            classify_writer_receipt(&sample_receipt("done", Some(true)), &sample_report(true)),
            WriterReceiptVerdict::Completed
        );
    }

    #[test]
    fn blocks_verified_ok_on_non_completed_statuses() {
        for bad in ["timeout", "failed", "cancelled", "running", "queued"] {
            assert!(
                allow_verification_outcome_for_status(bad, VerificationOutcome::VerifiedOk)
                    .is_err()
            );
            assert!(
                allow_verification_outcome_for_status(bad, VerificationOutcome::VerifyFailed)
                    .is_ok()
            );
        }
        assert!(
            allow_verification_outcome_for_status("completed", VerificationOutcome::VerifiedOk)
                .is_ok()
        );
    }

    #[test]
    fn dirty_timeout_retention_respects_policy_and_cleans_empty_trees() {
        assert!(should_retain_failed_worktree_for_policy(
            None,
            "timeout",
            "timed out",
            true,
            true
        ));
        assert!(!should_retain_failed_worktree_for_policy(
            None,
            "timeout",
            "timed out",
            false,
            true
        ));
        assert!(!should_retain_failed_worktree_for_policy(
            None,
            "timeout",
            "timed out",
            true,
            false
        ));
        assert!(should_retain_failed_worktree_for_policy(
            None,
            "verify_failed",
            "boom",
            false,
            false
        ));
    }
}
