//! External write receipt-loss reconciliation ("indeterminate never blind-retries").
//!
//! When a writer execution disconnects, times out, or drops its receipt after potential
//! external mutation, we MUST:
//! 1. Invalidate the old `worker_lease` generation first so stale writers are fenced off.
//! 2. Inspect both the ledger (`dispatch_log` by `job_id` / `operation_id`) and the worktree.
//! 3. Return `AlreadyCommitted` (skip), `ConfirmedNotApplied` (retry allowed), or
//!    `Indeterminate` (stop and require verification — blind retry is forbidden).

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::PoolError;
use crate::ledger::PoolLedger;

/// Reconciliation verdict for an external write whose receipt was lost or ambiguous.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteReceiptVerdict {
    AlreadyCommitted,
    ConfirmedNotApplied,
    Indeterminate,
}

impl WriteReceiptVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyCommitted => "already_committed",
            Self::ConfirmedNotApplied => "confirmed_not_applied",
            Self::Indeterminate => "indeterminate",
        }
    }
}

/// Structured reconciliation outcome produced when an external write receipt is lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteReceiptReconciliation {
    pub job_id: String,
    pub operation_id: String,
    pub invalidated_lease_epoch: Option<u64>,
    pub verdict: WriteReceiptVerdict,
    pub worktree_dirty: Option<bool>,
    pub head_advanced: Option<bool>,
    pub ledger_completed: bool,
    pub retry_allowed: bool,
    pub needs_verification: bool,
    pub reason: String,
}

/// Return `true` when an execution failure represents a lost or ambiguous write receipt.
pub fn is_receipt_loss_error(err: &PoolError, submitted: bool, mutated_worktree: bool) -> bool {
    match err {
        PoolError::Timeout | PoolError::Tls(_) => true,
        PoolError::Http { status: None, .. } => true,
        PoolError::EmptyOutput { .. } => submitted,
        PoolError::CliDriver(_) => submitted || mutated_worktree,
        _ => false,
    }
}

fn ledger_shows_completed_operation(ledger: &PoolLedger, job_id: &str, operation_id: &str) -> bool {
    let Ok(rows) = ledger.store().query_dispatch_logs(None) else {
        return false;
    };
    rows.iter().any(|row| {
        row.status.eq_ignore_ascii_case("completed")
            && (row.request_id == job_id || row.request_id == operation_id)
    })
}

/// Invalidate the old `worker_lease` generation and reconcile worktree + ledger state
/// after an external write loses its receipt.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_lost_write_receipt(
    ledger: &mut PoolLedger,
    worktree_path: &Path,
    base_head: &str,
    job_id: &str,
    operation_id: &str,
    run_id: Option<&str>,
    task_id: Option<&str>,
    submitted: bool,
    mutated_worktree: bool,
    now_ms: u64,
) -> WriteReceiptReconciliation {
    let invalidated_lease_epoch = if let (Some(rid), Some(tid)) = (run_id, task_id) {
        ledger
            .store_mut()
            .invalidate_worker_lease_generation(rid, tid, "external_write_receipt_lost", now_ms)
            .ok()
            .flatten()
    } else {
        None
    };

    if ledger_shows_completed_operation(ledger, job_id, operation_id) {
        return WriteReceiptReconciliation {
            job_id: job_id.to_string(),
            operation_id: operation_id.to_string(),
            invalidated_lease_epoch,
            verdict: WriteReceiptVerdict::AlreadyCommitted,
            worktree_dirty: None,
            head_advanced: None,
            ledger_completed: true,
            retry_allowed: false,
            needs_verification: false,
            reason: format!(
                "operation `{operation_id}` (job `{job_id}`) already recorded completed in ledger; skipping duplicate retry"
            ),
        };
    }

    let status_res = axon_store::worktree_git::git_text(worktree_path, &["status", "--porcelain"]);
    let head_res = axon_store::worktree_git::git_text(worktree_path, &["rev-parse", "HEAD"]);

    let (Ok(status_out), Ok(head_out)) = (status_res, head_res) else {
        return WriteReceiptReconciliation {
            job_id: job_id.to_string(),
            operation_id: operation_id.to_string(),
            invalidated_lease_epoch,
            verdict: WriteReceiptVerdict::Indeterminate,
            worktree_dirty: None,
            head_advanced: None,
            ledger_completed: false,
            retry_allowed: false,
            needs_verification: true,
            reason: format!(
                "unable to inspect worktree for job `{job_id}` / operation `{operation_id}`; state indeterminate, blind retry forbidden"
            ),
        };
    };

    let worktree_dirty = !status_out.trim().is_empty();
    let head_trimmed = head_out.trim();
    let head_advanced = !base_head.trim().is_empty() && head_trimmed != base_head.trim();

    if worktree_dirty || head_advanced || mutated_worktree || submitted {
        return WriteReceiptReconciliation {
            job_id: job_id.to_string(),
            operation_id: operation_id.to_string(),
            invalidated_lease_epoch,
            verdict: WriteReceiptVerdict::Indeterminate,
            worktree_dirty: Some(worktree_dirty),
            head_advanced: Some(head_advanced),
            ledger_completed: false,
            retry_allowed: false,
            needs_verification: true,
            reason: format!(
                "write receipt lost for job `{job_id}` / operation `{operation_id}` (dirty={worktree_dirty}, head_advanced={head_advanced}, mutated={mutated_worktree}, submitted={submitted}); state indeterminate, stopping for verification without blind retry"
            ),
        };
    }

    WriteReceiptReconciliation {
        job_id: job_id.to_string(),
        operation_id: operation_id.to_string(),
        invalidated_lease_epoch,
        verdict: WriteReceiptVerdict::ConfirmedNotApplied,
        worktree_dirty: Some(false),
        head_advanced: Some(false),
        ledger_completed: false,
        retry_allowed: true,
        needs_verification: false,
        reason: format!(
            "worktree clean at base HEAD and operation `{operation_id}` absent from ledger; confirmed not applied, retry permitted"
        ),
    }
}
