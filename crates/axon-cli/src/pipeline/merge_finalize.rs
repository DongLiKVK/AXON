//! Pre-merge budget gate, baseline drift check, CAS merge dispatch, and rejected-merge handling.

use std::fs;
use std::path::Path;

use axon_bench::{BenchConfig, RunOutcome};
use axon_core::budget::SettlementHold;
use axon_core::{Command, ExecutionStatus, KernelState, MergeStatus, VerificationStatus};
use axon_provider::ProviderSourceKind;
use axon_store::{
    CommandOutcome, LeaseHandle, QueueStatus, SqliteStore, StoreError, StoredDispatchVerification,
    VerificationOutcome,
};

use super::merge_post::handle_merge_applied;
use super::settlement_preflight::{finish_pipeline_dispatch, settle_failed_delivery};
use super::types::{
    PipelineAttemptReport, PipelineError, PipelineMergeReport, PipelineOptions, TaskSpec,
    wall_now_ms,
};
use crate::git_ops::{
    MergeOutcome, WorkspaceIdentity, capture_workspace_identity, merge_branch_safely_with_identity,
    preserve_patch,
};

pub(super) struct MergeRunCtx<'a> {
    pub opts: &'a PipelineOptions,
    pub task: &'a TaskSpec,
    pub bench_cfg: &'a BenchConfig,
    pub baseline_ws: &'a WorkspaceIdentity,
    pub baseline_commit: &'a str,
    pub run_id: &'a str,
    pub artifacts_dir: &'a Path,
    pub pre_merge_hook: Option<&'a dyn Fn(&Path)>,
}

impl MergeRunCtx<'_> {
    pub(super) fn idem_key(&self, suffix: &str) -> Option<String> {
        self.opts
            .idempotency_prefix
            .as_deref()
            .filter(|p| !p.trim().is_empty())
            .map(|p| format!("{p}:{suffix}"))
    }
}

pub(super) struct MergeRunState<'a> {
    pub store: &'a mut SqliteStore,
    pub next_ts: &'a mut dyn FnMut() -> u64,
    pub current_state: &'a mut KernelState,
    pub errors: &'a mut Vec<String>,
    pub artifacts: &'a mut Vec<String>,
    pub merge_report: &'a mut PipelineMergeReport,
    pub post_merge_verify: &'a mut Option<RunOutcome>,
    pub attempt_reports: &'a mut Vec<PipelineAttemptReport>,
}

impl MergeRunState<'_> {
    pub(super) fn exec_cmd(
        &mut self,
        run_id: &str,
        idem: Option<&str>,
        cmd: Command,
    ) -> Result<CommandOutcome, StoreError> {
        let ts = (self.next_ts)();
        self.store.execute_command(run_id, idem, ts, cmd)
    }

    pub(super) fn settle_failed(
        &mut self,
        run_id: &str,
        res_id: &str,
        cost_amount: u64,
        settle_key: Option<&str>,
    ) -> Result<(), PipelineError> {
        settle_failed_delivery(
            self.store,
            run_id,
            res_id,
            &mut self.next_ts,
            cost_amount,
            self.current_state,
            settle_key,
        )
    }

    pub(super) fn push_verified_attempt_report(
        &mut self,
        attempt: VerifiedAttemptCtx<'_>,
        reserved: u64,
        settled: Option<u64>,
        held_unknown: Option<u64>,
        error: Option<String>,
    ) {
        self.attempt_reports.push(PipelineAttemptReport {
            attempt_id: attempt.att_id,
            attempt_number: attempt.attempt_num,
            branch: attempt.branch,
            source_kind: attempt.source_kind,
            reserved,
            settled,
            held_unknown,
            edited_files: attempt.edited_files,
            execution_status: ExecutionStatus::Succeeded,
            verification_status: VerificationStatus::Passed,
            verification: Some(attempt.outcome),
            error,
        });
    }
}

pub(super) struct VerifiedAttemptCtx<'a> {
    pub attempt_num: u32,
    pub att_id: String,
    pub res_id: String,
    pub branch: String,
    pub req_id: String,
    pub slot_id: &'a str,
    pub attempt_t0_ms: u64,
    pub dispatch_started: bool,
    pub source_kind: ProviderSourceKind,
    pub edited_files: Vec<String>,
    pub patch_sha256: String,
    pub outcome: RunOutcome,
    pub prior_min_tests: Option<u32>,
    pub expected_min_tests: Option<u32>,
    pub lease: LeaseHandle,
}

struct RejectedMerge {
    status: MergeStatus,
    observed_head: Option<String>,
    patch_path: String,
    diagnostic: String,
}

pub(super) fn merge_and_finalize_attempt(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    decision: Result<u64, SettlementHold<'_>>,
) -> Result<(), PipelineError> {
    // Pre-merge budget gate: NEVER merge into the user repository when cost is unknown or exceeds available+reserved.
    let cost_amount = match decision {
        Ok(amount) => amount,
        Err(hold) => return handle_settlement_hold(ctx, state, attempt, hold),
    };

    // Verification passed -> optional pre-merge hook -> baseline check -> CAS merge.
    if let Some(hook) = ctx.pre_merge_hook {
        hook(&ctx.opts.repo_dir);
    }
    let observed_ws = capture_workspace_identity(&ctx.opts.repo_dir)?;
    let observed_head = observed_ws.head.commit().to_string();
    let baseline_clean = observed_ws == *ctx.baseline_ws;
    let _ = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("baseline-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordBaselineCheck {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            observed_commit: observed_head.clone(),
            clean: baseline_clean,
            reason: if baseline_clean {
                None
            } else {
                Some(format!(
                    "workspace or branch drifted before merge: expected=({}), observed=({})",
                    ctx.baseline_ws.describe(),
                    observed_ws.describe()
                ))
            },
        },
    )?;
    state.merge_report.observed_head = Some(observed_head);

    if !baseline_clean {
        return handle_baseline_drift(ctx, state, attempt, &observed_ws, cost_amount);
    }

    fs::create_dir_all(ctx.artifacts_dir)?;
    let patch_path = ctx.artifacts_dir.join(format!("{}.patch", attempt.att_id));
    let merge_outcome = merge_branch_safely_with_identity(
        &ctx.opts.repo_dir,
        ctx.baseline_ws,
        &attempt.branch,
        &patch_path,
        &format!(
            "merge: deliver verified {}/{}",
            ctx.task.task_id, attempt.att_id
        ),
        None,
    )?;

    match merge_outcome {
        MergeOutcome::Applied { merged_commit } => {
            handle_merge_applied(ctx, state, attempt, cost_amount, merged_commit)
        }
        MergeOutcome::Drifted {
            observed_head,
            patch_path: pp,
            diagnostic,
            ..
        } => handle_merge_rejected(
            ctx,
            state,
            attempt,
            cost_amount,
            RejectedMerge {
                status: MergeStatus::Drifted,
                observed_head: Some(observed_head),
                patch_path: pp,
                diagnostic,
            },
        ),
        MergeOutcome::Conflict {
            patch_path: pp,
            diagnostic,
        } => handle_merge_rejected(
            ctx,
            state,
            attempt,
            cost_amount,
            RejectedMerge {
                status: MergeStatus::Conflict,
                observed_head: None,
                patch_path: pp,
                diagnostic,
            },
        ),
    }
}

fn handle_settlement_hold(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    hold: SettlementHold<'_>,
) -> Result<(), PipelineError> {
    let reason = match hold {
        SettlementHold::Unknown(reason) => reason.to_owned(),
        SettlementHold::Overrun { actual, capacity } => format!(
            "budget overrun before merge: unit={}, reserved={}, actual={actual}, capacity={capacity}",
            ctx.task.budget_unit, ctx.task.reserve_per_attempt
        ),
    };
    fs::create_dir_all(ctx.artifacts_dir)?;
    let patch_dest = ctx
        .artifacts_dir
        .join(format!("{}-settlement-blocked.patch", attempt.att_id));
    let _ = preserve_patch(
        &ctx.opts.repo_dir,
        ctx.baseline_commit,
        &attempt.branch,
        &patch_dest,
    );
    let diag_dest = ctx.artifacts_dir.join(format!(
        "{}-settlement-blocked.diagnostic.txt",
        attempt.att_id
    ));
    let _ = fs::write(&diag_dest, &reason);
    state.artifacts.push(patch_dest.display().to_string());
    state.artifacts.push(diag_dest.display().to_string());
    state.merge_report.patch_path = Some(patch_dest.display().to_string());
    state.merge_report.diagnostic = Some(reason.clone());
    state.errors.push(reason.clone());
    let out = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("unknown-{}", attempt.attempt_num))
            .as_deref(),
        Command::MarkBudgetUnknown {
            reservation_id: attempt.res_id.clone(),
            reason: reason.clone(),
        },
    )?;
    *state.current_state = out.state;
    finish_pipeline_dispatch(
        state.store,
        &attempt.req_id,
        attempt.dispatch_started,
        "completed",
        None,
        &ctx.task.budget_unit,
        attempt.attempt_t0_ms,
        None,
        None,
        None,
        attempt.outcome.duration_ms,
    )?;
    if attempt.dispatch_started {
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(attempt.outcome.tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(attempt.outcome.duration_ms),
            },
        )?;
    }
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::ReconciliationPending,
        Some(&reason),
        wall_now_ms(),
    );
    state.push_verified_attempt_report(
        attempt,
        ctx.task.reserve_per_attempt,
        None,
        Some(ctx.task.reserve_per_attempt),
        Some(reason),
    );
    Ok(())
}

fn handle_baseline_drift(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    observed_ws: &WorkspaceIdentity,
    cost_amount: u64,
) -> Result<(), PipelineError> {
    fs::create_dir_all(ctx.artifacts_dir)?;
    let patch_dest = ctx
        .artifacts_dir
        .join(format!("{}-drift.patch", attempt.att_id));
    let _ = preserve_patch(
        &ctx.opts.repo_dir,
        ctx.baseline_commit,
        &attempt.branch,
        &patch_dest,
    );
    let diag = format!(
        "baseline/branch drift before merge: expected=({}), observed=({})",
        ctx.baseline_ws.describe(),
        observed_ws.describe()
    );
    let diag_dest = ctx
        .artifacts_dir
        .join(format!("{}-drift.diagnostic.txt", attempt.att_id));
    let _ = fs::write(&diag_dest, &diag);
    state.artifacts.push(patch_dest.display().to_string());
    state.artifacts.push(diag_dest.display().to_string());
    state.errors.push(diag.clone());
    let _ = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("merge-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: MergeStatus::Drifted,
            merged_commit: None,
            patch_path: Some(patch_dest.display().to_string()),
            diagnostic: Some(diag.clone()),
        },
    )?;
    state.merge_report.status = MergeStatus::Drifted;
    state.merge_report.patch_path = Some(patch_dest.display().to_string());
    state.merge_report.diagnostic = Some(diag);
    state.settle_failed(
        ctx.run_id,
        &attempt.res_id,
        cost_amount,
        ctx.idem_key(&format!("settle-{}", attempt.attempt_num))
            .as_deref(),
    )?;
    finish_pipeline_dispatch(
        state.store,
        &attempt.req_id,
        attempt.dispatch_started,
        "completed",
        Some(cost_amount),
        &ctx.task.budget_unit,
        attempt.attempt_t0_ms,
        None,
        None,
        None,
        attempt.outcome.duration_ms,
    )?;
    if attempt.dispatch_started {
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(attempt.outcome.tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(attempt.outcome.duration_ms),
            },
        )?;
    }
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::Failed,
        state.merge_report.diagnostic.as_deref(),
        wall_now_ms(),
    );
    let err_diag = state.merge_report.diagnostic.clone();
    state.push_verified_attempt_report(
        attempt,
        ctx.task.reserve_per_attempt,
        Some(cost_amount),
        None,
        err_diag,
    );
    Ok(())
}

fn handle_merge_rejected(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    cost_amount: u64,
    rejected: RejectedMerge,
) -> Result<(), PipelineError> {
    state.artifacts.push(rejected.patch_path.clone());
    state.errors.push(rejected.diagnostic.clone());
    state.merge_report.status = rejected.status;
    if let Some(observed_head) = rejected.observed_head {
        state.merge_report.observed_head = Some(observed_head);
    }
    state.merge_report.patch_path = Some(rejected.patch_path.clone());
    state.merge_report.diagnostic = Some(rejected.diagnostic.clone());
    let _ = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("merge-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: rejected.status,
            merged_commit: None,
            patch_path: Some(rejected.patch_path),
            diagnostic: Some(rejected.diagnostic.clone()),
        },
    )?;
    state.settle_failed(
        ctx.run_id,
        &attempt.res_id,
        cost_amount,
        ctx.idem_key(&format!("settle-{}", attempt.attempt_num))
            .as_deref(),
    )?;
    finish_pipeline_dispatch(
        state.store,
        &attempt.req_id,
        attempt.dispatch_started,
        "completed",
        Some(cost_amount),
        &ctx.task.budget_unit,
        attempt.attempt_t0_ms,
        None,
        None,
        None,
        attempt.outcome.duration_ms,
    )?;
    if attempt.dispatch_started {
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(attempt.outcome.tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(attempt.outcome.duration_ms),
            },
        )?;
    }
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::Failed,
        Some(&rejected.diagnostic),
        wall_now_ms(),
    );
    state.push_verified_attempt_report(
        attempt,
        ctx.task.reserve_per_attempt,
        Some(cost_amount),
        None,
        Some(rejected.diagnostic),
    );
    Ok(())
}
