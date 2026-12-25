//! Post-merge verification, non-destructive rollback, settlement, and delivery recording.

use std::path::Path;

use axon_bench::RunOutcome;
use axon_core::{Command, MergeStatus, VerificationStatus};
use axon_store::{QueueStatus, StoreError, StoredDispatchVerification, VerificationOutcome};

use super::merge_finalize::{MergeRunCtx, MergeRunState, VerifiedAttemptCtx};
use super::settlement_preflight::{
    finish_pipeline_dispatch, redact_and_record_negative_result, verification_failure_signature,
};
use super::types::{PipelineError, wall_now_ms};
use crate::git_ops::{GitOpError, merge_receipt_path, rollback_merge_with_identity};
use crate::verifier::VerificationGate;

struct RollbackRequest<'a> {
    att_id: &'a str,
    merged_commit: &'a str,
    rb_dir: &'a Path,
    idem_suffix: &'a str,
    ok_diag: String,
    refusal_prefix: &'a str,
}

struct PostMergeFailure<'a> {
    merged_commit: &'a str,
    pm: &'a RunOutcome,
    pm_gate: &'a VerificationGate,
    total_verify_ms: u64,
}

pub(super) fn handle_merge_applied(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    cost_amount: u64,
    merged_commit: String,
) -> Result<(), PipelineError> {
    record_applied_merge_meta(ctx, state, &attempt, &merged_commit)?;

    let mut pm = ctx
        .task
        .verifier
        .run(&ctx.opts.repo_dir, &ctx.task.test_files, ctx.bench_cfg)?;
    let pm_gate = ctx
        .task
        .verifier
        .evaluate_outcome("post-merge", &pm, attempt.expected_min_tests);
    if pm_gate.test_count_regression {
        pm.passed = false;
    }
    *state.post_merge_verify = Some(pm.clone());
    let pm_passed = pm_gate.passed;

    let _ = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("post-merge-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordPostMergeVerification {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: if pm_passed {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            exit_code: pm.exit_code,
            tests_run: pm.tests_run,
            tests_failed: pm.tests_failed,
            summary: ctx
                .task
                .verifier
                .summary_with_gate("post-merge", &pm_gate, &pm),
        },
    )?;

    let total_verify_ms = attempt.outcome.duration_ms.saturating_add(pm.duration_ms);
    if !pm_passed {
        return handle_post_merge_verify_failed(
            ctx,
            state,
            attempt,
            cost_amount,
            &PostMergeFailure {
                merged_commit: &merged_commit,
                pm: &pm,
                pm_gate: &pm_gate,
                total_verify_ms,
            },
        );
    }

    // Settle budget FIRST; never record delivery if settlement fails or becomes unknown.
    match state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("settle-{}", attempt.attempt_num))
            .as_deref(),
        Command::SettleBudget {
            reservation_id: attempt.res_id.clone(),
            actual_amount: cost_amount,
            note: Some(format!("attempt {} logical units", attempt.attempt_num)),
        },
    ) {
        Ok(_) => record_successful_delivery(
            ctx,
            state,
            attempt,
            cost_amount,
            pm.tests_run,
            total_verify_ms,
        ),
        Err(err) => handle_settlement_failed(
            ctx,
            state,
            attempt,
            &merged_commit,
            pm.tests_run,
            total_verify_ms,
            err,
        ),
    }
}

fn record_applied_merge_meta(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &VerifiedAttemptCtx<'_>,
    merged_commit: &str,
) -> Result<(), PipelineError> {
    let _ = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("merge-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: MergeStatus::Applied,
            merged_commit: Some(merged_commit.to_string()),
            patch_path: None,
            diagnostic: None,
        },
    )?;
    state.merge_report.status = MergeStatus::Applied;
    state.merge_report.merged_commit = Some(merged_commit.to_string());
    let applied_merge_meta = serde_json::json!({
        "appliedMerge": {
            "repoDir": ctx.opts.repo_dir.display().to_string(),
            "repoCommonDir": ctx.baseline_ws.repo_common_dir.display().to_string(),
            "worktreeRoot": ctx.baseline_ws.worktree_root.display().to_string(),
            "gitDir": ctx.baseline_ws.git_dir.display().to_string(),
            "baselineCommit": ctx.baseline_commit,
            "mergedCommit": merged_commit,
            "targetHead": ctx.baseline_ws.head,
            "mergeReceiptPath": merge_receipt_path(&ctx.baseline_ws.git_dir, merged_commit).display().to_string(),
            "attemptId": attempt.att_id,
            "testFiles": ctx.task.test_files,
            "verifier": ctx.task.verifier,
            "timeoutMs": ctx.opts.timeout_ms.max(50),
        }
    });
    let _ = state.store.merge_queue_payload_json(
        ctx.run_id,
        &ctx.task.task_id,
        &applied_merge_meta,
        wall_now_ms(),
    );
    Ok(())
}

fn try_rollback_merge(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    req: RollbackRequest<'_>,
) -> Result<(), PipelineError> {
    match rollback_merge_with_identity(
        &ctx.opts.repo_dir,
        ctx.baseline_ws,
        req.merged_commit,
        Some(req.rb_dir),
    ) {
        Ok(rb) => {
            if let Some(p) = rb.patch_path.clone() {
                state.artifacts.push(p.clone());
                state.merge_report.patch_path = Some(p);
            }
            if let Some(d) = rb.diagnostic_path.clone() {
                state.artifacts.push(d);
            }
            state.merge_report.status = MergeStatus::RolledBack;
            state.merge_report.rolled_back = true;
            state.merge_report.diagnostic = Some(req.ok_diag);
            let _ = state.exec_cmd(
                ctx.run_id,
                ctx.idem_key(req.idem_suffix).as_deref(),
                Command::RecordMerge {
                    task_id: ctx.task.task_id.clone(),
                    attempt_id: req.att_id.to_string(),
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(req.merged_commit.to_string()),
                    patch_path: state.merge_report.patch_path.clone(),
                    diagnostic: state.merge_report.diagnostic.clone(),
                },
            )?;
        }
        Err(e) => {
            let (refusal_patch, refusal_diag) = match &e {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            if let Some(p) = refusal_patch.clone() {
                state.artifacts.push(p.clone());
                state.merge_report.patch_path = Some(p);
            }
            if let Some(d) = refusal_diag.clone() {
                state.artifacts.push(d);
            }
            let msg = format!("{}: {e}", req.refusal_prefix);
            state.errors.push(msg.clone());
            state.merge_report.status = MergeStatus::Applied;
            state.merge_report.rolled_back = false;
            state.merge_report.diagnostic = Some(msg.clone());
            let _ = state.store.merge_queue_payload_json(
                ctx.run_id,
                &ctx.task.task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": req.merged_commit,
                        "baselineCommit": ctx.baseline_commit,
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                wall_now_ms(),
            );
        }
    }
    Ok(())
}

fn handle_post_merge_verify_failed(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    cost_amount: u64,
    failure: &PostMergeFailure<'_>,
) -> Result<(), PipelineError> {
    let rb_dir = ctx
        .artifacts_dir
        .join(format!("rollback-{}", attempt.att_id));
    let pm_reason = if failure.pm_gate.test_count_regression {
        failure
            .pm_gate
            .diagnostic
            .clone()
            .unwrap_or_else(|| "post-merge verification failed [test_count_regression]".into())
    } else {
        "post-merge verification failed".into()
    };
    let idem_suffix = format!("rollback-{}", attempt.attempt_num);
    let refusal_prefix = format!("{pm_reason}; post-merge rollback refused");
    try_rollback_merge(
        ctx,
        state,
        RollbackRequest {
            att_id: &attempt.att_id,
            merged_commit: failure.merged_commit,
            rb_dir: &rb_dir,
            idem_suffix: &idem_suffix,
            ok_diag: format!("{pm_reason}; rolled back cleanly"),
            refusal_prefix: &refusal_prefix,
        },
    )?;
    state.errors.push(format!("{pm_reason}; delivery blocked"));
    state.settle_failed(
        ctx.run_id,
        &attempt.res_id,
        cost_amount,
        ctx.idem_key(&format!("settle-{}", attempt.attempt_num))
            .as_deref(),
    )?;
    record_post_merge_verify_failure_telemetry(
        ctx,
        state,
        &attempt,
        cost_amount,
        failure,
        &pm_reason,
    )?;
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

fn record_post_merge_verify_failure_telemetry(
    ctx: &MergeRunCtx<'_>,
    state: &MergeRunState<'_>,
    attempt: &VerifiedAttemptCtx<'_>,
    cost_amount: u64,
    failure: &PostMergeFailure<'_>,
    pm_reason: &str,
) -> Result<(), PipelineError> {
    let pm_sig = verification_failure_signature(failure.pm, failure.pm_gate);
    let fail_reason = if !state.merge_report.rolled_back {
        "rollback_failed"
    } else if failure.pm_gate.test_count_regression {
        "reward_tamper"
    } else {
        "verify_failed"
    };
    finish_pipeline_dispatch(
        state.store,
        &attempt.req_id,
        attempt.dispatch_started,
        "completed",
        Some(cost_amount),
        &ctx.task.budget_unit,
        attempt.attempt_t0_ms,
        Some(fail_reason),
        Some("capability"),
        Some(fail_reason),
        failure.total_verify_ms,
    )?;
    if attempt.dispatch_started {
        let v_outcome = if !state.merge_report.rolled_back {
            VerificationOutcome::RollbackFailed
        } else if failure.pm_gate.test_count_regression {
            VerificationOutcome::RewardTamper
        } else {
            VerificationOutcome::VerifyFailed
        };
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: v_outcome,
                failure_signature: Some(&pm_sig),
                tests_run: Some(failure.pm.tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(failure.total_verify_ms),
            },
        )?;
    }
    let neg_stage = if !state.merge_report.rolled_back {
        "post_merge_rollback_failed"
    } else {
        "post_merge_verify"
    };
    let neg_class = if failure.pm_gate.test_count_regression {
        "reward_tamper"
    } else if !state.merge_report.rolled_back {
        "rollback_failed"
    } else {
        "capability"
    };
    redact_and_record_negative_result(
        state.store,
        Some(ctx.run_id),
        Some(&ctx.task.task_id),
        ctx.baseline_commit,
        &attempt.patch_sha256,
        neg_stage,
        neg_class,
        &pm_sig,
        pm_reason,
        Some(attempt.slot_id),
        wall_now_ms(),
    )?;
    Ok(())
}

fn handle_settlement_failed(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    merged_commit: &str,
    pm_tests_run: u32,
    total_verify_ms: u64,
    err: StoreError,
) -> Result<(), PipelineError> {
    let reason = format!("settlement failed after post-merge verify: {err}");
    state.errors.push(reason.clone());
    let rb_dir = ctx
        .artifacts_dir
        .join(format!("rollback-settle-{}", attempt.att_id));
    let idem_suffix = format!("rollback-settle-{}", attempt.attempt_num);
    try_rollback_merge(
        ctx,
        state,
        RollbackRequest {
            att_id: &attempt.att_id,
            merged_commit,
            rb_dir: &rb_dir,
            idem_suffix: &idem_suffix,
            ok_diag: reason.clone(),
            refusal_prefix: "rollback refused after settlement failure",
        },
    )?;
    let unk = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("unknown-{}", attempt.attempt_num))
            .as_deref(),
        Command::MarkBudgetUnknown {
            reservation_id: attempt.res_id.clone(),
            reason: reason.clone(),
        },
    )?;
    *state.current_state = unk.state;
    record_settlement_failure_telemetry(
        ctx,
        state,
        &attempt,
        pm_tests_run,
        total_verify_ms,
        &reason,
    )?;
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

fn record_settlement_failure_telemetry(
    ctx: &MergeRunCtx<'_>,
    state: &MergeRunState<'_>,
    attempt: &VerifiedAttemptCtx<'_>,
    pm_tests_run: u32,
    total_verify_ms: u64,
    reason: &str,
) -> Result<(), PipelineError> {
    let fail_reason = if !state.merge_report.rolled_back {
        "rollback_failed"
    } else {
        "settlement_failed"
    };
    finish_pipeline_dispatch(
        state.store,
        &attempt.req_id,
        attempt.dispatch_started,
        "completed",
        None,
        &ctx.task.budget_unit,
        attempt.attempt_t0_ms,
        Some(fail_reason),
        Some("transient"),
        Some(fail_reason),
        total_verify_ms,
    )?;
    if attempt.dispatch_started {
        let v_outcome = if !state.merge_report.rolled_back {
            VerificationOutcome::RollbackFailed
        } else {
            VerificationOutcome::VerifyFailed
        };
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: v_outcome,
                failure_signature: Some("post_merge:settlement_failed"),
                tests_run: Some(pm_tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(total_verify_ms),
            },
        )?;
    }
    redact_and_record_negative_result(
        state.store,
        Some(ctx.run_id),
        Some(&ctx.task.task_id),
        ctx.baseline_commit,
        &attempt.patch_sha256,
        "post_merge_settlement",
        if !state.merge_report.rolled_back {
            "rollback_failed"
        } else {
            "transient"
        },
        "post_merge:settlement_failed",
        reason,
        Some(attempt.slot_id),
        wall_now_ms(),
    )?;
    Ok(())
}

fn record_successful_delivery(
    ctx: &MergeRunCtx<'_>,
    state: &mut MergeRunState<'_>,
    attempt: VerifiedAttemptCtx<'_>,
    cost_amount: u64,
    pm_tests_run: u32,
    total_verify_ms: u64,
) -> Result<(), PipelineError> {
    let del_out = state.exec_cmd(
        ctx.run_id,
        ctx.idem_key(&format!("deliver-{}", attempt.attempt_num))
            .as_deref(),
        Command::RecordDelivery {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
        },
    )?;
    *state.current_state = del_out.state;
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
        total_verify_ms,
    )?;
    if attempt.dispatch_started {
        state.store.record_dispatch_verification(
            &attempt.req_id,
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(pm_tests_run),
                baseline_tests_run: attempt.prior_min_tests,
                verify_ms: Some(total_verify_ms),
            },
        )?;
    }
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::Completed,
        None,
        wall_now_ms(),
    );
    state.push_verified_attempt_report(
        attempt,
        ctx.task.reserve_per_attempt,
        Some(cost_amount),
        None,
        None,
    );
    Ok(())
}
