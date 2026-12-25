//! Post-verification merge, rollback, settlement, and delivery helpers for `axon route run`.

use std::fs;
use std::path::Path;

use axon_bench::BenchConfig;
use axon_core::{Command, KernelState, MergeStatus, VerificationStatus};
use axon_provider::ProviderSourceKind;
use axon_store::{LeaseHandle, QueueStatus, SqliteStore, StoreError};

use crate::git_ops::{
    GitOpError, MergeOutcome, WorkspaceIdentity, capture_workspace_identity,
    merge_branch_safely_with_identity, merge_receipt_path, preserve_patch,
    rollback_merge_with_identity,
};
use crate::pipeline::{ResolvedCost, TaskSpec, finalize_attempt_budget, wall_now_ms};

use super::{RouteRunError, RouteRunOptions, RoutedAttemptEntry};

pub(super) struct MergeContext<'a> {
    pub opts: &'a RouteRunOptions,
    pub task: &'a TaskSpec,
    pub baseline_ws: &'a WorkspaceIdentity,
    pub baseline_commit: &'a str,
    pub run_id: &'a str,
    pub artifacts_dir: &'a Path,
    pub bench_cfg: &'a BenchConfig,
    pub reserve: u64,
}

pub(super) struct MergeRunState<'a> {
    pub store: &'a mut SqliteStore,
    pub current_state: &'a mut KernelState,
    pub next_ts: &'a mut dyn FnMut() -> u64,
    pub attempts: &'a mut Vec<RoutedAttemptEntry>,
    pub errors: &'a mut Vec<String>,
    pub artifacts: &'a mut Vec<String>,
    pub recovery_commands: &'a mut Vec<String>,
    pub merge_status: &'a mut MergeStatus,
    pub merged_commit: &'a mut Option<String>,
    pub rolled_back: &'a mut bool,
}

pub(super) struct MergeAttemptInput<'a> {
    pub attempt_number: u32,
    pub model: &'a str,
    pub dispatch_key: String,
    pub source_kind: ProviderSourceKind,
    pub res_id: String,
    pub att_id: String,
    pub branch: String,
    pub lease: LeaseHandle,
    pub resolved_cost: ResolvedCost,
    pub overrun_reason: Option<String>,
    pub is_unknown: bool,
}

struct AttemptOutcome {
    settled: Option<u64>,
    held_unknown: Option<u64>,
    cost_known: bool,
    error: Option<String>,
}

struct NonAppliedMerge {
    status: MergeStatus,
    patch_path: String,
    diagnostic: String,
    budget_note: &'static str,
    key_suffix: &'static str,
}

struct RollbackSpec<'a> {
    merged_commit: &'a str,
    dir_prefix: &'a str,
    record_key_prefix: &'a str,
    rolled_back_diag: &'a str,
    refusal_error_prefix: &'a str,
}

pub(super) fn merge_and_finalize_attempt(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: MergeAttemptInput<'_>,
) -> Result<(), RouteRunError> {
    // Pre-merge budget gate: NEVER merge when cost is unknown, conflicting, wrong-unit, or over total budget.
    if attempt.is_unknown {
        return handle_pre_merge_budget_hold(ctx, state, &attempt);
    }

    let observed_ws = capture_workspace_identity(&ctx.opts.repo_dir)?;
    let observed_head = observed_ws.head.commit().to_string();
    let clean = observed_ws == *ctx.baseline_ws;
    let ts = (state.next_ts)();
    let _ = state.store.execute_command(
        ctx.run_id,
        Some(&format!("base-{}", attempt.attempt_number)),
        ts,
        Command::RecordBaselineCheck {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            observed_commit: observed_head,
            clean,
            reason: if clean {
                None
            } else {
                Some(format!(
                    "baseline/branch drifted: expected=({}), observed=({})",
                    ctx.baseline_ws.describe(),
                    observed_ws.describe()
                ))
            },
        },
    )?;
    if !clean {
        return handle_baseline_drift(ctx, state, &attempt, &observed_ws);
    }

    fs::create_dir_all(ctx.artifacts_dir)?;
    let patch_path = ctx.artifacts_dir.join(format!("{}.patch", attempt.att_id));
    match merge_branch_safely_with_identity(
        &ctx.opts.repo_dir,
        ctx.baseline_ws,
        &attempt.branch,
        &patch_path,
        &format!("merge(route): {}/{}", ctx.task.task_id, attempt.att_id),
        None,
    )? {
        MergeOutcome::Applied { merged_commit } => {
            handle_merge_applied(ctx, state, &attempt, merged_commit)
        }
        MergeOutcome::Drifted {
            patch_path,
            diagnostic,
            ..
        } => handle_non_applied_merge(
            ctx,
            state,
            &attempt,
            NonAppliedMerge {
                status: MergeStatus::Drifted,
                patch_path,
                diagnostic,
                budget_note: "routed merge drift",
                key_suffix: "mdrift",
            },
        ),
        MergeOutcome::Conflict {
            patch_path,
            diagnostic,
        } => handle_non_applied_merge(
            ctx,
            state,
            &attempt,
            NonAppliedMerge {
                status: MergeStatus::Conflict,
                patch_path,
                diagnostic,
                budget_note: "routed merge conflict",
                key_suffix: "mconf",
            },
        ),
    }
}

fn handle_pre_merge_budget_hold(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
) -> Result<(), RouteRunError> {
    let reason = attempt
        .overrun_reason
        .clone()
        .or_else(|| match &attempt.resolved_cost {
            ResolvedCost::Unknown { reason } => Some(reason.clone()),
            ResolvedCost::Confirmed { .. } => None,
        })
        .unwrap_or_else(|| "provider omitted cost; holding reservation".into());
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
    let diag_dest = ctx
        .artifacts_dir
        .join(format!("{}-settlement-blocked.diag.txt", attempt.att_id));
    let _ = fs::write(&diag_dest, &reason);
    let ts = (state.next_ts)();
    let out = state.store.execute_command(
        ctx.run_id,
        Some(&format!("unk-{}", attempt.attempt_number)),
        ts,
        Command::MarkBudgetUnknown {
            reservation_id: attempt.res_id.clone(),
            reason: reason.clone(),
        },
    )?;
    *state.current_state = out.state;
    state.errors.push(reason.clone());
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::ReconciliationPending,
        Some(&reason),
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled: None,
            held_unknown: Some(ctx.reserve),
            cost_known: attempt.resolved_cost.is_known(),
            error: Some(reason),
        },
    );
    Ok(())
}

fn handle_baseline_drift(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    observed_ws: &WorkspaceIdentity,
) -> Result<(), RouteRunError> {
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
        "baseline/branch drifted before routed merge: expected=({}), observed=({})",
        ctx.baseline_ws.describe(),
        observed_ws.describe()
    );
    let diag_dest = ctx
        .artifacts_dir
        .join(format!("{}-drift.diag.txt", attempt.att_id));
    let _ = fs::write(&diag_dest, &diag);
    *state.merge_status = MergeStatus::Drifted;
    state.errors.push(diag.clone());
    let ts = (state.next_ts)();
    let _ = state.store.execute_command(
        ctx.run_id,
        Some(&format!("merge-{}", attempt.attempt_number)),
        ts,
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: MergeStatus::Drifted,
            merged_commit: None,
            patch_path: Some(patch_dest.display().to_string()),
            diagnostic: Some(diag.clone()),
        },
    )?;
    let (settled, held_unknown, _) = finalize_attempt_budget(
        state.store,
        ctx.run_id,
        &attempt.res_id,
        &ctx.task.budget_unit,
        ctx.reserve,
        &attempt.resolved_cost,
        "routed baseline/branch drift",
        &mut state.next_ts,
        state.errors,
        state.current_state,
        Some(&format!("set-drift-{}", attempt.attempt_number)),
        Some(&format!("unk-drift-{}", attempt.attempt_number)),
    )?;
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        if held_unknown.is_some() {
            QueueStatus::ReconciliationPending
        } else {
            QueueStatus::Failed
        },
        Some(&diag),
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled,
            held_unknown,
            cost_known: attempt.resolved_cost.is_known(),
            error: Some(diag),
        },
    );
    Ok(())
}

fn handle_non_applied_merge(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    info: NonAppliedMerge,
) -> Result<(), RouteRunError> {
    *state.merge_status = info.status;
    state.errors.push(info.diagnostic.clone());
    let ts = (state.next_ts)();
    let _ = state.store.execute_command(
        ctx.run_id,
        Some(&format!("merge-{}", attempt.attempt_number)),
        ts,
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: info.status,
            merged_commit: None,
            patch_path: Some(info.patch_path),
            diagnostic: Some(info.diagnostic.clone()),
        },
    )?;
    let (settled, held_unknown, _) = finalize_attempt_budget(
        state.store,
        ctx.run_id,
        &attempt.res_id,
        &ctx.task.budget_unit,
        ctx.reserve,
        &attempt.resolved_cost,
        info.budget_note,
        &mut state.next_ts,
        state.errors,
        state.current_state,
        Some(&format!(
            "set-{}-{}",
            info.key_suffix, attempt.attempt_number
        )),
        Some(&format!(
            "unk-{}-{}",
            info.key_suffix, attempt.attempt_number
        )),
    )?;
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        if held_unknown.is_some() {
            QueueStatus::ReconciliationPending
        } else {
            QueueStatus::Failed
        },
        Some(&info.diagnostic),
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled,
            held_unknown,
            cost_known: attempt.resolved_cost.is_known(),
            error: Some(info.diagnostic),
        },
    );
    Ok(())
}

fn handle_merge_applied(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    merged_commit: String,
) -> Result<(), RouteRunError> {
    *state.merge_status = MergeStatus::Applied;
    *state.merged_commit = Some(merged_commit.clone());
    let ts = (state.next_ts)();
    let _ = state.store.execute_command(
        ctx.run_id,
        Some(&format!("merge-{}", attempt.attempt_number)),
        ts,
        Command::RecordMerge {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: MergeStatus::Applied,
            merged_commit: Some(merged_commit.clone()),
            patch_path: None,
            diagnostic: None,
        },
    )?;
    let applied_merge_meta = serde_json::json!({
        "appliedMerge": {
            "repoDir": ctx.opts.repo_dir.display().to_string(),
            "repoCommonDir": ctx.baseline_ws.repo_common_dir.display().to_string(),
            "worktreeRoot": ctx.baseline_ws.worktree_root.display().to_string(),
            "gitDir": ctx.baseline_ws.git_dir.display().to_string(),
            "baselineCommit": ctx.baseline_commit,
            "mergedCommit": merged_commit,
            "targetHead": ctx.baseline_ws.head,
            "mergeReceiptPath": merge_receipt_path(&ctx.baseline_ws.git_dir, &merged_commit)
                .display()
                .to_string(),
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
    let pm = ctx
        .task
        .verifier
        .run(&ctx.opts.repo_dir, &ctx.task.test_files, ctx.bench_cfg)?;
    let pm_ok = pm.infra_error.is_none()
        && pm.passed
        && pm.exit_code == Some(0)
        && pm.tests_run > 0
        && pm.tests_failed == 0;
    let ts = (state.next_ts)();
    let _ = state.store.execute_command(
        ctx.run_id,
        Some(&format!("pm-{}", attempt.attempt_number)),
        ts,
        Command::RecordPostMergeVerification {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
            status: if pm_ok {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            exit_code: pm.exit_code,
            tests_run: pm.tests_run,
            tests_failed: pm.tests_failed,
            summary: format!("routed post-merge {}", ctx.task.verifier.label()),
        },
    )?;
    if !pm_ok {
        return handle_post_merge_failure(ctx, state, attempt, &merged_commit);
    }
    settle_and_deliver(ctx, state, attempt, &merged_commit)
}

fn rollback_or_record_refusal(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    spec: RollbackSpec<'_>,
) -> Result<bool, RouteRunError> {
    let rb_dir = ctx
        .artifacts_dir
        .join(format!("{}-{}", spec.dir_prefix, attempt.att_id));
    match rollback_merge_with_identity(
        &ctx.opts.repo_dir,
        ctx.baseline_ws,
        spec.merged_commit,
        Some(&rb_dir),
    ) {
        Ok(rb) => {
            if let Some(p) = rb.patch_path.clone() {
                state.artifacts.push(p);
            }
            if let Some(d) = rb.diagnostic_path.clone() {
                state.artifacts.push(d);
            }
            *state.merge_status = MergeStatus::RolledBack;
            *state.rolled_back = true;
            let ts = (state.next_ts)();
            let _ = state.store.execute_command(
                ctx.run_id,
                Some(&format!(
                    "{}-{}",
                    spec.record_key_prefix, attempt.attempt_number
                )),
                ts,
                Command::RecordMerge {
                    task_id: ctx.task.task_id.clone(),
                    attempt_id: attempt.att_id.clone(),
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(spec.merged_commit.to_string()),
                    patch_path: rb.patch_path,
                    diagnostic: Some(spec.rolled_back_diag.to_string()),
                },
            )?;
            Ok(true)
        }
        Err(rb_err) => {
            let (refusal_patch, refusal_diag) = match &rb_err {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            if let Some(p) = refusal_patch.clone() {
                state.artifacts.push(p);
            }
            if let Some(d) = refusal_diag.clone() {
                state.artifacts.push(d);
            }
            *state.merge_status = MergeStatus::Applied;
            *state.rolled_back = false;
            let msg = format!("{}: {rb_err}", spec.refusal_error_prefix);
            state.errors.push(msg.clone());
            let db_str = ctx.opts.db_path.display().to_string();
            state.recovery_commands.push(format!(
                "axon inspect --db \"{db_str}\" --run-id \"{}\" --format text",
                ctx.run_id
            ));
            state.recovery_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{}\" --rollback-merge \"{}\" --json",
                ctx.run_id, ctx.task.task_id
            ));
            let _ = state.store.merge_queue_payload_json(
                ctx.run_id,
                &ctx.task.task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": spec.merged_commit,
                        "baselineCommit": ctx.baseline_commit,
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                wall_now_ms(),
            );
            Ok(false)
        }
    }
}

fn handle_post_merge_failure(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    merged_commit: &str,
) -> Result<(), RouteRunError> {
    let rolled = rollback_or_record_refusal(
        ctx,
        state,
        attempt,
        RollbackSpec {
            merged_commit,
            dir_prefix: "rollback",
            record_key_prefix: "rb",
            rolled_back_diag: "routed post-merge verification failed; rolled back cleanly",
            refusal_error_prefix: "post-merge rollback refused",
        },
    )?;
    let diag = if rolled {
        "routed post-merge verification failed; rolled back cleanly".to_string()
    } else {
        "routed post-merge verification failed; delivery blocked".to_string()
    };
    state.errors.push(diag.clone());
    let (settled, held_unknown, _) = finalize_attempt_budget(
        state.store,
        ctx.run_id,
        &attempt.res_id,
        &ctx.task.budget_unit,
        ctx.reserve,
        &attempt.resolved_cost,
        "routed post-merge rollback",
        &mut state.next_ts,
        state.errors,
        state.current_state,
        Some(&format!("set-rb-{}", attempt.attempt_number)),
        Some(&format!("unk-rb-{}", attempt.attempt_number)),
    )?;
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        if held_unknown.is_some() {
            QueueStatus::ReconciliationPending
        } else {
            QueueStatus::Failed
        },
        Some(&diag),
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled,
            held_unknown,
            cost_known: attempt.resolved_cost.is_known(),
            error: Some(diag),
        },
    );
    Ok(())
}

fn settle_and_deliver(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    merged_commit: &str,
) -> Result<(), RouteRunError> {
    // Settle budget FIRST; never record delivery if settlement fails.
    let amt = attempt.resolved_cost.confirmed_amount().unwrap_or(0);
    let ts = (state.next_ts)();
    if let Err(err) = state.store.execute_command(
        ctx.run_id,
        Some(&format!("set-{}", attempt.attempt_number)),
        ts,
        Command::SettleBudget {
            reservation_id: attempt.res_id.clone(),
            actual_amount: amt,
            note: Some(format!("routed delivery via {}", attempt.model)),
        },
    ) {
        return handle_settlement_failure(ctx, state, attempt, merged_commit, err);
    }
    let ts = (state.next_ts)();
    let del = state.store.execute_command(
        ctx.run_id,
        Some(&format!("del-{}", attempt.attempt_number)),
        ts,
        Command::RecordDelivery {
            task_id: ctx.task.task_id.clone(),
            attempt_id: attempt.att_id.clone(),
        },
    )?;
    *state.current_state = del.state;
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::Completed,
        None,
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled: Some(amt),
            held_unknown: None,
            cost_known: true,
            error: None,
        },
    );
    Ok(())
}

fn handle_settlement_failure(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    merged_commit: &str,
    err: StoreError,
) -> Result<(), RouteRunError> {
    let reason = format!("routed settlement failed after post-merge: {err}");
    state.errors.push(reason.clone());
    let _ = rollback_or_record_refusal(
        ctx,
        state,
        attempt,
        RollbackSpec {
            merged_commit,
            dir_prefix: "rollback-settle",
            record_key_prefix: "rb-settle",
            rolled_back_diag: &reason,
            refusal_error_prefix: "rollback refused after routed settlement failure",
        },
    )?;
    let ts = (state.next_ts)();
    let unk = state.store.execute_command(
        ctx.run_id,
        Some(&format!("unk-{}", attempt.attempt_number)),
        ts,
        Command::MarkBudgetUnknown {
            reservation_id: attempt.res_id.clone(),
            reason: reason.clone(),
        },
    )?;
    *state.current_state = unk.state;
    let _ = state.store.complete_leased_task(
        &attempt.lease,
        QueueStatus::ReconciliationPending,
        Some(&reason),
        wall_now_ms(),
    );
    push_merge_entry(
        ctx,
        state,
        attempt,
        AttemptOutcome {
            settled: None,
            held_unknown: Some(ctx.reserve),
            cost_known: attempt.resolved_cost.is_known(),
            error: Some(reason),
        },
    );
    Ok(())
}

fn push_merge_entry(
    ctx: &MergeContext<'_>,
    state: &mut MergeRunState<'_>,
    attempt: &MergeAttemptInput<'_>,
    outcome: AttemptOutcome,
) {
    state.attempts.push(RoutedAttemptEntry {
        attempt_number: attempt.attempt_number,
        model: attempt.model.to_string(),
        dispatch_key: attempt.dispatch_key.clone(),
        source_kind: attempt.source_kind,
        reserved: ctx.reserve,
        settled: outcome.settled,
        held_unknown: outcome.held_unknown,
        verification_passed: true,
        cost_known: outcome.cost_known,
        error: outcome.error,
    });
}
