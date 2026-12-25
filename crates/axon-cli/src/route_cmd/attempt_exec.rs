//! Per-attempt execution, provider invocation, candidate validation, and verification
//! for `axon route run`.

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use axon_bench::RunOutcome;
use axon_core::{Command, ExecutionStatus, VerificationStatus};
use axon_provider::{
    ChatMessage, Provider, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind,
};
use axon_router::RoutingStrategy;
use axon_store::{LeaseHandle, QueueStatus};

use crate::git_ops::{WorktreeGuard, commit_all, create_owned_worktree, is_dirty_tracked};
use crate::pipeline::{
    CandidatePayload, CostProvenanceMode, PipelineError, ResolvedCost, finalize_attempt_budget,
    resolve_attempt_cost, run_l0_diff_preflight, safe_write_worktree_edits, wall_now_ms,
};

use super::{RouteRunCtx, RouteRunError, RouteRunState, RoutedAttemptEntry, merge_finalize};

pub(super) enum AttemptControl {
    Continue,
    Break,
}

struct AttemptMeta<'a> {
    idx: u32,
    attempt_number: u32,
    model: &'a str,
    dispatch_key: String,
    res_id: String,
    att_id: String,
    branch: String,
}

struct AttemptWorktree<'a> {
    dir: PathBuf,
    guard: WorktreeGuard<'a>,
}

struct BudgetRejectSpec {
    source_kind: ProviderSourceKind,
    cost: ResolvedCost,
    budget_note: &'static str,
    set_key_prefix: &'static str,
    unk_key_prefix: &'static str,
    error_msg: String,
    continue_if_known: bool,
}

pub(super) fn run_single_attempt(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    idx: u32,
) -> Result<AttemptControl, RouteRunError> {
    let model = select_model(ctx, idx);
    let attempt_number = idx + 1;
    let available = state
        .current_state
        .budgets
        .get(&ctx.task.budget_unit)
        .map_or(0, |b| b.available);
    if available < ctx.reserve {
        state.errors.push(format!(
            "budget cap stopped attempt {attempt_number}: available={available}, needed={}",
            ctx.reserve
        ));
        return Ok(AttemptControl::Break);
    }
    let dispatch_key = format!("{model}#{attempt_number}");
    if let Err(e) = state.guard.try_register(&ctx.task.task_id, &dispatch_key) {
        state.errors.push(e.to_string());
        return Ok(AttemptControl::Continue);
    }

    let att_id = format!("att-{attempt_number}");
    let meta = AttemptMeta {
        idx,
        attempt_number,
        model,
        dispatch_key,
        res_id: format!("res-{attempt_number}"),
        branch: format!("axon-route/{}/{att_id}", ctx.run_short),
        att_id,
    };

    let (mut lease, wt) = prepare_attempt_lease_and_worktree(ctx, state, &meta)?;
    let resp = match invoke_provider(ctx, state, &meta, &mut lease) {
        Ok(r) => r,
        Err(err) => return handle_provider_error(ctx, state, meta, lease, wt.guard, err),
    };

    let payload = match parse_and_apply_candidate(ctx, &meta, &resp, &wt.dir)? {
        Ok(p) => p,
        Err(spec) => return reject_with_budget(ctx, state, meta, lease, wt.guard, spec),
    };

    let (ver, ver_passed) = commit_and_verify_candidate(ctx, state, &meta, wt, &mut lease)?;
    record_verified_attempt(ctx, state, &meta, &ver, ver_passed)?;

    let resolved_cost = resolve_payload_cost(ctx, &resp, &payload);
    if !ver_passed {
        return handle_failed_verification(
            ctx,
            state,
            meta,
            lease,
            resp.source_kind,
            resolved_cost,
        );
    }

    finalize_passing_attempt(ctx, state, meta, lease, resp.source_kind, resolved_cost)?;
    Ok(AttemptControl::Break)
}

fn select_model<'a>(ctx: &'a RouteRunCtx<'_>, idx: u32) -> &'a str {
    match &ctx.opts.strategy {
        RoutingStrategy::SingleModel { .. } => &ctx.tiers[0],
        RoutingStrategy::LowCostEscalate { .. } => {
            &ctx.tiers[(idx as usize).min(ctx.tiers.len().saturating_sub(1))]
        }
    }
}

fn resolve_payload_cost(
    ctx: &RouteRunCtx<'_>,
    resp: &ProviderResponse,
    payload: &CandidatePayload,
) -> ResolvedCost {
    resolve_attempt_cost(
        CostProvenanceMode::UpstreamUsageOnly,
        &ctx.task.budget_unit,
        &resp.usage,
        payload.actual_cost,
        payload.mark_unknown,
        payload.unknown_reason.as_deref(),
    )
}

fn next_queue_status(
    stop_after: bool,
    held_unknown: bool,
    idx: u32,
    max_attempts: u32,
) -> QueueStatus {
    if held_unknown {
        QueueStatus::ReconciliationPending
    } else if !stop_after && idx + 1 < max_attempts {
        QueueStatus::Queued
    } else {
        QueueStatus::Failed
    }
}

fn cleanup_worktree(ctx: &RouteRunCtx<'_>, state: &mut RouteRunState, wt_guard: WorktreeGuard<'_>) {
    if let Some(cleanup_rec) = wt_guard.cleanup() {
        let _ = state.store.merge_queue_payload_json(
            &ctx.run_id,
            &ctx.task.task_id,
            &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
            wall_now_ms(),
        );
    }
}

fn prepare_attempt_lease_and_worktree<'a>(
    ctx: &'a RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: &AttemptMeta<'_>,
) -> Result<(LeaseHandle, AttemptWorktree<'a>), RouteRunError> {
    let mut lease = state
        .store
        .claim_next_task(
            &ctx.run_id,
            &ctx.worker_id,
            wall_now_ms(),
            ctx.lease_ttl_ms,
            1,
        )?
        .ok_or_else(|| {
            RouteRunError::Pipeline(PipelineError::InvalidTaskSpec(format!(
                "scheduler failed to lease task `{}` for attempt {}",
                ctx.task.task_id, meta.attempt_number
            )))
        })?;

    let ts = state.next_ts();
    let _ = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("res-{}", meta.attempt_number)),
        ts,
        Command::ReserveBudget {
            reservation_id: meta.res_id.clone(),
            task_id: ctx.task.task_id.clone(),
            unit: ctx.task.budget_unit.clone(),
            amount: ctx.reserve,
        },
    )?;
    let ts = state.next_ts();
    let disp = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("disp-{}", meta.attempt_number)),
        ts,
        Command::DispatchAttempt {
            task_id: ctx.task.task_id.clone(),
            attempt_id: meta.att_id.clone(),
            reservation_id: meta.res_id.clone(),
            baseline_commit: ctx.baseline_commit.clone(),
        },
    )?;
    state.current_state = disp.state;

    let wt_dir = ctx
        .sandbox
        .path()
        .join(format!("wt-{}", meta.attempt_number));
    let wt_record = match create_owned_worktree(
        &ctx.opts.repo_dir,
        &wt_dir,
        &meta.branch,
        &ctx.baseline_commit,
        &ctx.run_id,
        &ctx.task.task_id,
        &meta.att_id,
        wall_now_ms(),
    ) {
        Ok(rec) => rec,
        Err(err) => {
            let _ = state.store.complete_leased_task(
                &lease,
                QueueStatus::Failed,
                Some(&err.to_string()),
                wall_now_ms(),
            );
            return Err(RouteRunError::Git(err));
        }
    };
    let wt_guard = WorktreeGuard::new_owned(&ctx.opts.repo_dir, wt_record.clone());
    let attempt_payload = serde_json::json!({
        "repoDir": ctx.opts.repo_dir.display().to_string(),
        "worktreePath": wt_record.worktree_root.display().to_string(),
        "branch": meta.branch,
        "attemptId": meta.att_id,
        "reservationId": meta.res_id,
        "pid": std::process::id(),
        "worktreeInstance": wt_record,
        "worktreeCleanup": serde_json::Value::Null,
    });
    state.store.merge_queue_payload_json(
        &ctx.run_id,
        &ctx.task.task_id,
        &attempt_payload,
        wall_now_ms(),
    )?;
    lease = state
        .store
        .mark_lease_dispatched(&lease, Some(&meta.res_id), wall_now_ms())?;
    Ok((
        lease,
        AttemptWorktree {
            dir: wt_dir,
            guard: wt_guard,
        },
    ))
}

fn invoke_provider(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: &AttemptMeta<'_>,
    lease: &mut LeaseHandle,
) -> Result<ProviderResponse, ProviderError> {
    let req = ProviderRequest {
        request_id: format!("{}-{}", ctx.run_id, meta.att_id),
        idempotency_key: Some(format!("{}:{}", ctx.run_id, meta.dispatch_key)),
        model: meta.model.to_string(),
        messages: vec![ChatMessage {
            role: "user".into(),
            content: ctx.task.prompt.clone(),
        }],
        stream: false,
        max_tokens: None,
        timeout_ms: ctx.opts.timeout_ms.max(50),
        max_cost_tier: "free_pool".into(),
    };
    let invoke_res = ctx
        .provider
        .invoke(&req, &AtomicBool::new(false), &mut |_| {});
    if let Ok(renewed) = state
        .store
        .heartbeat_lease(lease, wall_now_ms(), ctx.lease_ttl_ms)
    {
        *lease = renewed;
    }
    invoke_res
}

fn handle_provider_error(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: AttemptMeta<'_>,
    lease: LeaseHandle,
    wt_guard: WorktreeGuard<'_>,
    err: ProviderError,
) -> Result<AttemptControl, RouteRunError> {
    cleanup_worktree(ctx, state, wt_guard);
    let msg = format!("model `{}` provider error: {err}", meta.model);
    state.errors.push(msg.clone());
    let exec_status = if matches!(err, ProviderError::Timeout) {
        ExecutionStatus::TimedOut
    } else {
        ExecutionStatus::Failed
    };
    let ts = state.next_ts();
    let _ = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("fin-{}", meta.attempt_number)),
        ts,
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: meta.att_id,
            status: exec_status,
            summary: msg.clone(),
        },
    )?;
    let ambiguous = matches!(
        err,
        ProviderError::Timeout | ProviderError::StreamTruncated { .. } | ProviderError::Network(_)
    );
    let (settled, held_unknown) = if ambiguous {
        let ts = state.next_ts();
        let out = state.store.execute_command(
            &ctx.run_id,
            Some(&format!("unk-{}", meta.attempt_number)),
            ts,
            Command::MarkBudgetUnknown {
                reservation_id: meta.res_id,
                reason: msg.clone(),
            },
        )?;
        state.current_state = out.state;
        (None, Some(ctx.reserve))
    } else {
        let ts = state.next_ts();
        let out = state.store.execute_command(
            &ctx.run_id,
            Some(&format!("set-{}", meta.attempt_number)),
            ts,
            Command::SettleBudget {
                reservation_id: meta.res_id,
                actual_amount: 0,
                note: Some(msg.clone()),
            },
        )?;
        state.current_state = out.state;
        (Some(0), None)
    };
    let next_q = next_queue_status(ambiguous, ambiguous, meta.idx, ctx.max_attempts);
    let _ = state
        .store
        .complete_leased_task(&lease, next_q, Some(&msg), wall_now_ms());
    state.attempts.push(RoutedAttemptEntry {
        attempt_number: meta.attempt_number,
        model: meta.model.to_string(),
        dispatch_key: meta.dispatch_key,
        source_kind: ProviderSourceKind::Mock,
        reserved: ctx.reserve,
        settled,
        held_unknown,
        verification_passed: false,
        cost_known: false,
        error: Some(msg),
    });
    Ok(if ambiguous {
        AttemptControl::Break
    } else {
        AttemptControl::Continue
    })
}

fn parse_and_apply_candidate(
    ctx: &RouteRunCtx<'_>,
    meta: &AttemptMeta<'_>,
    resp: &ProviderResponse,
    wt_dir: &Path,
) -> Result<Result<CandidatePayload, BudgetRejectSpec>, RouteRunError> {
    let payload: CandidatePayload = match serde_json::from_str(&resp.text) {
        Ok(p) => p,
        Err(e) => {
            let cost = resolve_attempt_cost(
                CostProvenanceMode::UpstreamUsageOnly,
                &ctx.task.budget_unit,
                &resp.usage,
                None,
                false,
                None,
            );
            return Ok(Err(BudgetRejectSpec {
                source_kind: resp.source_kind,
                cost,
                budget_note: "routed invalid candidate JSON",
                set_key_prefix: "set-parse",
                unk_key_prefix: "unk-parse",
                error_msg: format!("invalid candidate JSON from `{}`: {e}", meta.model),
                continue_if_known: false,
            }));
        }
    };

    if let Err(e) = run_l0_diff_preflight(
        wt_dir,
        &payload.edits.0,
        &ctx.test_ci,
        ctx.allow_ci.as_ref(),
    )
    .and_then(|()| {
        safe_write_worktree_edits(
            wt_dir,
            &payload.edits.0,
            &ctx.test_ci,
            ctx.allow_ci.as_ref(),
        )
    }) {
        return Ok(Err(BudgetRejectSpec {
            source_kind: resp.source_kind,
            cost: resolve_payload_cost(ctx, resp, &payload),
            budget_note: "routed rejected candidate edits",
            set_key_prefix: "set-edit",
            unk_key_prefix: "unk-edit",
            error_msg: e,
            continue_if_known: false,
        }));
    }

    if !is_dirty_tracked(wt_dir)? {
        return Ok(Err(BudgetRejectSpec {
            source_kind: resp.source_kind,
            cost: resolve_payload_cost(ctx, resp, &payload),
            budget_note: "routed no-op candidate edit",
            set_key_prefix: "set-noop",
            unk_key_prefix: "unk-noop",
            error_msg: format!(
                "candidate edits produced no file changes (empty diff) from `{}` on attempt {}",
                meta.model, meta.attempt_number
            ),
            continue_if_known: true,
        }));
    }

    Ok(Ok(payload))
}

fn reject_with_budget(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: AttemptMeta<'_>,
    lease: LeaseHandle,
    wt_guard: WorktreeGuard<'_>,
    spec: BudgetRejectSpec,
) -> Result<AttemptControl, RouteRunError> {
    cleanup_worktree(ctx, state, wt_guard);
    state.errors.push(spec.error_msg.clone());
    let ts = state.next_ts();
    let _ = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("fin-{}", meta.attempt_number)),
        ts,
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: meta.att_id,
            status: ExecutionStatus::Failed,
            summary: spec.error_msg.clone(),
        },
    )?;
    let set_key = format!("{}-{}", spec.set_key_prefix, meta.attempt_number);
    let unk_key = format!("{}-{}", spec.unk_key_prefix, meta.attempt_number);
    let (settled, held_unknown, _) = {
        let ts_ref = &mut state.ts;
        let mut next_ts = || {
            *ts_ref += 100;
            *ts_ref
        };
        finalize_attempt_budget(
            &mut state.store,
            &ctx.run_id,
            &meta.res_id,
            &ctx.task.budget_unit,
            ctx.reserve,
            &spec.cost,
            spec.budget_note,
            &mut next_ts,
            &mut state.errors,
            &mut state.current_state,
            Some(&set_key),
            Some(&unk_key),
        )?
    };
    let stop_after = !spec.continue_if_known || held_unknown.is_some();
    let next_q = next_queue_status(
        stop_after,
        held_unknown.is_some(),
        meta.idx,
        ctx.max_attempts,
    );
    let _ = state
        .store
        .complete_leased_task(&lease, next_q, Some(&spec.error_msg), wall_now_ms());
    state.attempts.push(RoutedAttemptEntry {
        attempt_number: meta.attempt_number,
        model: meta.model.to_string(),
        dispatch_key: meta.dispatch_key,
        source_kind: spec.source_kind,
        reserved: ctx.reserve,
        settled,
        held_unknown,
        verification_passed: false,
        cost_known: spec.cost.is_known(),
        error: Some(spec.error_msg),
    });
    Ok(if stop_after {
        AttemptControl::Break
    } else {
        AttemptControl::Continue
    })
}

fn commit_and_verify_candidate(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: &AttemptMeta<'_>,
    wt: AttemptWorktree<'_>,
    lease: &mut LeaseHandle,
) -> Result<(RunOutcome, bool), RouteRunError> {
    let _ = commit_all(
        &wt.dir,
        &format!("route({}): candidate {}", meta.model, meta.attempt_number),
    )?;
    let ver = ctx
        .task
        .verifier
        .run(&wt.dir, &ctx.task.test_files, &ctx.bench_cfg);
    cleanup_worktree(ctx, state, wt.guard);
    if let Ok(renewed) = state
        .store
        .heartbeat_lease(lease, wall_now_ms(), ctx.lease_ttl_ms)
    {
        *lease = renewed;
    }
    let ver = ver?;
    let ver_passed = ver.infra_error.is_none()
        && ver.passed
        && ver.exit_code == Some(0)
        && ver.tests_run > 0
        && ver.tests_failed == 0;
    Ok((ver, ver_passed))
}

fn record_verified_attempt(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: &AttemptMeta<'_>,
    ver: &RunOutcome,
    ver_passed: bool,
) -> Result<(), RouteRunError> {
    let ts = state.next_ts();
    let _ = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("fin-{}", meta.attempt_number)),
        ts,
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: meta.att_id.clone(),
            status: ExecutionStatus::Succeeded,
            summary: format!("model={} applied", meta.model),
        },
    )?;
    let ts = state.next_ts();
    let _ = state.store.execute_command(
        &ctx.run_id,
        Some(&format!("ver-{}", meta.attempt_number)),
        ts,
        Command::RecordVerification {
            task_id: ctx.task.task_id.clone(),
            attempt_id: meta.att_id.clone(),
            status: if ver_passed {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            exit_code: ver.exit_code,
            tests_run: ver.tests_run,
            tests_failed: ver.tests_failed,
            summary: format!(
                "model={} worktree {}",
                meta.model,
                ctx.task.verifier.label()
            ),
        },
    )?;
    Ok(())
}

fn handle_failed_verification(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: AttemptMeta<'_>,
    lease: LeaseHandle,
    source_kind: ProviderSourceKind,
    resolved_cost: ResolvedCost,
) -> Result<AttemptControl, RouteRunError> {
    let set_key = format!("set-{}", meta.attempt_number);
    let unk_key = format!("unk-{}", meta.attempt_number);
    let note = format!("routed attempt {}", meta.model);
    let (settled, held_unknown, err_opt) = {
        let ts_ref = &mut state.ts;
        let mut next_ts = || {
            *ts_ref += 100;
            *ts_ref
        };
        finalize_attempt_budget(
            &mut state.store,
            &ctx.run_id,
            &meta.res_id,
            &ctx.task.budget_unit,
            ctx.reserve,
            &resolved_cost,
            &note,
            &mut next_ts,
            &mut state.errors,
            &mut state.current_state,
            Some(&set_key),
            Some(&unk_key),
        )?
    };
    let stop_after = held_unknown.is_some();
    let next_q = next_queue_status(stop_after, stop_after, meta.idx, ctx.max_attempts);
    let _ = state
        .store
        .complete_leased_task(&lease, next_q, err_opt.as_deref(), wall_now_ms());
    state.attempts.push(RoutedAttemptEntry {
        attempt_number: meta.attempt_number,
        model: meta.model.to_string(),
        dispatch_key: meta.dispatch_key,
        source_kind,
        reserved: ctx.reserve,
        settled,
        held_unknown,
        verification_passed: false,
        cost_known: resolved_cost.is_known(),
        error: err_opt,
    });
    Ok(if stop_after {
        AttemptControl::Break
    } else {
        AttemptControl::Continue
    })
}

fn finalize_passing_attempt(
    ctx: &RouteRunCtx<'_>,
    state: &mut RouteRunState,
    meta: AttemptMeta<'_>,
    lease: LeaseHandle,
    source_kind: ProviderSourceKind,
    resolved_cost: ResolvedCost,
) -> Result<(), RouteRunError> {
    let settleable_cap = state
        .current_state
        .budgets
        .get(&ctx.task.budget_unit)
        .map_or(0, |b| b.available.saturating_add(ctx.reserve));
    let overrun_reason = match &resolved_cost {
        ResolvedCost::Confirmed { amount, .. } if *amount > settleable_cap => Some(format!(
            "budget overrun in unit {}: reserved={}, actual={amount}, capacity={settleable_cap}",
            ctx.task.budget_unit, ctx.reserve
        )),
        _ => None,
    };
    let is_unknown =
        matches!(resolved_cost, ResolvedCost::Unknown { .. }) || overrun_reason.is_some();

    let merge_ctx = merge_finalize::MergeContext {
        opts: ctx.opts,
        task: &ctx.task,
        baseline_ws: &ctx.baseline_ws,
        baseline_commit: &ctx.baseline_commit,
        run_id: &ctx.run_id,
        artifacts_dir: &ctx.artifacts_dir,
        bench_cfg: &ctx.bench_cfg,
        reserve: ctx.reserve,
    };
    let ts_ref = &mut state.ts;
    let mut next_ts = || {
        *ts_ref += 100;
        *ts_ref
    };
    let mut merge_state = merge_finalize::MergeRunState {
        store: &mut state.store,
        current_state: &mut state.current_state,
        next_ts: &mut next_ts,
        attempts: &mut state.attempts,
        errors: &mut state.errors,
        artifacts: &mut state.artifacts,
        recovery_commands: &mut state.recovery_commands,
        merge_status: &mut state.merge_status,
        merged_commit: &mut state.merged_commit,
        rolled_back: &mut state.rolled_back,
    };
    let attempt_input = merge_finalize::MergeAttemptInput {
        attempt_number: meta.attempt_number,
        model: meta.model,
        dispatch_key: meta.dispatch_key,
        source_kind,
        res_id: meta.res_id,
        att_id: meta.att_id,
        branch: meta.branch,
        lease,
        resolved_cost,
        overrun_reason,
        is_unknown,
    };
    merge_finalize::merge_and_finalize_attempt(&merge_ctx, &mut merge_state, attempt_input)
}
