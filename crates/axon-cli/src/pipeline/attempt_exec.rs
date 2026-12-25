//! Per-attempt execution loop: worktree prep, provider invocation, candidate preflight,
//! worktree verification, failure telemetry, and handoff into merge finalization.

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use axon_bench::RunOutcome;
use axon_core::{Command, ExecutionStatus, VerificationStatus};
use axon_provider::{ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind};
use axon_store::{
    LeaseHandle, QueueStatus, StoredDispatchStart, StoredDispatchVerification, VerificationOutcome,
};

use super::merge_finalize;
use super::settlement_preflight::{
    CandidateCheck, Rejection, ResolvedCost, finalize_attempt_budget, finish_pipeline_dispatch,
    prepare_candidate_with_store, record_failure_signature, record_worktree_cleanup,
    redact_and_record_negative_result, resolve_attempt_cost, verification_failure_signature,
};
use super::types::{CandidatePayload, PipelineAttemptReport, PipelineError, wall_now_ms};
use super::{PipelineCtx, PipelineRunState};
use crate::git_ops::{WorktreeGuard, commit_all, create_owned_worktree};
use crate::verifier::VerificationGate;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AttemptControl {
    Continue,
    Break,
}

struct PreparedAttempt<'a> {
    attempt_num: u32,
    att_id: String,
    res_id: String,
    branch: String,
    wt_dir: PathBuf,
    wt_guard: Option<WorktreeGuard<'a>>,
    lease: LeaseHandle,
}

struct DispatchMeta<'a> {
    req_id: String,
    slot_id: &'a str,
    attempt_t0_ms: u64,
    dispatch_started: bool,
}

struct CandidateRejection {
    message: String,
    kind: Rejection,
    payload: Option<CandidatePayload>,
    edited_files: Vec<String>,
    patch_sha256: Option<String>,
    failure_signature: Option<String>,
}

struct VerifiedOutcome {
    outcome: RunOutcome,
    gate: VerificationGate,
    prior_min_tests: Option<u32>,
    resolved_cost: ResolvedCost,
    source_kind: ProviderSourceKind,
    edited_files: Vec<String>,
    patch_sha256: String,
}

pub(super) fn run_single_attempt<'a>(
    ctx: &'a PipelineCtx<'a>,
    state: &mut PipelineRunState,
    attempt_num: u32,
) -> Result<AttemptControl, PipelineError> {
    let acct = &state.current_state.budgets[&ctx.task.budget_unit];
    if acct.available < ctx.task.reserve_per_attempt {
        state.errors.push(format!(
            "insufficient budget before attempt {attempt_num}: available={}, needed={}",
            acct.available, ctx.task.reserve_per_attempt
        ));
        return Ok(AttemptControl::Break);
    }

    let mut prep = prepare_attempt(ctx, state, attempt_num)?;
    let (meta, invoke_res) = invoke_attempt_provider(ctx, state, &mut prep)?;
    let resp = match invoke_res {
        Ok(r) => r,
        Err(err) => return handle_provider_error(ctx, state, prep, meta, err),
    };

    let (payload, edited_files, patch_sha256) = match prepare_candidate_with_store(
        &resp.text,
        &prep.wt_dir,
        &ctx.test_ci,
        ctx.allow_ci.as_ref(),
        attempt_num,
        &state.failed_patches,
        Some((&state.store, &ctx.baseline_commit)),
    )? {
        CandidateCheck::Ready(payload, paths, patch_sha256) => (payload, paths, patch_sha256),
        CandidateCheck::Rejected {
            message,
            kind,
            payload,
            edited_files,
            patch_sha256,
            failure_signature,
        } => {
            return handle_candidate_rejected(
                ctx,
                state,
                prep,
                meta,
                &resp,
                CandidateRejection {
                    message,
                    kind,
                    payload,
                    edited_files,
                    patch_sha256,
                    failure_signature,
                },
            );
        }
    };

    let verified = commit_and_verify_attempt(
        ctx,
        state,
        &mut prep,
        &payload,
        &resp,
        edited_files,
        patch_sha256,
    )?;
    if !verified.gate.passed {
        return handle_verify_failed(ctx, state, prep, meta, verified);
    }

    finalize_verified_attempt(ctx, state, prep, meta, verified)?;
    Ok(AttemptControl::Break)
}

fn prepare_attempt<'a>(
    ctx: &'a PipelineCtx<'a>,
    state: &mut PipelineRunState,
    attempt_num: u32,
) -> Result<PreparedAttempt<'a>, PipelineError> {
    let res_id = format!("res-{attempt_num}");
    let att_id = format!("att-{attempt_num}");
    let branch = format!("axon/{}/{att_id}", ctx.run_short);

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
            PipelineError::InvalidTaskSpec(format!(
                "scheduler failed to lease task `{}` for attempt {attempt_num}",
                ctx.task.task_id
            ))
        })?;

    let _ = state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("reserve-{attempt_num}")).as_deref(),
        Command::ReserveBudget {
            reservation_id: res_id.clone(),
            task_id: ctx.task.task_id.clone(),
            unit: ctx.task.budget_unit.clone(),
            amount: ctx.task.reserve_per_attempt,
        },
    )?;
    let dispatch_out = state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("dispatch-{attempt_num}")).as_deref(),
        Command::DispatchAttempt {
            task_id: ctx.task.task_id.clone(),
            attempt_id: att_id.clone(),
            reservation_id: res_id.clone(),
            baseline_commit: ctx.baseline_commit.clone(),
        },
    )?;
    state.current_state = dispatch_out.state;

    let wt_dir = state.sandbox.path().join(format!("wt-{attempt_num}"));
    state.last_worktree = wt_dir.display().to_string();
    let wt_record = match create_owned_worktree(
        &ctx.opts.repo_dir,
        &wt_dir,
        &branch,
        &ctx.baseline_commit,
        &ctx.run_id,
        &ctx.task.task_id,
        &att_id,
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
            return Err(PipelineError::Git(err));
        }
    };
    let wt_guard = WorktreeGuard::new_owned(&ctx.opts.repo_dir, wt_record.clone());
    let attempt_payload = serde_json::json!({
        "repoDir": ctx.opts.repo_dir.display().to_string(),
        "worktreePath": wt_record.worktree_root.display().to_string(),
        "branch": branch,
        "attemptId": att_id,
        "reservationId": res_id,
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
        .mark_lease_dispatched(&lease, Some(&res_id), wall_now_ms())?;

    Ok(PreparedAttempt {
        attempt_num,
        att_id,
        res_id,
        branch,
        wt_dir,
        wt_guard: Some(wt_guard),
        lease,
    })
}

fn invoke_attempt_provider<'a>(
    ctx: &'a PipelineCtx<'a>,
    state: &mut PipelineRunState,
    prep: &mut PreparedAttempt<'a>,
) -> Result<(DispatchMeta<'a>, Result<ProviderResponse, ProviderError>), PipelineError> {
    let req_id = format!("{}-{}", ctx.run_id, prep.att_id);
    let slot_id = ctx.provider_box.name();
    let attempt_t0_ms = wall_now_ms();
    let mut dispatch_started = false;
    let cancel = AtomicBool::new(false);
    let req = ProviderRequest {
        request_id: req_id.clone(),
        idempotency_key: ctx.idem_key(&format!("provider-{}", prep.attempt_num)),
        model: ctx.task.model.clone(),
        messages: vec![axon_provider::ChatMessage {
            role: "user".into(),
            content: ctx.task.prompt.clone(),
        }],
        stream: false,
        max_tokens: None,
        timeout_ms: ctx.opts.timeout_ms.max(50),
        max_cost_tier: "free_pool".into(),
    };

    if !state.store.has_dispatch_request(&req_id)? {
        state.store.record_dispatch_start(&StoredDispatchStart {
            request_id: &req_id,
            backend_kind: "pipeline_provider",
            slot_id,
            family: "offline",
            model: &ctx.task.model,
            cost_tier: "free_pool",
            created_at_ms: attempt_t0_ms,
            run_id: Some(&ctx.run_id),
            logical_task_id: Some(&ctx.task.task_id),
            task_id: Some(&ctx.task.task_id),
            attempt_id: Some(&prep.att_id),
            reservation_id: Some(&prep.res_id),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
            task_profile_key: Some(ctx.task_profile_key),
        })?;
        dispatch_started = true;
    }

    let invoke_res = ctx.provider_box.invoke(&req, &cancel, &mut |_| {});
    if let Ok(renewed) = state
        .store
        .heartbeat_lease(&prep.lease, wall_now_ms(), ctx.lease_ttl_ms)
    {
        prep.lease = renewed;
    }

    Ok((
        DispatchMeta {
            req_id,
            slot_id,
            attempt_t0_ms,
            dispatch_started,
        },
        invoke_res,
    ))
}

fn handle_provider_error(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
    mut prep: PreparedAttempt<'_>,
    meta: DispatchMeta<'_>,
    err: ProviderError,
) -> Result<AttemptControl, PipelineError> {
    if let Some(wt_guard) = prep.wt_guard.take() {
        record_worktree_cleanup(wt_guard, &mut state.store, &ctx.run_id, &ctx.task.task_id);
    }
    let msg = format!("provider error on attempt {}: {err}", prep.attempt_num);
    state.errors.push(msg.clone());
    let exec_status = if matches!(err, ProviderError::Timeout) {
        ExecutionStatus::TimedOut
    } else {
        ExecutionStatus::Failed
    };
    let _ = state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("finish-{}", prep.attempt_num))
            .as_deref(),
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: prep.att_id.clone(),
            status: exec_status,
            summary: msg.clone(),
        },
    )?;
    let ambiguous = matches!(
        err,
        ProviderError::Timeout | ProviderError::StreamTruncated { .. } | ProviderError::Network(_)
    );
    let (settled, held_unknown) = if ambiguous {
        let out = state.exec_cmd(
            &ctx.run_id,
            ctx.idem_key(&format!("unknown-{}", prep.attempt_num))
                .as_deref(),
            Command::MarkBudgetUnknown {
                reservation_id: prep.res_id.clone(),
                reason: msg.clone(),
            },
        )?;
        state.current_state = out.state;
        (None, Some(ctx.task.reserve_per_attempt))
    } else {
        let out = state.exec_cmd(
            &ctx.run_id,
            ctx.idem_key(&format!("settle-err-{}", prep.attempt_num))
                .as_deref(),
            Command::SettleBudget {
                reservation_id: prep.res_id.clone(),
                actual_amount: 0,
                note: Some(msg.clone()),
            },
        )?;
        state.current_state = out.state;
        (Some(0), None)
    };
    let err_reason = if matches!(err, ProviderError::Timeout) {
        "timeout"
    } else {
        "provider_error"
    };
    finish_pipeline_dispatch(
        &state.store,
        &meta.req_id,
        meta.dispatch_started,
        err_reason,
        settled,
        &ctx.task.budget_unit,
        meta.attempt_t0_ms,
        Some(err_reason),
        Some("transient"),
        Some(err_reason),
        0,
    )?;
    let next_q = if ambiguous {
        QueueStatus::ReconciliationPending
    } else if prep.attempt_num < ctx.task.max_attempts {
        QueueStatus::Queued
    } else {
        QueueStatus::Failed
    };
    let _ = state
        .store
        .complete_leased_task(&prep.lease, next_q, Some(&msg), wall_now_ms());
    state.attempt_reports.push(PipelineAttemptReport {
        attempt_id: prep.att_id,
        attempt_number: prep.attempt_num,
        branch: prep.branch,
        source_kind: ctx.source_kind,
        reserved: ctx.task.reserve_per_attempt,
        settled,
        held_unknown,
        edited_files: Vec::new(),
        execution_status: exec_status,
        verification_status: VerificationStatus::NotRun,
        verification: None,
        error: Some(msg),
    });
    Ok(if ambiguous {
        AttemptControl::Break
    } else {
        AttemptControl::Continue
    })
}

fn handle_candidate_rejected(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
    mut prep: PreparedAttempt<'_>,
    meta: DispatchMeta<'_>,
    resp: &ProviderResponse,
    mut rej: CandidateRejection,
) -> Result<AttemptControl, PipelineError> {
    if let Some(wt_guard) = prep.wt_guard.take() {
        record_worktree_cleanup(wt_guard, &mut state.store, &ctx.run_id, &ctx.task.task_id);
    }
    let mut early_stopped = false;
    if matches!(rej.kind, Rejection::PreflightRetryable)
        && let (Some(sha), Some(sig)) = (rej.patch_sha256.as_ref(), rej.failure_signature.as_ref())
    {
        state.failed_patches.insert(sha.clone(), sig.clone());
    }
    if matches!(
        rej.kind,
        Rejection::DuplicateFailedPatch | Rejection::PreflightRetryable
    ) && let Some(sig) = rej.failure_signature.as_deref()
    {
        early_stopped = record_failure_signature(
            sig,
            &mut state.last_failure_signature,
            &mut state.consecutive_same_signature,
        );
    }
    if early_stopped && prep.attempt_num < ctx.task.max_attempts {
        rej.message.push_str(&format!(
            "; early-stopped after {} consecutive identical failures [early_stop_same_signature]",
            state.consecutive_same_signature
        ));
    }
    state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("finish-{}", prep.attempt_num))
            .as_deref(),
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: prep.att_id.clone(),
            status: ExecutionStatus::Failed,
            summary: rej.message.clone(),
        },
    )?;
    let cost = resolve_attempt_cost(
        ctx.cost_mode,
        &ctx.task.budget_unit,
        &resp.usage,
        rej.payload.as_ref().and_then(|p| p.actual_cost),
        rej.payload.as_ref().is_some_and(|p| p.mark_unknown),
        rej.payload
            .as_ref()
            .and_then(|p| p.unknown_reason.as_deref()),
    );
    let (key, note) = match rej.kind {
        Rejection::Malformed => ("parse-err", "invalid candidate payload JSON"),
        Rejection::Forbidden => ("edit-err", "rejected candidate edits"),
        Rejection::NoChange => ("noop", "no-op candidate edit"),
        Rejection::PreflightRetryable => ("l0-err", "L0 preflight rejected candidate"),
        Rejection::DuplicateFailedPatch => {
            ("dup-patch", "duplicate failed patch rejected before L1")
        }
    };
    let mut next_ts = || {
        state.ts += 100;
        state.ts
    };
    let (settled, held_unknown, _) = finalize_attempt_budget(
        &mut state.store,
        &ctx.run_id,
        &prep.res_id,
        &ctx.task.budget_unit,
        ctx.task.reserve_per_attempt,
        &cost,
        note,
        &mut next_ts,
        &mut state.errors,
        &mut state.current_state,
        ctx.idem_key(&format!("settle-{key}-{}", prep.attempt_num))
            .as_deref(),
        ctx.idem_key(&format!("unknown-{key}-{}", prep.attempt_num))
            .as_deref(),
    )?;
    record_rejection_telemetry(ctx, state, &meta, &rej, settled)?;
    let queue = rej.kind.queue_status(
        held_unknown,
        prep.attempt_num,
        ctx.task.max_attempts,
        early_stopped,
    );
    if queue != QueueStatus::Queued {
        state.errors.push(rej.message.clone());
    }
    let _ = state
        .store
        .complete_leased_task(&prep.lease, queue, Some(&rej.message), wall_now_ms());
    state.attempt_reports.push(PipelineAttemptReport {
        attempt_id: prep.att_id,
        attempt_number: prep.attempt_num,
        branch: prep.branch,
        source_kind: resp.source_kind,
        reserved: ctx.task.reserve_per_attempt,
        settled,
        held_unknown,
        edited_files: rej.edited_files,
        execution_status: ExecutionStatus::Failed,
        verification_status: VerificationStatus::NotRun,
        verification: None,
        error: Some(rej.message),
    });
    if queue == QueueStatus::Queued {
        let ts = state.next_ts();
        state.store.save_checkpoint(&ctx.run_id, ts)?;
        return Ok(AttemptControl::Continue);
    }
    Ok(AttemptControl::Break)
}

fn record_rejection_telemetry(
    ctx: &PipelineCtx<'_>,
    state: &PipelineRunState,
    meta: &DispatchMeta<'_>,
    rej: &CandidateRejection,
    settled: Option<u64>,
) -> Result<(), PipelineError> {
    let is_dup = matches!(rej.kind, Rejection::DuplicateFailedPatch);
    let is_reward_tamper = rej.message.contains("reward_tamper");
    let is_l0 = matches!(rej.kind, Rejection::PreflightRetryable)
        || rej.message.contains("L0 preflight rejected");
    let fail_reason = if is_dup {
        "duplicate_failed_patch"
    } else if is_reward_tamper {
        "reward_tamper"
    } else if is_l0 {
        "l0_rejected"
    } else {
        "candidate_rejected"
    };
    let derived_sig = rej
        .failure_signature
        .clone()
        .unwrap_or_else(|| match rej.kind {
            Rejection::Malformed => "l0:malformed".to_string(),
            Rejection::Forbidden if is_reward_tamper => "l0:reward_tamper".to_string(),
            Rejection::Forbidden => "l0:forbidden".to_string(),
            Rejection::NoChange => "l0:noop".to_string(),
            Rejection::PreflightRetryable => "l0:preflight".to_string(),
            Rejection::DuplicateFailedPatch => "l0:dup_patch".to_string(),
        });
    finish_pipeline_dispatch(
        &state.store,
        &meta.req_id,
        meta.dispatch_started,
        "failed",
        settled,
        &ctx.task.budget_unit,
        meta.attempt_t0_ms,
        Some(fail_reason),
        Some("capability"),
        Some(fail_reason),
        0,
    )?;
    if meta.dispatch_started {
        let v_outcome = if is_reward_tamper {
            VerificationOutcome::RewardTamper
        } else {
            VerificationOutcome::VerifyFailed
        };
        state.store.record_dispatch_verification(
            &meta.req_id,
            &StoredDispatchVerification {
                outcome: v_outcome,
                failure_signature: Some(&derived_sig),
                tests_run: None,
                baseline_tests_run: state.expected_min_tests,
                verify_ms: Some(0),
            },
        )?;
    }
    if !is_dup
        && matches!(
            rej.kind,
            Rejection::PreflightRetryable | Rejection::Forbidden
        )
        && let Some(sha) = rej.patch_sha256.as_deref()
    {
        let neg_stage = if is_reward_tamper {
            "l0_reward_tamper"
        } else {
            "l0_preflight"
        };
        let neg_class = if is_reward_tamper {
            "reward_tamper"
        } else {
            "capability"
        };
        redact_and_record_negative_result(
            &state.store,
            Some(&ctx.run_id),
            Some(&ctx.task.task_id),
            &ctx.baseline_commit,
            sha,
            neg_stage,
            neg_class,
            &derived_sig,
            &rej.message,
            Some(meta.slot_id),
            wall_now_ms(),
        )?;
    }
    Ok(())
}

fn commit_and_verify_attempt(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
    prep: &mut PreparedAttempt<'_>,
    payload: &CandidatePayload,
    resp: &ProviderResponse,
    edited_files: Vec<String>,
    patch_sha256: String,
) -> Result<VerifiedOutcome, PipelineError> {
    let _ = commit_all(
        &prep.wt_dir,
        payload
            .summary
            .as_deref()
            .unwrap_or("axon run candidate commit"),
    )?;
    let verify_res = ctx
        .task
        .verifier
        .run(&prep.wt_dir, &ctx.task.test_files, &ctx.bench_cfg);
    if let Some(wt_guard) = prep.wt_guard.take() {
        record_worktree_cleanup(wt_guard, &mut state.store, &ctx.run_id, &ctx.task.task_id);
    }
    if let Ok(renewed) = state
        .store
        .heartbeat_lease(&prep.lease, wall_now_ms(), ctx.lease_ttl_ms)
    {
        prep.lease = renewed;
    }
    let mut outcome = verify_res?;
    let prior_min_tests = state.expected_min_tests;
    let gate = ctx
        .task
        .verifier
        .evaluate_outcome("worktree", &outcome, state.expected_min_tests);
    if outcome.infra_error.is_none() && outcome.tests_run > 0 {
        state.expected_min_tests =
            Some(state.expected_min_tests.unwrap_or(0).max(outcome.tests_run));
    }
    if gate.test_count_regression {
        outcome.passed = false;
    }
    state.last_verification = Some(outcome.clone());

    let resolved_cost = resolve_attempt_cost(
        ctx.cost_mode,
        &ctx.task.budget_unit,
        &resp.usage,
        payload.actual_cost,
        payload.mark_unknown,
        payload.unknown_reason.as_deref(),
    );

    let _ = state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("finish-{}", prep.attempt_num))
            .as_deref(),
        Command::FinishExecution {
            task_id: ctx.task.task_id.clone(),
            attempt_id: prep.att_id.clone(),
            status: ExecutionStatus::Succeeded,
            summary: payload
                .summary
                .clone()
                .unwrap_or_else(|| "candidate applied in isolated worktree".into()),
        },
    )?;

    let _ = state.exec_cmd(
        &ctx.run_id,
        ctx.idem_key(&format!("verify-{}", prep.attempt_num))
            .as_deref(),
        Command::RecordVerification {
            task_id: ctx.task.task_id.clone(),
            attempt_id: prep.att_id.clone(),
            status: if gate.passed {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            exit_code: outcome.exit_code,
            tests_run: outcome.tests_run,
            tests_failed: outcome.tests_failed,
            summary: ctx
                .task
                .verifier
                .summary_with_gate("worktree", &gate, &outcome),
        },
    )?;

    Ok(VerifiedOutcome {
        outcome,
        gate,
        prior_min_tests,
        resolved_cost,
        source_kind: resp.source_kind,
        edited_files,
        patch_sha256,
    })
}

fn handle_verify_failed(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
    prep: PreparedAttempt<'_>,
    meta: DispatchMeta<'_>,
    verified: VerifiedOutcome,
) -> Result<AttemptControl, PipelineError> {
    let sig = verification_failure_signature(&verified.outcome, &verified.gate);
    state
        .failed_patches
        .insert(verified.patch_sha256.clone(), sig.clone());
    let early_stopped = record_failure_signature(
        &sig,
        &mut state.last_failure_signature,
        &mut state.consecutive_same_signature,
    );
    let mut next_ts = || {
        state.ts += 100;
        state.ts
    };
    let (settled, held_unknown, err_opt) = finalize_attempt_budget(
        &mut state.store,
        &ctx.run_id,
        &prep.res_id,
        &ctx.task.budget_unit,
        ctx.task.reserve_per_attempt,
        &verified.resolved_cost,
        "attempt logical units",
        &mut next_ts,
        &mut state.errors,
        &mut state.current_state,
        ctx.idem_key(&format!("settle-{}", prep.attempt_num))
            .as_deref(),
        ctx.idem_key(&format!("unknown-{}", prep.attempt_num))
            .as_deref(),
    )?;
    record_verify_failure_telemetry(ctx, state, &meta, &verified, &sig, settled)?;
    let mut attempt_err = err_opt;
    if verified.gate.test_count_regression && attempt_err.is_none() {
        attempt_err = verified.gate.diagnostic.clone();
    }
    if early_stopped && prep.attempt_num < ctx.task.max_attempts {
        let stop_msg = format!(
            "early-stopped after {} consecutive identical failures [early_stop_same_signature]: {sig}",
            state.consecutive_same_signature
        );
        state.errors.push(stop_msg.clone());
        attempt_err = Some(match attempt_err {
            Some(prev) => format!("{prev}; {stop_msg}"),
            None => stop_msg,
        });
    }
    let stop_after = held_unknown.is_some() || early_stopped;
    let next_q = if held_unknown.is_some() {
        QueueStatus::ReconciliationPending
    } else if !early_stopped && prep.attempt_num < ctx.task.max_attempts {
        QueueStatus::Queued
    } else {
        QueueStatus::Failed
    };
    let _ = state.store.complete_leased_task(
        &prep.lease,
        next_q,
        attempt_err.as_deref(),
        wall_now_ms(),
    );
    state.attempt_reports.push(PipelineAttemptReport {
        attempt_id: prep.att_id,
        attempt_number: prep.attempt_num,
        branch: prep.branch,
        source_kind: verified.source_kind,
        reserved: ctx.task.reserve_per_attempt,
        settled,
        held_unknown,
        edited_files: verified.edited_files,
        execution_status: ExecutionStatus::Succeeded,
        verification_status: VerificationStatus::Failed,
        verification: Some(verified.outcome),
        error: attempt_err,
    });
    if stop_after {
        return Ok(AttemptControl::Break);
    }
    if prep.attempt_num < ctx.task.max_attempts {
        let ts = state.next_ts();
        let _ = state.store.save_checkpoint(&ctx.run_id, ts)?;
    }
    Ok(AttemptControl::Continue)
}

fn record_verify_failure_telemetry(
    ctx: &PipelineCtx<'_>,
    state: &PipelineRunState,
    meta: &DispatchMeta<'_>,
    verified: &VerifiedOutcome,
    sig: &str,
    settled: Option<u64>,
) -> Result<(), PipelineError> {
    let fail_reason = if verified.gate.test_count_regression {
        "reward_tamper"
    } else {
        "verify_failed"
    };
    finish_pipeline_dispatch(
        &state.store,
        &meta.req_id,
        meta.dispatch_started,
        "completed",
        settled,
        &ctx.task.budget_unit,
        meta.attempt_t0_ms,
        Some(fail_reason),
        Some("capability"),
        Some(fail_reason),
        verified.outcome.duration_ms,
    )?;
    if meta.dispatch_started {
        let v_outcome = if verified.gate.test_count_regression {
            VerificationOutcome::RewardTamper
        } else {
            VerificationOutcome::VerifyFailed
        };
        state.store.record_dispatch_verification(
            &meta.req_id,
            &StoredDispatchVerification {
                outcome: v_outcome,
                failure_signature: Some(sig),
                tests_run: Some(verified.outcome.tests_run),
                baseline_tests_run: verified.prior_min_tests,
                verify_ms: Some(verified.outcome.duration_ms),
            },
        )?;
    }
    let neg_stage = if verified.gate.test_count_regression {
        "l1_reward_tamper"
    } else {
        "l1_verify"
    };
    let neg_summary = verified.gate.diagnostic.clone().unwrap_or_else(|| {
        ctx.task
            .verifier
            .summary_with_gate("worktree", &verified.gate, &verified.outcome)
    });
    redact_and_record_negative_result(
        &state.store,
        Some(&ctx.run_id),
        Some(&ctx.task.task_id),
        &ctx.baseline_commit,
        &verified.patch_sha256,
        neg_stage,
        if verified.gate.test_count_regression {
            "reward_tamper"
        } else {
            "capability"
        },
        sig,
        &neg_summary,
        Some(meta.slot_id),
        wall_now_ms(),
    )?;
    Ok(())
}

fn finalize_verified_attempt(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
    prep: PreparedAttempt<'_>,
    meta: DispatchMeta<'_>,
    verified: VerifiedOutcome,
) -> Result<(), PipelineError> {
    let decision = verified.resolved_cost.pre_merge(
        ctx.task.reserve_per_attempt,
        state.current_state.budgets.get(&ctx.task.budget_unit),
    );
    let mut next_ts = || {
        state.ts += 100;
        state.ts
    };
    merge_finalize::merge_and_finalize_attempt(
        &merge_finalize::MergeRunCtx {
            opts: ctx.opts,
            task: &ctx.task,
            bench_cfg: &ctx.bench_cfg,
            baseline_ws: &ctx.baseline_ws,
            baseline_commit: &ctx.baseline_commit,
            run_id: &ctx.run_id,
            artifacts_dir: &ctx.artifacts_dir,
            pre_merge_hook: ctx.pre_merge_hook,
        },
        &mut merge_finalize::MergeRunState {
            store: &mut state.store,
            next_ts: &mut next_ts,
            current_state: &mut state.current_state,
            errors: &mut state.errors,
            artifacts: &mut state.artifacts,
            merge_report: &mut state.merge_report,
            post_merge_verify: &mut state.post_merge_verify,
            attempt_reports: &mut state.attempt_reports,
        },
        merge_finalize::VerifiedAttemptCtx {
            attempt_num: prep.attempt_num,
            att_id: prep.att_id,
            res_id: prep.res_id,
            branch: prep.branch,
            req_id: meta.req_id,
            slot_id: meta.slot_id,
            attempt_t0_ms: meta.attempt_t0_ms,
            dispatch_started: meta.dispatch_started,
            source_kind: verified.source_kind,
            edited_files: verified.edited_files,
            patch_sha256: verified.patch_sha256,
            outcome: verified.outcome,
            prior_min_tests: verified.prior_min_tests,
            expected_min_tests: state.expected_min_tests,
            lease: prep.lease,
        },
        decision,
    )
}
