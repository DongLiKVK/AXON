use crate::dag::SwarmError;
use crate::dispatch_policy::{
    WaveAdmission, WaveCostDecision, decide_wave_admission, order_settlement_indices,
    plan_partial_reservation_rollback,
};
use crate::worktree::{WorkspaceIdentity, preserve_patch};
use axon_core::{Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use tempfile::TempDir;

use super::super::{PreparedWorker, ReservedWave, WorkerSpec, outcome_passed};
use super::dag_merge;
use super::{
    DagRunCtx, DagRunState, DagWorkerOutcome, DagWorkerStatus, WaveReport,
    record_unscheduled_failure,
};

pub(super) enum WaveControlFlow {
    EmptyReady,
    EarlySkipped,
    Completed,
}

pub(super) struct WaveContext<'a> {
    pub(super) wave_idx: usize,
    pub(super) wave_start_head: String,
    pub(super) wave_start_ws: WorkspaceIdentity,
    pub(super) ready: Vec<&'a WorkerSpec>,
}

pub(super) struct WaveMergeState {
    pub(super) applied: Vec<(usize, String, String)>,
    pub(super) applied_owned: BTreeSet<String>,
    pub(super) last_wave_commit: String,
    pub(super) expected_wave_ws: WorkspaceIdentity,
    pub(super) wave_had_failure: bool,
    pub(super) wave_outcomes: Vec<DagWorkerOutcome>,
}

pub(super) fn execute_wave(
    wave_idx: usize,
    task_ids: &[String],
    worker_by_id: &BTreeMap<&str, &WorkerSpec>,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<WaveControlFlow, SwarmError> {
    let wave_start_head = state.current_head.clone();
    let wave_start_ws = state.current_ws.clone();
    let (ready, mut wave_outcomes) =
        partition_wave_workers(wave_idx, task_ids, worker_by_id, state);

    if ready.is_empty() {
        push_skipped_wave_report(wave_idx, task_ids, wave_start_head, wave_outcomes, state);
        return Ok(WaveControlFlow::EmptyReady);
    }

    if !check_wave_admission(wave_idx, &ready, ctx, state, &mut wave_outcomes) {
        push_skipped_wave_report(wave_idx, task_ids, wave_start_head, wave_outcomes, state);
        return Ok(WaveControlFlow::EarlySkipped);
    }

    if !reserve_wave_budgets(wave_idx, &ready, ctx, state, &mut wave_outcomes) {
        push_skipped_wave_report(wave_idx, task_ids, wave_start_head, wave_outcomes, state);
        return Ok(WaveControlFlow::EarlySkipped);
    }

    let wctx = WaveContext {
        wave_idx,
        wave_start_head: wave_start_head.clone(),
        wave_start_ws: wave_start_ws.clone(),
        ready,
    };
    let wt_parent = TempDir::new()?;
    let (mut prepared, cost) = dispatch_wave_workers(&wctx, wt_parent.path(), ctx, state)?;

    if cost.is_overrun() {
        handle_wave_overrun(&wctx, &prepared, &cost, ctx, state, &mut wave_outcomes)?;
        let cp_ts = state.next_ts();
        state.store.save_checkpoint(&state.run_id, cp_ts)?;
        push_skipped_wave_report(wave_idx, task_ids, wave_start_head, wave_outcomes, state);
        return Ok(WaveControlFlow::EarlySkipped);
    }

    sort_prepared_by_integration_order(&mut prepared, &wctx, &state.integration_order);

    let mut mstate = WaveMergeState {
        applied: Vec::new(),
        applied_owned: BTreeSet::new(),
        last_wave_commit: wave_start_head.clone(),
        expected_wave_ws: wave_start_ws,
        wave_had_failure: false,
        wave_outcomes,
    };

    for p in &prepared {
        if skip_if_integration_dep_failed(p, &wctx, &mut mstate, ctx, state)? {
            continue;
        }
        if !record_prepared_worker(p, &wctx, &mut mstate, ctx, state)? {
            continue;
        }
        dag_merge::merge_verified_worker(p, &wctx, &mut mstate, ctx, state)?;
    }

    let (wave_pm_passed, wave_rolled_back) =
        dag_merge::verify_and_finalize_wave(&wctx, &mut mstate, ctx, state)?;

    let cp_ts = state.next_ts();
    state.store.save_checkpoint(&state.run_id, cp_ts)?;
    state.wave_reports.push(WaveReport {
        wave_index: wave_idx,
        task_ids: task_ids.to_vec(),
        wave_start_head,
        wave_end_head: state.current_head.clone(),
        post_merge_passed: wave_pm_passed,
        rolled_back: wave_rolled_back,
        workers: mstate.wave_outcomes,
    });
    Ok(WaveControlFlow::Completed)
}

fn push_skipped_wave_report(
    wave_idx: usize,
    task_ids: &[String],
    wave_start_head: String,
    workers: Vec<DagWorkerOutcome>,
    state: &mut DagRunState,
) {
    state.wave_reports.push(WaveReport {
        wave_index: wave_idx,
        task_ids: task_ids.to_vec(),
        wave_start_head,
        wave_end_head: state.current_head.clone(),
        post_merge_passed: None,
        rolled_back: false,
        workers,
    });
}

fn partition_wave_workers<'a>(
    wave_idx: usize,
    task_ids: &[String],
    worker_by_id: &BTreeMap<&str, &'a WorkerSpec>,
    state: &mut DagRunState,
) -> (Vec<&'a WorkerSpec>, Vec<DagWorkerOutcome>) {
    let mut ready = Vec::new();
    let mut wave_outcomes = Vec::new();
    for tid in task_ids {
        let w = worker_by_id[tid.as_str()];
        let blocked_by: Vec<&String> = w
            .task
            .depends_on
            .iter()
            .filter(|d| state.failed_or_blocked_ids.contains(*d))
            .collect();
        if !blocked_by.is_empty() {
            state.any_problem = true;
            state.failed_or_blocked_ids.insert(tid.clone());
            wave_outcomes.push(DagWorkerOutcome {
                task_id: tid.clone(),
                wave_index: wave_idx,
                status: DagWorkerStatus::SkippedUpstreamFailed,
                owned_files: w.task.owned_files.iter().cloned().collect(),
                delivery_status: DeliveryStatus::Blocked,
                merge_status: MergeStatus::NotApplicable,
                patch_path: None,
                diagnostic: Some(format!("blocked by upstream failure: {blocked_by:?}")),
                settled: 0,
            });
        } else {
            ready.push(w);
        }
    }
    (ready, wave_outcomes)
}

fn check_wave_admission(
    wave_idx: usize,
    ready: &[&WorkerSpec],
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
    wave_outcomes: &mut Vec<DagWorkerOutcome>,
) -> bool {
    // Gate total wave reserve up front so partial reservations never strand running tasks.
    let reserves: Vec<u64> = ready.iter().map(|w| w.task.reserve_amount).collect();
    let avail_before = state.available_budget(ctx.budget_unit);
    if let WaveAdmission::Rejected {
        required,
        available,
    } = decide_wave_admission(&reserves, avail_before)
    {
        state.any_problem = true;
        let diag = format!(
            "insufficient wave budget before dispatch: required={required:?}, available={available}"
        );
        state.push_replay_recovery(ctx.db_path);
        record_unscheduled_failure(
            ready,
            wave_idx,
            &diag,
            &mut state.failed_or_blocked_ids,
            wave_outcomes,
        );
        return false;
    }
    true
}

fn reserve_wave_budgets(
    wave_idx: usize,
    ready: &[&WorkerSpec],
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
    wave_outcomes: &mut Vec<DagWorkerOutcome>,
) -> bool {
    // Reserve all ready workers first; release already-reserved holds if any reservation fails.
    let mut reserved_ids: Vec<String> = Vec::with_capacity(ready.len());
    let mut reserve_err: Option<String> = None;
    for w in ready {
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        let cmd = Command::ReserveBudget {
            reservation_id: res_id.clone(),
            task_id: tid.clone(),
            unit: ctx.budget_unit.to_string(),
            amount: w.task.reserve_amount,
        };
        match state.exec_cmd(Some(&format!("res-{tid}")), cmd) {
            Ok(()) => reserved_ids.push(res_id),
            Err(err) => {
                reserve_err = Some(err.to_string());
                for prev_res in plan_partial_reservation_rollback(&reserved_ids) {
                    let rel_key = format!("rel-{prev_res}");
                    state.try_exec_cmd(
                        Some(&rel_key),
                        Command::ReleaseBudget {
                            reservation_id: prev_res,
                            reason: "wave reservation aborted; compensating hold".into(),
                        },
                    );
                }
                break;
            }
        }
    }
    if let Some(diag) = reserve_err {
        state.any_problem = true;
        record_unscheduled_failure(
            ready,
            wave_idx,
            &diag,
            &mut state.failed_or_blocked_ids,
            wave_outcomes,
        );
        return false;
    }
    true
}

fn dispatch_wave_workers(
    wctx: &WaveContext<'_>,
    wt_parent: &Path,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(Vec<PreparedWorker>, WaveCostDecision), SwarmError> {
    let wave = ReservedWave {
        workers: &wctx.ready,
        run_id: &state.run_id,
        baseline: &wctx.wave_start_head,
        index: Some(wctx.wave_idx),
    };
    let ts = &mut state.ts;
    let mut next_ts = || {
        *ts += 50;
        *ts
    };
    let prepared = wave.prepare_and_dispatch(
        ctx.repo_dir,
        wt_parent,
        ctx.patch_dir,
        &mut state.store,
        &mut state.current_state,
        ctx.budget_unit,
        &mut next_ts,
        ctx.control,
        &ctx.cfg,
    )?;
    let available = state.available_budget(ctx.budget_unit);
    let cost = wave.cost(available);
    Ok((prepared, cost))
}

fn handle_wave_overrun(
    wctx: &WaveContext<'_>,
    prepared: &[PreparedWorker],
    cost: &WaveCostDecision,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
    wave_outcomes: &mut Vec<DagWorkerOutcome>,
) -> Result<(), SwarmError> {
    let wave_idx = wctx.wave_idx;
    let wave_actual_sum = cost.actual;
    let wave_capacity = cost.capacity;
    state.any_problem = true;

    for p in prepared {
        let w = wctx.ready[p.idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let patch_path = ctx
            .patch_dir
            .join(format!("w{wave_idx}-{tid}-overrun.patch"));
        let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, &p.branch, &patch_path);
        let diag_path = ctx
            .patch_dir
            .join(format!("w{wave_idx}-{tid}-overrun.diag.txt"));
        let _ = fs::write(
            &diag_path,
            format!(
                "wave={wave_idx} task={tid} overrun before merge: actual_sum={wave_actual_sum:?}, capacity={wave_capacity:?}, worker_actual={}\n",
                w.actual_cost
            ),
        );
        state.artifacts.push(patch_path.display().to_string());
        state.artifacts.push(diag_path.display().to_string());

        let exec_status = if p.candidate_err.is_some() {
            ExecutionStatus::Failed
        } else {
            ExecutionStatus::Succeeded
        };
        state.exec_cmd(
            Some(&format!("fin-{tid}")),
            Command::FinishExecution {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: exec_status,
                summary: p
                    .candidate_err
                    .clone()
                    .unwrap_or_else(|| "wave aborted before merge due to budget overrun".into()),
            },
        )?;
        if exec_status == ExecutionStatus::Succeeded {
            let pre_ok = outcome_passed(&p.verify_outcome);
            state.exec_cmd(
                Some(&format!("ver-{tid}")),
                Command::RecordVerification {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: if pre_ok {
                        VerificationStatus::Passed
                    } else {
                        VerificationStatus::Failed
                    },
                    exit_code: p.verify_outcome.exit_code,
                    tests_run: p.verify_outcome.tests_run,
                    tests_failed: p.verify_outcome.tests_failed,
                    summary: "dag worktree node --test (not merged due to wave overrun)".into(),
                },
            )?;
        }
    }

    settle_overrun_workers(wctx, prepared, ctx, state, wave_outcomes)
}

fn settle_overrun_workers(
    wctx: &WaveContext<'_>,
    prepared: &[PreparedWorker],
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
    wave_outcomes: &mut Vec<DagWorkerOutcome>,
) -> Result<(), SwarmError> {
    let wave_idx = wctx.wave_idx;
    // Settle refunding/affordable workers first so surplus returns to available.
    let settle_indices = order_settlement_indices(prepared, |p| {
        let w = wctx.ready[p.idx];
        (w.actual_cost, w.task.reserve_amount)
    });
    for pos in settle_indices {
        let p = &prepared[pos];
        let w = wctx.ready[p.idx];
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        state.failed_or_blocked_ids.insert(tid.clone());
        let (settled_amt, _, unk_reason) = state.settle_worker(
            ctx,
            &res_id,
            w.task.reserve_amount,
            w.actual_cost,
            "wave overrun pre-merge compensation",
        )?;
        wave_outcomes.push(DagWorkerOutcome {
            task_id: tid.clone(),
            wave_index: wave_idx,
            status: DagWorkerStatus::Failed,
            owned_files: w.task.owned_files.iter().cloned().collect(),
            delivery_status: DeliveryStatus::Blocked,
            merge_status: MergeStatus::NotApplicable,
            patch_path: Some(
                ctx.patch_dir
                    .join(format!("w{wave_idx}-{tid}-overrun.patch"))
                    .display()
                    .to_string(),
            ),
            diagnostic: p
                .candidate_err
                .clone()
                .or(unk_reason)
                .or_else(|| Some("wave aborted before merge due to peer budget overrun".into())),
            settled: settled_amt,
        });
    }
    Ok(())
}

fn record_prepared_worker(
    p: &PreparedWorker,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<bool, SwarmError> {
    let w = wctx.ready[p.idx];
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");

    if let Some(err_msg) = &p.candidate_err {
        handle_ownership_failure(p, err_msg, wctx, mstate, ctx, state)?;
        return Ok(false);
    }

    state.exec_cmd(
        Some(&format!("fin-{tid}")),
        Command::FinishExecution {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: ExecutionStatus::Succeeded,
            summary: format!("changed {} file(s)", p.changed_files.len()),
        },
    )?;
    let pre_ok = outcome_passed(&p.verify_outcome);
    state.exec_cmd(
        Some(&format!("ver-{tid}")),
        Command::RecordVerification {
            task_id: tid.clone(),
            attempt_id: aid,
            status: if pre_ok {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            exit_code: p.verify_outcome.exit_code,
            tests_run: p.verify_outcome.tests_run,
            tests_failed: p.verify_outcome.tests_failed,
            summary: "dag worktree node --test".into(),
        },
    )?;
    if !pre_ok {
        handle_worktree_verify_failure(w, wctx.wave_idx, mstate, ctx, state)?;
        return Ok(false);
    }
    Ok(true)
}

fn handle_ownership_failure(
    p: &PreparedWorker,
    err_msg: &str,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let w = wctx.ready[p.idx];
    let wave_idx = wctx.wave_idx;
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");
    let res_id = format!("res-{tid}");

    mstate.wave_had_failure = true;
    state.any_problem = true;
    state.failed_or_blocked_ids.insert(tid.clone());
    let patch_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-ownership.patch"));
    let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, &p.branch, &patch_path);
    let diag_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-ownership.diag.txt"));
    let _ = fs::write(&diag_path, err_msg);
    state.artifacts.push(patch_path.display().to_string());
    state.artifacts.push(diag_path.display().to_string());

    state.exec_cmd(
        Some(&format!("fin-{tid}")),
        Command::FinishExecution {
            task_id: tid.clone(),
            attempt_id: aid,
            status: ExecutionStatus::Failed,
            summary: err_msg.to_owned(),
        },
    )?;
    let (settled_amt, _, _) =
        state.settle_worker(ctx, &res_id, w.task.reserve_amount, w.actual_cost, err_msg)?;
    mstate.wave_outcomes.push(DagWorkerOutcome {
        task_id: tid.clone(),
        wave_index: wave_idx,
        status: DagWorkerStatus::Failed,
        owned_files: w.task.owned_files.iter().cloned().collect(),
        delivery_status: DeliveryStatus::Failed,
        merge_status: MergeStatus::NotApplicable,
        patch_path: Some(patch_path.display().to_string()),
        diagnostic: Some(err_msg.to_owned()),
        settled: settled_amt,
    });
    Ok(())
}

fn handle_worktree_verify_failure(
    w: &WorkerSpec,
    wave_idx: usize,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let tid = &w.task.task_id;
    let res_id = format!("res-{tid}");

    mstate.wave_had_failure = true;
    state.any_problem = true;
    state.failed_or_blocked_ids.insert(tid.clone());
    let (settled_amt, _, _) = state.settle_worker(
        ctx,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        "worktree test failed",
    )?;
    mstate.wave_outcomes.push(DagWorkerOutcome {
        task_id: tid.clone(),
        wave_index: wave_idx,
        status: DagWorkerStatus::Failed,
        owned_files: w.task.owned_files.iter().cloned().collect(),
        delivery_status: DeliveryStatus::Pending,
        merge_status: MergeStatus::NotApplicable,
        patch_path: None,
        diagnostic: Some("worktree unit test failed".into()),
        settled: settled_amt,
    });
    Ok(())
}

fn sort_prepared_by_integration_order(
    prepared: &mut [PreparedWorker],
    wctx: &WaveContext<'_>,
    integration_order: &[String],
) {
    let rank: BTreeMap<&str, usize> = integration_order
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), i))
        .collect();
    prepared.sort_by_key(|p| {
        let tid = wctx.ready[p.idx].task.task_id.as_str();
        (rank.get(tid).copied().unwrap_or(usize::MAX), p.idx)
    });
}

fn skip_if_integration_dep_failed(
    p: &PreparedWorker,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<bool, SwarmError> {
    let w = wctx.ready[p.idx];
    let tid = &w.task.task_id;
    let blocked_by: Vec<String> = state
        .integration_depends
        .get(tid)
        .map(|deps| {
            deps.iter()
                .filter(|d| state.failed_or_blocked_ids.contains(d.as_str()))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    if blocked_by.is_empty() {
        return Ok(false);
    }

    let wave_idx = wctx.wave_idx;
    let aid = format!("att-{tid}");
    let res_id = format!("res-{tid}");
    let diag = format!("blocked by failed integration dependency: {blocked_by:?}");

    mstate.wave_had_failure = true;
    state.any_problem = true;
    state.failed_or_blocked_ids.insert(tid.clone());

    let patch_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-integration-skipped.patch"));
    let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, &p.branch, &patch_path);
    let diag_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-integration-skipped.diag.txt"));
    let _ = fs::write(&diag_path, &diag);
    state.artifacts.push(patch_path.display().to_string());
    state.artifacts.push(diag_path.display().to_string());

    let exec_status = if p.candidate_err.is_some() {
        ExecutionStatus::Failed
    } else {
        ExecutionStatus::Succeeded
    };
    state.exec_cmd(
        Some(&format!("fin-{tid}")),
        Command::FinishExecution {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: exec_status,
            summary: p.candidate_err.clone().unwrap_or_else(|| diag.clone()),
        },
    )?;
    if exec_status == ExecutionStatus::Succeeded {
        let pre_ok = outcome_passed(&p.verify_outcome);
        state.exec_cmd(
            Some(&format!("ver-{tid}")),
            Command::RecordVerification {
                task_id: tid.clone(),
                attempt_id: aid,
                status: if pre_ok {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: p.verify_outcome.exit_code,
                tests_run: p.verify_outcome.tests_run,
                tests_failed: p.verify_outcome.tests_failed,
                summary:
                    "dag worktree node --test (not merged due to integration dependency failure)"
                        .into(),
            },
        )?;
    }
    let (settled_amt, _, _) = state.settle_worker(
        ctx,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        "skipped due to failed integration dependency",
    )?;
    mstate.wave_outcomes.push(DagWorkerOutcome {
        task_id: tid.clone(),
        wave_index: wave_idx,
        status: DagWorkerStatus::SkippedUpstreamFailed,
        owned_files: w.task.owned_files.iter().cloned().collect(),
        delivery_status: DeliveryStatus::Blocked,
        merge_status: MergeStatus::NotApplicable,
        patch_path: Some(patch_path.display().to_string()),
        diagnostic: Some(diag),
        settled: settled_amt,
    });
    Ok(true)
}
