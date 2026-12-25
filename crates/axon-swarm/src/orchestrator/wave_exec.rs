use crate::dag::{SwarmDag, SwarmError};
use crate::dispatch_policy::{
    WaveAdmission, decide_wave_admission, order_settlement_indices,
    plan_partial_reservation_rollback,
};
use crate::worktree::{
    capture_workspace_identity, check_no_user_edit_overlap, head_commit, preserve_patch,
};
use axon_bench::BenchConfig;
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use uuid::Uuid;

use super::super::{
    DefaultControl, PreparedWorker, ReservedWave, SwarmDemoReport, WorkerOutcomeSummary,
    outcome_passed,
};
use super::{WaveRunCtx, WaveRunState};

pub(super) fn validate_wave_inputs(ctx: &WaveRunCtx<'_>) -> Result<(), SwarmError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let dag = SwarmDag {
        tasks: ctx.workers.iter().map(|w| w.task.clone()).collect(),
    };
    let waves = dag.validate()?;
    crate::guard::validate_writes(ctx.workers, ctx.post_merge_tests)?;
    if waves.len() != 1 {
        return Err(SwarmError::Invariant(
            "run_swarm_wave expects a single concurrent wave without cross-task dependencies"
                .into(),
        ));
    }

    let mut all_owned = BTreeSet::new();
    for w in ctx.workers {
        all_owned.extend(w.task.owned_files.iter().cloned());
    }
    check_no_user_edit_overlap(ctx.repo_dir, &all_owned)?;
    Ok(())
}

pub(super) fn init_wave_state(
    ctx: &WaveRunCtx<'_>,
    db_path: &Path,
) -> Result<WaveRunState, SwarmError> {
    let baseline_ws = capture_workspace_identity(ctx.repo_dir)?;
    let pre_swarm_head = baseline_ws.head.commit().to_string();
    let run_id = format!("swarm_{}", Uuid::new_v4().simple());
    let mut store = SqliteStore::open(db_path)?;
    let mut ts = 1_000u64;
    ts += 50;

    let init_out = store.execute_command(
        &run_id,
        Some("init"),
        ts,
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: ctx.budget_unit.to_string(),
                is_real_currency: false,
                initial: ctx.initial_budget,
            }],
        },
    )?;

    let mut state = WaveRunState {
        baseline_ws,
        pre_swarm_head,
        run_id,
        store,
        ts,
        current_state: init_out.state,
    };

    // Create all tasks up front before reserving budget so wave failure never leaves tasks running.
    for w in ctx.workers {
        let tid = &w.task.task_id;
        state.exec_cmd(
            &format!("create-{tid}"),
            Command::CreateTask {
                task_id: tid.clone(),
                title: w.task.title.clone(),
            },
        )?;
    }

    Ok(state)
}

pub(super) fn check_wave_admission(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
) -> Result<Option<SwarmDemoReport>, SwarmError> {
    let reserves: Vec<u64> = ctx.workers.iter().map(|w| w.task.reserve_amount).collect();
    let avail_before = state
        .current_state
        .budgets
        .get(ctx.budget_unit)
        .map_or(0, |b| b.available);
    if !matches!(
        decide_wave_admission(&reserves, avail_before),
        WaveAdmission::Rejected { .. }
    ) {
        return Ok(None);
    }

    let summaries = ctx
        .workers
        .iter()
        .map(|w| WorkerOutcomeSummary {
            task_id: w.task.task_id.clone(),
            owned_files: w.task.owned_files.iter().cloned().collect(),
            execution_status: ExecutionStatus::NotStarted,
            verification_status: VerificationStatus::NotRun,
            merge_status: MergeStatus::NotApplicable,
            delivery_status: DeliveryStatus::Blocked,
            patch_path: None,
            settled: 0,
        })
        .collect();
    let final_head = state.pre_swarm_head.clone();
    Ok(Some(state.finalize_report(
        false, final_head, false, false, summaries,
    )?))
}

pub(super) fn reserve_all_workers(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
) -> Result<(), SwarmError> {
    // Reserve all workers first; release every already-reserved hold if any reservation fails.
    let mut reserved_ids: Vec<String> = Vec::with_capacity(ctx.workers.len());
    for w in ctx.workers {
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        let ts = state.next_ts();
        match state.store.execute_command(
            &state.run_id,
            Some(&format!("reserve-{tid}")),
            ts,
            Command::ReserveBudget {
                reservation_id: res_id.clone(),
                task_id: tid.clone(),
                unit: ctx.budget_unit.to_string(),
                amount: w.task.reserve_amount,
            },
        ) {
            Ok(out) => {
                state.current_state = out.state;
                reserved_ids.push(res_id);
            }
            Err(err) => {
                for prev_res in plan_partial_reservation_rollback(&reserved_ids) {
                    let rel_ts = state.next_ts();
                    let _ = state.store.execute_command(
                        &state.run_id,
                        Some(&format!("rel-{prev_res}")),
                        rel_ts,
                        Command::ReleaseBudget {
                            reservation_id: prev_res,
                            reason: "wave reservation aborted; compensating hold".into(),
                        },
                    );
                }
                let cp_ts = state.next_ts();
                let _ = state.store.save_checkpoint(&state.run_id, cp_ts);
                let _ = state.store.checkpoint_wal();
                return Err(SwarmError::Store(err));
            }
        }
    }
    Ok(())
}

pub(super) fn dispatch_wave_workers(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    cfg: &BenchConfig,
) -> Result<(Vec<PreparedWorker>, bool), SwarmError> {
    let worker_refs: Vec<_> = ctx.workers.iter().collect();
    let wave = ReservedWave {
        workers: &worker_refs,
        run_id: &state.run_id,
        baseline: &state.pre_swarm_head,
        index: None,
    };
    let wt_parent = TempDir::new()?;
    let ts_ref = &mut state.ts;
    let mut next_ts = || {
        *ts_ref += 50;
        *ts_ref
    };
    let prepared = wave.prepare_and_dispatch(
        ctx.repo_dir,
        wt_parent.path(),
        ctx.patch_dir,
        &mut state.store,
        &mut state.current_state,
        ctx.budget_unit,
        &mut next_ts,
        &DefaultControl,
        cfg,
    )?;

    let available = state
        .current_state
        .budgets
        .get(ctx.budget_unit)
        .map_or(0, |b| b.available);
    let is_overrun = wave.cost(available).is_overrun();
    Ok((prepared, is_overrun))
}

pub(super) fn handle_wave_overrun(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    prepared: &[PreparedWorker],
) -> Result<SwarmDemoReport, SwarmError> {
    fs::create_dir_all(ctx.patch_dir)?;
    record_overrun_executions(ctx, state, prepared)?;
    let mut summaries = settle_overrun_workers(ctx, state, prepared)?;
    let final_head = head_commit(ctx.repo_dir)?;
    summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));
    state.finalize_report(false, final_head, false, false, summaries)
}

fn record_overrun_executions(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    prepared: &[PreparedWorker],
) -> Result<(), SwarmError> {
    for p in prepared {
        let w = &ctx.workers[p.idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let patch_path = ctx.patch_dir.join(format!("{tid}.overrun.patch"));
        let _ = preserve_patch(ctx.repo_dir, &state.pre_swarm_head, &p.branch, &patch_path);
        let exec_status = if p.candidate_err.is_some() {
            ExecutionStatus::Failed
        } else {
            ExecutionStatus::Succeeded
        };
        state.exec_cmd(
            &format!("finish-{tid}"),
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
                &format!("verify-{tid}"),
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
                    summary: "isolated worktree node --test (not merged due to wave overrun)"
                        .into(),
                },
            )?;
        }
    }
    Ok(())
}

fn settle_overrun_workers(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    prepared: &[PreparedWorker],
) -> Result<Vec<WorkerOutcomeSummary>, SwarmError> {
    // Settle refunding/within-reserve workers first so surplus returns to available before checking overrun workers.
    let settle_indices = order_settlement_indices(prepared, |p| {
        let w = &ctx.workers[p.idx];
        (w.actual_cost, w.task.reserve_amount)
    });
    let mut summaries = Vec::with_capacity(ctx.workers.len());
    for pos in settle_indices {
        let p = &prepared[pos];
        let w = &ctx.workers[p.idx];
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        let (settled_amt, _, _) = state.settle(
            ctx.budget_unit,
            &res_id,
            w.task.reserve_amount,
            w.actual_cost,
            "wave overrun pre-merge compensation",
        )?;
        let pre_ok = p.candidate_err.is_none() && outcome_passed(&p.verify_outcome);
        summaries.push(WorkerOutcomeSummary {
            task_id: tid.clone(),
            owned_files: w.task.owned_files.iter().cloned().collect(),
            execution_status: if p.candidate_err.is_some() {
                ExecutionStatus::Failed
            } else {
                ExecutionStatus::Succeeded
            },
            verification_status: if p.candidate_err.is_some() {
                VerificationStatus::NotRun
            } else if pre_ok {
                VerificationStatus::Passed
            } else {
                VerificationStatus::Failed
            },
            merge_status: MergeStatus::NotApplicable,
            delivery_status: DeliveryStatus::Blocked,
            patch_path: Some(
                ctx.patch_dir
                    .join(format!("{tid}.overrun.patch"))
                    .display()
                    .to_string(),
            ),
            settled: settled_amt,
        });
    }
    Ok(summaries)
}
