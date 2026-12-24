use crate::dag::{SwarmDag, SwarmError};
use crate::dispatch_policy::{
    WaveAdmission, decide_wave_admission, order_settlement_indices,
    plan_partial_reservation_rollback,
};
use crate::worktree::{
    SwarmMergeOutcome, capture_workspace_identity, check_no_user_edit_overlap, head_commit,
    merge_branch_safely_with_identity, preserve_patch, targeted_rollback_with_identity,
};
use axon_bench::{BenchConfig, RunOutcome};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use uuid::Uuid;

use super::{
    DefaultControl, ReservedWave, SwarmControl, WorkerSpec, outcome_passed, settle_or_mark_unknown,
};

/// High-level outcome classification for a worker inside a multi-wave DAG run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DagWorkerStatus {
    Delivered,
    Failed,
    Drifted,
    Conflict,
    RolledBack,
    RollbackRefused,
    SkippedUpstreamFailed,
    InterruptedPending,
}

/// Detailed result for one worker node in [`SwarmDagReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DagWorkerOutcome {
    pub task_id: String,
    pub wave_index: usize,
    pub status: DagWorkerStatus,
    pub owned_files: Vec<String>,
    pub delivery_status: DeliveryStatus,
    pub merge_status: MergeStatus,
    pub patch_path: Option<String>,
    pub diagnostic: Option<String>,
    pub settled: u64,
}

/// Summary of one topological wave inside [`SwarmDagReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaveReport {
    pub wave_index: usize,
    pub task_ids: Vec<String>,
    pub wave_start_head: String,
    pub wave_end_head: String,
    pub post_merge_passed: Option<bool>,
    pub rolled_back: bool,
    pub workers: Vec<DagWorkerOutcome>,
}

/// Multi-wave DAG execution report returned by [`run_swarm_dag`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDagReport {
    pub ok: bool,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub pre_swarm_head: String,
    pub final_head: String,
    pub interrupted_after_wave: Option<usize>,
    pub rolled_back: bool,
    pub waves: Vec<WaveReport>,
    pub artifacts: Vec<String>,
    pub recovery_commands: Vec<String>,
    pub replay_ok: bool,
    pub available_budget: u64,
    pub settled_budget: u64,
    pub reserved_budget: u64,
}

/// Execute an arbitrary multi-wave DAG of isolated worktree workers against `repo_dir`.
///
/// Validates acyclicity and disjoint ownership up front (before creating any worktree),
/// skips downstream dependents if any upstream dependency failed/blocked, enforces
/// `v0.1.2` workspace guards on merge and rollback, supports deterministic post-wave
/// parent interrupt simulation, and records `.patch`/`diagnostic.txt` artifacts outside
/// the worktree.
#[allow(clippy::too_many_arguments)]
pub fn run_swarm_dag(
    repo_dir: &Path,
    patch_dir: &Path,
    db_path: &Path,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    post_merge_tests: &[String],
    pre_merge_hook: Option<&dyn Fn(&Path)>,
    interrupt_after_wave: Option<usize>,
) -> Result<SwarmDagReport, SwarmError> {
    run_controlled_dag(
        repo_dir,
        patch_dir,
        db_path,
        initial_budget,
        budget_unit,
        workers,
        post_merge_tests,
        pre_merge_hook,
        interrupt_after_wave,
        &DefaultControl,
    )
}

/// Use the supplied host controls for every wave and all post-merge tests.
#[allow(clippy::too_many_arguments)]
pub fn run_controlled_dag(
    repo_dir: &Path,
    patch_dir: &Path,
    db_path: &Path,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    post_merge_tests: &[String],
    pre_merge_hook: Option<&dyn Fn(&Path)>,
    interrupt_after_wave: Option<usize>,
    control: &dyn SwarmControl,
) -> Result<SwarmDagReport, SwarmError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let dag = SwarmDag {
        tasks: workers.iter().map(|w| w.task.clone()).collect(),
    };
    let wave_plan = dag.validate()?;
    crate::guard::validate_writes(workers, post_merge_tests)?;

    let mut worker_by_id = std::collections::BTreeMap::new();
    let mut all_owned = BTreeSet::new();
    for w in workers {
        worker_by_id.insert(w.task.task_id.as_str(), w);
        all_owned.extend(w.task.owned_files.iter().cloned());
    }
    check_no_user_edit_overlap(repo_dir, &all_owned)?;
    fs::create_dir_all(patch_dir)?;

    let baseline_ws = capture_workspace_identity(repo_dir)?;
    let pre_swarm_head = baseline_ws.head.commit().to_string();
    let run_id = format!("swarmdag_{}", Uuid::new_v4().simple());
    let mut store = SqliteStore::open(db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 50;
        ts
    };

    let init_out = store.execute_command(
        &run_id,
        Some("init"),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: budget_unit.to_string(),
                is_real_currency: false,
                initial: initial_budget,
            }],
        },
    )?;
    let mut current_state = init_out.state;

    for w in workers {
        let out = store.execute_command(
            &run_id,
            Some(&format!("create-{}", w.task.task_id)),
            next_ts(),
            Command::CreateTask {
                task_id: w.task.task_id.clone(),
                title: w.task.title.clone(),
            },
        )?;
        current_state = out.state;
    }

    let mut failed_or_blocked_ids: BTreeSet<String> = BTreeSet::new();
    let mut wave_reports = Vec::new();
    let mut artifacts = Vec::new();
    let mut recovery_commands = Vec::new();
    let mut current_head = pre_swarm_head.clone();
    let mut current_ws = baseline_ws.clone();
    let mut any_rolled_back = false;
    let mut any_problem = false;
    let mut interrupted_wave_out = None;
    let cfg = BenchConfig::default();

    for (wave_idx, task_ids) in wave_plan.iter().enumerate() {
        let wave_start_head = current_head.clone();
        let wave_start_ws = current_ws.clone();
        let mut ready: Vec<&WorkerSpec> = Vec::new();
        let mut wave_outcomes: Vec<DagWorkerOutcome> = Vec::new();

        for tid in task_ids {
            let w = worker_by_id[tid.as_str()];
            let blocked_by: Vec<&String> = w
                .task
                .depends_on
                .iter()
                .filter(|d| failed_or_blocked_ids.contains(*d))
                .collect();
            if !blocked_by.is_empty() {
                any_problem = true;
                failed_or_blocked_ids.insert(tid.clone());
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

        if ready.is_empty() {
            wave_reports.push(WaveReport {
                wave_index: wave_idx,
                task_ids: task_ids.clone(),
                wave_start_head,
                wave_end_head: current_head.clone(),
                post_merge_passed: None,
                rolled_back: false,
                workers: wave_outcomes,
            });
            if interrupt_after_wave == Some(wave_idx) {
                interrupted_wave_out = Some(wave_idx);
                break;
            }
            continue;
        }

        // Gate total wave reserve up front so partial reservations never strand running tasks.
        let reserves: Vec<u64> = ready.iter().map(|w| w.task.reserve_amount).collect();
        let avail_before = current_state
            .budgets
            .get(budget_unit)
            .map_or(0, |b| b.available);
        if let WaveAdmission::Rejected {
            required,
            available,
        } = decide_wave_admission(&reserves, avail_before)
        {
            any_problem = true;
            let diag = format!(
                "insufficient wave budget before dispatch: required={required:?}, available={available}"
            );
            recovery_commands.push(format!(
                "axon replay --db \"{}\" --run-id \"{run_id}\" --json",
                db_path.display()
            ));
            record_unscheduled_failure(
                &ready,
                wave_idx,
                &diag,
                &mut failed_or_blocked_ids,
                &mut wave_outcomes,
            );
            wave_reports.push(WaveReport {
                wave_index: wave_idx,
                task_ids: task_ids.clone(),
                wave_start_head,
                wave_end_head: current_head.clone(),
                post_merge_passed: None,
                rolled_back: false,
                workers: wave_outcomes,
            });
            continue;
        }

        // Reserve all ready workers first; release already-reserved holds if any reservation fails.
        let mut reserved_ids: Vec<String> = Vec::with_capacity(ready.len());
        let mut reserve_err: Option<String> = None;
        for w in &ready {
            let tid = &w.task.task_id;
            let res_id = format!("res-{tid}");
            match store.execute_command(
                &run_id,
                Some(&format!("res-{tid}")),
                next_ts(),
                Command::ReserveBudget {
                    reservation_id: res_id.clone(),
                    task_id: tid.clone(),
                    unit: budget_unit.to_string(),
                    amount: w.task.reserve_amount,
                },
            ) {
                Ok(out) => {
                    current_state = out.state;
                    reserved_ids.push(res_id);
                }
                Err(err) => {
                    reserve_err = Some(err.to_string());
                    for prev_res in plan_partial_reservation_rollback(&reserved_ids) {
                        if let Ok(rel) = store.execute_command(
                            &run_id,
                            Some(&format!("rel-{prev_res}")),
                            next_ts(),
                            Command::ReleaseBudget {
                                reservation_id: prev_res,
                                reason: "wave reservation aborted; compensating hold".into(),
                            },
                        ) {
                            current_state = rel.state;
                        }
                    }
                    break;
                }
            }
        }
        if let Some(diag) = reserve_err {
            any_problem = true;
            record_unscheduled_failure(
                &ready,
                wave_idx,
                &diag,
                &mut failed_or_blocked_ids,
                &mut wave_outcomes,
            );
            wave_reports.push(WaveReport {
                wave_index: wave_idx,
                task_ids: task_ids.clone(),
                wave_start_head,
                wave_end_head: current_head.clone(),
                post_merge_passed: None,
                rolled_back: false,
                workers: wave_outcomes,
            });
            continue;
        }

        let wave = ReservedWave {
            workers: &ready,
            run_id: &run_id,
            baseline: &wave_start_head,
            index: Some(wave_idx),
        };
        let wt_parent = TempDir::new()?;
        let prepared = wave.prepare_and_dispatch(
            repo_dir,
            wt_parent.path(),
            patch_dir,
            &mut store,
            &mut current_state,
            budget_unit,
            &mut next_ts,
            control,
            &cfg,
        )?;

        let available = current_state
            .budgets
            .get(budget_unit)
            .map_or(0, |b| b.available);
        let cost = wave.cost(available);
        if cost.is_overrun() {
            let wave_actual_sum = cost.actual;
            let wave_capacity = cost.capacity;
            any_problem = true;
            for p in &prepared {
                let w = ready[p.idx];
                let tid = &w.task.task_id;
                let aid = format!("att-{tid}");
                let patch_path = patch_dir.join(format!("w{wave_idx}-{tid}-overrun.patch"));
                let _ = preserve_patch(repo_dir, &wave_start_head, &p.branch, &patch_path);
                let diag_path = patch_dir.join(format!("w{wave_idx}-{tid}-overrun.diag.txt"));
                let _ = fs::write(
                    &diag_path,
                    format!(
                        "wave={wave_idx} task={tid} overrun before merge: actual_sum={wave_actual_sum:?}, capacity={wave_capacity:?}, worker_actual={}\n",
                        w.actual_cost
                    ),
                );
                artifacts.push(patch_path.display().to_string());
                artifacts.push(diag_path.display().to_string());
                let exec_status = if p.candidate_err.is_some() {
                    ExecutionStatus::Failed
                } else {
                    ExecutionStatus::Succeeded
                };
                let out = store.execute_command(
                    &run_id,
                    Some(&format!("fin-{tid}")),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: exec_status,
                        summary: p.candidate_err.clone().unwrap_or_else(|| {
                            "wave aborted before merge due to budget overrun".into()
                        }),
                    },
                )?;
                current_state = out.state;
                if exec_status == ExecutionStatus::Succeeded {
                    let pre_ok = outcome_passed(&p.verify_outcome);
                    let vout = store.execute_command(
                        &run_id,
                        Some(&format!("ver-{tid}")),
                        next_ts(),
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
                            summary: "dag worktree node --test (not merged due to wave overrun)"
                                .into(),
                        },
                    )?;
                    current_state = vout.state;
                }
            }
            // Settle refunding/affordable workers first so surplus returns to available.
            let settle_indices = order_settlement_indices(&prepared, |p| {
                let w = ready[p.idx];
                (w.actual_cost, w.task.reserve_amount)
            });
            for pos in settle_indices {
                let p = &prepared[pos];
                let w = ready[p.idx];
                let tid = &w.task.task_id;
                let res_id = format!("res-{tid}");
                failed_or_blocked_ids.insert(tid.clone());
                let (settled_amt, is_unk, unk_reason) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "wave overrun pre-merge compensation",
                    &mut next_ts,
                    &mut current_state,
                )?;
                if is_unk {
                    recovery_commands.push(format!(
                        "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                        db_path.display()
                    ));
                }
                wave_outcomes.push(DagWorkerOutcome {
                    task_id: tid.clone(),
                    wave_index: wave_idx,
                    status: DagWorkerStatus::Failed,
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    delivery_status: DeliveryStatus::Blocked,
                    merge_status: MergeStatus::NotApplicable,
                    patch_path: Some(
                        patch_dir
                            .join(format!("w{wave_idx}-{tid}-overrun.patch"))
                            .display()
                            .to_string(),
                    ),
                    diagnostic: p.candidate_err.clone().or(unk_reason).or_else(|| {
                        Some("wave aborted before merge due to peer budget overrun".into())
                    }),
                    settled: settled_amt,
                });
            }
            store.save_checkpoint(&run_id, next_ts())?;
            wave_reports.push(WaveReport {
                wave_index: wave_idx,
                task_ids: task_ids.clone(),
                wave_start_head,
                wave_end_head: current_head.clone(),
                post_merge_passed: None,
                rolled_back: false,
                workers: wave_outcomes,
            });
            continue;
        }

        let mut applied: Vec<(usize, String, String)> = Vec::new();
        let mut applied_owned: BTreeSet<String> = BTreeSet::new();
        let mut last_wave_commit = wave_start_head.clone();
        let mut expected_wave_ws = wave_start_ws.clone();
        let mut wave_had_failure = false;

        for p in &prepared {
            let w = ready[p.idx];
            let tid = &w.task.task_id;
            let aid = format!("att-{tid}");
            let res_id = format!("res-{tid}");

            if let Some(err_msg) = &p.candidate_err {
                wave_had_failure = true;
                any_problem = true;
                failed_or_blocked_ids.insert(tid.clone());
                let patch_path = patch_dir.join(format!("w{wave_idx}-{tid}-ownership.patch"));
                let _ = preserve_patch(repo_dir, &wave_start_head, &p.branch, &patch_path);
                let diag_path = patch_dir.join(format!("w{wave_idx}-{tid}-ownership.diag.txt"));
                let _ = fs::write(&diag_path, err_msg);
                artifacts.push(patch_path.display().to_string());
                artifacts.push(diag_path.display().to_string());
                store.execute_command(
                    &run_id,
                    Some(&format!("fin-{tid}")),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        status: ExecutionStatus::Failed,
                        summary: err_msg.clone(),
                    },
                )?;
                let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    err_msg,
                    &mut next_ts,
                    &mut current_state,
                )?;
                if is_unk {
                    recovery_commands.push(format!(
                        "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                        db_path.display()
                    ));
                }
                wave_outcomes.push(DagWorkerOutcome {
                    task_id: tid.clone(),
                    wave_index: wave_idx,
                    status: DagWorkerStatus::Failed,
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    delivery_status: DeliveryStatus::Failed,
                    merge_status: MergeStatus::NotApplicable,
                    patch_path: Some(patch_path.display().to_string()),
                    diagnostic: Some(err_msg.clone()),
                    settled: settled_amt,
                });
                continue;
            }

            store.execute_command(
                &run_id,
                Some(&format!("fin-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: ExecutionStatus::Succeeded,
                    summary: format!("changed {} file(s)", p.changed_files.len()),
                },
            )?;
            let pre_ok = outcome_passed(&p.verify_outcome);
            store.execute_command(
                &run_id,
                Some(&format!("ver-{tid}")),
                next_ts(),
                Command::RecordVerification {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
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
                wave_had_failure = true;
                any_problem = true;
                failed_or_blocked_ids.insert(tid.clone());
                let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "worktree test failed",
                    &mut next_ts,
                    &mut current_state,
                )?;
                if is_unk {
                    recovery_commands.push(format!(
                        "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                        db_path.display()
                    ));
                }
                wave_outcomes.push(DagWorkerOutcome {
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
                continue;
            }

            let observed_ws = capture_workspace_identity(repo_dir)?;
            let observed = observed_ws.head.commit().to_string();
            let clean = observed_ws == expected_wave_ws;
            let patch_path = patch_dir.join(format!("w{wave_idx}-{tid}.patch"));
            if !clean {
                wave_had_failure = true;
                any_problem = true;
                failed_or_blocked_ids.insert(tid.clone());
                let _ = preserve_patch(repo_dir, &wave_start_head, &p.branch, &patch_path);
                let diag = format!(
                    "baseline/branch drifted before merge of `{tid}`: expected=({}), observed=({})",
                    expected_wave_ws.describe(),
                    observed_ws.describe()
                );
                let diag_path = patch_dir.join(format!("w{wave_idx}-{tid}-drift.diag.txt"));
                let _ = fs::write(&diag_path, &diag);
                artifacts.push(patch_path.display().to_string());
                artifacts.push(diag_path.display().to_string());
                store.execute_command(
                    &run_id,
                    Some(&format!("base-{tid}")),
                    next_ts(),
                    Command::RecordBaselineCheck {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        observed_commit: observed,
                        clean: false,
                        reason: Some(diag.clone()),
                    },
                )?;
                let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "baseline drift",
                    &mut next_ts,
                    &mut current_state,
                )?;
                if is_unk {
                    recovery_commands.push(format!(
                        "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                        db_path.display()
                    ));
                }
                wave_outcomes.push(DagWorkerOutcome {
                    task_id: tid.clone(),
                    wave_index: wave_idx,
                    status: DagWorkerStatus::Drifted,
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    delivery_status: DeliveryStatus::Blocked,
                    merge_status: MergeStatus::Drifted,
                    patch_path: Some(patch_path.display().to_string()),
                    diagnostic: Some(diag),
                    settled: settled_amt,
                });
                continue;
            }

            store.execute_command(
                &run_id,
                Some(&format!("base-{tid}")),
                next_ts(),
                Command::RecordBaselineCheck {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    observed_commit: wave_start_head.clone(),
                    clean: true,
                    reason: None,
                },
            )?;

            match merge_branch_safely_with_identity(
                repo_dir,
                &wave_start_head,
                &expected_wave_ws,
                &p.branch,
                &patch_path,
                &format!("merge(dag/w{wave_idx}): {tid}"),
                pre_merge_hook,
            )? {
                SwarmMergeOutcome::Applied { merged_commit } => {
                    store.execute_command(
                        &run_id,
                        Some(&format!("merge-{tid}")),
                        next_ts(),
                        Command::RecordMerge {
                            task_id: tid.clone(),
                            attempt_id: aid,
                            status: MergeStatus::Applied,
                            merged_commit: Some(merged_commit.clone()),
                            patch_path: None,
                            diagnostic: None,
                        },
                    )?;
                    last_wave_commit = merged_commit.clone();
                    expected_wave_ws = wave_start_ws.with_commit(merged_commit.clone());
                    applied_owned.extend(w.task.owned_files.iter().cloned());
                    applied.push((p.idx, p.branch.clone(), merged_commit));
                }
                SwarmMergeOutcome::Drifted {
                    patch_path: pp,
                    diagnostic,
                    ..
                } => {
                    wave_had_failure = true;
                    any_problem = true;
                    failed_or_blocked_ids.insert(tid.clone());
                    let diag_path = patch_dir.join(format!("w{wave_idx}-{tid}-drift.diag.txt"));
                    let _ = fs::write(&diag_path, &diagnostic);
                    artifacts.push(pp.clone());
                    artifacts.push(diag_path.display().to_string());
                    store.execute_command(
                        &run_id,
                        Some(&format!("merge-{tid}")),
                        next_ts(),
                        Command::RecordMerge {
                            task_id: tid.clone(),
                            attempt_id: aid,
                            status: MergeStatus::Drifted,
                            merged_commit: None,
                            patch_path: Some(pp.clone()),
                            diagnostic: Some(diagnostic.clone()),
                        },
                    )?;
                    let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                        &mut store,
                        &run_id,
                        &res_id,
                        budget_unit,
                        w.task.reserve_amount,
                        w.actual_cost,
                        "cas drift",
                        &mut next_ts,
                        &mut current_state,
                    )?;
                    if is_unk {
                        recovery_commands.push(format!(
                            "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                            db_path.display()
                        ));
                    }
                    wave_outcomes.push(DagWorkerOutcome {
                        task_id: tid.clone(),
                        wave_index: wave_idx,
                        status: DagWorkerStatus::Drifted,
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        delivery_status: DeliveryStatus::Blocked,
                        merge_status: MergeStatus::Drifted,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic),
                        settled: settled_amt,
                    });
                }
                SwarmMergeOutcome::Conflict {
                    patch_path: pp,
                    diagnostic,
                } => {
                    wave_had_failure = true;
                    any_problem = true;
                    failed_or_blocked_ids.insert(tid.clone());
                    let diag_path = patch_dir.join(format!("w{wave_idx}-{tid}-conflict.diag.txt"));
                    let _ = fs::write(&diag_path, &diagnostic);
                    artifacts.push(pp.clone());
                    artifacts.push(diag_path.display().to_string());
                    store.execute_command(
                        &run_id,
                        Some(&format!("merge-{tid}")),
                        next_ts(),
                        Command::RecordMerge {
                            task_id: tid.clone(),
                            attempt_id: aid,
                            status: MergeStatus::Conflict,
                            merged_commit: None,
                            patch_path: Some(pp.clone()),
                            diagnostic: Some(diagnostic.clone()),
                        },
                    )?;
                    let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                        &mut store,
                        &run_id,
                        &res_id,
                        budget_unit,
                        w.task.reserve_amount,
                        w.actual_cost,
                        "merge conflict",
                        &mut next_ts,
                        &mut current_state,
                    )?;
                    if is_unk {
                        recovery_commands.push(format!(
                            "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                            db_path.display()
                        ));
                    }
                    wave_outcomes.push(DagWorkerOutcome {
                        task_id: tid.clone(),
                        wave_index: wave_idx,
                        status: DagWorkerStatus::Conflict,
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        delivery_status: DeliveryStatus::Blocked,
                        merge_status: MergeStatus::Conflict,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic),
                        settled: settled_amt,
                    });
                }
            }
        }

        let mut wave_pm_passed = None;
        let mut wave_rolled_back = false;
        if !applied.is_empty() {
            let (pm, pm_err_msg) =
                match control.verify("post-merge", repo_dir, post_merge_tests, &cfg) {
                    Ok(outcome) => (outcome, None),
                    Err(err) => (RunOutcome::default(), Some(err.to_string())),
                };
            let pm_ok = pm_err_msg.is_none() && outcome_passed(&pm);
            wave_pm_passed = Some(pm_ok);

            if pm_ok && !wave_had_failure {
                for (idx, _, _) in &applied {
                    let w = ready[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let out = store.execute_command(
                        &run_id,
                        Some(&format!("pm-{tid}")),
                        next_ts(),
                        Command::RecordPostMergeVerification {
                            task_id: tid.clone(),
                            attempt_id: aid,
                            status: VerificationStatus::Passed,
                            exit_code: pm.exit_code,
                            tests_run: pm.tests_run,
                            tests_failed: pm.tests_failed,
                            summary: "dag wave post-merge passed".into(),
                        },
                    )?;
                    current_state = out.state;
                }
                // Settle ALL applied workers (refunding first) BEFORE recording delivery.
                let settle_indices = order_settlement_indices(&applied, |(idx, _, _)| {
                    let w = ready[*idx];
                    (w.actual_cost, w.task.reserve_amount)
                });
                let mut settled_map = std::collections::BTreeMap::new();
                let mut any_settle_unknown = false;
                for pos in settle_indices {
                    let (idx, _, _) = &applied[pos];
                    let w = ready[*idx];
                    let tid = &w.task.task_id;
                    let res_id = format!("res-{tid}");
                    let (amt, is_unk, _) = settle_or_mark_unknown(
                        &mut store,
                        &run_id,
                        &res_id,
                        budget_unit,
                        w.task.reserve_amount,
                        w.actual_cost,
                        "dag wave delivered",
                        &mut next_ts,
                        &mut current_state,
                    )?;
                    settled_map.insert(tid.clone(), amt);
                    if is_unk {
                        any_settle_unknown = true;
                        recovery_commands.push(format!(
                            "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                            db_path.display()
                        ));
                    }
                }
                if any_settle_unknown {
                    any_problem = true;
                    for (idx, branch, _) in &applied {
                        let tid = &ready[*idx].task.task_id;
                        let rp = patch_dir.join(format!("w{wave_idx}-{tid}.rollback.patch"));
                        let _ = preserve_patch(repo_dir, &wave_start_head, branch, &rp);
                        artifacts.push(rp.display().to_string());
                    }
                    let rb_ok = targeted_rollback_with_identity(
                        repo_dir,
                        &wave_start_ws,
                        &last_wave_commit,
                        &applied_owned,
                    )
                    .is_ok();
                    if rb_ok {
                        wave_rolled_back = true;
                        any_rolled_back = true;
                    }
                    for (idx, _, mc) in &applied {
                        let w = ready[*idx];
                        let tid = &w.task.task_id;
                        let aid = format!("att-{tid}");
                        let rp = patch_dir.join(format!("w{wave_idx}-{tid}.rollback.patch"));
                        failed_or_blocked_ids.insert(tid.clone());
                        if rb_ok {
                            let out = store.execute_command(
                                &run_id,
                                Some(&format!("rb-{tid}")),
                                next_ts(),
                                Command::RecordMerge {
                                    task_id: tid.clone(),
                                    attempt_id: aid,
                                    status: MergeStatus::RolledBack,
                                    merged_commit: Some(mc.clone()),
                                    patch_path: Some(rp.display().to_string()),
                                    diagnostic: Some("settlement overrun rolled back wave".into()),
                                },
                            )?;
                            current_state = out.state;
                        }
                        wave_outcomes.push(DagWorkerOutcome {
                            task_id: tid.clone(),
                            wave_index: wave_idx,
                            status: if rb_ok {
                                DagWorkerStatus::RolledBack
                            } else {
                                DagWorkerStatus::RollbackRefused
                            },
                            owned_files: w.task.owned_files.iter().cloned().collect(),
                            delivery_status: if rb_ok {
                                DeliveryStatus::RolledBack
                            } else {
                                DeliveryStatus::Blocked
                            },
                            merge_status: if rb_ok {
                                MergeStatus::RolledBack
                            } else {
                                MergeStatus::Applied
                            },
                            patch_path: Some(rp.display().to_string()),
                            diagnostic: Some("settlement overrun prevented delivery".into()),
                            settled: settled_map.get(tid).copied().unwrap_or(0),
                        });
                    }
                    current_head = head_commit(repo_dir)?;
                    current_ws = capture_workspace_identity(repo_dir)?;
                } else {
                    for (idx, _, _) in &applied {
                        let w = ready[*idx];
                        let tid = &w.task.task_id;
                        let aid = format!("att-{tid}");
                        let out = store.execute_command(
                            &run_id,
                            Some(&format!("del-{tid}")),
                            next_ts(),
                            Command::RecordDelivery {
                                task_id: tid.clone(),
                                attempt_id: aid,
                            },
                        )?;
                        current_state = out.state;
                        wave_outcomes.push(DagWorkerOutcome {
                            task_id: tid.clone(),
                            wave_index: wave_idx,
                            status: DagWorkerStatus::Delivered,
                            owned_files: w.task.owned_files.iter().cloned().collect(),
                            delivery_status: DeliveryStatus::Delivered,
                            merge_status: MergeStatus::Applied,
                            patch_path: None,
                            diagnostic: None,
                            settled: w.actual_cost,
                        });
                    }
                    current_head = last_wave_commit;
                    current_ws = expected_wave_ws;
                }
            } else {
                any_problem = true;
                for (idx, branch, _) in &applied {
                    let tid = &ready[*idx].task.task_id;
                    let rp = patch_dir.join(format!("w{wave_idx}-{tid}.rollback.patch"));
                    let _ = preserve_patch(repo_dir, &wave_start_head, branch, &rp);
                    artifacts.push(rp.display().to_string());
                }
                let diag_file = patch_dir.join(format!("w{wave_idx}-rollback.diag.txt"));
                let rb_res = targeted_rollback_with_identity(
                    repo_dir,
                    &wave_start_ws,
                    &last_wave_commit,
                    &applied_owned,
                );
                let rb_ok = rb_res.is_ok();
                let rb_err_msg = rb_res.err().map(|e| e.to_string());
                let _ = fs::write(
                    &diag_file,
                    format!(
                        "wave={wave_idx} start={wave_start_head} merged={last_wave_commit} pm_ok={pm_ok} pm_err={pm_err_msg:?} rb_ok={rb_ok} err={rb_err_msg:?}\n"
                    ),
                );
                artifacts.push(diag_file.display().to_string());
                if rb_ok {
                    wave_rolled_back = true;
                    any_rolled_back = true;
                } else {
                    recovery_commands.push(format!(
                        "inspect {} and manually revert {wave_start_head}..{last_wave_commit}",
                        diag_file.display()
                    ));
                }

                let worker_diag = match (&pm_err_msg, &rb_err_msg) {
                    (Some(pm_err), Some(rb_err)) => Some(format!(
                        "post-merge verifier error: {pm_err}; rollback error: {rb_err}"
                    )),
                    (Some(pm_err), None) => Some(format!("post-merge verifier error: {pm_err}")),
                    (None, Some(rb_err)) => Some(rb_err.clone()),
                    (None, None) => None,
                };

                for (idx, _, mc) in &applied {
                    let w = ready[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let res_id = format!("res-{tid}");
                    let rp = patch_dir.join(format!("w{wave_idx}-{tid}.rollback.patch"));
                    failed_or_blocked_ids.insert(tid.clone());
                    store.execute_command(
                        &run_id,
                        Some(&format!("pm-{tid}")),
                        next_ts(),
                        Command::RecordPostMergeVerification {
                            task_id: tid.clone(),
                            attempt_id: aid.clone(),
                            status: if pm_ok {
                                VerificationStatus::Passed
                            } else {
                                VerificationStatus::Failed
                            },
                            exit_code: pm.exit_code,
                            tests_run: pm.tests_run,
                            tests_failed: pm.tests_failed,
                            summary: match &pm_err_msg {
                                Some(err) => format!("dag wave post-merge verifier error: {err}"),
                                None => "dag wave post-merge regression".into(),
                            },
                        },
                    )?;
                    if rb_ok {
                        store.execute_command(
                            &run_id,
                            Some(&format!("rb-{tid}")),
                            next_ts(),
                            Command::RecordMerge {
                                task_id: tid.clone(),
                                attempt_id: aid,
                                status: MergeStatus::RolledBack,
                                merged_commit: Some(mc.clone()),
                                patch_path: Some(rp.display().to_string()),
                                diagnostic: Some(match &pm_err_msg {
                                    Some(err) => format!(
                                        "non-destructive wave rollback after post-merge verifier error: {err}"
                                    ),
                                    None => "non-destructive wave rollback".into(),
                                }),
                            },
                        )?;
                    }
                    let (settled_amt, is_unk, _) = settle_or_mark_unknown(
                        &mut store,
                        &run_id,
                        &res_id,
                        budget_unit,
                        w.task.reserve_amount,
                        w.actual_cost,
                        if rb_ok {
                            "wave rolled back"
                        } else {
                            "wave rollback refused"
                        },
                        &mut next_ts,
                        &mut current_state,
                    )?;
                    if is_unk {
                        recovery_commands.push(format!(
                            "axon recover --db \"{}\" --run-id \"{run_id}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                            db_path.display()
                        ));
                    }
                    wave_outcomes.push(DagWorkerOutcome {
                        task_id: tid.clone(),
                        wave_index: wave_idx,
                        status: if rb_ok {
                            DagWorkerStatus::RolledBack
                        } else {
                            DagWorkerStatus::RollbackRefused
                        },
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        delivery_status: if rb_ok {
                            DeliveryStatus::RolledBack
                        } else {
                            DeliveryStatus::Blocked
                        },
                        merge_status: if rb_ok {
                            MergeStatus::RolledBack
                        } else {
                            MergeStatus::Applied
                        },
                        patch_path: Some(rp.display().to_string()),
                        diagnostic: worker_diag.clone(),
                        settled: settled_amt,
                    });
                }
                current_head = head_commit(repo_dir)?;
                current_ws = capture_workspace_identity(repo_dir)?;
            }
        }

        store.save_checkpoint(&run_id, next_ts())?;
        wave_reports.push(WaveReport {
            wave_index: wave_idx,
            task_ids: task_ids.clone(),
            wave_start_head,
            wave_end_head: current_head.clone(),
            post_merge_passed: wave_pm_passed,
            rolled_back: wave_rolled_back,
            workers: wave_outcomes,
        });

        if interrupt_after_wave == Some(wave_idx) && wave_idx + 1 < wave_plan.len() {
            interrupted_wave_out = Some(wave_idx);
            recovery_commands.push(format!(
                "axon replay --db \"{}\" --run-id \"{run_id}\" --json",
                db_path.display()
            ));
            wave_reports.extend(interrupted_waves(
                &wave_plan,
                wave_idx,
                &current_head,
                &worker_by_id,
            ));
            break;
        }
    }

    store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;
    let verify = SqliteStore::open_read_only(db_path)?.replay_verify(&run_id)?;
    let acct = &verify.budgets[0];
    let final_head = head_commit(repo_dir)?;

    Ok(SwarmDagReport {
        ok: verify.ok && !any_problem && !any_rolled_back && interrupted_wave_out.is_none(),
        run_id,
        pre_swarm_head,
        final_head,
        interrupted_after_wave: interrupted_wave_out,
        rolled_back: any_rolled_back,
        waves: wave_reports,
        artifacts,
        recovery_commands,
        replay_ok: verify.ok,
        available_budget: acct.available,
        settled_budget: acct.settled,
        reserved_budget: acct.reserved,
    })
}

fn record_unscheduled_failure(
    ready: &[&WorkerSpec],
    wave_idx: usize,
    diag: &str,
    failed_or_blocked_ids: &mut BTreeSet<String>,
    wave_outcomes: &mut Vec<DagWorkerOutcome>,
) {
    for w in ready {
        let tid = &w.task.task_id;
        failed_or_blocked_ids.insert(tid.clone());
        wave_outcomes.push(DagWorkerOutcome {
            task_id: tid.clone(),
            wave_index: wave_idx,
            status: DagWorkerStatus::Failed,
            owned_files: w.task.owned_files.iter().cloned().collect(),
            delivery_status: DeliveryStatus::Blocked,
            merge_status: MergeStatus::NotApplicable,
            patch_path: None,
            diagnostic: Some(diag.to_owned()),
            settled: 0,
        });
    }
}

fn interrupted_waves(
    wave_plan: &[Vec<String>],
    wave_idx: usize,
    current_head: &str,
    worker_by_id: &std::collections::BTreeMap<&str, &WorkerSpec>,
) -> Vec<WaveReport> {
    let mut wave_reports = Vec::new();
    for (rem_idx, rem_task_ids) in wave_plan.iter().enumerate().skip(wave_idx + 1) {
        let pending_workers = rem_task_ids
            .iter()
            .map(|tid| {
                let w = worker_by_id[tid.as_str()];
                DagWorkerOutcome {
                    task_id: tid.clone(),
                    wave_index: rem_idx,
                    status: DagWorkerStatus::InterruptedPending,
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    delivery_status: DeliveryStatus::Pending,
                    merge_status: MergeStatus::Pending,
                    patch_path: None,
                    diagnostic: Some(format!(
                        "parent interrupted after wave {wave_idx}; not scheduled"
                    )),
                    settled: 0,
                }
            })
            .collect();
        wave_reports.push(WaveReport {
            wave_index: rem_idx,
            task_ids: rem_task_ids.clone(),
            wave_start_head: current_head.to_owned(),
            wave_end_head: current_head.to_owned(),
            post_merge_passed: None,
            rolled_back: false,
            workers: pending_workers,
        });
    }
    wave_reports
}
