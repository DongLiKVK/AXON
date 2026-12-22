//! Concurrent multi-worker DAG orchestrator backed by `SqliteStore` and real `node --test`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;

use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use uuid::Uuid;

use crate::dag::{DagTaskSpec, SwarmDag, SwarmError, norm_ci, verify_diff_within_ownership};
use crate::worktree::{
    SwarmMergeOutcome, SwarmWorktreeOwnership, capture_changed_files, capture_workspace_identity,
    check_no_user_edit_overlap, commit_all, create_owned_worktree, head_commit, init_temp_git_repo,
    is_dirty_tracked, merge_branch_safely_with_identity, preserve_patch, remove_owned_worktree,
    targeted_rollback_with_identity,
};

/// Only the trusted caller supplies this control plane. Worker data cannot select a verifier.
pub trait SwarmControl: Sync {
    fn parallelism(&self) -> Result<usize, SwarmError> {
        Ok(8)
    }
    fn activity(&self, _active: usize, _started: usize) -> Result<(), SwarmError> {
        Ok(())
    }
    fn verify(
        &self,
        _stage: &str,
        repo: &Path,
        tests: &[String],
        cfg: &BenchConfig,
    ) -> Result<RunOutcome, SwarmError> {
        run_repo_tests(repo, tests, cfg)
    }
}

struct DefaultControl;
impl SwarmControl for DefaultControl {}

// A permit covers the entire worker (Git operations, verification and cleanup).
// Reductions drain running work. Poll even when every running test is blocked.
fn bounded<T: Send>(
    n: usize,
    control: &dyn SwarmControl,
    work: impl Fn(usize) -> Result<T, SwarmError> + Sync,
) -> Result<Vec<T>, SwarmError> {
    let mut results = Vec::with_capacity(n);
    let mut next = 0;
    let f = &work;
    thread::scope(|scope| {
        let mut threads = Vec::new();
        while results.len() < n {
            let cap = control.parallelism()?;
            if !(1..=32).contains(&cap) {
                return Err(SwarmError::Invariant("invalid worker cap".into()));
            }
            while next < n && threads.len() < cap {
                let idx = next;
                let h = thread::Builder::new().spawn_scoped(scope, move || f(idx))?;
                threads.push((idx, h));
                next += 1;
                control.activity(threads.len(), 1)?;
            }
            if let Some(i) = threads.iter().position(|(_, h)| h.is_finished()) {
                let (idx, h) = threads.swap_remove(i);
                let result = h
                    .join()
                    .map_err(|_| SwarmError::Invariant("worker panicked".into()))?;
                control.activity(threads.len(), 0)?;
                results.push((idx, result?));
            } else {
                thread::sleep(std::time::Duration::from_millis(15));
            }
        }
        Ok::<_, SwarmError>(())
    })?;
    results.sort_unstable_by_key(|(idx, _)| *idx);
    Ok(results.into_iter().map(|(_, t)| t).collect())
}

/// Declarative work item executed by a single isolated worktree worker thread.
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    pub task: DagTaskSpec,
    /// File contents the worker writes inside its isolated worktree (relative path -> content).
    pub edits: Vec<(String, String)>,
    /// Test file paths (relative to repo root) run inside the isolated worktree before merge.
    pub unit_tests: Vec<String>,
    /// Cost settled once attempt completes.
    pub actual_cost: u64,
}

/// Summary of one worker's verified lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerOutcomeSummary {
    pub task_id: String,
    pub owned_files: Vec<String>,
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub merge_status: MergeStatus,
    pub delivery_status: DeliveryStatus,
    pub patch_path: Option<String>,
    pub settled: u64,
}

/// Output of executing a concurrent swarm wave against a real Git repository and WAL ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDemoReport {
    pub ok: bool,
    #[serde(rename = "run_id")]
    pub run_id: String,
    pub pre_swarm_head: String,
    pub final_head: String,
    pub post_merge_passed: bool,
    pub rolled_back: bool,
    pub user_wip_intact: bool,
    pub user_untracked_intact: bool,
    pub workers: Vec<WorkerOutcomeSummary>,
    pub budget_unit: String,
    pub initial_budget: u64,
    pub available_budget: u64,
    pub settled_budget: u64,
    pub reserved_budget: u64,
}

struct PreparedWorker {
    idx: usize,
    branch: String,
    changed_files: Vec<String>,
    verify_outcome: RunOutcome,
    ownership_err: Option<String>,
}

#[allow(clippy::too_many_arguments)]
fn settle_or_mark_unknown(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    budget_unit: &str,
    reserved: u64,
    actual: u64,
    note: &str,
    next_ts: &mut impl FnMut() -> u64,
    current_state: &mut axon_core::KernelState,
) -> Result<(u64, bool, Option<String>), SwarmError> {
    let available = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    let cap = reserved.saturating_add(available);
    if actual > cap {
        let reason = format!(
            "budget overrun for {res_id}: reserved={reserved}, actual={actual}, available={available}; holding reservation pending reconciliation"
        );
        let out = store.execute_command(
            run_id,
            Some(&format!("unk-{res_id}")),
            next_ts(),
            Command::MarkBudgetUnknown {
                reservation_id: res_id.to_string(),
                reason: reason.clone(),
            },
        )?;
        *current_state = out.state;
        return Ok((0, true, Some(reason)));
    }
    match store.execute_command(
        run_id,
        Some(&format!("set-{res_id}")),
        next_ts(),
        Command::SettleBudget {
            reservation_id: res_id.to_string(),
            actual_amount: actual,
            note: Some(note.to_string()),
        },
    ) {
        Ok(out) => {
            *current_state = out.state;
            Ok((actual, false, None))
        }
        Err(axon_store::StoreError::Core(err @ axon_core::CoreError::BudgetOverrun { .. })) => {
            let reason = err.to_string();
            let out = store.execute_command(
                run_id,
                Some(&format!("unk-{res_id}")),
                next_ts(),
                Command::MarkBudgetUnknown {
                    reservation_id: res_id.to_string(),
                    reason: reason.clone(),
                },
            )?;
            *current_state = out.state;
            Ok((0, true, Some(reason)))
        }
        Err(e) => Err(SwarmError::Store(e)),
    }
}

fn cleanup_worktrees(repo_dir: &Path, wt_paths: &[(PathBuf, String, SwarmWorktreeOwnership)]) {
    for (_, _, owner) in wt_paths {
        let _ = remove_owned_worktree(repo_dir, owner, true);
    }
}

/// Execute a single concurrent wave of isolated worktree workers against `repo_dir`,
/// enforcing ownership, baseline-drift detection, post-merge verification, and safe targeted rollback.
#[allow(clippy::too_many_arguments)]
pub fn run_swarm_wave(
    repo_dir: &Path,
    patch_dir: &Path,
    db_path: &Path,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    post_merge_tests: &[String],
    inject_before_merge: Option<&dyn Fn(&Path)>,
) -> Result<SwarmDemoReport, SwarmError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let dag = SwarmDag {
        tasks: workers.iter().map(|w| w.task.clone()).collect(),
    };
    let waves = dag.validate()?;
    crate::guard::validate_writes(workers, post_merge_tests)?;
    if waves.len() != 1 {
        return Err(SwarmError::Invariant(
            "run_swarm_wave expects a single concurrent wave without cross-task dependencies"
                .into(),
        ));
    }

    let mut all_owned = BTreeSet::new();
    for w in workers {
        all_owned.extend(w.task.owned_files.iter().cloned());
    }
    check_no_user_edit_overlap(repo_dir, &all_owned)?;

    let baseline_ws = capture_workspace_identity(repo_dir)?;
    let pre_swarm_head = baseline_ws.head.commit().to_string();
    let run_id = format!("swarm_{}", Uuid::new_v4().simple());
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

    // Create all tasks up front before reserving budget so wave failure never leaves tasks running.
    for w in workers {
        let tid = &w.task.task_id;
        let out = store.execute_command(
            &run_id,
            Some(&format!("create-{tid}")),
            next_ts(),
            Command::CreateTask {
                task_id: tid.clone(),
                title: w.task.title.clone(),
            },
        )?;
        current_state = out.state;
    }

    let total_reserve = workers
        .iter()
        .try_fold(0u64, |acc, w| acc.checked_add(w.task.reserve_amount));
    let avail_before = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    let can_reserve_all = total_reserve.is_some_and(|need| need <= avail_before);
    if !can_reserve_all {
        store.save_checkpoint(&run_id, next_ts())?;
        store.checkpoint_wal()?;
        let verify = store.replay_verify(&run_id)?;
        let acct = &verify.budgets[0];
        let summaries = workers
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
        return Ok(SwarmDemoReport {
            ok: false,
            run_id,
            pre_swarm_head: pre_swarm_head.clone(),
            final_head: pre_swarm_head,
            post_merge_passed: false,
            rolled_back: false,
            user_wip_intact: true,
            user_untracked_intact: true,
            workers: summaries,
            budget_unit: acct.unit.clone(),
            initial_budget: acct.initial,
            available_budget: acct.available,
            settled_budget: acct.settled,
            reserved_budget: acct.reserved,
        });
    }

    // Reserve all workers first; release every already-reserved hold if any reservation fails.
    let mut reserved_ids: Vec<(String, String)> = Vec::with_capacity(workers.len());
    for w in workers {
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        match store.execute_command(
            &run_id,
            Some(&format!("reserve-{tid}")),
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
                reserved_ids.push((tid.clone(), res_id));
            }
            Err(err) => {
                for (_, prev_res) in reserved_ids.drain(..) {
                    let _ = store.execute_command(
                        &run_id,
                        Some(&format!("rel-{prev_res}")),
                        next_ts(),
                        Command::ReleaseBudget {
                            reservation_id: prev_res,
                            reason: "wave reservation aborted; compensating hold".into(),
                        },
                    );
                }
                let _ = store.save_checkpoint(&run_id, next_ts());
                let _ = store.checkpoint_wal();
                return Err(SwarmError::Store(err));
            }
        }
    }
    for (idx, w) in workers.iter().enumerate() {
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        match store.execute_command(
            &run_id,
            Some(&format!("dispatch-{tid}")),
            next_ts(),
            Command::DispatchAttempt {
                task_id: tid.clone(),
                attempt_id: format!("att-{tid}"),
                reservation_id: res_id,
                baseline_commit: pre_swarm_head.clone(),
            },
        ) {
            Ok(out) => current_state = out.state,
            Err(err) => {
                for (_, undispatched_res) in reserved_ids.drain(idx..) {
                    let _ = store.execute_command(
                        &run_id,
                        Some(&format!("rel-{undispatched_res}")),
                        next_ts(),
                        Command::ReleaseBudget {
                            reservation_id: undispatched_res,
                            reason: "wave dispatch aborted before execution".into(),
                        },
                    );
                }
                let _ = store.save_checkpoint(&run_id, next_ts());
                let _ = store.checkpoint_wal();
                return Err(SwarmError::Store(err));
            }
        }
    }

    // Create isolated worktrees sequentially (avoiding concurrent `.git/index.lock` races on `worktree add`),
    // then edit + run `node --test` in parallel threads!
    let wt_parent = TempDir::new()?;
    let mut wt_paths: Vec<(PathBuf, String, SwarmWorktreeOwnership)> =
        Vec::with_capacity(workers.len());
    for w in workers {
        let branch = format!("axon-swarm/{}/{}", run_id, w.task.task_id);
        let wt_dir = wt_parent.path().join(format!("wt-{}", w.task.task_id));
        match create_owned_worktree(
            repo_dir,
            &wt_dir,
            &branch,
            &pre_swarm_head,
            &run_id,
            &w.task.task_id,
        ) {
            Ok(owner) => wt_paths.push((wt_dir, branch, owner)),
            Err(err) => {
                cleanup_worktrees(repo_dir, &wt_paths);
                return Err(err);
            }
        }
    }

    let cfg = BenchConfig::default();
    let prepared_res: Result<Vec<PreparedWorker>, SwarmError> =
        bounded(workers.len(), &DefaultControl, |idx| {
            let w = &workers[idx];
            let wt_dir = &wt_paths[idx].0;
            let branch = &wt_paths[idx].1;
            let base = &pre_swarm_head;
            let cfg_ref = &cfg;
            crate::guard::write_edits(wt_dir, w)?;
            if is_dirty_tracked(wt_dir)? {
                let _ = commit_all(
                    wt_dir,
                    &format!("swarm({}): candidate edits", w.task.task_id),
                )?;
            }
            let changed_files = capture_changed_files(wt_dir, base, "HEAD")?;
            let ownership_err =
                verify_diff_within_ownership(&w.task.task_id, &changed_files, &w.task.owned_files)
                    .err()
                    .map(|e| e.to_string());
            let verify_outcome = run_repo_tests(wt_dir, &w.unit_tests, cfg_ref)?;
            Ok(PreparedWorker {
                idx,
                branch: branch.clone(),
                changed_files,
                verify_outcome,
                ownership_err,
            })
        });

    cleanup_worktrees(repo_dir, &wt_paths);
    let prepared = prepared_res?;

    // Check total wave cost capacity BEFORE merging any worker into the user repository.
    let wave_reserved_sum = workers
        .iter()
        .try_fold(0u64, |acc, w| acc.checked_add(w.task.reserve_amount));
    let wave_actual_sum = workers
        .iter()
        .try_fold(0u64, |acc, w| acc.checked_add(w.actual_cost));
    let avail_after_reserve = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    let wave_capacity = wave_reserved_sum.and_then(|r| avail_after_reserve.checked_add(r));
    let wave_overrun = match (wave_actual_sum, wave_capacity) {
        (Some(a), Some(c)) => a > c,
        _ => true,
    };
    if wave_overrun {
        fs::create_dir_all(patch_dir)?;
        let mut summaries = Vec::with_capacity(workers.len());
        for p in &prepared {
            let w = &workers[p.idx];
            let tid = &w.task.task_id;
            let aid = format!("att-{tid}");
            let patch_path = patch_dir.join(format!("{tid}.overrun.patch"));
            let _ = preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path);
            let exec_status = if p.ownership_err.is_some() {
                ExecutionStatus::Failed
            } else {
                ExecutionStatus::Succeeded
            };
            let out = store.execute_command(
                &run_id,
                Some(&format!("finish-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: exec_status,
                    summary: "wave aborted before merge due to budget overrun".into(),
                },
            )?;
            current_state = out.state;
            if exec_status == ExecutionStatus::Succeeded {
                let pre_ok = p.verify_outcome.infra_error.is_none() && p.verify_outcome.passed;
                let vout = store.execute_command(
                    &run_id,
                    Some(&format!("verify-{tid}")),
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
                        summary: "isolated worktree node --test (not merged due to wave overrun)"
                            .into(),
                    },
                )?;
                current_state = vout.state;
            }
        }
        // Settle refunding/within-reserve workers first so surplus returns to available before checking overrun workers.
        let mut settle_order: Vec<&PreparedWorker> = prepared.iter().collect();
        settle_order.sort_by_key(|p| {
            let w = &workers[p.idx];
            u8::from(w.actual_cost > w.task.reserve_amount)
        });
        for p in settle_order {
            let w = &workers[p.idx];
            let tid = &w.task.task_id;
            let res_id = format!("res-{tid}");
            let (settled_amt, _, _) = settle_or_mark_unknown(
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
            let pre_ok = p.ownership_err.is_none()
                && p.verify_outcome.infra_error.is_none()
                && p.verify_outcome.passed;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: if p.ownership_err.is_some() {
                    ExecutionStatus::Failed
                } else {
                    ExecutionStatus::Succeeded
                },
                verification_status: if p.ownership_err.is_some() {
                    VerificationStatus::NotRun
                } else if pre_ok {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: Some(
                    patch_dir
                        .join(format!("{tid}.overrun.patch"))
                        .display()
                        .to_string(),
                ),
                settled: settled_amt,
            });
        }
        store.save_checkpoint(&run_id, next_ts())?;
        store.checkpoint_wal()?;
        let verify = store.replay_verify(&run_id)?;
        let acct = &verify.budgets[0];
        let final_head = head_commit(repo_dir)?;
        summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        return Ok(SwarmDemoReport {
            ok: false,
            run_id,
            pre_swarm_head,
            final_head,
            post_merge_passed: false,
            rolled_back: false,
            user_wip_intact: true,
            user_untracked_intact: true,
            workers: summaries,
            budget_unit: acct.unit.clone(),
            initial_budget: acct.initial,
            available_budget: acct.available,
            settled_budget: acct.settled,
            reserved_budget: acct.reserved,
        });
    }

    // Optional fault/drift injection right before merging.
    if let Some(hook) = inject_before_merge {
        hook(repo_dir);
    }

    let mut applied_workers: Vec<(usize, String, String)> = Vec::new(); // (idx, branch, merged_commit)
    let mut applied_owned_files: BTreeSet<String> = BTreeSet::new();
    let mut summaries = Vec::with_capacity(workers.len());
    let mut last_merged_commit = pre_swarm_head.clone();
    let mut expected_ws = baseline_ws.clone();
    let mut any_failed_or_blocked = false;

    for p in &prepared {
        let w = &workers[p.idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let res_id = format!("res-{tid}");

        if let Some(err_msg) = &p.ownership_err {
            any_failed_or_blocked = true;
            let patch_path = patch_dir.join(format!("{tid}.patch"));
            preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path)?;
            store.execute_command(
                &run_id,
                Some(&format!("finish-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: ExecutionStatus::Failed,
                    summary: err_msg.clone(),
                },
            )?;
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "ownership violation",
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Failed,
                verification_status: VerificationStatus::NotRun,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Failed,
                patch_path: Some(patch_path.display().to_string()),
                settled: settled_amt,
            });
            continue;
        }

        store.execute_command(
            &run_id,
            Some(&format!("finish-{tid}")),
            next_ts(),
            Command::FinishExecution {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: ExecutionStatus::Succeeded,
                summary: format!("changed {} file(s)", p.changed_files.len()),
            },
        )?;

        let pre_ver_status = if p.verify_outcome.infra_error.is_none() && p.verify_outcome.passed {
            VerificationStatus::Passed
        } else {
            VerificationStatus::Failed
        };
        store.execute_command(
            &run_id,
            Some(&format!("verify-{tid}")),
            next_ts(),
            Command::RecordVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: pre_ver_status,
                exit_code: p.verify_outcome.exit_code,
                tests_run: p.verify_outcome.tests_run,
                tests_failed: p.verify_outcome.tests_failed,
                summary: "isolated worktree node --test".into(),
            },
        )?;
        if pre_ver_status != VerificationStatus::Passed {
            any_failed_or_blocked = true;
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "pre-merge verification failed",
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Pending,
                patch_path: None,
                settled: settled_amt,
            });
            continue;
        }

        // Check full workspace/branch identity matches either pre_swarm baseline or our own previous merge commit on the same branch/worktree.
        let observed_ws = capture_workspace_identity(repo_dir)?;
        let observed = observed_ws.head.commit().to_string();
        let baseline_ok = observed_ws == expected_ws;
        let patch_path = patch_dir.join(format!("{tid}.patch"));
        if !baseline_ok {
            any_failed_or_blocked = true;
            preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path)?;
            store.execute_command(
                &run_id,
                Some(&format!("baseline-{tid}")),
                next_ts(),
                Command::RecordBaselineCheck {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    observed_commit: observed,
                    clean: false,
                    reason: Some(format!(
                        "main workspace/branch drifted before swarm merge: expected=({}), observed=({})",
                        expected_ws.describe(),
                        observed_ws.describe()
                    )),
                },
            )?;
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "baseline drifted",
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                merge_status: MergeStatus::Drifted,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: Some(patch_path.display().to_string()),
                settled: settled_amt,
            });
            continue;
        }

        store.execute_command(
            &run_id,
            Some(&format!("baseline-{tid}")),
            next_ts(),
            Command::RecordBaselineCheck {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                observed_commit: pre_swarm_head.clone(),
                clean: true,
                reason: None,
            },
        )?;

        match merge_branch_safely_with_identity(
            repo_dir,
            &pre_swarm_head,
            &expected_ws,
            &p.branch,
            &patch_path,
            &format!("merge(swarm): {tid}"),
            None,
        )? {
            SwarmMergeOutcome::Applied { merged_commit } => {
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Applied,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: None,
                        diagnostic: None,
                    },
                )?;
                last_merged_commit = merged_commit.clone();
                expected_ws = baseline_ws.with_commit(merged_commit.clone());
                applied_owned_files.extend(w.task.owned_files.iter().cloned());
                applied_workers.push((p.idx, p.branch.clone(), merged_commit));
            }
            SwarmMergeOutcome::Drifted {
                patch_path: pp,
                diagnostic,
                ..
            } => {
                any_failed_or_blocked = true;
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Drifted,
                        merged_commit: None,
                        patch_path: Some(pp.clone()),
                        diagnostic: Some(diagnostic),
                    },
                )?;
                let (settled_amt, _, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "baseline drifted during CAS merge",
                    &mut next_ts,
                    &mut current_state,
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Drifted,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: settled_amt,
                });
            }
            SwarmMergeOutcome::Conflict {
                patch_path: pp,
                diagnostic,
            } => {
                any_failed_or_blocked = true;
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Conflict,
                        merged_commit: None,
                        patch_path: Some(pp.clone()),
                        diagnostic: Some(diagnostic),
                    },
                )?;
                let (settled_amt, _, _) = settle_or_mark_unknown(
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
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Conflict,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: settled_amt,
                });
            }
        }
    }

    // Run combined post-merge verification over all applied workers.
    let mut rolled_back = false;
    let mut post_merge_passed = false;
    if !applied_workers.is_empty() {
        let pm = run_repo_tests(repo_dir, post_merge_tests, &cfg)?;
        post_merge_passed = pm.infra_error.is_none() && pm.passed;

        if post_merge_passed && !any_failed_or_blocked {
            for (idx, _branch, _mc) in &applied_workers {
                let w = &workers[*idx];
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
                        summary: "combined post-merge suite passed".into(),
                    },
                )?;
                current_state = out.state;
            }
            // Settle ALL applied workers (refunding first) BEFORE recording delivery on any worker.
            let mut order: Vec<(usize, String, String)> = applied_workers.clone();
            order.sort_by_key(|(idx, _, _)| {
                let w = &workers[*idx];
                u8::from(w.actual_cost > w.task.reserve_amount)
            });
            let mut settled_map = std::collections::BTreeMap::new();
            let mut any_settle_unknown = false;
            for (idx, _branch, _mc) in &order {
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let res_id = format!("res-{tid}");
                let (amt, is_unk, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "delivered",
                    &mut next_ts,
                    &mut current_state,
                )?;
                settled_map.insert(tid.clone(), amt);
                if is_unk {
                    any_settle_unknown = true;
                }
            }
            if any_settle_unknown {
                any_failed_or_blocked = true;
                for (idx, branch, _mc) in &applied_workers {
                    let tid = &workers[*idx].task.task_id;
                    let _ = preserve_patch(
                        repo_dir,
                        &pre_swarm_head,
                        branch,
                        &patch_dir.join(format!("{tid}.rollback.patch")),
                    );
                }
                let rb_ok = targeted_rollback_with_identity(
                    repo_dir,
                    &baseline_ws,
                    &last_merged_commit,
                    &applied_owned_files,
                )
                .is_ok();
                if rb_ok {
                    rolled_back = true;
                }
                for (idx, _branch, mc) in &applied_workers {
                    let w = &workers[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let pp = patch_dir.join(format!("{tid}.rollback.patch"));
                    if rb_ok {
                        let _ = store.execute_command(
                            &run_id,
                            Some(&format!("rb-{tid}")),
                            next_ts(),
                            Command::RecordMerge {
                                task_id: tid.clone(),
                                attempt_id: aid,
                                status: MergeStatus::RolledBack,
                                merged_commit: Some(mc.clone()),
                                patch_path: Some(pp.display().to_string()),
                                diagnostic: Some("settlement overrun rolled back wave".into()),
                            },
                        )?;
                    }
                    summaries.push(WorkerOutcomeSummary {
                        task_id: tid.clone(),
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        execution_status: ExecutionStatus::Succeeded,
                        verification_status: VerificationStatus::Passed,
                        merge_status: if rb_ok {
                            MergeStatus::RolledBack
                        } else {
                            MergeStatus::Applied
                        },
                        delivery_status: if rb_ok {
                            DeliveryStatus::RolledBack
                        } else {
                            DeliveryStatus::Blocked
                        },
                        patch_path: Some(pp.display().to_string()),
                        settled: settled_map.get(tid).copied().unwrap_or(0),
                    });
                }
            } else {
                for (idx, _branch, _mc) in &applied_workers {
                    let w = &workers[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let _ = store.execute_command(
                        &run_id,
                        Some(&format!("deliver-{tid}")),
                        next_ts(),
                        Command::RecordDelivery {
                            task_id: tid.clone(),
                            attempt_id: aid,
                        },
                    )?;
                    summaries.push(WorkerOutcomeSummary {
                        task_id: tid.clone(),
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        execution_status: ExecutionStatus::Succeeded,
                        verification_status: VerificationStatus::Passed,
                        merge_status: MergeStatus::Applied,
                        delivery_status: DeliveryStatus::Delivered,
                        patch_path: None,
                        settled: w.actual_cost,
                    });
                }
            }
        } else {
            // Preserve forensic patches and perform non-destructive targeted rollback of swarm-owned files only.
            for (idx, branch, _mc) in &applied_workers {
                let tid = &workers[*idx].task.task_id;
                preserve_patch(
                    repo_dir,
                    &pre_swarm_head,
                    branch,
                    &patch_dir.join(format!("{tid}.rollback.patch")),
                )?;
            }
            let rb_res = targeted_rollback_with_identity(
                repo_dir,
                &baseline_ws,
                &last_merged_commit,
                &applied_owned_files,
            );
            let rb_ok = rb_res.is_ok();
            let rb_err_msg = rb_res.err().map(|e| e.to_string());
            if rb_ok {
                rolled_back = true;
            } else {
                any_failed_or_blocked = true;
                let diag_file = patch_dir.join("wave-rollback-refused.diag.txt");
                let _ = fs::write(
                    &diag_file,
                    format!(
                        "wave rollback refused\nbaseline={pre_swarm_head}\nmerged={last_merged_commit}\nerr={rb_err_msg:?}\n"
                    ),
                );
            }
            for (idx, _branch, mc) in &applied_workers {
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let aid = format!("att-{tid}");
                let res_id = format!("res-{tid}");
                let pp = patch_dir.join(format!("{tid}.rollback.patch"));
                store.execute_command(
                    &run_id,
                    Some(&format!("pm-{tid}")),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: if post_merge_passed {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: if rb_ok {
                            "post-merge regression triggered targeted rollback".into()
                        } else {
                            format!(
                                "post-merge regression rollback refused: {}",
                                rb_err_msg.as_deref().unwrap_or("unknown error")
                            )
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
                            patch_path: Some(pp.display().to_string()),
                            diagnostic: Some(
                                "targeted rollback restored swarm-owned files only".into(),
                            ),
                        },
                    )?;
                }
                let (settled_amt, _, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    if rb_ok {
                        "rolled back"
                    } else {
                        "rollback refused"
                    },
                    &mut next_ts,
                    &mut current_state,
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: if rb_ok {
                        MergeStatus::RolledBack
                    } else {
                        MergeStatus::Applied
                    },
                    delivery_status: if rb_ok {
                        DeliveryStatus::RolledBack
                    } else {
                        DeliveryStatus::Blocked
                    },
                    patch_path: Some(pp.display().to_string()),
                    settled: settled_amt,
                });
            }
        }
    }

    store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;
    let verify = store.replay_verify(&run_id)?;
    let acct = &verify.budgets[0];
    let final_head = head_commit(repo_dir)?;
    summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));

    Ok(SwarmDemoReport {
        ok: verify.ok && !rolled_back && !any_failed_or_blocked && post_merge_passed,
        run_id,
        pre_swarm_head,
        final_head,
        post_merge_passed,
        rolled_back,
        user_wip_intact: true,
        user_untracked_intact: true,
        workers: summaries,
        budget_unit: acct.unit.clone(),
        initial_budget: acct.initial,
        available_budget: acct.available,
        settled_budget: acct.settled,
        reserved_budget: acct.reserved,
    })
}

/// Self-contained 2-worker concurrent delivery demo with uncommitted tracked & untracked user files.
pub fn run_concurrent_demo(db_path: &Path) -> Result<SwarmDemoReport, SwarmError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let sandbox = TempDir::new()?;
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(repo.join("src"))?;
    fs::create_dir_all(repo.join("test"))?;
    init_temp_git_repo(&repo)?;

    fs::write(
        repo.join("src/alpha.mjs"),
        "export function alpha(x) { return x - 1 }\n",
    )?;
    fs::write(
        repo.join("src/beta.mjs"),
        "export function beta(x) { return x + 1 }\n",
    )?;
    fs::write(
        repo.join("src/user_wip.mjs"),
        "export const wip = 'committed'\n",
    )?;
    fs::write(
        repo.join("test/alpha.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\ntest('alpha doubles', () => assert.equal(alpha(4), 8))\n",
    )?;
    fs::write(
        repo.join("test/beta.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { beta } from '../src/beta.mjs'\ntest('beta triples', () => assert.equal(beta(4), 12))\n",
    )?;
    fs::write(
        repo.join("test/integration.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\nimport { beta } from '../src/beta.mjs'\ntest('alpha + beta', () => assert.equal(alpha(4) + beta(4), 20))\n",
    )?;
    let _ = commit_all(&repo, "chore: initial multi-worker demo repo")?;

    // Uncommitted tracked user edit + untracked user note (must remain byte-for-byte intact!).
    let wip_expected = "export const wip = 'user-unsaved-edit'\n";
    let note_expected = "user notes must never be lost\n";
    fs::write(repo.join("src/user_wip.mjs"), wip_expected)?;
    fs::write(repo.join("USER_NOTES.txt"), note_expected)?;

    let workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-alpha".into(),
                title: "Fix alpha()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/alpha.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/alpha.mjs".into(),
                "export function alpha(x) { return x * 2 }\n".into(),
            )],
            unit_tests: vec!["test/alpha.test.mjs".into()],
            actual_cost: 11,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-beta".into(),
                title: "Fix beta()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/beta.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/beta.mjs".into(),
                "export function beta(x) { return x * 3 }\n".into(),
            )],
            unit_tests: vec!["test/beta.test.mjs".into()],
            actual_cost: 13,
        },
    ];

    let patch_dir = sandbox.path().join("patches");
    let mut report = run_swarm_wave(
        &repo,
        &patch_dir,
        db_path,
        100,
        "demo_logical_units",
        &workers,
        &[
            "test/alpha.test.mjs".into(),
            "test/beta.test.mjs".into(),
            "test/integration.test.mjs".into(),
        ],
        None,
    )?;

    report.user_wip_intact = fs::read_to_string(repo.join("src/user_wip.mjs"))? == wip_expected;
    report.user_untracked_intact =
        fs::read_to_string(repo.join("USER_NOTES.txt"))? == note_expected;
    report.ok = report.ok && report.user_wip_intact && report.user_untracked_intact;
    Ok(report)
}

fn run_repo_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, SwarmError> {
    let all_files = axon_bench::sandbox::node_inputs(repo_dir)?;
    let test_ci: BTreeSet<String> = test_files.iter().map(|t| norm_ci(t)).collect();
    let mut code = std::collections::BTreeMap::new();
    let mut tests = std::collections::BTreeMap::new();
    for (rel, content) in all_files {
        if test_ci.contains(&norm_ci(&rel)) {
            tests.insert(rel, content);
        } else {
            code.insert(rel, content);
        }
    }
    for rel in test_files {
        if !tests.keys().any(|k| norm_ci(k) == norm_ci(rel)) {
            return Err(SwarmError::Invariant(format!(
                "missing protected sandbox test {rel}"
            )));
        }
    }
    Ok(run_task_variant(&code, &tests, cfg))
}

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
        let total_wave_reserve = ready
            .iter()
            .try_fold(0u64, |acc, w| acc.checked_add(w.task.reserve_amount));
        let avail_before = current_state
            .budgets
            .get(budget_unit)
            .map_or(0, |b| b.available);
        if !total_wave_reserve.is_some_and(|need| need <= avail_before) {
            any_problem = true;
            let diag = format!(
                "insufficient wave budget before dispatch: required={total_wave_reserve:?}, available={avail_before}"
            );
            recovery_commands.push(format!(
                "axon replay --db \"{}\" --run-id \"{run_id}\" --json",
                db_path.display()
            ));
            for w in &ready {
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
                    diagnostic: Some(diag.clone()),
                    settled: 0,
                });
            }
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
        let mut reserved_ids: Vec<(String, String)> = Vec::with_capacity(ready.len());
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
                    reserved_ids.push((tid.clone(), res_id));
                }
                Err(err) => {
                    reserve_err = Some(err.to_string());
                    for (_, prev_res) in reserved_ids.drain(..) {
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
            for w in &ready {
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
                    diagnostic: Some(diag.clone()),
                    settled: 0,
                });
            }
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

        // Dispatch ready workers only after the entire wave's budget is reserved.
        for (idx, w) in ready.iter().enumerate() {
            let tid = &w.task.task_id;
            let res_id = format!("res-{tid}");
            match store.execute_command(
                &run_id,
                Some(&format!("disp-{tid}")),
                next_ts(),
                Command::DispatchAttempt {
                    task_id: tid.clone(),
                    attempt_id: format!("att-{tid}"),
                    reservation_id: res_id,
                    baseline_commit: wave_start_head.clone(),
                },
            ) {
                Ok(out) => current_state = out.state,
                Err(err) => {
                    for (_, undispatched_res) in reserved_ids.drain(idx..) {
                        let _ = store.execute_command(
                            &run_id,
                            Some(&format!("rel-{undispatched_res}")),
                            next_ts(),
                            Command::ReleaseBudget {
                                reservation_id: undispatched_res,
                                reason: "wave dispatch aborted before execution".into(),
                            },
                        );
                    }
                    let _ = store.save_checkpoint(&run_id, next_ts());
                    let _ = store.checkpoint_wal();
                    return Err(SwarmError::Store(err));
                }
            }
        }

        let wt_parent = TempDir::new()?;
        let mut wt_paths: Vec<(PathBuf, String, SwarmWorktreeOwnership)> =
            Vec::with_capacity(ready.len());
        for w in &ready {
            let branch = format!("axon-dag/{}/w{}/{}", run_id, wave_idx, w.task.task_id);
            let wt_dir = wt_parent.path().join(format!("wt-{}", w.task.task_id));
            match create_owned_worktree(
                repo_dir,
                &wt_dir,
                &branch,
                &wave_start_head,
                &run_id,
                &w.task.task_id,
            ) {
                Ok(owner) => wt_paths.push((wt_dir, branch, owner)),
                Err(err) => {
                    cleanup_worktrees(repo_dir, &wt_paths);
                    return Err(err);
                }
            }
        }

        let prepared_res: Result<Vec<PreparedWorker>, SwarmError> =
            bounded(ready.len(), control, |idx| {
                let w = &ready[idx];
                let wt_dir = &wt_paths[idx].0;
                let branch = &wt_paths[idx].1;
                let base = &wave_start_head;
                let cfg_ref = &cfg;
                crate::guard::write_edits(wt_dir, w)?;
                if is_dirty_tracked(wt_dir)? {
                    let _ = commit_all(
                        wt_dir,
                        &format!("dag(w{wave_idx}/{}): edits", w.task.task_id),
                    )?;
                }
                let changed_files = capture_changed_files(wt_dir, base, "HEAD")?;
                let ownership_err = verify_diff_within_ownership(
                    &w.task.task_id,
                    &changed_files,
                    &w.task.owned_files,
                )
                .err()
                .map(|e| e.to_string());
                let verify_outcome =
                    control.verify(&w.task.task_id, wt_dir, &w.unit_tests, cfg_ref)?;
                Ok(PreparedWorker {
                    idx,
                    branch: branch.clone(),
                    changed_files,
                    verify_outcome,
                    ownership_err,
                })
            });

        cleanup_worktrees(repo_dir, &wt_paths);
        let prepared = prepared_res?;

        // Check total wave settlement capacity BEFORE merging any worker into the repository.
        let wave_reserved_sum = ready
            .iter()
            .try_fold(0u64, |acc, w| acc.checked_add(w.task.reserve_amount));
        let wave_actual_sum = ready
            .iter()
            .try_fold(0u64, |acc, w| acc.checked_add(w.actual_cost));
        let avail_after_reserve = current_state
            .budgets
            .get(budget_unit)
            .map_or(0, |b| b.available);
        let wave_capacity = wave_reserved_sum.and_then(|r| avail_after_reserve.checked_add(r));
        let wave_overrun = match (wave_actual_sum, wave_capacity) {
            (Some(a), Some(c)) => a > c,
            _ => true,
        };
        if wave_overrun {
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
                let exec_status = if p.ownership_err.is_some() {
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
                        summary: "wave aborted before merge due to budget overrun".into(),
                    },
                )?;
                current_state = out.state;
                if exec_status == ExecutionStatus::Succeeded {
                    let pre_ok = p.verify_outcome.infra_error.is_none() && p.verify_outcome.passed;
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
            let mut settle_order: Vec<&PreparedWorker> = prepared.iter().collect();
            settle_order.sort_by_key(|p| {
                let w = ready[p.idx];
                u8::from(w.actual_cost > w.task.reserve_amount)
            });
            for p in settle_order {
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
                    diagnostic: unk_reason.or_else(|| {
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

            if let Some(err_msg) = &p.ownership_err {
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
                    "ownership violation",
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
            let pre_ok = p.verify_outcome.infra_error.is_none() && p.verify_outcome.passed;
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
            let pm = control.verify("post-merge", repo_dir, post_merge_tests, &cfg)?;
            let pm_ok = pm.infra_error.is_none() && pm.passed;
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
                let mut settle_order = applied.clone();
                settle_order.sort_by_key(|(idx, _, _)| {
                    let w = ready[*idx];
                    u8::from(w.actual_cost > w.task.reserve_amount)
                });
                let mut settled_map = std::collections::BTreeMap::new();
                let mut any_settle_unknown = false;
                for (idx, _, _) in &settle_order {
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
                        "wave={wave_idx} start={wave_start_head} merged={last_wave_commit} pm_ok={pm_ok} rb_ok={rb_ok} err={rb_err_msg:?}\n"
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
                            summary: "dag wave post-merge regression".into(),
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
                                diagnostic: Some("non-destructive wave rollback".into()),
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
                        diagnostic: rb_err_msg.clone(),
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
                    wave_start_head: current_head.clone(),
                    wave_end_head: current_head.clone(),
                    post_merge_passed: None,
                    rolled_back: false,
                    workers: pending_workers,
                });
            }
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
