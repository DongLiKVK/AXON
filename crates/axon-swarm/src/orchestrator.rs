//! Concurrent multi-worker DAG orchestrator backed by `SqliteStore` and real `node --test`.

use crate::dag::{DagTaskSpec, SwarmError, verify_diff_within_ownership};
#[cfg(test)]
use crate::dispatch_policy::decide_dispatch_admission;
use crate::dispatch_policy::{
    AdaptiveAdmissionInput, DispatchCapAction, SingleSettlementAction, WaveCostDecision,
    WorkerAbortInput, WorkerBudgetSpec, decide_adaptive_dispatch_admission,
    decide_single_settlement, evaluate_wave_cost, plan_aborted_wave_reconciliation,
};
use crate::spin_breaker::{DEFAULT_ZERO_PROGRESS_ROUNDS, SpinBreakerDecision, SpinCircuitBreaker};
use crate::worktree::{
    SwarmWorktreeOwnership, capture_changed_files, commit_all, create_owned_worktree,
    is_dirty_tracked, preserve_patch, remove_owned_worktree,
};
use axon_bench::{BenchConfig, RunOutcome};
use axon_core::{Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::{fs, thread};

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
    fn integration_depends(&self, _task_id: &str) -> Vec<String> {
        Vec::new()
    }
    fn concurrency_mode(&self) -> crate::dispatch_policy::ConcurrencyMode {
        crate::dispatch_policy::ConcurrencyMode::Fixed
    }
    fn pending_verify_count(&self) -> usize {
        0
    }
    fn queued_depth(&self) -> usize {
        0
    }
    fn observe_progress(
        &self,
        _active: usize,
        _completed: usize,
    ) -> Option<crate::spin_breaker::ProgressObservation> {
        None
    }
    fn acceptance_receipt_override(
        &self,
        _task_id: &str,
    ) -> Option<crate::acceptance::AcceptanceReceipt> {
        None
    }
}

pub(super) struct DefaultControl;
impl SwarmControl for DefaultControl {}

// A permit covers the entire worker (Git operations, verification and cleanup).
// Reductions drain running work. Poll even when every running test is blocked.
#[cfg(test)]
pub(super) fn bounded<T: Send>(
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
            match decide_dispatch_admission(cap, next, n, threads.len(), false) {
                DispatchCapAction::InvalidCap(_) => {
                    return Err(SwarmError::Invariant("invalid worker cap".into()));
                }
                DispatchCapAction::AdmitRange(range) => {
                    for idx in range {
                        let h = thread::Builder::new().spawn_scoped(scope, move || f(idx))?;
                        threads.push((idx, h));
                        next = idx + 1;
                        control.activity(threads.len(), 1)?;
                    }
                }
                DispatchCapAction::DrainOnly => {}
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

pub(super) struct PreparedWorker {
    pub(super) idx: usize,
    pub(super) branch: String,
    pub(super) changed_files: Vec<String>,
    pub(super) verify_outcome: RunOutcome,
    pub(super) candidate_err: Option<String>,
    #[allow(dead_code)]
    pub(super) candidate_tree_digest: String,
    #[allow(dead_code)]
    pub(super) generation: u64,
}

pub(super) fn outcome_passed(outcome: &RunOutcome) -> bool {
    // Allow `tests_skipped > 0`: CLI Cargo test output reports `ignored` separately
    // without counting them in `tests_run`, which is a normal passing path.
    outcome.passed
        && outcome.infra_error.is_none()
        && outcome.exit_code == Some(0)
        && outcome.tests_run > 0
        && outcome.tests_passed == outcome.tests_run
        && outcome.tests_failed == 0
        && outcome.tests_cancelled == 0
        && outcome.tests_todo == 0
}

#[allow(clippy::too_many_arguments)]
pub(super) fn settle_or_mark_unknown(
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
    let actual = match decide_single_settlement(res_id, reserved, available, actual) {
        SingleSettlementAction::Settle { actual } => actual,
        SingleSettlementAction::MarkUnknown { reason } => {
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
    };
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

#[cfg(test)]
pub(super) fn cleanup_worktrees(
    repo_dir: &Path,
    wt_paths: &[(PathBuf, String, SwarmWorktreeOwnership)],
) {
    for (_, _, owner) in wt_paths {
        let _ = remove_owned_worktree(repo_dir, owner, true);
    }
}

struct NotifyOnExit {
    tx: std::sync::mpsc::Sender<usize>,
    idx: usize,
}

impl Drop for NotifyOnExit {
    fn drop(&mut self) {
        let _ = self.tx.send(self.idx);
    }
}

type WorkerThread<'scope> = (
    usize,
    thread::ScopedJoinHandle<'scope, Result<PreparedWorker, SwarmError>>,
    SwarmWorktreeOwnership,
);

const WORKTREE_OP_CHUNK_SIZE: usize = 12;

fn remove_worktrees_parallel(repo: &Path, owners: Vec<SwarmWorktreeOwnership>) {
    if owners.is_empty() {
        return;
    }
    if owners.len() == 1 {
        let _ = remove_owned_worktree(repo, &owners[0], true);
        return;
    }
    for chunk in owners.chunks(WORKTREE_OP_CHUNK_SIZE) {
        thread::scope(|scope| {
            for owner in chunk {
                if thread::Builder::new()
                    .spawn_scoped(scope, move || {
                        let _ = remove_owned_worktree(repo, owner, true);
                    })
                    .is_err()
                {
                    let _ = remove_owned_worktree(repo, owner, true);
                }
            }
        });
    }
}

fn drain_finished_workers(
    repo: &Path,
    threads: &mut Vec<WorkerThread<'_>>,
    outcomes: &mut [Option<Result<PreparedWorker, String>>],
    abort_err: &mut Option<SwarmError>,
    completed: &mut usize,
    control: &dyn SwarmControl,
) -> bool {
    let mut drained_any = false;
    loop {
        let mut to_remove: Vec<SwarmWorktreeOwnership> = Vec::new();
        while let Some(i) = threads.iter().position(|(_, h, _)| h.is_finished()) {
            drained_any = true;
            let (idx, h, owner) = threads.swap_remove(i);
            let joined = h
                .join()
                .unwrap_or_else(|_| Err(SwarmError::Invariant("worker panicked".into())));
            to_remove.push(owner);
            if abort_err.is_none()
                && let Err(err) = control.activity(threads.len(), 0)
            {
                abort_err.get_or_insert(err);
            }
            match joined {
                Ok(prepared) => outcomes[idx] = Some(Ok(prepared)),
                Err(err) => {
                    outcomes[idx] = Some(Err(err.to_string()));
                    abort_err.get_or_insert(err);
                }
            }
            *completed += 1;
        }
        if to_remove.is_empty() {
            break;
        }
        remove_worktrees_parallel(repo, to_remove);
    }
    drained_any
}

fn collect_prepared_outcomes(
    outcomes: Vec<Option<Result<PreparedWorker, String>>>,
) -> Result<Vec<PreparedWorker>, SwarmError> {
    let mut prepared = Vec::with_capacity(outcomes.len());
    for item in outcomes {
        match item {
            Some(Ok(p)) => prepared.push(p),
            Some(Err(msg)) => {
                return Err(SwarmError::Invariant(format!(
                    "worker failed without abort error: {msg}"
                )));
            }
            None => {
                return Err(SwarmError::Invariant(
                    "worker missing outcome after wave completion".into(),
                ));
            }
        }
    }
    prepared.sort_unstable_by_key(|p| p.idx);
    Ok(prepared)
}

/// Operations that run only after the whole wave has been reserved.
/// A single wave and a DAG wave use different branch names and event keys.
pub(super) struct ReservedWave<'a> {
    pub(super) workers: &'a [&'a WorkerSpec],
    pub(super) run_id: &'a str,
    pub(super) baseline: &'a str,
    pub(super) index: Option<usize>,
}

impl ReservedWave<'_> {
    pub(super) fn dispatch_one(
        &self,
        idx: usize,
        store: &mut SqliteStore,
        current_state: &mut axon_core::KernelState,
        next_ts: &mut impl FnMut() -> u64,
    ) -> Result<(), SwarmError> {
        let prefix = if self.index.is_some() {
            "disp"
        } else {
            "dispatch"
        };
        let tid = &self.workers[idx].task.task_id;
        let out = store.execute_command(
            self.run_id,
            Some(&format!("{prefix}-{tid}")),
            next_ts(),
            Command::DispatchAttempt {
                task_id: tid.clone(),
                attempt_id: format!("att-{tid}"),
                reservation_id: format!("res-{tid}"),
                baseline_commit: self.baseline.to_owned(),
            },
        )?;
        *current_state = out.state;
        Ok(())
    }

    fn is_transient_git_lock_err(err: &SwarmError) -> bool {
        matches!(
            err,
            SwarmError::GitFailed { stderr, .. }
                if (stderr.contains("Unable to create") && stderr.contains(".lock"))
                    || stderr.contains("cannot lock ref")
        )
    }

    fn create_single_worktree(
        &self,
        repo: &Path,
        parent: &Path,
        idx: usize,
    ) -> Result<(PathBuf, String, SwarmWorktreeOwnership), SwarmError> {
        let tid = &self.workers[idx].task.task_id;
        let branch = match self.index {
            None => format!("axon-swarm/{}/{tid}", self.run_id),
            Some(i) => format!("axon-dag/{}/w{i}/{tid}", self.run_id),
        };
        let dir = parent.join(format!("wt-{tid}"));
        let owner = create_owned_worktree(repo, &dir, &branch, self.baseline, self.run_id, tid)?;
        Ok((dir, branch, owner))
    }

    fn create_single_worktree_with_retry(
        &self,
        repo: &Path,
        parent: &Path,
        idx: usize,
    ) -> Result<(PathBuf, String, SwarmWorktreeOwnership), SwarmError> {
        const BACKOFF_MS: [u64; 3] = [40, 80, 160];
        for attempt in 0..=BACKOFF_MS.len() {
            match self.create_single_worktree(repo, parent, idx) {
                Ok(wt) => return Ok(wt),
                Err(err) if Self::is_transient_git_lock_err(&err) => {
                    if let Some(&delay_ms) = BACKOFF_MS.get(attempt) {
                        thread::sleep(std::time::Duration::from_millis(delay_ms));
                    } else {
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!()
    }

    fn prepare_batch_worktrees(
        &self,
        repo: &Path,
        parent: &Path,
        range: std::ops::Range<usize>,
    ) -> Result<Vec<(usize, PathBuf, String, SwarmWorktreeOwnership)>, SwarmError> {
        if range.is_empty() {
            return Ok(Vec::new());
        }
        if range.len() == 1 {
            let idx = range.start;
            let (dir, branch, owner) = self.create_single_worktree(repo, parent, idx)?;
            return Ok(vec![(idx, dir, branch, owner)]);
        }

        let indices: Vec<usize> = range.collect();
        let mut ready: Vec<(usize, PathBuf, String, SwarmWorktreeOwnership)> =
            Vec::with_capacity(indices.len());
        let mut first_err: Option<SwarmError> = None;

        for chunk in indices.chunks(WORKTREE_OP_CHUNK_SIZE) {
            let chunk_results: Vec<_> = thread::scope(|scope| {
                let mut handles = Vec::with_capacity(chunk.len());
                for &idx in chunk {
                    let spawned = thread::Builder::new().spawn_scoped(scope, move || {
                        self.create_single_worktree_with_retry(repo, parent, idx)
                    });
                    handles.push((idx, spawned));
                }
                handles
                    .into_iter()
                    .map(|(idx, spawned)| {
                        let res = match spawned {
                            Ok(h) => h.join().unwrap_or_else(|_| {
                                Err(SwarmError::Invariant(
                                    "worktree preparation worker panicked".into(),
                                ))
                            }),
                            Err(err) => Err(SwarmError::Io(err)),
                        };
                        (idx, res)
                    })
                    .collect()
            });

            for (idx, res) in chunk_results {
                match res {
                    Ok((dir, branch, owner)) => ready.push((idx, dir, branch, owner)),
                    Err(err) => {
                        first_err.get_or_insert(err);
                    }
                }
            }
            if first_err.is_some() {
                break;
            }
        }

        if let Some(err) = first_err {
            let created_owners = ready.into_iter().map(|(_, _, _, owner)| owner).collect();
            remove_worktrees_parallel(repo, created_owners);
            return Err(err);
        }
        Ok(ready)
    }

    #[cfg(test)]
    pub(super) fn create_worktrees(
        &self,
        repo: &Path,
        parent: &Path,
    ) -> Result<Vec<(PathBuf, String, SwarmWorktreeOwnership)>, SwarmError> {
        // Serialize worktree creation to avoid index.lock races. Do not start
        // edits until every worker has a stamped, isolated worktree.
        let mut paths = Vec::with_capacity(self.workers.len());
        for idx in 0..self.workers.len() {
            match self.create_single_worktree(repo, parent, idx) {
                Ok(entry) => paths.push(entry),
                Err(err) => {
                    cleanup_worktrees(repo, &paths);
                    return Err(err);
                }
            }
        }
        Ok(paths)
    }

    pub(super) fn run_single_worker(
        &self,
        idx: usize,
        dir: &Path,
        branch: &str,
        control: &dyn SwarmControl,
        cfg: &BenchConfig,
    ) -> Result<PreparedWorker, SwarmError> {
        let w = self.workers[idx];
        crate::guard::write_edits(dir, w)?;
        if is_dirty_tracked(dir)? {
            let tid = &w.task.task_id;
            let message = match self.index {
                None => format!("swarm({tid}): candidate edits"),
                Some(i) => format!("dag(w{i}/{tid}): edits"),
            };
            commit_all(dir, &message)?;
        }
        let candidate_tree_digest =
            crate::worktree::git(dir, &["rev-parse", "--verify", "HEAD^{tree}"])?;
        let generation = self.index.map_or(1, |i| (i as u64) + 1);
        let changed_files = capture_changed_files(dir, self.baseline, "HEAD")?;
        // Reject through the normal failed-attempt path so dispatched holds settle.
        let candidate_err = if changed_files.is_empty() && !w.task.owned_files.is_empty() {
            Some(format!(
                "task {}: empty Git diff against wave baseline; writer changed no files",
                w.task.task_id
            ))
        } else {
            verify_diff_within_ownership(&w.task.task_id, &changed_files, &w.task.owned_files)
                .err()
                .map(|e| e.to_string())
        };
        let verify_outcome = control.verify(&w.task.task_id, dir, &w.unit_tests, cfg)?;
        Ok(PreparedWorker {
            idx,
            branch: branch.to_owned(),
            changed_files,
            verify_outcome,
            candidate_err,
            candidate_tree_digest,
            generation,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn reconcile_aborted_wave(
        &self,
        repo: &Path,
        patch_dir: &Path,
        store: &mut SqliteStore,
        current_state: &mut axon_core::KernelState,
        budget_unit: &str,
        next_ts: &mut impl FnMut() -> u64,
        dispatched: &[bool],
        outcomes: &[Option<Result<PreparedWorker, String>>],
    ) {
        let (fin_prefix, ver_prefix) = if self.index.is_some() {
            ("fin", "ver")
        } else {
            ("finish", "verify")
        };

        let task_ids: Vec<&str> = self
            .workers
            .iter()
            .map(|w| w.task.task_id.as_str())
            .collect();
        let inputs: Vec<WorkerAbortInput<'_>> = (0..self.workers.len())
            .map(|idx| {
                if !dispatched[idx] {
                    WorkerAbortInput::NotDispatched
                } else {
                    match &outcomes[idx] {
                        Some(Ok(p)) => {
                            let w = self.workers[idx];
                            WorkerAbortInput::DispatchedCompleted {
                                has_changes: !p.changed_files.is_empty(),
                                candidate_err: p.candidate_err.as_deref(),
                                verify_passed: outcome_passed(&p.verify_outcome),
                                reserve_amount: w.task.reserve_amount,
                                actual_cost: w.actual_cost,
                            }
                        }
                        Some(Err(msg)) => WorkerAbortInput::DispatchedErrored(msg.as_str()),
                        None => WorkerAbortInput::DispatchedMissingOutcome,
                    }
                }
            })
            .collect();
        let plan = plan_aborted_wave_reconciliation(&task_ids, &inputs);

        // 1. Release reservations for tasks that were never dispatched.
        for (_idx, res_id) in plan.release_reservations {
            if let Ok(out) = store.execute_command(
                self.run_id,
                Some(&format!("rel-{res_id}")),
                next_ts(),
                Command::ReleaseBudget {
                    reservation_id: res_id,
                    reason: "wave aborted before task dispatch".into(),
                },
            ) {
                *current_state = out.state;
            }
        }

        // 2. Hold unknown/errored dispatched tasks as UnknownPending (never zero-settle).
        for action in plan.mark_unknown {
            if let Ok(out) = store.execute_command(
                self.run_id,
                Some(&format!("unk-{}", action.reservation_id)),
                next_ts(),
                Command::MarkBudgetUnknown {
                    reservation_id: action.reservation_id,
                    reason: action.reason,
                },
            ) {
                *current_state = out.state;
            }
        }

        // 3. Record actual execution/verification status and settle completed peers (no merge).
        for action in plan.record_completed {
            let Some(Some(Ok(p))) = outcomes.get(action.worker_idx) else {
                continue;
            };
            let w = self.workers[action.worker_idx];
            let tid = &w.task.task_id;
            let aid = format!("att-{tid}");
            if action.preserve_patch {
                let _ = fs::create_dir_all(patch_dir);
                let patch_name = match self.index {
                    None => format!("{tid}.abort.patch"),
                    Some(i) => format!("w{i}-{tid}.abort.patch"),
                };
                let _ = preserve_patch(repo, self.baseline, &p.branch, &patch_dir.join(patch_name));
            }
            if let Ok(out) = store.execute_command(
                self.run_id,
                Some(&format!("{fin_prefix}-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: action.execution_status,
                    summary: p
                        .candidate_err
                        .clone()
                        .unwrap_or_else(|| "wave aborted before merge".into()),
                },
            ) {
                *current_state = out.state;
            }
            if action.record_verification
                && let Some(ver_status) = action.verification_status
                && let Ok(vout) = store.execute_command(
                    self.run_id,
                    Some(&format!("{ver_prefix}-{tid}")),
                    next_ts(),
                    Command::RecordVerification {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        status: ver_status,
                        exit_code: p.verify_outcome.exit_code,
                        tests_run: p.verify_outcome.tests_run,
                        tests_failed: p.verify_outcome.tests_failed,
                        summary: "isolated worktree verification (not merged due to wave abort)"
                            .into(),
                    },
                )
            {
                *current_state = vout.state;
            }
        }
        // Settle refunding/within-reserve workers first so surplus returns to available.
        for idx in plan.settle_completed_order {
            let w = self.workers[idx];
            let res_id = format!("res-{}", w.task.task_id);
            let _ = settle_or_mark_unknown(
                store,
                self.run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "wave aborted before merge",
                next_ts,
                current_state,
            );
        }

        // 4. Persist checkpoint and WAL before returning the abort error.
        let _ = store.save_checkpoint(self.run_id, next_ts());
        let _ = store.checkpoint_wal();
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_admitted_worker<'scope, 'env>(
        &'env self,
        scope: &'scope thread::Scope<'scope, 'env>,
        idx: usize,
        dir: PathBuf,
        branch: String,
        owner: SwarmWorktreeOwnership,
        done_tx: &std::sync::mpsc::Sender<usize>,
        control: &'env dyn SwarmControl,
        cfg: &'env BenchConfig,
        threads: &mut Vec<WorkerThread<'scope>>,
        pending_cleanup: &mut Vec<SwarmWorktreeOwnership>,
        outcomes: &mut [Option<Result<PreparedWorker, String>>],
    ) -> Result<(), SwarmError> {
        let tx = done_tx.clone();
        match thread::Builder::new().spawn_scoped(scope, move || {
            let _notify = NotifyOnExit { tx, idx };
            self.run_single_worker(idx, &dir, &branch, control, cfg)
        }) {
            Ok(h) => {
                threads.push((idx, h, owner));
                control.activity(threads.len(), 1)
            }
            Err(err) => {
                pending_cleanup.push(owner);
                outcomes[idx] = Some(Err(format!("failed to spawn worker thread: {err}")));
                Err(SwarmError::Io(err))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_prepared_batch<'scope, 'env>(
        &'env self,
        scope: &'scope thread::Scope<'scope, 'env>,
        repo: &Path,
        batch: Vec<(usize, PathBuf, String, SwarmWorktreeOwnership)>,
        store: &mut SqliteStore,
        current_state: &mut axon_core::KernelState,
        next_ts: &mut impl FnMut() -> u64,
        done_tx: &std::sync::mpsc::Sender<usize>,
        control: &'env dyn SwarmControl,
        cfg: &'env BenchConfig,
        dispatched: &mut [bool],
        next: &mut usize,
        completed: &mut usize,
        threads: &mut Vec<WorkerThread<'scope>>,
        pending_cleanup: &mut Vec<SwarmWorktreeOwnership>,
        outcomes: &mut [Option<Result<PreparedWorker, String>>],
        abort_err: &mut Option<SwarmError>,
    ) {
        let mut iter = batch.into_iter();
        while let Some((idx, dir, branch, owner)) = iter.next() {
            drain_finished_workers(repo, threads, outcomes, abort_err, completed, control);
            if abort_err.is_some() {
                let mut cleanup_now = vec![owner];
                cleanup_now.extend(iter.map(|(_, _, _, rem_owner)| rem_owner));
                remove_worktrees_parallel(repo, cleanup_now);
                break;
            }
            if let Err(err) = self.dispatch_one(idx, store, current_state, next_ts) {
                let mut cleanup_now = vec![owner];
                cleanup_now.extend(iter.map(|(_, _, _, rem_owner)| rem_owner));
                remove_worktrees_parallel(repo, cleanup_now);
                *abort_err = Some(err);
                break;
            }
            dispatched[idx] = true;
            *next = idx + 1;
            if let Err(err) = self.spawn_admitted_worker(
                scope,
                idx,
                dir,
                branch,
                owner,
                done_tx,
                control,
                cfg,
                threads,
                pending_cleanup,
                outcomes,
            ) {
                pending_cleanup.extend(iter.map(|(_, _, _, rem_owner)| rem_owner));
                abort_err.get_or_insert(err);
                break;
            }
        }
    }

    fn poll_dispatch_action(
        control: &dyn SwarmControl,
        next: usize,
        total_workers: usize,
        in_flight: usize,
        aborted: bool,
    ) -> Result<DispatchCapAction, SwarmError> {
        let cap = control.parallelism()?;
        Ok(decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
            mode: control.concurrency_mode(),
            fixed_cap: cap,
            next_idx: next,
            total_workers,
            in_flight,
            pending_verify: control.pending_verify_count(),
            queued_depth: control.queued_depth(),
            coordinator_waiting: true,
            aborted,
        }))
    }

    fn maybe_trip_spin(
        spin_breaker: &mut SpinCircuitBreaker,
        spin_tripped: &mut bool,
        control: &dyn SwarmControl,
        repo: &Path,
        cfg: &BenchConfig,
        active: usize,
        completed: usize,
    ) -> Option<SwarmError> {
        if *spin_tripped {
            return None;
        }
        let obs = control.observe_progress(active, completed)?;
        if matches!(
            spin_breaker.observe(&obs),
            SpinBreakerDecision::TripToIndependentVerify { .. }
        ) {
            *spin_tripped = true;
            let _ = control.verify("independent-spin-break", repo, &[], cfg);
            return Some(SwarmError::Invariant(
                "spin breaker tripped after 4 zero-progress rounds; routed to independent verification"
                    .into(),
            ));
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_and_dispatch(
        &self,
        repo: &Path,
        parent: &Path,
        patch_dir: &Path,
        store: &mut SqliteStore,
        current_state: &mut axon_core::KernelState,
        budget_unit: &str,
        next_ts: &mut impl FnMut() -> u64,
        control: &dyn SwarmControl,
        cfg: &BenchConfig,
    ) -> Result<Vec<PreparedWorker>, SwarmError> {
        let n = self.workers.len();
        let mut dispatched = vec![false; n];
        let mut outcomes: Vec<Option<Result<PreparedWorker, String>>> =
            (0..n).map(|_| None).collect();
        let mut abort_err: Option<SwarmError> = None;
        let mut pending_cleanup: Vec<SwarmWorktreeOwnership> = Vec::new();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<usize>();
        let mut next = 0usize;
        let mut completed = 0usize;
        let mut spin_breaker = SpinCircuitBreaker::new(DEFAULT_ZERO_PROGRESS_ROUNDS);
        let mut spin_tripped = false;

        thread::scope(|scope| {
            let mut threads: Vec<WorkerThread<'_>> = Vec::new();
            while (abort_err.is_none() && completed < n) || !threads.is_empty() {
                if abort_err.is_none()
                    && let Some(err) = Self::maybe_trip_spin(
                        &mut spin_breaker,
                        &mut spin_tripped,
                        control,
                        repo,
                        cfg,
                        threads.len(),
                        completed,
                    )
                {
                    abort_err = Some(err);
                }
                if abort_err.is_none() {
                    match Self::poll_dispatch_action(control, next, n, threads.len(), false) {
                        Ok(DispatchCapAction::AdmitRange(range)) => {
                            match self.prepare_batch_worktrees(repo, parent, range) {
                                Ok(batch) => self.admit_prepared_batch(
                                    scope,
                                    repo,
                                    batch,
                                    store,
                                    current_state,
                                    next_ts,
                                    &done_tx,
                                    control,
                                    cfg,
                                    &mut dispatched,
                                    &mut next,
                                    &mut completed,
                                    &mut threads,
                                    &mut pending_cleanup,
                                    &mut outcomes,
                                    &mut abort_err,
                                ),
                                Err(err) => abort_err = Some(err),
                            }
                        }
                        Ok(DispatchCapAction::InvalidCap(_)) => {
                            abort_err = Some(SwarmError::Invariant("invalid worker cap".into()));
                        }
                        Ok(DispatchCapAction::DrainOnly) => {}
                        Err(err) => abort_err = Some(err),
                    }
                }
                let drained = drain_finished_workers(
                    repo,
                    &mut threads,
                    &mut outcomes,
                    &mut abort_err,
                    &mut completed,
                    control,
                );
                if !drained && !threads.is_empty() {
                    let _ = done_rx.recv_timeout(std::time::Duration::from_millis(50));
                    while done_rx.try_recv().is_ok() {}
                }
            }
            drop(done_tx);
        });

        remove_worktrees_parallel(repo, pending_cleanup);

        if let Some(err) = abort_err {
            self.reconcile_aborted_wave(
                repo,
                patch_dir,
                store,
                current_state,
                budget_unit,
                next_ts,
                &dispatched,
                &outcomes,
            );
            return Err(err);
        }

        collect_prepared_outcomes(outcomes)
    }

    #[cfg(test)]
    pub(super) fn dispatch(
        &self,
        store: &mut SqliteStore,
        current_state: &mut axon_core::KernelState,
        next_ts: &mut impl FnMut() -> u64,
    ) -> Result<(), SwarmError> {
        let prefix = if self.index.is_some() {
            "disp"
        } else {
            "dispatch"
        };
        for (idx, w) in self.workers.iter().enumerate() {
            let tid = &w.task.task_id;
            match store.execute_command(
                self.run_id,
                Some(&format!("{prefix}-{tid}")),
                next_ts(),
                Command::DispatchAttempt {
                    task_id: tid.clone(),
                    attempt_id: format!("att-{tid}"),
                    reservation_id: format!("res-{tid}"),
                    baseline_commit: self.baseline.to_owned(),
                },
            ) {
                Ok(out) => *current_state = out.state,
                Err(err) => {
                    // Earlier attempts were dispatched and must retain their holds.
                    let task_ids: Vec<&str> = self
                        .workers
                        .iter()
                        .map(|w| w.task.task_id.as_str())
                        .collect();
                    for undispatched_res in
                        crate::dispatch_policy::plan_undispatched_suffix_releases(&task_ids, idx)
                    {
                        let _ = store.execute_command(
                            self.run_id,
                            Some(&format!("rel-{undispatched_res}")),
                            next_ts(),
                            Command::ReleaseBudget {
                                reservation_id: undispatched_res,
                                reason: "wave dispatch aborted before execution".into(),
                            },
                        );
                    }
                    let _ = store.save_checkpoint(self.run_id, next_ts());
                    let _ = store.checkpoint_wal();
                    return Err(SwarmError::Store(err));
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn prepare(
        &self,
        repo: &Path,
        parent: &Path,
        control: &dyn SwarmControl,
        cfg: &BenchConfig,
    ) -> Result<Vec<PreparedWorker>, SwarmError> {
        let paths = self.create_worktrees(repo, parent)?;
        let prepared = bounded(self.workers.len(), control, |idx| {
            let (dir, branch, _) = &paths[idx];
            self.run_single_worker(idx, dir, branch, control, cfg)
        });
        // bounded joins scoped workers even on cancellation. Clean up before
        // propagating any worker or control-plane error.
        cleanup_worktrees(repo, &paths);
        prepared
    }

    pub(super) fn cost(&self, available: u64) -> WaveCostDecision {
        let specs: Vec<WorkerBudgetSpec<'_>> = self
            .workers
            .iter()
            .map(|w| WorkerBudgetSpec {
                task_id: w.task.task_id.as_str(),
                reserve_amount: w.task.reserve_amount,
                actual_cost: w.actual_cost,
            })
            .collect();
        evaluate_wave_cost(&specs, available)
    }
}

mod dag;
#[cfg(test)]
mod tests;
mod wave;

pub use dag::{
    DagWorkerOutcome, DagWorkerStatus, SwarmDagReport, WaveReport, run_controlled_dag,
    run_swarm_dag,
};
pub(super) use wave::run_repo_tests;
pub use wave::{run_concurrent_demo, run_swarm_wave};
