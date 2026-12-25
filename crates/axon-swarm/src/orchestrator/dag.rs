#[path = "dag_merge.rs"]
mod dag_merge;
#[path = "dag_wave.rs"]
mod dag_wave;

use crate::acceptance::AcceptanceRegistry;
use crate::dag::{SwarmDag, SwarmError};
use crate::worktree::{
    WorkspaceIdentity, capture_workspace_identity, check_no_user_edit_overlap, head_commit,
};
use axon_bench::BenchConfig;
use axon_core::{BudgetUnitSpec, Command, DeliveryStatus, KernelState, MergeStatus};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use uuid::Uuid;

use super::{DefaultControl, SwarmControl, WorkerSpec, settle_or_mark_unknown};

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

pub(super) struct DagRunCtx<'a> {
    pub(super) repo_dir: &'a Path,
    pub(super) patch_dir: &'a Path,
    pub(super) db_path: &'a Path,
    pub(super) budget_unit: &'a str,
    pub(super) post_merge_tests: &'a [String],
    pub(super) pre_merge_hook: Option<&'a dyn Fn(&Path)>,
    pub(super) control: &'a dyn SwarmControl,
    pub(super) cfg: BenchConfig,
}

pub(super) struct DagRunState {
    pub(super) run_id: String,
    pub(super) pre_swarm_head: String,
    pub(super) store: SqliteStore,
    pub(super) current_state: KernelState,
    pub(super) ts: u64,
    pub(super) failed_or_blocked_ids: BTreeSet<String>,
    pub(super) wave_reports: Vec<WaveReport>,
    pub(super) artifacts: Vec<String>,
    pub(super) recovery_commands: Vec<String>,
    pub(super) current_head: String,
    pub(super) current_ws: WorkspaceIdentity,
    pub(super) any_rolled_back: bool,
    pub(super) any_problem: bool,
    pub(super) interrupted_wave_out: Option<usize>,
    pub(super) integration_depends: BTreeMap<String, Vec<String>>,
    pub(super) integration_order: Vec<String>,
    pub(super) acceptance_registry: AcceptanceRegistry,
}

impl DagRunState {
    pub(super) fn new(
        run_id: String,
        pre_swarm_head: String,
        baseline_ws: WorkspaceIdentity,
        store: SqliteStore,
        current_state: KernelState,
        ts: u64,
    ) -> Self {
        Self {
            run_id,
            pre_swarm_head: pre_swarm_head.clone(),
            store,
            current_state,
            ts,
            failed_or_blocked_ids: BTreeSet::new(),
            wave_reports: Vec::new(),
            artifacts: Vec::new(),
            recovery_commands: Vec::new(),
            current_head: pre_swarm_head,
            current_ws: baseline_ws,
            any_rolled_back: false,
            any_problem: false,
            interrupted_wave_out: None,
            integration_depends: BTreeMap::new(),
            integration_order: Vec::new(),
            acceptance_registry: AcceptanceRegistry::default(),
        }
    }

    pub(super) fn next_ts(&mut self) -> u64 {
        self.ts += 50;
        self.ts
    }

    pub(super) fn exec_cmd(
        &mut self,
        idempotency_key: Option<&str>,
        cmd: Command,
    ) -> Result<(), SwarmError> {
        let ts = self.next_ts();
        let out = self
            .store
            .execute_command(&self.run_id, idempotency_key, ts, cmd)?;
        self.current_state = out.state;
        Ok(())
    }

    pub(super) fn try_exec_cmd(&mut self, idempotency_key: Option<&str>, cmd: Command) {
        let ts = self.next_ts();
        if let Ok(out) = self
            .store
            .execute_command(&self.run_id, idempotency_key, ts, cmd)
        {
            self.current_state = out.state;
        }
    }

    pub(super) fn available_budget(&self, budget_unit: &str) -> u64 {
        self.current_state
            .budgets
            .get(budget_unit)
            .map_or(0, |b| b.available)
    }

    pub(super) fn settle_worker(
        &mut self,
        ctx: &DagRunCtx<'_>,
        res_id: &str,
        reserved: u64,
        actual: u64,
        note: &str,
    ) -> Result<(u64, bool, Option<String>), SwarmError> {
        let ts = &mut self.ts;
        let mut next_ts = || {
            *ts += 50;
            *ts
        };
        let (amt, is_unk, reason) = settle_or_mark_unknown(
            &mut self.store,
            &self.run_id,
            res_id,
            ctx.budget_unit,
            reserved,
            actual,
            note,
            &mut next_ts,
            &mut self.current_state,
        )?;
        if is_unk {
            self.recovery_commands.push(format!(
                "axon recover --db \"{}\" --run-id \"{}\" --reconcile \"{res_id}\" --actual <CONFIRMED_AMOUNT> --json",
                ctx.db_path.display(),
                self.run_id
            ));
        }
        Ok((amt, is_unk, reason))
    }

    pub(super) fn push_replay_recovery(&mut self, db_path: &Path) {
        self.recovery_commands.push(format!(
            "axon replay --db \"{}\" --run-id \"{}\" --json",
            db_path.display(),
            self.run_id
        ));
    }
}

fn init_dag_store(
    mut store: SqliteStore,
    run_id: &str,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    ts: &mut u64,
) -> Result<(SqliteStore, KernelState), SwarmError> {
    let mut next_ts = || {
        *ts += 50;
        *ts
    };
    let init_out = store.execute_command(
        run_id,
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
            run_id,
            Some(&format!("create-{}", w.task.task_id)),
            next_ts(),
            Command::CreateTask {
                task_id: w.task.task_id.clone(),
                title: w.task.title.clone(),
            },
        )?;
        current_state = out.state;
    }
    Ok((store, current_state))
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
    let integration_map: BTreeMap<String, Vec<String>> = workers
        .iter()
        .filter_map(|w| {
            let deps = control.integration_depends(&w.task.task_id);
            (!deps.is_empty()).then(|| (w.task.task_id.clone(), deps))
        })
        .collect();
    let dual_plan = dag.validate_with_integration(&integration_map)?;
    let wave_plan = dual_plan.execution_waves;
    crate::guard::validate_writes(workers, post_merge_tests)?;

    let mut worker_by_id = BTreeMap::new();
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
    let mut ts = 1_000u64;
    let (store, current_state) = init_dag_store(
        SqliteStore::open(db_path)?,
        &run_id,
        initial_budget,
        budget_unit,
        workers,
        &mut ts,
    )?;

    let ctx = DagRunCtx {
        repo_dir,
        patch_dir,
        db_path,
        budget_unit,
        post_merge_tests,
        pre_merge_hook,
        control,
        cfg: BenchConfig::default(),
    };
    let mut state = DagRunState::new(
        run_id,
        pre_swarm_head,
        baseline_ws,
        store,
        current_state,
        ts,
    );
    state.integration_depends = dual_plan.integration_depends;
    state.integration_order = dual_plan.integration_order;

    for (wave_idx, task_ids) in wave_plan.iter().enumerate() {
        match dag_wave::execute_wave(wave_idx, task_ids, &worker_by_id, &ctx, &mut state)? {
            dag_wave::WaveControlFlow::EmptyReady if interrupt_after_wave == Some(wave_idx) => {
                state.interrupted_wave_out = Some(wave_idx);
                break;
            }
            dag_wave::WaveControlFlow::Completed
                if interrupt_after_wave == Some(wave_idx) && wave_idx + 1 < wave_plan.len() =>
            {
                state.interrupted_wave_out = Some(wave_idx);
                state.push_replay_recovery(db_path);
                let rem =
                    interrupted_waves(&wave_plan, wave_idx, &state.current_head, &worker_by_id);
                state.wave_reports.extend(rem);
                break;
            }
            _ => {}
        }
    }

    finalize_dag_report(&ctx, state)
}

pub(super) fn record_unscheduled_failure(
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
    worker_by_id: &BTreeMap<&str, &WorkerSpec>,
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

fn finalize_dag_report(
    ctx: &DagRunCtx<'_>,
    mut state: DagRunState,
) -> Result<SwarmDagReport, SwarmError> {
    let cp_ts = state.next_ts();
    state.store.save_checkpoint(&state.run_id, cp_ts)?;
    state.store.checkpoint_wal()?;
    let verify = SqliteStore::open_read_only(ctx.db_path)?.replay_verify(&state.run_id)?;
    let acct = &verify.budgets[0];
    let final_head = head_commit(ctx.repo_dir)?;

    Ok(SwarmDagReport {
        ok: verify.ok
            && !state.any_problem
            && !state.any_rolled_back
            && state.interrupted_wave_out.is_none(),
        run_id: state.run_id,
        pre_swarm_head: state.pre_swarm_head,
        final_head,
        interrupted_after_wave: state.interrupted_wave_out,
        rolled_back: state.any_rolled_back,
        waves: state.wave_reports,
        artifacts: state.artifacts,
        recovery_commands: state.recovery_commands,
        replay_ok: verify.ok,
        available_budget: acct.available,
        settled_budget: acct.settled,
        reserved_budget: acct.reserved,
    })
}
