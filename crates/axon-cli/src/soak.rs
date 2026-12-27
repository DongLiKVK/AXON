//! Unified offline comparison (`axon compare`) and multi-batch soak harness (`axon soak`).

#[path = "soak_batch.rs"]
mod soak_batch;
#[path = "soak_replay.rs"]
mod soak_replay;
#[path = "soak_runner.rs"]
mod soak_runner;

pub use soak_runner::run_soak;

use std::path::Path;
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use std::time::Instant;

use axon_bench::BenchConfig;
use axon_context::eval::builtin_context_fixture;
use axon_context::{
    MultiFileComparisonReport, MultiFileTargetSpec, RepoIndex, run_multi_file_comparison,
};
use axon_router::{
    ComparisonReport, RoutingStrategy, builtin_default_policy, builtin_offline_trace,
    compare_strategies,
};
use axon_store::StoreError;
use serde::Serialize;
use thiserror::Error;

use crate::git_ops::{GitOpError, git};

#[derive(Debug, Error)]
pub enum SoakError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),

    #[error("core error: {0}")]
    Core(#[from] axon_core::CoreError),

    #[error("router error: {0}")]
    Router(#[from] axon_router::RouterError),

    #[error("context error: {0}")]
    Context(#[from] axon_context::ContextError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("route run error: {0}")]
    Route(#[from] crate::route_cmd::RouteRunError),

    #[error("swarm error: {0}")]
    Swarm(#[from] axon_swarm::SwarmError),

    #[error("invalid soak parameter: {0}")]
    InvalidParam(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SeededReplaySummary {
    pub seed: u64,
    pub budget: u64,
    pub concurrency: usize,
    pub tasks_completed: usize,
    pub events_applied: usize,
    pub state_sha256: String,
    pub replay_matches: bool,
    pub conservation_ok: bool,
}

/// Honest scope disclosure separating simulated components from measured real executions.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchScopeDisclosure {
    pub simulated: Vec<String>,
    pub measured: Vec<String>,
    pub lean_machine_checked: bool,
    pub real_billing_cost_known: bool,
}

/// Summary of a single stage inside the unified same-batch comparison.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchStageSummary {
    pub stage: String,
    pub ok: bool,
    pub detail: String,
}

/// Per-task outcome inside a strategy batch comparison.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyTaskOutcome {
    pub task_id: String,
    pub budget_before: u64,
    pub budget_after: u64,
    pub reserve_required: u64,
    pub attempts: usize,
    pub settled: u64,
    pub delivered: bool,
    pub status: String,
    pub reason: Option<String>,
}

/// Strategy-level summary across the shared same-batch task set.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyBatchComparison {
    pub strategy: String,
    pub initial_budget: u64,
    pub remaining_budget: u64,
    pub total_settled: u64,
    pub total_attempts: usize,
    pub delivered_count: usize,
    pub tasks: Vec<StrategyTaskOutcome>,
}

/// Same-batch end-to-end comparison chaining `bench -> context -> route -> swarm -> replay`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedBatchComparison {
    pub ok: bool,
    pub batch_id: String,
    pub requested_budget: u64,
    pub effective_budget: u64,
    pub batch_input_sha256: String,
    pub task_ids: Vec<String>,
    pub bench_tasks_verified: usize,
    pub context_byte_reduction_pct: f64,
    pub route_single_settled: u64,
    pub route_escalate_settled: u64,
    pub route_escalate_attempts: usize,
    pub swarm_delivered_workers: usize,
    pub swarm_settled_budget: u64,
    pub replay_dbs_verified: usize,
    pub replay_runs_verified: usize,
    pub replay_all_byte_identical: bool,
    pub strategy_comparisons: Vec<StrategyBatchComparison>,
    pub stages: Vec<UnifiedBatchStageSummary>,
    pub scope_disclosure: UnifiedBatchScopeDisclosure,
}

/// Unified offline comparison report emitted by `axon compare --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedCompareReport {
    pub schema_version: u32,
    pub ok: bool,
    pub seed: u64,
    pub budget: u64,
    pub concurrency: usize,
    pub data_origin: String,
    pub real_model_quality_claim_allowed: bool,
    pub quota_savings_claim_allowed: bool,
    pub routing: ComparisonReport,
    pub context: MultiFileComparisonReport,
    pub state_machine_replay: SeededReplaySummary,
    pub end_to_end_batch: UnifiedBatchComparison,
    pub elapsed_ms: u64,
}

/// Per-batch soak outcome classification (never conflates faults/recoveries with clean successes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SoakRoundKind {
    CleanDelivered,
    RecoveredFromExpiredLease,
    RolledBackPostMergeFailure,
    RefusedOnDrift,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SoakRoundReport {
    pub round: usize,
    pub kind: SoakRoundKind,
    pub injected_fault: bool,
    pub worktree_count_after: usize,
    pub stale_locks_found: usize,
    pub residual_processes_found: usize,
    pub process_probe_kind: String,
    pub reserved_remaining: u64,
    pub unknown_pending_remaining: u64,
    pub sqlite_integrity_ok: bool,
    pub replay_ok: bool,
    pub elapsed_ms: u64,
    pub error: Option<String>,
}

/// Multi-batch soak report emitted by `axon soak --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SoakReport {
    pub schema_version: u32,
    pub ok: bool,
    pub rounds_requested: usize,
    pub rounds_completed: usize,
    pub inject_interrupts: bool,
    pub clean_delivered: usize,
    pub injected_fault_rounds: usize,
    pub recovered_rounds: usize,
    pub rolled_back_rounds: usize,
    pub dangling_worktree_violations: usize,
    pub stale_lock_violations: usize,
    pub residual_process_violations: usize,
    pub frozen_balance_violations: usize,
    pub sqlite_integrity_failures: usize,
    pub replay_failures: usize,
    pub elapsed_ms: u64,
    pub rounds: Vec<SoakRoundReport>,
}

/// Execute unified offline comparison across routing strategies, context modes, and seeded replay.
pub fn run_unified_compare(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<UnifiedCompareReport, SoakError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let t0 = Instant::now();
    let dataset = builtin_offline_trace();
    let mut policy = builtin_default_policy();
    policy.budget_limit = budget;
    let routing = compare_strategies(
        &dataset,
        &RoutingStrategy::SingleModel {
            model: "strong".into(),
        },
        &RoutingStrategy::LowCostEscalate {
            tiers: vec!["cheap".into(), "strong".into()],
        },
        &policy,
    )?;

    let (files, static_tests, dynamic_tests) = builtin_context_fixture();
    let idx = RepoIndex::rebuild_from_map(&files)?;
    let context = run_multi_file_comparison(
        &idx,
        &[
            MultiFileTargetSpec {
                name: "static_invoice".into(),
                file: "src/invoice.mjs".into(),
                symbol: "buildInvoice".into(),
                tests: static_tests,
            },
            MultiFileTargetSpec {
                name: "dynamic_dispatch".into(),
                file: "src/dispatch.mjs".into(),
                symbol: "runDynamicOp".into(),
                tests: dynamic_tests,
            },
        ],
        &BenchConfig {
            concurrency: concurrency.max(1),
            ..BenchConfig::default()
        },
    )?;

    let sm = soak_replay::run_seeded_state_machine_replay(seed, budget, concurrency.max(1))?;
    let end_to_end_batch = soak_batch::run_same_batch_end_to_end(seed, budget, concurrency.max(1))?;
    let ok =
        routing.ok && context.ok && sm.replay_matches && sm.conservation_ok && end_to_end_batch.ok;

    Ok(UnifiedCompareReport {
        schema_version: 1,
        ok,
        seed,
        budget,
        concurrency: concurrency.max(1),
        data_origin: "offline_mock_synthetic".into(),
        real_model_quality_claim_allowed: false,
        quota_savings_claim_allowed: false,
        routing,
        context,
        state_machine_replay: sm,
        end_to_end_batch,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

#[cfg(windows)]
fn is_pid_alive(pid: u32) -> bool {
    let Ok(out) = axon_store::worktree_git::hide_console_window(Command::new("tasklist").args([
        "/FI",
        &format!("PID eq {pid}"),
        "/NH",
        "/FO",
        "CSV",
    ]))
    .output() else {
        return false;
    };
    let needle = format!("\"{pid}\"");
    String::from_utf8_lossy(&out.stdout).contains(&needle)
}

#[cfg(unix)]
fn is_pid_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn count_worktrees(repo_dir: &Path) -> Result<usize, SoakError> {
    let out = git(repo_dir, &["worktree", "list", "--porcelain"])?;
    Ok(out.lines().filter(|l| l.starts_with("worktree ")).count())
}

fn count_stale_locks(repo_dir: &Path) -> usize {
    let git_dir = repo_dir.join(".git");
    ["axon-merge.lock", "index.lock"]
        .iter()
        .filter(|name| git_dir.join(name).exists())
        .count()
}
