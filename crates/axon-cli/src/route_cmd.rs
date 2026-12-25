//! Routed offline execution pipeline (`axon route run`).
//!
//! Combines `axon-router` (`DispatchGuard`, `RoutingStrategy`), `axon-provider`
//! (`GuardedProvider<LegacyAxonAdapter>`), isolated Git worktrees, Node or Cargo verification,
//! CAS baseline merge/rollback, conservative unknown-cost holds, and read-only replay.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use axon_bench::BenchConfig;
use axon_core::{BudgetUnitSpec, Command, DeliveryStatus, KernelState, MergeStatus};
use axon_provider::{
    BackpressureLimiter, CircuitBreaker, GuardedProvider, LegacyAxonAdapter, ProviderSourceKind,
};
use axon_router::{DispatchGuard, RoutingStrategy};
use axon_store::{ReplayVerification, SqliteStore};
use serde::Serialize;
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{GitOpError, WorkspaceIdentity, capture_workspace_identity};
use crate::pipeline::{PipelineError, TaskSpec, wall_now_ms};

mod attempt_exec;
mod merge_finalize;

#[derive(Debug, Error)]
pub enum RouteRunError {
    #[error("pipeline error: {0}")]
    Pipeline(#[from] PipelineError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),

    #[error("invalid loopback provider URL: {0}")]
    InvalidUrl(String),
}

/// Parameters for [`run_routed_pipeline`].
#[derive(Debug, Clone)]
pub struct RouteRunOptions {
    pub strategy: RoutingStrategy,
    pub task_path: PathBuf,
    pub repo_dir: PathBuf,
    pub db_path: PathBuf,
    pub provider_url: String,
    pub budget: u64,
    pub reserve_per_attempt: Option<u64>,
    pub timeout_ms: u64,
    pub max_concurrency: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutedAttemptEntry {
    pub attempt_number: u32,
    pub model: String,
    pub dispatch_key: String,
    pub source_kind: ProviderSourceKind,
    pub reserved: u64,
    pub settled: Option<u64>,
    pub held_unknown: Option<u64>,
    pub verification_passed: bool,
    pub cost_known: bool,
    pub error: Option<String>,
}

/// JSON report emitted by `axon route run --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteRunReport {
    pub schema_version: u32,
    pub ok: bool,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub strategy: String,
    pub task_id: String,
    pub data_origin: String,
    pub delivery_status: DeliveryStatus,
    pub merge_status: MergeStatus,
    pub merged_commit: Option<String>,
    pub rolled_back: bool,
    pub budget_unit: String,
    pub initial_budget: u64,
    pub available_budget: u64,
    pub settled_budget: u64,
    pub unknown_held: u64,
    pub unknown_pending_count: u64,
    pub duplicate_dispatches_rejected: usize,
    pub attempts: Vec<RoutedAttemptEntry>,
    pub replay: ReplayVerification,
    pub errors: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
    #[serde(default)]
    pub recovery_commands: Vec<String>,
}

pub(super) struct RouteRunCtx<'a> {
    pub opts: &'a RouteRunOptions,
    pub task: TaskSpec,
    pub test_ci: BTreeSet<String>,
    pub allow_ci: Option<BTreeSet<String>>,
    pub tiers: Vec<String>,
    pub reserve: u64,
    pub max_attempts: u32,
    pub provider: GuardedProvider<LegacyAxonAdapter>,
    pub baseline_ws: WorkspaceIdentity,
    pub baseline_commit: String,
    pub run_id: String,
    pub run_short: String,
    pub lease_ttl_ms: u64,
    pub worker_id: String,
    pub sandbox: TempDir,
    pub artifacts_dir: PathBuf,
    pub bench_cfg: BenchConfig,
}

pub(super) struct RouteRunState {
    pub store: SqliteStore,
    pub ts: u64,
    pub current_state: KernelState,
    pub guard: DispatchGuard,
    pub attempts: Vec<RoutedAttemptEntry>,
    pub errors: Vec<String>,
    pub artifacts: Vec<String>,
    pub recovery_commands: Vec<String>,
    pub merge_status: MergeStatus,
    pub merged_commit: Option<String>,
    pub rolled_back: bool,
}

impl RouteRunState {
    pub(super) fn next_ts(&mut self) -> u64 {
        self.ts += 100;
        self.ts
    }
}

fn validate_loopback(url: &str) -> Result<(), RouteRunError> {
    let lower = url.to_ascii_lowercase();
    let ok = lower.starts_with("http://127.0.0.1:")
        || lower == "http://127.0.0.1"
        || lower.starts_with("http://127.0.0.1/")
        || lower.starts_with("http://localhost:")
        || lower == "http://localhost"
        || lower.starts_with("http://localhost/")
        || lower.starts_with("http://[::1]:")
        || lower == "http://[::1]"
        || lower.starts_with("http://[::1]/");
    if !ok {
        return Err(RouteRunError::InvalidUrl(format!(
            "`{url}` must target loopback HTTP in offline routed execution"
        )));
    }
    Ok(())
}

fn seed_route_store(
    opts: &RouteRunOptions,
    task: &TaskSpec,
    run_id: &str,
    max_attempts: u32,
) -> Result<RouteRunState, RouteRunError> {
    let mut store = SqliteStore::open(&opts.db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 100;
        ts
    };
    let _init = store.execute_command(
        run_id,
        Some("init"),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: task.budget_unit.clone(),
                is_real_currency: false,
                initial: opts.budget,
            }],
        },
    )?;
    let create = store.execute_command(
        run_id,
        Some("create"),
        next_ts(),
        Command::CreateTask {
            task_id: task.task_id.clone(),
            title: task.title.clone(),
        },
    )?;
    let init_payload = serde_json::json!({
        "repoDir": opts.repo_dir.display().to_string(),
        "runId": run_id,
        "taskId": task.task_id,
        "pid": std::process::id(),
    })
    .to_string();
    store.enqueue_task(
        run_id,
        &task.task_id,
        0,
        max_attempts,
        Some(&init_payload),
        wall_now_ms(),
    )?;
    Ok(RouteRunState {
        store,
        ts,
        current_state: create.state,
        guard: DispatchGuard::default(),
        attempts: Vec::new(),
        errors: Vec::new(),
        artifacts: Vec::new(),
        recovery_commands: Vec::new(),
        merge_status: MergeStatus::Pending,
        merged_commit: None,
        rolled_back: false,
    })
}

fn init_route_run(
    opts: &RouteRunOptions,
) -> Result<(RouteRunCtx<'_>, RouteRunState), RouteRunError> {
    validate_loopback(&opts.provider_url)?;
    let task_bytes = fs::read(&opts.task_path)?;
    let task: TaskSpec = serde_json::from_slice(&task_bytes)?;
    let (test_ci, allow_ci): (BTreeSet<String>, Option<BTreeSet<String>>) = task.validate()?;
    task.verifier.check_security(task.minimum_security)?;

    let tiers: Vec<String> = match &opts.strategy {
        RoutingStrategy::SingleModel { model } => vec![model.clone()],
        RoutingStrategy::LowCostEscalate { tiers } => tiers.clone(),
    };
    let reserve = opts.reserve_per_attempt.unwrap_or(task.reserve_per_attempt);
    let max_attempts = match &opts.strategy {
        RoutingStrategy::SingleModel { .. } => task.max_attempts.max(1),
        RoutingStrategy::LowCostEscalate { .. } => (tiers.len() as u32).max(1),
    };

    let limiter = Arc::new(BackpressureLimiter::new(opts.max_concurrency.max(1)));
    let breaker = Arc::new(CircuitBreaker::new(2, 200));
    let provider = GuardedProvider::new(
        LegacyAxonAdapter::new_mock_protocol_client(opts.provider_url.clone()),
        limiter,
        breaker,
    );

    let baseline_ws = capture_workspace_identity(&opts.repo_dir)?;
    let baseline_commit = baseline_ws.head.commit().to_string();
    let run_id = format!("rroute_{}", Uuid::new_v4().simple());
    let state = seed_route_store(opts, &task, &run_id, max_attempts)?;
    let artifacts_dir = opts
        .db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let bench_cfg = BenchConfig {
        timeout_ms: opts.timeout_ms.max(50),
        concurrency: 1,
        ..BenchConfig::default()
    };
    let run_short: String = run_id.chars().take(12).collect();

    let ctx = RouteRunCtx {
        opts,
        task,
        test_ci,
        allow_ci,
        tiers,
        reserve,
        max_attempts,
        provider,
        baseline_ws,
        baseline_commit,
        run_id,
        run_short,
        lease_ttl_ms: opts.timeout_ms.max(15_000).saturating_add(60_000),
        worker_id: format!("route-pid-{}", std::process::id()),
        sandbox: TempDir::new()?,
        artifacts_dir,
        bench_cfg,
    };
    Ok((ctx, state))
}

fn finalize_route_report(
    ctx: RouteRunCtx<'_>,
    mut state: RouteRunState,
) -> Result<RouteRunReport, RouteRunError> {
    let ts = state.next_ts();
    let _ = state.store.save_checkpoint(&ctx.run_id, ts)?;
    state.store.checkpoint_wal()?;
    let replay = SqliteStore::open_read_only(&ctx.opts.db_path)?.replay_verify(&ctx.run_id)?;
    let t = &state.current_state.tasks[&ctx.task.task_id];
    let acct = &state.current_state.budgets[&ctx.task.budget_unit];
    let ok = replay.ok
        && t.four_state.delivery_status == DeliveryStatus::Delivered
        && acct.unknown_pending_count == 0
        && state.errors.is_empty();

    Ok(RouteRunReport {
        schema_version: 1,
        ok,
        run_id: ctx.run_id,
        strategy: ctx.opts.strategy.label(),
        task_id: ctx.task.task_id,
        data_origin: "offline_loopback_mock".into(),
        delivery_status: t.four_state.delivery_status,
        merge_status: state.merge_status,
        merged_commit: state.merged_commit,
        rolled_back: state.rolled_back,
        budget_unit: acct.unit.clone(),
        initial_budget: acct.initial,
        available_budget: acct.available,
        settled_budget: acct.settled,
        unknown_held: acct.unknown_held,
        unknown_pending_count: acct.unknown_pending_count,
        duplicate_dispatches_rejected: state.guard.rejected_count(),
        attempts: state.attempts,
        replay,
        errors: state.errors,
        artifacts: state.artifacts,
        recovery_commands: state.recovery_commands,
    })
}

/// Execute one task under a `SingleModel` or `LowCostEscalate` strategy via loopback mock HTTP.
pub fn run_routed_pipeline(opts: &RouteRunOptions) -> Result<RouteRunReport, RouteRunError> {
    let (ctx, mut state) = init_route_run(opts)?;
    for idx in 0..ctx.max_attempts {
        match attempt_exec::run_single_attempt(&ctx, &mut state, idx)? {
            attempt_exec::AttemptControl::Continue => continue,
            attempt_exec::AttemptControl::Break => break,
        }
    }
    finalize_route_report(ctx, state)
}
