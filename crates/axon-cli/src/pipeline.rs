//! Complete offline task execution pipeline (`axon run`).
//!
//! Wires `axon-provider` (scripted mock or loopback HTTP mock protocol) -> isolated Git worktree ->
//! validated file edits -> Node or Cargo verification -> `axon-core`/`axon-store` events &
//! budget ledger -> baseline-drift check -> CAS merge -> post-merge verification (or
//! non-destructive rollback) -> WAL checkpoint -> strict read-only replay verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use axon_bench::{BenchConfig, RunOutcome};
#[cfg(test)]
use axon_core::budget::SettlementHold;
use axon_core::{BudgetUnitSpec, Command, DeliveryStatus, KernelState, MergeStatus, sha256_hex};
use axon_provider::{Provider, ProviderSourceKind};
#[cfg(test)]
use axon_store::QueueStatus;
use axon_store::{CommandOutcome, SqliteStore, StoreError};
use tempfile::TempDir;
use uuid::Uuid;

#[cfg(test)]
use crate::git_ops::commit_all;
use crate::git_ops::{WorkspaceIdentity, capture_workspace_identity, compute_repo_fingerprint};

mod attempt_exec;
mod merge_finalize;
mod merge_post;
mod settlement_preflight;
#[cfg(test)]
mod tests;
mod types;

pub use settlement_preflight::{
    BudgetSettlementOutcome, CostProvenanceMode, ResolvedCost,
    assemble_frozen_prompt_with_stored_negatives, canonical_patch_sha256, finalize_attempt_budget,
    redact_and_record_negative_result, resolve_attempt_cost, run_dir_node_tests,
    run_l0_diff_preflight, safe_write_worktree_edits, stored_negatives_to_attempt_notes,
    task_profile_key_for_verifier,
};
pub(crate) use types::wall_now_ms;
pub use types::{
    CandidatePayload, PipelineAttemptReport, PipelineError, PipelineMergeReport, PipelineOptions,
    PipelineProviderSource, PipelineReport, PipelineSettlementReport, ScriptedMockProvider,
    ScriptedProviderSpec, StrictEditList, TaskSpec,
};
use types::{InitializedPipelineProvider, init_pipeline_provider};

struct PipelineCtx<'a> {
    opts: &'a PipelineOptions,
    pre_merge_hook: Option<&'a dyn Fn(&Path)>,
    task: TaskSpec,
    task_spec_hash: String,
    test_ci: BTreeSet<String>,
    allow_ci: Option<BTreeSet<String>>,
    provider_box: Box<dyn Provider>,
    provider_script_hash: Option<String>,
    source_kind: ProviderSourceKind,
    cost_mode: CostProvenanceMode,
    baseline_ws: WorkspaceIdentity,
    baseline_commit: String,
    run_id: String,
    run_short: String,
    create_title: String,
    artifacts_dir: PathBuf,
    bench_cfg: BenchConfig,
    lease_ttl_ms: u64,
    worker_id: String,
    task_profile_key: &'static str,
}

impl PipelineCtx<'_> {
    fn idem_key(&self, suffix: &str) -> Option<String> {
        self.opts
            .idempotency_prefix
            .as_deref()
            .filter(|p| !p.trim().is_empty())
            .map(|p| format!("{p}:{suffix}"))
    }
}

struct PipelineRunState {
    store: SqliteStore,
    ts: u64,
    sandbox: TempDir,
    current_state: KernelState,
    attempt_reports: Vec<PipelineAttemptReport>,
    errors: Vec<String>,
    artifacts: Vec<String>,
    last_verification: Option<RunOutcome>,
    post_merge_verify: Option<RunOutcome>,
    last_worktree: String,
    merge_report: PipelineMergeReport,
    expected_min_tests: Option<u32>,
    failed_patches: BTreeMap<String, String>,
    last_failure_signature: Option<String>,
    consecutive_same_signature: u32,
}

impl PipelineRunState {
    fn next_ts(&mut self) -> u64 {
        self.ts += 100;
        self.ts
    }

    fn exec_cmd(
        &mut self,
        run_id: &str,
        idem: Option<&str>,
        cmd: Command,
    ) -> Result<CommandOutcome, StoreError> {
        let ts = self.next_ts();
        self.store.execute_command(run_id, idem, ts, cmd)
    }
}

enum StoreInitOutcome {
    Replayed(Box<PipelineReport>),
    Ready {
        store: SqliteStore,
        ts: u64,
        initial_state: Box<KernelState>,
    },
}

/// Execute the full offline task execution pipeline against `opts`.
pub fn run_task_pipeline(opts: &PipelineOptions) -> Result<PipelineReport, PipelineError> {
    run_task_pipeline_with_hook(opts, None)
}

/// Execute the full offline task execution pipeline with an optional hook invoked immediately
/// before baseline check and CAS merge (used by deterministic drift tests).
pub fn run_task_pipeline_with_hook(
    opts: &PipelineOptions,
    pre_merge_hook: Option<&dyn Fn(&Path)>,
) -> Result<PipelineReport, PipelineError> {
    let ctx = build_pipeline_ctx(opts, pre_merge_hook)?;
    let (store, ts, initial_state) = match open_and_init_store(&ctx)? {
        StoreInitOutcome::Replayed(report) => return Ok(*report),
        StoreInitOutcome::Ready {
            store,
            ts,
            initial_state,
        } => (store, ts, initial_state),
    };
    let mut state = init_run_state(store, ts, *initial_state, &ctx)?;

    for attempt_num in 1..=ctx.task.max_attempts {
        if attempt_exec::run_single_attempt(&ctx, &mut state, attempt_num)?
            == attempt_exec::AttemptControl::Break
        {
            break;
        }
    }

    finalize_pipeline_report(&ctx, &mut state)
}

fn build_pipeline_ctx<'a>(
    opts: &'a PipelineOptions,
    pre_merge_hook: Option<&'a dyn Fn(&Path)>,
) -> Result<PipelineCtx<'a>, PipelineError> {
    let task_bytes = fs::read(&opts.task_path)?;
    let task_spec_hash = sha256_hex(&task_bytes);
    let task: TaskSpec = serde_json::from_slice(&task_bytes)?;
    let (test_ci, allow_ci) = task.validate()?;
    task.verifier.check_security(task.minimum_security)?;

    let InitializedPipelineProvider {
        provider: provider_box,
        script_hash: provider_script_hash,
        source_kind,
        cost_mode,
    } = init_pipeline_provider(&opts.provider)?;

    let baseline_ws = capture_workspace_identity(&opts.repo_dir)?;
    let baseline_commit = baseline_ws.head.commit().to_string();
    let repo_fp = compute_repo_fingerprint(&opts.repo_dir, &baseline_ws)?;
    let run_id = match &opts.idempotency_prefix {
        Some(prefix) if !prefix.trim().is_empty() => {
            format!("run_{}", &sha256_hex(prefix.as_bytes())[..24])
        }
        _ => format!("run_{}", Uuid::new_v4().simple()),
    };
    let create_title = format!(
        "{} [spec:{} repo:{}]",
        task.title,
        &task_spec_hash[..16.min(task_spec_hash.len())],
        &repo_fp[..16.min(repo_fp.len())]
    );
    let artifacts_dir = opts
        .db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let bench_cfg = BenchConfig {
        timeout_ms: opts.timeout_ms.max(50),
        concurrency: 1,
        ..BenchConfig::default()
    };
    let lease_ttl_ms = opts.timeout_ms.max(15_000).saturating_add(60_000);
    let worker_id = format!("run-pid-{}", std::process::id());
    let run_short: String = run_id.chars().take(12).collect();
    let task_profile_key = task_profile_key_for_verifier(task.verifier);

    Ok(PipelineCtx {
        opts,
        pre_merge_hook,
        task,
        task_spec_hash,
        test_ci,
        allow_ci,
        provider_box,
        provider_script_hash,
        source_kind,
        cost_mode,
        baseline_ws,
        baseline_commit,
        run_id,
        run_short,
        create_title,
        artifacts_dir,
        bench_cfg,
        lease_ttl_ms,
        worker_id,
        task_profile_key,
    })
}

fn open_and_init_store(ctx: &PipelineCtx<'_>) -> Result<StoreInitOutcome, PipelineError> {
    let mut store = SqliteStore::open(&ctx.opts.db_path)?;
    let mut ts = 1_000u64;

    ts += 100;
    let init_out = store.execute_command(
        &ctx.run_id,
        ctx.idem_key("init-run").as_deref(),
        ts,
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: ctx.task.budget_unit.clone(),
                is_real_currency: false,
                initial: ctx.task.initial_budget,
            }],
        },
    )?;

    ts += 100;
    let create_out = store.execute_command(
        &ctx.run_id,
        ctx.idem_key("create-task").as_deref(),
        ts,
        Command::CreateTask {
            task_id: ctx.task.task_id.clone(),
            title: ctx.create_title.clone(),
        },
    )?;

    // If both init-run and create-task replayed idempotently with identical spec hash,
    // verify strictly read-only and return the existing run state without re-dispatching.
    if init_out.replayed_idempotently && create_out.replayed_idempotently {
        let report = build_idempotent_replay_report(ctx, &mut store, &create_out.state)?;
        return Ok(StoreInitOutcome::Replayed(Box::new(report)));
    }

    Ok(StoreInitOutcome::Ready {
        store,
        ts,
        initial_state: Box::new(create_out.state),
    })
}

fn build_idempotent_replay_report(
    ctx: &PipelineCtx<'_>,
    store: &mut SqliteStore,
    st: &KernelState,
) -> Result<PipelineReport, PipelineError> {
    store.checkpoint_wal()?;
    let replay = SqliteStore::open_read_only(&ctx.opts.db_path)?.replay_verify(&ctx.run_id)?;
    let t = &st.tasks[&ctx.task.task_id];
    let acct = &st.budgets[&ctx.task.budget_unit];
    Ok(PipelineReport {
        schema_version: 1,
        ok: replay.ok
            && t.four_state.delivery_status == DeliveryStatus::Delivered
            && acct.unknown_pending_count == 0,
        replayed_idempotently: true,
        run_id: ctx.run_id.clone(),
        task_id: ctx.task.task_id.clone(),
        task_spec_hash: ctx.task_spec_hash.clone(),
        repo: ctx.opts.repo_dir.display().to_string(),
        db: ctx.opts.db_path.display().to_string(),
        provider_script_hash: ctx.provider_script_hash.clone(),
        provider_source_kind: ctx.source_kind,
        worktree: String::new(),
        attempts: Vec::new(),
        verification: None,
        merge: PipelineMergeReport {
            status: t.four_state.merge_status,
            baseline_commit: t
                .baseline_commit
                .clone()
                .unwrap_or_else(|| ctx.baseline_commit.clone()),
            observed_head: None,
            merged_commit: t.merged_commit.clone(),
            rolled_back: t.four_state.merge_status == MergeStatus::RolledBack,
            patch_path: t.patch_path.clone(),
            diagnostic: t.last_diagnostic.clone(),
        },
        post_merge_verify: None,
        settlement: PipelineSettlementReport {
            unit: acct.unit.clone(),
            is_real_currency: acct.is_real_currency,
            initial: acct.initial,
            available: acct.available,
            reserved: acct.reserved,
            settled: acct.settled,
            unknown_held: acct.unknown_held,
            unknown_pending_count: acct.unknown_pending_count,
            cost_known: false,
        },
        replay: Some(replay),
        delivery_status: t.four_state.delivery_status,
        errors: Vec::new(),
        artifacts: Vec::new(),
    })
}

fn init_run_state(
    mut store: SqliteStore,
    ts: u64,
    current_state: KernelState,
    ctx: &PipelineCtx<'_>,
) -> Result<PipelineRunState, PipelineError> {
    let sandbox = TempDir::new()?;
    let init_payload = serde_json::json!({
        "repoDir": ctx.opts.repo_dir.display().to_string(),
        "runId": ctx.run_id,
        "taskId": ctx.task.task_id,
        "pid": std::process::id(),
    })
    .to_string();
    store.enqueue_task(
        &ctx.run_id,
        &ctx.task.task_id,
        0,
        ctx.task.max_attempts.max(1),
        Some(&init_payload),
        wall_now_ms(),
    )?;
    Ok(PipelineRunState {
        store,
        ts,
        sandbox,
        current_state,
        attempt_reports: Vec::new(),
        errors: Vec::new(),
        artifacts: Vec::new(),
        last_verification: None,
        post_merge_verify: None,
        last_worktree: String::new(),
        merge_report: PipelineMergeReport {
            status: MergeStatus::Pending,
            baseline_commit: ctx.baseline_commit.clone(),
            observed_head: None,
            merged_commit: None,
            rolled_back: false,
            patch_path: None,
            diagnostic: None,
        },
        expected_min_tests: ctx.task.min_tests_run,
        failed_patches: BTreeMap::new(),
        last_failure_signature: None,
        consecutive_same_signature: 0,
    })
}

fn finalize_pipeline_report(
    ctx: &PipelineCtx<'_>,
    state: &mut PipelineRunState,
) -> Result<PipelineReport, PipelineError> {
    let ts = state.next_ts();
    let _ = state.store.save_checkpoint(&ctx.run_id, ts)?;
    state.store.checkpoint_wal()?;

    let replay = SqliteStore::open_read_only(&ctx.opts.db_path)?.replay_verify(&ctx.run_id)?;
    let final_task = &state.current_state.tasks[&ctx.task.task_id];
    let final_acct = &state.current_state.budgets[&ctx.task.budget_unit];
    let delivery_status = final_task.four_state.delivery_status;
    let ok = replay.ok
        && delivery_status == DeliveryStatus::Delivered
        && state.errors.is_empty()
        && final_acct.unknown_pending_count == 0;

    if !ok && state.errors.is_empty() {
        if let Some(last_err) = state
            .attempt_reports
            .iter()
            .rev()
            .find_map(|a| a.error.clone())
        {
            state.errors.push(last_err);
        } else {
            state.errors.push(format!(
                "pipeline did not reach delivered state (deliveryStatus={delivery_status:?}, replayOk={})",
                replay.ok
            ));
        }
    }

    Ok(PipelineReport {
        schema_version: 1,
        ok,
        replayed_idempotently: false,
        run_id: ctx.run_id.clone(),
        task_id: ctx.task.task_id.clone(),
        task_spec_hash: ctx.task_spec_hash.clone(),
        repo: ctx.opts.repo_dir.display().to_string(),
        db: ctx.opts.db_path.display().to_string(),
        provider_script_hash: ctx.provider_script_hash.clone(),
        provider_source_kind: ctx.source_kind,
        worktree: std::mem::take(&mut state.last_worktree),
        attempts: std::mem::take(&mut state.attempt_reports),
        verification: state.last_verification.take(),
        merge: state.merge_report.clone(),
        post_merge_verify: state.post_merge_verify.take(),
        settlement: PipelineSettlementReport {
            unit: final_acct.unit.clone(),
            is_real_currency: final_acct.is_real_currency,
            initial: final_acct.initial,
            available: final_acct.available,
            reserved: final_acct.reserved,
            settled: final_acct.settled,
            unknown_held: final_acct.unknown_held,
            unknown_pending_count: final_acct.unknown_pending_count,
            cost_known: false,
        },
        replay: Some(replay),
        delivery_status,
        errors: std::mem::take(&mut state.errors),
        artifacts: std::mem::take(&mut state.artifacts),
    })
}
