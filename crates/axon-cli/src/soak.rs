//! Unified offline comparison (`axon compare`) and multi-batch soak harness (`axon soak`).

use std::fs;
use std::path::Path;
use std::time::Instant;

use axon_bench::BenchConfig;
use axon_context::eval::builtin_context_fixture;
use axon_context::{
    MultiFileComparisonReport, MultiFileTargetSpec, RepoIndex, run_multi_file_comparison,
};
use axon_core::{
    BudgetUnitSpec, Command, ExecutionStatus, KernelState, MergeStatus, VerificationStatus,
    replay_events,
};
use axon_router::{
    ComparisonReport, RoutingStrategy, builtin_default_policy, builtin_offline_trace,
    compare_strategies,
};
use axon_store::{SqliteStore, StoreError};
use serde::Serialize;
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, commit_all, create_worktree, git, head_commit, init_temp_git_repo,
    merge_branch_safely, remove_worktree, rollback_merge_with_artifacts,
};
use crate::pipeline::run_dir_node_tests;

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

    let sm = run_seeded_state_machine_replay(seed, budget, concurrency.max(1))?;
    let ok = routing.ok && context.ok && sm.replay_matches && sm.conservation_ok;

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
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

fn run_seeded_state_machine_replay(
    seed: u64,
    budget: u64,
    concurrency: usize,
) -> Result<SeededReplaySummary, SoakError> {
    let mut rng = if seed == 0 {
        0x9e37_79b9_7f4a_7c15
    } else {
        seed
    };
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let run_id = format!("cmp_{seed}");
    let mut state = KernelState::new_empty();
    let mut events = Vec::new();
    let mut ts = 1_000u64;
    let init_budget = budget.max(40);
    let mut step = |st: &mut KernelState, cmd: Command| -> Result<(), SoakError> {
        ts += 10;
        let out = st.transition(cmd, &run_id, "ev", None, ts)?;
        events.extend(out.events);
        *st = out.state;
        Ok(())
    };

    step(
        &mut state,
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "offline_units".into(),
                is_real_currency: false,
                initial: init_budget,
            }],
        },
    )?;

    let task_count = concurrency.clamp(1, 6);
    let per_reserve = (init_budget / (task_count as u64 * 2)).max(1);
    let mut completed = 0usize;
    for i in 0..task_count {
        let tid = format!("t-{i}");
        let rid = format!("r-{i}");
        let aid = format!("a-{i}");
        step(
            &mut state,
            Command::CreateTask {
                task_id: tid.clone(),
                title: format!("Synthetic {i}"),
            },
        )?;
        let avail = state.budgets["offline_units"].available;
        if avail < per_reserve {
            break;
        }
        step(
            &mut state,
            Command::ReserveBudget {
                reservation_id: rid.clone(),
                task_id: tid.clone(),
                unit: "offline_units".into(),
                amount: per_reserve,
            },
        )?;
        step(
            &mut state,
            Command::DispatchAttempt {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                reservation_id: rid.clone(),
                baseline_commit: "base0".into(),
            },
        )?;
        step(
            &mut state,
            Command::FinishExecution {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: ExecutionStatus::Succeeded,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            Command::RecordVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 2,
                tests_failed: 0,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            Command::RecordBaselineCheck {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                observed_commit: "base0".into(),
                clean: true,
                reason: None,
            },
        )?;
        step(
            &mut state,
            Command::RecordMerge {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: MergeStatus::Applied,
                merged_commit: Some(format!("merge-{i}")),
                patch_path: None,
                diagnostic: None,
            },
        )?;
        step(
            &mut state,
            Command::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 2,
                tests_failed: 0,
                summary: "ok".into(),
            },
        )?;
        step(
            &mut state,
            Command::RecordDelivery {
                task_id: tid.clone(),
                attempt_id: aid,
            },
        )?;
        let actual = next_u64() % (per_reserve + 1);
        step(
            &mut state,
            Command::SettleBudget {
                reservation_id: rid,
                actual_amount: actual,
                note: None,
            },
        )?;
        completed += 1;
    }

    let replayed = replay_events(None, &events)?;
    let state_sha256 = state.state_hash()?;
    let replay_matches = state_sha256 == replayed.state_hash()?;
    let conservation_ok = state.verify_invariants().is_ok();

    Ok(SeededReplaySummary {
        seed,
        budget: init_budget,
        concurrency,
        tasks_completed: completed,
        events_applied: events.len(),
        state_sha256,
        replay_matches,
        conservation_ok,
    })
}

/// Run `rounds` isolated temp-repo + SQLite WAL soak batches checking for worktree leaks,
/// stale locks, frozen balances, SQLite integrity, and strict read-only replay.
pub fn run_soak(rounds: usize, inject_interrupts: bool) -> Result<SoakReport, SoakError> {
    if rounds == 0 {
        return Err(SoakError::InvalidParam("rounds must be >= 1".into()));
    }
    let t_total = Instant::now();
    let bench_cfg = BenchConfig {
        concurrency: 1,
        timeout_ms: 10_000,
        ..BenchConfig::default()
    };

    let mut round_reports = Vec::with_capacity(rounds);
    let mut clean_delivered = 0usize;
    let mut injected_fault_rounds = 0usize;
    let mut recovered_rounds = 0usize;
    let mut rolled_back_rounds = 0usize;
    let mut dangling_worktree_violations = 0usize;
    let mut stale_lock_violations = 0usize;
    let mut frozen_balance_violations = 0usize;
    let mut sqlite_integrity_failures = 0usize;
    let mut replay_failures = 0usize;

    for r in 0..rounds {
        let rt0 = Instant::now();
        let fault_slot = if inject_interrupts { r % 4 } else { 0 };
        let tmp = TempDir::new()?;
        let repo = tmp.path().join("repo");
        let db = tmp.path().join("soak.db");
        fs::create_dir_all(repo.join("src"))?;
        fs::create_dir_all(repo.join("test"))?;
        init_temp_git_repo(&repo)?;
        fs::write(
            repo.join("src/fn.mjs"),
            "export const add = (a, b) => a - b;\n",
        )?;
        fs::write(
            repo.join("test/fn.test.mjs"),
            if fault_slot == 3 {
                "import test from 'node:test'; import assert from 'node:assert/strict'; import fs from 'node:fs'; import { add } from '../src/fn.mjs'; test('add', () => { assert.equal(add(2, 3), 5); assert.equal(fs.existsSync('SOAK_FAIL.flag'), false); });\n"
            } else {
                "import test from 'node:test'; import assert from 'node:assert/strict'; import { add } from '../src/fn.mjs'; test('add', () => assert.equal(add(2, 3), 5));\n"
            },
        )?;
        let baseline = commit_all(&repo, "init soak repo")?;
        if fault_slot == 3 {
            fs::write(repo.join("SOAK_FAIL.flag"), "post-merge gate\n")?;
        }

        let run_id = format!("soak_{r}_{}", &Uuid::new_v4().simple().to_string()[..8]);
        let mut store = SqliteStore::open(&db)?;
        let mut ts = 1_000u64;
        let mut next_ts = || {
            ts += 50;
            ts
        };
        store.execute_command(
            &run_id,
            Some("init"),
            next_ts(),
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "soak_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )?;
        store.execute_command(
            &run_id,
            Some("create"),
            next_ts(),
            Command::CreateTask {
                task_id: "t1".into(),
                title: format!("Soak round {r}"),
            },
        )?;
        store.execute_command(
            &run_id,
            Some("res"),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "soak_units".into(),
                amount: 30,
            },
        )?;
        store.execute_command(
            &run_id,
            Some("disp"),
            next_ts(),
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                reservation_id: "res-1".into(),
                baseline_commit: baseline.clone(),
            },
        )?;

        let mut err_msg = None;
        let kind = match fault_slot {
            2 => {
                // Simulate expired in-flight worker lease -> reclaim -> reconcile cleanly.
                injected_fault_rounds += 1;
                recovered_rounds += 1;
                store.enqueue_task(&run_id, "t1", 1, 2, None, 1_000)?;
                let lease = store
                    .claim_next_task(&run_id, "w-soak", 1_050, 200, 1)?
                    .expect("lease");
                let _ = store.mark_lease_dispatched(&lease, Some("res-1"), 1_060)?;
                let _ = store.reclaim_expired_leases(&run_id, 2_000)?;
                store.reconcile_unknown_and_close_queue(
                    &run_id,
                    "res-1",
                    10,
                    Some("soak reconciled".into()),
                    2_100,
                )?;
                SoakRoundKind::RecoveredFromExpiredLease
            }
            1 => {
                // Simulate baseline drift -> refuse merge cleanly, preserve patch, settle.
                injected_fault_rounds += 1;
                rolled_back_rounds += 1;
                let wt = tmp.path().join("wt-drift");
                let branch = format!("axon-soak/r{r}");
                create_worktree(&repo, &wt, &branch, &baseline)?;
                fs::write(
                    wt.join("src/fn.mjs"),
                    "export const add = (a, b) => a + b;\n",
                )?;
                let _ = commit_all(&wt, "fix")?;
                let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                    .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                remove_worktree(&repo, &wt);
                fs::write(repo.join("USER.txt"), "drift\n")?;
                let observed = commit_all(&repo, "external drift")?;
                store.execute_command(
                    &run_id,
                    Some("fin"),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: ExecutionStatus::Succeeded,
                        summary: "ok".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("ver"),
                    next_ts(),
                    Command::RecordVerification {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: VerificationStatus::Passed,
                        exit_code: v.exit_code,
                        tests_run: v.tests_run,
                        tests_failed: v.tests_failed,
                        summary: "ok".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("base"),
                    next_ts(),
                    Command::RecordBaselineCheck {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        observed_commit: observed,
                        clean: false,
                        reason: Some("soak drift".into()),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("set"),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: "res-1".into(),
                        actual_amount: 8,
                        note: None,
                    },
                )?;
                SoakRoundKind::RefusedOnDrift
            }
            3 => {
                // Inject post-merge failure -> targeted rollback -> clean repo + ledger.
                injected_fault_rounds += 1;
                rolled_back_rounds += 1;
                let wt = tmp.path().join("wt-pm");
                let branch = format!("axon-soak/r{r}");
                create_worktree(&repo, &wt, &branch, &baseline)?;
                fs::write(
                    wt.join("src/fn.mjs"),
                    "export const add = (a, b) => a + b;\n",
                )?;
                let _ = commit_all(&wt, "fix")?;
                let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                    .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                remove_worktree(&repo, &wt);
                store.execute_command(
                    &run_id,
                    Some("fin"),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: ExecutionStatus::Succeeded,
                        summary: "ok".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("ver"),
                    next_ts(),
                    Command::RecordVerification {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: VerificationStatus::Passed,
                        exit_code: v.exit_code,
                        tests_run: v.tests_run,
                        tests_failed: v.tests_failed,
                        summary: "ok".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("base"),
                    next_ts(),
                    Command::RecordBaselineCheck {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        observed_commit: baseline.clone(),
                        clean: true,
                        reason: None,
                    },
                )?;
                let patch = tmp.path().join("p.patch");
                if let MergeOutcome::Applied { merged_commit } =
                    merge_branch_safely(&repo, &baseline, &branch, &patch, "soak merge")?
                {
                    let pm = run_dir_node_tests(&repo, &["test/fn.test.mjs".into()], &bench_cfg)
                        .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                    store.execute_command(
                        &run_id,
                        Some("mrg"),
                        next_ts(),
                        Command::RecordMerge {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: MergeStatus::Applied,
                            merged_commit: Some(merged_commit.clone()),
                            patch_path: None,
                            diagnostic: None,
                        },
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("pm"),
                        next_ts(),
                        Command::RecordPostMergeVerification {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: VerificationStatus::Failed,
                            exit_code: pm.exit_code,
                            tests_run: pm.tests_run,
                            tests_failed: pm.tests_failed,
                            summary: "soak post-merge fail".into(),
                        },
                    )?;
                    let _ = rollback_merge_with_artifacts(
                        &repo,
                        &baseline,
                        &merged_commit,
                        Some(&tmp.path().join("rb")),
                    )?;
                    store.execute_command(
                        &run_id,
                        Some("rb"),
                        next_ts(),
                        Command::RecordMerge {
                            task_id: "t1".into(),
                            attempt_id: "att-1".into(),
                            status: MergeStatus::RolledBack,
                            merged_commit: Some(merged_commit),
                            patch_path: None,
                            diagnostic: None,
                        },
                    )?;
                }
                store.execute_command(
                    &run_id,
                    Some("set"),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: "res-1".into(),
                        actual_amount: 12,
                        note: None,
                    },
                )?;
                SoakRoundKind::RolledBackPostMergeFailure
            }
            _ => {
                let wt = tmp.path().join("wt-clean");
                let branch = format!("axon-soak/r{r}");
                create_worktree(&repo, &wt, &branch, &baseline)?;
                fs::write(
                    wt.join("src/fn.mjs"),
                    "export const add = (a, b) => a + b;\n",
                )?;
                let _ = commit_all(&wt, "fix")?;
                let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], &bench_cfg)
                    .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                remove_worktree(&repo, &wt);
                store.execute_command(
                    &run_id,
                    Some("fin"),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: ExecutionStatus::Succeeded,
                        summary: "ok".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some("ver"),
                    next_ts(),
                    Command::RecordVerification {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        status: VerificationStatus::Passed,
                        exit_code: v.exit_code,
                        tests_run: v.tests_run,
                        tests_failed: v.tests_failed,
                        summary: "ok".into(),
                    },
                )?;
                let observed = head_commit(&repo)?;
                store.execute_command(
                    &run_id,
                    Some("base"),
                    next_ts(),
                    Command::RecordBaselineCheck {
                        task_id: "t1".into(),
                        attempt_id: "att-1".into(),
                        observed_commit: observed,
                        clean: true,
                        reason: None,
                    },
                )?;
                let patch = tmp.path().join("p.patch");
                match merge_branch_safely(&repo, &baseline, &branch, &patch, "soak merge")? {
                    MergeOutcome::Applied { merged_commit } => {
                        let pm =
                            run_dir_node_tests(&repo, &["test/fn.test.mjs".into()], &bench_cfg)
                                .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
                        store.execute_command(
                            &run_id,
                            Some("mrg"),
                            next_ts(),
                            Command::RecordMerge {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                                status: MergeStatus::Applied,
                                merged_commit: Some(merged_commit),
                                patch_path: None,
                                diagnostic: None,
                            },
                        )?;
                        store.execute_command(
                            &run_id,
                            Some("pm"),
                            next_ts(),
                            Command::RecordPostMergeVerification {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                                status: VerificationStatus::Passed,
                                exit_code: pm.exit_code,
                                tests_run: pm.tests_run,
                                tests_failed: pm.tests_failed,
                                summary: "ok".into(),
                            },
                        )?;
                        store.execute_command(
                            &run_id,
                            Some("del"),
                            next_ts(),
                            Command::RecordDelivery {
                                task_id: "t1".into(),
                                attempt_id: "att-1".into(),
                            },
                        )?;
                        clean_delivered += 1;
                    }
                    other => {
                        err_msg = Some(format!("unexpected soak merge outcome: {other:?}"));
                    }
                }
                store.execute_command(
                    &run_id,
                    Some("set"),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: "res-1".into(),
                        actual_amount: 15,
                        note: None,
                    },
                )?;
                SoakRoundKind::CleanDelivered
            }
        };

        store.save_checkpoint(&run_id, next_ts())?;
        store.checkpoint_wal()?;
        drop(store);

        let wt_count = count_worktrees(&repo)?;
        if wt_count != 1 {
            dangling_worktree_violations += 1;
        }
        let stale_locks = count_stale_locks(&repo);
        if stale_locks > 0 {
            stale_lock_violations += 1;
        }

        let ro = SqliteStore::open_read_only(&db)?;
        let sqlite_integrity_ok = ro.integrity_check().is_ok();
        if !sqlite_integrity_ok {
            sqlite_integrity_failures += 1;
        }
        let replay = ro.replay_verify(&run_id)?;
        if !replay.ok {
            replay_failures += 1;
        }
        let reserved_remaining = replay.budgets.first().map_or(0, |b| b.reserved);
        let unknown_pending_remaining = replay
            .budgets
            .first()
            .map_or(0, |b| b.unknown_pending_count);
        if reserved_remaining > 0 || unknown_pending_remaining > 0 {
            frozen_balance_violations += 1;
        }

        round_reports.push(SoakRoundReport {
            round: r + 1,
            kind,
            injected_fault: fault_slot != 0,
            worktree_count_after: wt_count,
            stale_locks_found: stale_locks,
            reserved_remaining,
            unknown_pending_remaining,
            sqlite_integrity_ok,
            replay_ok: replay.ok,
            elapsed_ms: rt0.elapsed().as_millis() as u64,
            error: err_msg,
        });
    }

    let ok = dangling_worktree_violations == 0
        && stale_lock_violations == 0
        && frozen_balance_violations == 0
        && sqlite_integrity_failures == 0
        && replay_failures == 0
        && round_reports.iter().all(|r| r.error.is_none());

    Ok(SoakReport {
        schema_version: 1,
        ok,
        rounds_requested: rounds,
        rounds_completed: round_reports.len(),
        inject_interrupts,
        clean_delivered,
        injected_fault_rounds,
        recovered_rounds,
        rolled_back_rounds,
        dangling_worktree_violations,
        stale_lock_violations,
        frozen_balance_violations,
        sqlite_integrity_failures,
        replay_failures,
        elapsed_ms: t_total.elapsed().as_millis() as u64,
        rounds: round_reports,
    })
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
