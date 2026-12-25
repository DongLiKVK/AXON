//! Multi-batch soak harness (`axon soak`) with crash, drift, and rollback fault injection.

use std::fs;
use std::path::Path;
use std::time::Instant;

use axon_bench::BenchConfig;
use axon_core::{
    BudgetUnitSpec, Command as CoreCommand, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use tempfile::TempDir;
use uuid::Uuid;

use crate::git_ops::{
    MergeOutcome, commit_all, create_owned_worktree, head_commit, init_temp_git_repo,
    merge_branch_safely, rollback_merge_with_artifacts, safe_remove_owned_worktree,
};
use crate::pipeline::run_dir_node_tests;

#[path = "soak_faults.rs"]
mod soak_faults;

use self::soak_faults::{is_axon_binary, run_real_axon_crash_round, run_synthetic_crash_slot};
use super::{
    SoakError, SoakReport, SoakRoundKind, SoakRoundReport, count_stale_locks, count_worktrees,
};

#[derive(Default)]
struct SoakCounters {
    clean_delivered: usize,
    injected_fault_rounds: usize,
    recovered_rounds: usize,
    rolled_back_rounds: usize,
    dangling_worktree_violations: usize,
    stale_lock_violations: usize,
    residual_process_violations: usize,
    frozen_balance_violations: usize,
    sqlite_integrity_failures: usize,
    replay_failures: usize,
}

struct RoundOutcome {
    kind: SoakRoundKind,
    err_msg: Option<String>,
    residual_processes_found: usize,
    process_probe_kind: String,
}

struct RoundAudit {
    wt_count: usize,
    stale_locks: usize,
    reserved_remaining: u64,
    unknown_pending_remaining: u64,
    sqlite_integrity_ok: bool,
    replay_ok: bool,
}

struct InProcessRoundCtx<'a> {
    tmp_dir: &'a Path,
    repo: &'a Path,
    baseline: &'a str,
    run_id: &'a str,
    round_idx: usize,
    bench_cfg: &'a BenchConfig,
}

fn next_ts(ts: &mut u64) -> u64 {
    *ts += 50;
    *ts
}

fn init_soak_round_repo(repo: &Path, fault_slot: usize) -> Result<String, SoakError> {
    fs::create_dir_all(repo.join("src"))?;
    fs::create_dir_all(repo.join("test"))?;
    init_temp_git_repo(repo)?;
    fs::write(
        repo.join("src/fn.mjs"),
        "export const add = (a, b) => a - b;\n",
    )?;
    let test_src = if fault_slot == 3 {
        "import test from 'node:test'; import assert from 'node:assert/strict'; import fs from 'node:fs'; import { add } from '../src/fn.mjs'; test('add', () => { assert.equal(add(2, 3), 5); assert.equal(fs.existsSync('SOAK_FAIL.flag'), false); });\n"
    } else {
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { add } from '../src/fn.mjs'; test('add', () => assert.equal(add(2, 3), 5));\n"
    };
    fs::write(repo.join("test/fn.test.mjs"), test_src)?;
    let baseline = commit_all(repo, "init soak repo")?;
    if fault_slot == 3 {
        fs::write(repo.join("SOAK_FAIL.flag"), "post-merge gate\n")?;
    }
    Ok(baseline)
}

fn init_in_process_store(
    db: &Path,
    run_id: &str,
    round_idx: usize,
    baseline: &str,
    ts: &mut u64,
) -> Result<SqliteStore, SoakError> {
    let mut store = SqliteStore::open(db)?;
    store.execute_command(
        run_id,
        Some("init"),
        next_ts(ts),
        CoreCommand::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "soak_units".into(),
                is_real_currency: false,
                initial: 100,
            }],
        },
    )?;
    store.execute_command(
        run_id,
        Some("create"),
        next_ts(ts),
        CoreCommand::CreateTask {
            task_id: "t1".into(),
            title: format!("Soak round {round_idx}"),
        },
    )?;
    store.execute_command(
        run_id,
        Some("res"),
        next_ts(ts),
        CoreCommand::ReserveBudget {
            reservation_id: "res-1".into(),
            task_id: "t1".into(),
            unit: "soak_units".into(),
            amount: 30,
        },
    )?;
    store.execute_command(
        run_id,
        Some("disp"),
        next_ts(ts),
        CoreCommand::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            reservation_id: "res-1".into(),
            baseline_commit: baseline.to_string(),
        },
    )?;
    Ok(store)
}

fn prepare_worktree_and_verify(
    ctx: &InProcessRoundCtx<'_>,
    wt_name: &str,
    branch: &str,
    store: &mut SqliteStore,
    ts: &mut u64,
) -> Result<(), SoakError> {
    let wt = ctx.tmp_dir.join(wt_name);
    let wt_rec = create_owned_worktree(
        ctx.repo,
        &wt,
        branch,
        ctx.baseline,
        ctx.run_id,
        "t1",
        "att-1",
        1_000,
    )?;
    fs::write(
        wt.join("src/fn.mjs"),
        "export const add = (a, b) => a + b;\n",
    )?;
    let _ = commit_all(&wt, "fix")?;
    let v = run_dir_node_tests(&wt, &["test/fn.test.mjs".into()], ctx.bench_cfg)
        .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
    let _ = safe_remove_owned_worktree(ctx.repo, &wt_rec, true, 1_100);
    store.execute_command(
        ctx.run_id,
        Some("fin"),
        next_ts(ts),
        CoreCommand::FinishExecution {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            status: ExecutionStatus::Succeeded,
            summary: "ok".into(),
        },
    )?;
    store.execute_command(
        ctx.run_id,
        Some("ver"),
        next_ts(ts),
        CoreCommand::RecordVerification {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            status: VerificationStatus::Passed,
            exit_code: v.exit_code,
            tests_run: v.tests_run,
            tests_failed: v.tests_failed,
            summary: "ok".into(),
        },
    )?;
    Ok(())
}

fn run_drift_slot(
    ctx: &InProcessRoundCtx<'_>,
    store: &mut SqliteStore,
    ts: &mut u64,
) -> Result<RoundOutcome, SoakError> {
    let branch = format!("axon-soak/r{}", ctx.round_idx);
    prepare_worktree_and_verify(ctx, "wt-drift", &branch, store, ts)?;
    fs::write(ctx.repo.join("USER.txt"), "drift\n")?;
    let observed = commit_all(ctx.repo, "external drift")?;
    store.execute_command(
        ctx.run_id,
        Some("base"),
        next_ts(ts),
        CoreCommand::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            observed_commit: observed,
            clean: false,
            reason: Some("soak drift".into()),
        },
    )?;
    store.execute_command(
        ctx.run_id,
        Some("set"),
        next_ts(ts),
        CoreCommand::SettleBudget {
            reservation_id: "res-1".into(),
            actual_amount: 8,
            note: None,
        },
    )?;
    Ok(RoundOutcome {
        kind: SoakRoundKind::RefusedOnDrift,
        err_msg: None,
        residual_processes_found: 0,
        process_probe_kind: "in_process_round".to_string(),
    })
}

fn run_post_merge_rollback_slot(
    ctx: &InProcessRoundCtx<'_>,
    store: &mut SqliteStore,
    ts: &mut u64,
) -> Result<RoundOutcome, SoakError> {
    let branch = format!("axon-soak/r{}", ctx.round_idx);
    prepare_worktree_and_verify(ctx, "wt-pm", &branch, store, ts)?;
    store.execute_command(
        ctx.run_id,
        Some("base"),
        next_ts(ts),
        CoreCommand::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            observed_commit: ctx.baseline.to_string(),
            clean: true,
            reason: None,
        },
    )?;
    let patch = ctx.tmp_dir.join("p.patch");
    if let MergeOutcome::Applied { merged_commit } =
        merge_branch_safely(ctx.repo, ctx.baseline, &branch, &patch, "soak merge")?
    {
        let pm = run_dir_node_tests(ctx.repo, &["test/fn.test.mjs".into()], ctx.bench_cfg)
            .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
        store.execute_command(
            ctx.run_id,
            Some("mrg"),
            next_ts(ts),
            CoreCommand::RecordMerge {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                status: MergeStatus::Applied,
                merged_commit: Some(merged_commit.clone()),
                patch_path: None,
                diagnostic: None,
            },
        )?;
        store.execute_command(
            ctx.run_id,
            Some("pm"),
            next_ts(ts),
            CoreCommand::RecordPostMergeVerification {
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
            ctx.repo,
            ctx.baseline,
            &merged_commit,
            Some(&ctx.tmp_dir.join("rb")),
        )?;
        store.execute_command(
            ctx.run_id,
            Some("rb"),
            next_ts(ts),
            CoreCommand::RecordMerge {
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
        ctx.run_id,
        Some("set"),
        next_ts(ts),
        CoreCommand::SettleBudget {
            reservation_id: "res-1".into(),
            actual_amount: 12,
            note: None,
        },
    )?;
    Ok(RoundOutcome {
        kind: SoakRoundKind::RolledBackPostMergeFailure,
        err_msg: None,
        residual_processes_found: 0,
        process_probe_kind: "in_process_round".to_string(),
    })
}

fn run_clean_slot(
    ctx: &InProcessRoundCtx<'_>,
    store: &mut SqliteStore,
    ts: &mut u64,
    clean_delivered: &mut usize,
) -> Result<RoundOutcome, SoakError> {
    let branch = format!("axon-soak/r{}", ctx.round_idx);
    prepare_worktree_and_verify(ctx, "wt-clean", &branch, store, ts)?;
    let observed = head_commit(ctx.repo)?;
    store.execute_command(
        ctx.run_id,
        Some("base"),
        next_ts(ts),
        CoreCommand::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            observed_commit: observed,
            clean: true,
            reason: None,
        },
    )?;
    let patch = ctx.tmp_dir.join("p.patch");
    let mut err_msg = None;
    match merge_branch_safely(ctx.repo, ctx.baseline, &branch, &patch, "soak merge")? {
        MergeOutcome::Applied { merged_commit } => {
            let pm = run_dir_node_tests(ctx.repo, &["test/fn.test.mjs".into()], ctx.bench_cfg)
                .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
            store.execute_command(
                ctx.run_id,
                Some("mrg"),
                next_ts(ts),
                CoreCommand::RecordMerge {
                    task_id: "t1".into(),
                    attempt_id: "att-1".into(),
                    status: MergeStatus::Applied,
                    merged_commit: Some(merged_commit),
                    patch_path: None,
                    diagnostic: None,
                },
            )?;
            store.execute_command(
                ctx.run_id,
                Some("pm"),
                next_ts(ts),
                CoreCommand::RecordPostMergeVerification {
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
                ctx.run_id,
                Some("del"),
                next_ts(ts),
                CoreCommand::RecordDelivery {
                    task_id: "t1".into(),
                    attempt_id: "att-1".into(),
                },
            )?;
            *clean_delivered += 1;
        }
        other => {
            err_msg = Some(format!("unexpected soak merge outcome: {other:?}"));
        }
    }
    store.execute_command(
        ctx.run_id,
        Some("set"),
        next_ts(ts),
        CoreCommand::SettleBudget {
            reservation_id: "res-1".into(),
            actual_amount: 15,
            note: None,
        },
    )?;
    Ok(RoundOutcome {
        kind: SoakRoundKind::CleanDelivered,
        err_msg,
        residual_processes_found: 0,
        process_probe_kind: "in_process_round".to_string(),
    })
}

fn verify_round_postconditions(
    repo: &Path,
    db: &Path,
    run_id: &str,
    counters: &mut SoakCounters,
) -> Result<RoundAudit, SoakError> {
    let wt_count = count_worktrees(repo)?;
    if wt_count != 1 {
        counters.dangling_worktree_violations += 1;
    }
    let stale_locks = count_stale_locks(repo);
    if stale_locks > 0 {
        counters.stale_lock_violations += 1;
    }
    let ro = SqliteStore::open_read_only(db)?;
    let sqlite_integrity_ok = ro.integrity_check().is_ok();
    if !sqlite_integrity_ok {
        counters.sqlite_integrity_failures += 1;
    }
    let replay = ro.replay_verify(run_id)?;
    if !replay.ok {
        counters.replay_failures += 1;
    }
    let reserved_remaining = replay.budgets.first().map_or(0, |b| b.reserved);
    let unknown_pending_remaining = replay
        .budgets
        .first()
        .map_or(0, |b| b.unknown_pending_count);
    if reserved_remaining > 0 || unknown_pending_remaining > 0 {
        counters.frozen_balance_violations += 1;
    }
    Ok(RoundAudit {
        wt_count,
        stale_locks,
        reserved_remaining,
        unknown_pending_remaining,
        sqlite_integrity_ok,
        replay_ok: replay.ok,
    })
}

fn execute_soak_round(
    round_idx: usize,
    inject_interrupts: bool,
    bench_cfg: &BenchConfig,
    counters: &mut SoakCounters,
) -> Result<SoakRoundReport, SoakError> {
    let rt0 = Instant::now();
    let fault_slot = if inject_interrupts { round_idx % 4 } else { 0 };
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("repo");
    let db = tmp.path().join("soak.db");
    let baseline = init_soak_round_repo(&repo, fault_slot)?;
    let current_exe = std::env::current_exe().ok();

    let (run_id, outcome) = if fault_slot == 2 && is_axon_binary(current_exe.as_deref()) {
        counters.injected_fault_rounds += 1;
        counters.recovered_rounds += 1;
        let exe = current_exe.expect("checked current_exe");
        run_real_axon_crash_round(&exe, tmp.path(), &repo, &db, round_idx)?
    } else {
        let run_id = format!(
            "soak_{round_idx}_{}",
            &Uuid::new_v4().simple().to_string()[..8]
        );
        let mut ts = 1_000u64;
        let mut store = init_in_process_store(&db, &run_id, round_idx, &baseline, &mut ts)?;
        let ctx = InProcessRoundCtx {
            tmp_dir: tmp.path(),
            repo: &repo,
            baseline: &baseline,
            run_id: &run_id,
            round_idx,
            bench_cfg,
        };
        let outcome = match fault_slot {
            2 => {
                counters.injected_fault_rounds += 1;
                counters.recovered_rounds += 1;
                run_synthetic_crash_slot(&ctx, &mut store)?
            }
            1 => {
                counters.injected_fault_rounds += 1;
                counters.rolled_back_rounds += 1;
                run_drift_slot(&ctx, &mut store, &mut ts)?
            }
            3 => {
                counters.injected_fault_rounds += 1;
                counters.rolled_back_rounds += 1;
                run_post_merge_rollback_slot(&ctx, &mut store, &mut ts)?
            }
            _ => run_clean_slot(&ctx, &mut store, &mut ts, &mut counters.clean_delivered)?,
        };
        store.save_checkpoint(&run_id, next_ts(&mut ts))?;
        store.checkpoint_wal()?;
        drop(store);
        (run_id, outcome)
    };

    counters.residual_process_violations += outcome.residual_processes_found;
    let audit = verify_round_postconditions(&repo, &db, &run_id, counters)?;
    Ok(SoakRoundReport {
        round: round_idx + 1,
        kind: outcome.kind,
        injected_fault: fault_slot != 0,
        worktree_count_after: audit.wt_count,
        stale_locks_found: audit.stale_locks,
        residual_processes_found: outcome.residual_processes_found,
        process_probe_kind: outcome.process_probe_kind,
        reserved_remaining: audit.reserved_remaining,
        unknown_pending_remaining: audit.unknown_pending_remaining,
        sqlite_integrity_ok: audit.sqlite_integrity_ok,
        replay_ok: audit.replay_ok,
        elapsed_ms: rt0.elapsed().as_millis() as u64,
        error: outcome.err_msg,
    })
}

/// Run `rounds` isolated temp-repo + SQLite WAL soak batches checking for worktree leaks,
/// stale locks, frozen balances, SQLite integrity, and strict read-only replay.
pub fn run_soak(rounds: usize, inject_interrupts: bool) -> Result<SoakReport, SoakError> {
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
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
    let mut counters = SoakCounters::default();
    for r in 0..rounds {
        round_reports.push(execute_soak_round(
            r,
            inject_interrupts,
            &bench_cfg,
            &mut counters,
        )?);
    }

    let ok = counters.dangling_worktree_violations == 0
        && counters.stale_lock_violations == 0
        && counters.residual_process_violations == 0
        && counters.frozen_balance_violations == 0
        && counters.sqlite_integrity_failures == 0
        && counters.replay_failures == 0
        && round_reports.iter().all(|r| r.error.is_none());

    Ok(SoakReport {
        schema_version: 1,
        ok,
        rounds_requested: rounds,
        rounds_completed: round_reports.len(),
        inject_interrupts,
        clean_delivered: counters.clean_delivered,
        injected_fault_rounds: counters.injected_fault_rounds,
        recovered_rounds: counters.recovered_rounds,
        rolled_back_rounds: counters.rolled_back_rounds,
        dangling_worktree_violations: counters.dangling_worktree_violations,
        stale_lock_violations: counters.stale_lock_violations,
        residual_process_violations: counters.residual_process_violations,
        frozen_balance_violations: counters.frozen_balance_violations,
        sqlite_integrity_failures: counters.sqlite_integrity_failures,
        replay_failures: counters.replay_failures,
        elapsed_ms: t_total.elapsed().as_millis() as u64,
        rounds: round_reports,
    })
}
