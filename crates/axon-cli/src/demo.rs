//! Offline real-Git demo executing retry, verification, merge, post-merge re-verify,
//! checkpointing, and idempotent settlement replay.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_core::{
    BudgetUnitSpec, Command, ExecutionStatus, FourState, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use serde::Serialize;
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, commit_all, create_owned_worktree, head_commit, init_temp_git_repo,
    merge_branch_safely, safe_remove_owned_worktree,
};

const BUGGY_INITIAL_CALC: &str = "export function add(a, b) {\n  return a - b\n}\n";
const CANDIDATE_1_STILL_BUGGY: &str = "export function add(a, b) {\n  return a - b + 0\n}\n";
const CANDIDATE_2_FIXED: &str = "export function add(a, b) {\n  return a + b\n}\n";
const READONLY_TEST: &str = "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { add } from '../src/calc.mjs'\ntest('add sums positive and negative integers', () => {\n  assert.equal(add(2, 3), 5)\n  assert.equal(add(-4, 9), 5)\n  assert.equal(add(0, 0), 0)\n})\n";

#[derive(Debug, Error)]
pub enum DemoError {
    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("demo invariant failed: {0}")]
    Invariant(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptSummary {
    pub attempt_id: String,
    pub attempt_number: u32,
    pub reserved: u64,
    pub settled: u64,
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub verification_exit_code: Option<i32>,
    pub tests_run: u32,
    pub tests_failed: u32,
    pub merge_status: MergeStatus,
    pub post_merge_exit_code: Option<i32>,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DemoBudgetSummary {
    pub unit: String,
    pub is_real_currency: bool,
    pub initial: u64,
    pub available: u64,
    pub reserved: u64,
    pub settled: u64,
    pub idempotent_replay_verified: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DemoReport {
    pub ok: bool,
    #[serde(rename = "run_id")]
    pub run_id: String,
    pub task_id: String,
    pub four_state: FourState,
    pub baseline_commit: String,
    pub merged_commit: String,
    pub checkpoint_seq: u64,
    pub final_seq: u64,
    pub budget: DemoBudgetSummary,
    pub attempts: Vec<AttemptSummary>,
}

/// Run the full real-Git offline retry/merge/re-verify demo against `db_path`.
pub fn run_demo(db_path: &Path) -> Result<DemoReport, DemoError> {
    axon_security::Operation::GeneratedCode.check(axon_security::Level::L0)?;
    let run_id = format!("run_{}", Uuid::new_v4().simple());
    let task_id = "demo-calc-add".to_string();
    let unit = "demo_logical_units".to_string();

    let sandbox = TempDir::new()?;
    let main_repo = sandbox.path().join("repo");
    fs::create_dir_all(main_repo.join("src"))?;
    fs::create_dir_all(main_repo.join("test"))?;
    init_temp_git_repo(&main_repo)?;
    fs::write(main_repo.join("src/calc.mjs"), BUGGY_INITIAL_CALC)?;
    fs::write(main_repo.join("test/calc.test.mjs"), READONLY_TEST)?;
    let baseline_commit = commit_all(&main_repo, "chore: initial buggy calc with readonly test")?;

    let mut store = SqliteStore::open(db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 100;
        ts
    };

    store.execute_command(
        &run_id,
        Some("init-run"),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: unit.clone(),
                is_real_currency: false,
                initial: 100,
            }],
        },
    )?;
    store.execute_command(
        &run_id,
        Some("create-task"),
        next_ts(),
        Command::CreateTask {
            task_id: task_id.clone(),
            title: "Fix calc.add in isolated Git worktree".into(),
        },
    )?;

    let bench_cfg = BenchConfig::default();

    // --- Attempt 1: Reserve 30, retain bug, real node --test fails, settle 12 ---
    store.execute_command(
        &run_id,
        Some("reserve-att-1"),
        next_ts(),
        Command::ReserveBudget {
            reservation_id: "res-1".into(),
            task_id: task_id.clone(),
            unit: unit.clone(),
            amount: 30,
        },
    )?;
    store.execute_command(
        &run_id,
        Some("dispatch-att-1"),
        next_ts(),
        Command::DispatchAttempt {
            task_id: task_id.clone(),
            attempt_id: "att-1".into(),
            reservation_id: "res-1".into(),
            baseline_commit: baseline_commit.clone(),
        },
    )?;

    let wt1 = sandbox.path().join("wt-1");
    let wt1_rec = create_owned_worktree(
        &main_repo,
        &wt1,
        "axon/att-1",
        &baseline_commit,
        &run_id,
        &task_id,
        "att-1",
        1_000,
    )?;
    fs::write(wt1.join("src/calc.mjs"), CANDIDATE_1_STILL_BUGGY)?;
    let _ = commit_all(&wt1, "fix(att-1): buggy candidate 1")?;
    let v1 = run_repo_node_test(&wt1, &bench_cfg)?;
    let _ = safe_remove_owned_worktree(&main_repo, &wt1_rec, true, 1_001);

    if v1.infra_error.is_some() || v1.passed {
        return Err(DemoError::Invariant(format!(
            "attempt 1 expected real test failure, got {v1:?}"
        )));
    }
    store.execute_command(
        &run_id,
        Some("finish-att-1"),
        next_ts(),
        Command::FinishExecution {
            task_id: task_id.clone(),
            attempt_id: "att-1".into(),
            status: ExecutionStatus::Succeeded,
            summary: "candidate 1 applied in worktree".into(),
        },
    )?;
    store.execute_command(
        &run_id,
        Some("verify-att-1"),
        next_ts(),
        Command::RecordVerification {
            task_id: task_id.clone(),
            attempt_id: "att-1".into(),
            status: VerificationStatus::Failed,
            exit_code: v1.exit_code,
            tests_run: v1.tests_run,
            tests_failed: v1.tests_failed,
            summary: "candidate 1 failed node --test".into(),
        },
    )?;
    store.execute_command(
        &run_id,
        Some("settle-att-1"),
        next_ts(),
        Command::SettleBudget {
            reservation_id: "res-1".into(),
            actual_amount: 12,
            note: Some("demo logical cost for attempt 1".into()),
        },
    )?;
    let cp = store.save_checkpoint(&run_id, next_ts())?;

    // --- Attempt 2: Reserve 40, fix bug, real test passes, baseline clean, merge, post-merge re-verify, deliver, settle 25 ---
    store.execute_command(
        &run_id,
        Some("reserve-att-2"),
        next_ts(),
        Command::ReserveBudget {
            reservation_id: "res-2".into(),
            task_id: task_id.clone(),
            unit: unit.clone(),
            amount: 40,
        },
    )?;
    store.execute_command(
        &run_id,
        Some("dispatch-att-2"),
        next_ts(),
        Command::DispatchAttempt {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            reservation_id: "res-2".into(),
            baseline_commit: baseline_commit.clone(),
        },
    )?;

    let wt2 = sandbox.path().join("wt-2");
    let wt2_rec = create_owned_worktree(
        &main_repo,
        &wt2,
        "axon/att-2",
        &baseline_commit,
        &run_id,
        &task_id,
        "att-2",
        2_000,
    )?;
    fs::write(wt2.join("src/calc.mjs"), CANDIDATE_2_FIXED)?;
    let _ = commit_all(&wt2, "fix(att-2): correct add implementation")?;
    let v2 = run_repo_node_test(&wt2, &bench_cfg)?;
    let _ = safe_remove_owned_worktree(&main_repo, &wt2_rec, true, 2_001);

    if v2.infra_error.is_some() || !v2.passed {
        return Err(DemoError::Invariant(format!(
            "attempt 2 expected passing test, got {v2:?}"
        )));
    }
    store.execute_command(
        &run_id,
        Some("finish-att-2"),
        next_ts(),
        Command::FinishExecution {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            status: ExecutionStatus::Succeeded,
            summary: "candidate 2 applied in worktree".into(),
        },
    )?;
    store.execute_command(
        &run_id,
        Some("verify-att-2"),
        next_ts(),
        Command::RecordVerification {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            status: VerificationStatus::Passed,
            exit_code: v2.exit_code,
            tests_run: v2.tests_run,
            tests_failed: v2.tests_failed,
            summary: "candidate 2 passed node --test".into(),
        },
    )?;

    let observed_head = head_commit(&main_repo)?;
    let baseline_clean = observed_head == baseline_commit;
    store.execute_command(
        &run_id,
        Some("baseline-att-2"),
        next_ts(),
        Command::RecordBaselineCheck {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            observed_commit: observed_head.clone(),
            clean: baseline_clean,
            reason: if baseline_clean {
                None
            } else {
                Some("main HEAD drifted before merge".into())
            },
        },
    )?;
    let persist_failure_artifacts = |src_patch: Option<&str>, diagnostic: &str| -> String {
        let base_dir = db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let dir = base_dir.join(format!("{run_id}-artifacts"));
        if fs::create_dir_all(&dir).is_ok() {
            if let Some(src) = src_patch {
                let _ = fs::copy(src, dir.join("att-2.patch"));
            }
            let _ = fs::write(dir.join("diagnostic.txt"), diagnostic);
        }
        dir.display().to_string()
    };
    if !baseline_clean {
        let tmp_patch = sandbox.path().join("att-2-drift.patch");
        let _ =
            crate::git_ops::preserve_patch(&main_repo, &baseline_commit, "axon/att-2", &tmp_patch);
        let diag = format!(
            "unexpected baseline drift in demo: expected={baseline_commit}, observed={observed_head}"
        );
        let saved_dir = persist_failure_artifacts(tmp_patch.to_str(), &diag);
        return Err(DemoError::Invariant(format!(
            "{diag} (artifacts={saved_dir})"
        )));
    }

    let patch_path = sandbox.path().join("att-2.patch");
    let merge_outcome = merge_branch_safely(
        &main_repo,
        &baseline_commit,
        "axon/att-2",
        &patch_path,
        "merge: deliver verified attempt 2",
    )?;
    let merged_commit = match merge_outcome {
        MergeOutcome::Applied { merged_commit } => merged_commit,
        MergeOutcome::Drifted {
            patch_path: pp,
            diagnostic,
            ..
        } => {
            let saved_dir = persist_failure_artifacts(Some(&pp), &diagnostic);
            return Err(DemoError::Invariant(format!(
                "unexpected baseline drift during demo merge: {diagnostic} (artifacts={saved_dir})"
            )));
        }
        MergeOutcome::Conflict {
            patch_path: pp,
            diagnostic,
        } => {
            let saved_dir = persist_failure_artifacts(Some(&pp), &diagnostic);
            return Err(DemoError::Invariant(format!(
                "unexpected merge conflict in demo: {diagnostic} (artifacts={saved_dir})"
            )));
        }
    };
    store.execute_command(
        &run_id,
        Some("merge-att-2"),
        next_ts(),
        Command::RecordMerge {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            status: MergeStatus::Applied,
            merged_commit: Some(merged_commit.clone()),
            patch_path: None,
            diagnostic: None,
        },
    )?;

    // Real post-merge re-verification inside the merged main repository.
    let pm = run_repo_node_test(&main_repo, &bench_cfg)?;
    if pm.infra_error.is_some() || !pm.passed {
        return Err(DemoError::Invariant(format!(
            "post-merge re-verify failed: {pm:?}"
        )));
    }
    store.execute_command(
        &run_id,
        Some("post-merge-att-2"),
        next_ts(),
        Command::RecordPostMergeVerification {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
            status: VerificationStatus::Passed,
            exit_code: pm.exit_code,
            tests_run: pm.tests_run,
            tests_failed: pm.tests_failed,
            summary: "post-merge node --test passed".into(),
        },
    )?;
    store.execute_command(
        &run_id,
        Some("deliver-att-2"),
        next_ts(),
        Command::RecordDelivery {
            task_id: task_id.clone(),
            attempt_id: "att-2".into(),
        },
    )?;

    let settle2_ts = next_ts();
    let settle2_cmd = Command::SettleBudget {
        reservation_id: "res-2".into(),
        actual_amount: 25,
        note: Some("demo logical cost for attempt 2".into()),
    };
    store.execute_command(
        &run_id,
        Some("settle-att-2"),
        settle2_ts,
        settle2_cmd.clone(),
    )?;

    // Replay the exact same settlement command to prove zero double-deduction.
    let replay_out =
        store.execute_command(&run_id, Some("settle-att-2"), settle2_ts + 1, settle2_cmd)?;
    if !replay_out.replayed_idempotently {
        return Err(DemoError::Invariant(
            "expected duplicate settlement to be idempotently replayed".into(),
        ));
    }
    store.checkpoint_wal()?;

    let final_acct = replay_out
        .state
        .budgets
        .get(&unit)
        .ok_or_else(|| DemoError::Invariant("missing demo budget unit".into()))?;
    if (
        final_acct.available,
        final_acct.settled,
        final_acct.reserved,
    ) != (63, 37, 0)
    {
        return Err(DemoError::Invariant(format!(
            "unexpected final demo budget: avail={}, settled={}, reserved={}",
            final_acct.available, final_acct.settled, final_acct.reserved
        )));
    }
    let task = &replay_out.state.tasks[&task_id];

    Ok(DemoReport {
        ok: true,
        run_id,
        task_id,
        four_state: task.four_state,
        baseline_commit,
        merged_commit,
        checkpoint_seq: cp.last_seq,
        final_seq: replay_out.state.last_seq,
        budget: DemoBudgetSummary {
            unit,
            is_real_currency: final_acct.is_real_currency,
            initial: final_acct.initial,
            available: final_acct.available,
            reserved: final_acct.reserved,
            settled: final_acct.settled,
            idempotent_replay_verified: replay_out.replayed_idempotently,
        },
        attempts: vec![
            AttemptSummary {
                attempt_id: "att-1".into(),
                attempt_number: 1,
                reserved: 30,
                settled: 12,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                verification_exit_code: v1.exit_code,
                tests_run: v1.tests_run,
                tests_failed: v1.tests_failed,
                merge_status: MergeStatus::NotApplicable,
                post_merge_exit_code: None,
                summary: "real node --test failed as expected".into(),
            },
            AttemptSummary {
                attempt_id: "att-2".into(),
                attempt_number: 2,
                reserved: 40,
                settled: 25,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                verification_exit_code: v2.exit_code,
                tests_run: v2.tests_run,
                tests_failed: v2.tests_failed,
                merge_status: MergeStatus::Applied,
                post_merge_exit_code: pm.exit_code,
                summary: "verified, merged, and post-merge re-verified".into(),
            },
        ],
    })
}

/// Read `src/calc.mjs` and `test/calc.test.mjs` from a Git worktree/repo and run them via `axon-bench` runner.
pub fn run_repo_node_test(repo_dir: &Path, cfg: &BenchConfig) -> Result<RunOutcome, DemoError> {
    let calc = fs::read_to_string(repo_dir.join("src/calc.mjs"))?;
    let test = fs::read_to_string(repo_dir.join("test/calc.test.mjs"))?;
    let code = BTreeMap::from([("src/calc.mjs".into(), calc)]);
    let tests = BTreeMap::from([("test/calc.test.mjs".into(), test)]);
    Ok(run_task_variant(&code, &tests, cfg))
}
