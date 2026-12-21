//! End-to-end CLI tests (`axon demo` -> cross-process `axon replay`) plus real Git
//! baseline-drift, merge-conflict preservation, and post-merge regression rollback tests.

use std::fs;
use std::process::Command as ProcCommand;

use axon_bench::BenchConfig;
use axon_cli::demo::run_repo_node_test;
use axon_cli::git_ops::{
    MergeOutcome, commit_all, create_worktree, head_commit, init_temp_git_repo,
    merge_branch_safely, preserve_patch, remove_worktree, rollback_merge_to_baseline,
};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use tempfile::TempDir;

#[test]
fn cli_demo_then_cross_process_readonly_replay_succeeds() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("demo.db");
    let exe = env!("CARGO_BIN_EXE_axon");

    let demo_out = ProcCommand::new(exe)
        .args(["demo", "--db", db.to_str().unwrap(), "--json"])
        .output()
        .expect("run axon demo");
    assert!(
        demo_out.status.success(),
        "demo failed: stderr={}",
        String::from_utf8_lossy(&demo_out.stderr)
    );
    let demo_json: serde_json::Value = serde_json::from_slice(&demo_out.stdout).unwrap();
    assert_eq!(demo_json["ok"], true);
    let run_id = demo_json["run_id"].as_str().unwrap_or("");
    assert!(
        !run_id.is_empty(),
        "expected non-empty run_id, got {demo_json}"
    );
    assert_eq!(demo_json["budget"]["available"], 63);
    assert_eq!(demo_json["budget"]["settled"], 37);
    assert_eq!(demo_json["budget"]["reserved"], 0);
    assert_eq!(demo_json["budget"]["idempotentReplayVerified"], true);
    assert_eq!(demo_json["fourState"]["deliveryStatus"], "delivered");

    let replay_out = ProcCommand::new(exe)
        .args([
            "replay",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--json",
        ])
        .output()
        .expect("run axon replay");
    assert!(
        replay_out.status.success(),
        "replay failed: stderr={}",
        String::from_utf8_lossy(&replay_out.stderr)
    );
    let replay_json: serde_json::Value = serde_json::from_slice(&replay_out.stdout).unwrap();
    assert_eq!(replay_json["ok"], true);
    assert_eq!(replay_json["statesMatch"], true);
    assert_eq!(replay_json["dbTablesMatch"], true);
    assert_eq!(replay_json["conservationOk"], true);
    assert_eq!(replay_json["budgets"][0]["available"], 63);
    assert_eq!(replay_json["budgets"][0]["settled"], 37);
    assert_eq!(replay_json["budgets"][0]["reserved"], 0);
}

#[test]
fn real_git_baseline_drift_conflict_preservation_and_user_edits_intact() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("test")).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(
        repo.join("src/calc.mjs"),
        "export function add(a, b) { return a - b }\n",
    )
    .unwrap();
    fs::write(
        repo.join("test/calc.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { add } from '../src/calc.mjs'\ntest('add', () => assert.equal(add(2, 3), 5))\n",
    )
    .unwrap();
    let baseline = commit_all(&repo, "init").unwrap();

    // Worker prepares a valid fix in isolated worktree.
    let wt = sandbox.path().join("wt-drift");
    create_worktree(&repo, &wt, "axon/cand-drift", &baseline).unwrap();
    fs::write(
        wt.join("src/calc.mjs"),
        "export function add(a, b) { return a + b }\n",
    )
    .unwrap();
    let _ = commit_all(&wt, "fix: candidate").unwrap();
    let cand_verify = run_repo_node_test(&wt, &BenchConfig::default()).unwrap();
    assert!(cand_verify.passed);
    remove_worktree(&repo, &wt);

    // Concurrent user commit modifies the same line + uncommitted user note file.
    fs::write(
        repo.join("src/calc.mjs"),
        "export function add(a, b) { return (a - b) /* user */ }\n",
    )
    .unwrap();
    let moved_head = commit_all(&repo, "user: concurrent edit").unwrap();
    let user_note_path = repo.join("USER_NOTES.txt");
    fs::write(&user_note_path, "keep me intact!\n").unwrap();

    let db = sandbox.path().join("drift.db");
    let mut store = SqliteStore::open(&db).unwrap();
    store
        .execute_command(
            "run_drift",
            Some("init"),
            1,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "demo_logical_units".into(),
                    is_real_currency: false,
                    initial: 50,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_drift",
            Some("t1"),
            2,
            Command::CreateTask {
                task_id: "t1".into(),
                title: "drift".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_drift",
            Some("r1"),
            3,
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 10,
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_drift",
            Some("d1"),
            4,
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: baseline.clone(),
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_drift",
            Some("f1"),
            5,
            Command::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: ExecutionStatus::Succeeded,
                summary: "ok".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            "run_drift",
            Some("v1"),
            6,
            Command::RecordVerification {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 1,
                tests_failed: 0,
                summary: "ok".into(),
            },
        )
        .unwrap();

    // Baseline drift detected -> blocks delivery and preserves candidate patch!
    let observed = head_commit(&repo).unwrap();
    assert_ne!(observed, baseline);
    let patch_file = sandbox.path().join("preserved-drift.patch");
    preserve_patch(&repo, &baseline, "axon/cand-drift", &patch_file).unwrap();
    let drift_out = store
        .execute_command(
            "run_drift",
            Some("b1"),
            7,
            Command::RecordBaselineCheck {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                observed_commit: observed,
                clean: false,
                reason: Some("HEAD moved".into()),
            },
        )
        .unwrap();
    assert_eq!(
        drift_out.state.tasks["t1"].four_state.merge_status,
        MergeStatus::Drifted
    );
    assert_eq!(
        drift_out.state.tasks["t1"].four_state.delivery_status,
        DeliveryStatus::Blocked
    );
    assert!(patch_file.exists());
    assert_eq!(
        fs::read_to_string(&user_note_path).unwrap(),
        "keep me intact!\n"
    );

    // Also prove real Git merge conflict aborts cleanly, exports patch, and keeps user file.
    let conflict_patch = sandbox.path().join("conflict.patch");
    let outcome = merge_branch_safely(
        &repo,
        &baseline,
        "axon/cand-drift",
        &conflict_patch,
        "try merge",
    )
    .unwrap();
    assert!(matches!(outcome, MergeOutcome::Conflict { .. }));
    assert!(conflict_patch.exists());
    assert_eq!(head_commit(&repo).unwrap(), moved_head);
    assert_eq!(
        fs::read_to_string(&user_note_path).unwrap(),
        "keep me intact!\n"
    );
}

#[test]
fn real_post_merge_regression_rolls_back_to_clean_baseline() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("test")).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(
        repo.join("src/calc.mjs"),
        "export function add(a, b) { return a - b }\n",
    )
    .unwrap();
    fs::write(
        repo.join("test/calc.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { add } from '../src/calc.mjs'\ntest('add', () => assert.equal(add(2, 3), 5))\n",
    )
    .unwrap();
    let baseline = commit_all(&repo, "init").unwrap();

    // Candidate keeps a subtle bug that triggers on post-merge verification.
    let wt = sandbox.path().join("wt-reg");
    create_worktree(&repo, &wt, "axon/cand-reg", &baseline).unwrap();
    fs::write(
        wt.join("src/calc.mjs"),
        "export function add(a, b) { return a * b }\n",
    )
    .unwrap();
    let _ = commit_all(&wt, "bad candidate").unwrap();
    remove_worktree(&repo, &wt);

    let patch_file = sandbox.path().join("reg.patch");
    let MergeOutcome::Applied { merged_commit } = merge_branch_safely(
        &repo,
        &baseline,
        "axon/cand-reg",
        &patch_file,
        "merge candidate",
    )
    .unwrap() else {
        panic!("expected clean merge before post-merge regression");
    };

    // Real post-merge test fails -> roll back!
    let pm = run_repo_node_test(&repo, &BenchConfig::default()).unwrap();
    assert!(!pm.passed && pm.infra_error.is_none());
    rollback_merge_to_baseline(&repo, &baseline, &merged_commit).unwrap();
    assert_eq!(head_commit(&repo).unwrap(), baseline);
    assert_eq!(
        fs::read_to_string(repo.join("src/calc.mjs")).unwrap(),
        "export function add(a, b) { return a - b }\n"
    );

    let db = sandbox.path().join("rb.db");
    let mut store = SqliteStore::open(&db).unwrap();
    for (k, ts, cmd) in [
        (
            "init",
            1,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "demo_logical_units".into(),
                    is_real_currency: false,
                    initial: 50,
                }],
            },
        ),
        (
            "t1",
            2,
            Command::CreateTask {
                task_id: "t1".into(),
                title: "rollback".into(),
            },
        ),
        (
            "r1",
            3,
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 10,
            },
        ),
        (
            "d1",
            4,
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: baseline.clone(),
            },
        ),
        (
            "f1",
            5,
            Command::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: ExecutionStatus::Succeeded,
                summary: "ok".into(),
            },
        ),
        (
            "v1",
            6,
            Command::RecordVerification {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: VerificationStatus::Passed,
                exit_code: Some(0),
                tests_run: 1,
                tests_failed: 0,
                summary: "simulated pre-merge ok".into(),
            },
        ),
        (
            "b1",
            7,
            Command::RecordBaselineCheck {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                observed_commit: baseline.clone(),
                clean: true,
                reason: None,
            },
        ),
        (
            "m1",
            8,
            Command::RecordMerge {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: MergeStatus::Applied,
                merged_commit: Some(merged_commit.clone()),
                patch_path: None,
                diagnostic: None,
            },
        ),
        (
            "pm1",
            9,
            Command::RecordPostMergeVerification {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: VerificationStatus::Failed,
                exit_code: pm.exit_code,
                tests_run: pm.tests_run,
                tests_failed: pm.tests_failed,
                summary: "post-merge regression".into(),
            },
        ),
    ] {
        store.execute_command("run_rb", Some(k), ts, cmd).unwrap();
    }
    let out = store
        .execute_command(
            "run_rb",
            Some("rb1"),
            10,
            Command::RecordMerge {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: MergeStatus::RolledBack,
                merged_commit: Some(merged_commit),
                patch_path: None,
                diagnostic: Some("rolled back to baseline".into()),
            },
        )
        .unwrap();
    assert_eq!(
        out.state.tasks["t1"].four_state.merge_status,
        MergeStatus::RolledBack
    );
    assert_eq!(
        out.state.tasks["t1"].four_state.delivery_status,
        DeliveryStatus::RolledBack
    );
}
