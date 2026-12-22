//! End-to-end CLI tests (`axon demo` -> cross-process `axon replay`) plus real Git
//! baseline-drift, merge-conflict preservation, and post-merge regression rollback tests.

use std::fs;
use std::process::Command as ProcCommand;

use axon_bench::BenchConfig;
use axon_cli::demo::run_repo_node_test;
use axon_cli::git_ops::{
    GitOpError, MergeOutcome, commit_all, create_worktree, git, head_commit, init_temp_git_repo,
    merge_branch_safely, merge_branch_safely_with_hook, preserve_patch, remove_worktree,
    rollback_merge_to_baseline, rollback_merge_with_artifacts,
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

    // Stale baseline passed directly to merge_branch_safely MUST be rejected as Drifted.
    let drift_patch = sandbox.path().join("drift-rejected.patch");
    let drift_outcome = merge_branch_safely(
        &repo,
        &baseline,
        "axon/cand-drift",
        &drift_patch,
        "try merge stale baseline",
    )
    .unwrap();
    assert!(
        matches!(drift_outcome, MergeOutcome::Drifted { .. }),
        "expected Drifted for stale baseline, got {drift_outcome:?}"
    );
    assert!(drift_patch.exists());
    assert_eq!(head_commit(&repo).unwrap(), moved_head);
    assert_eq!(
        fs::read_to_string(&user_note_path).unwrap(),
        "keep me intact!\n"
    );

    // Passing current HEAD with a conflicting candidate MUST return Conflict cleanly and keep user file.
    let conflict_patch = sandbox.path().join("conflict.patch");
    let outcome = merge_branch_safely(
        &repo,
        &moved_head,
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

#[test]
fn p0_1_rollback_preserves_staged_unstaged_and_untracked_user_files() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    fs::create_dir_all(repo.join("nested")).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(repo.join("src/calc.mjs"), "export const v = 0\n").unwrap();
    fs::write(repo.join("old.txt"), "old content\n").unwrap();
    fs::write(repo.join("user_unstaged.txt"), "base-unstaged\n").unwrap();
    fs::write(repo.join("user_staged.txt"), "base-staged\n").unwrap();
    fs::write(repo.join("user_both.txt"), "base-both\n").unwrap();
    let base = commit_all(&repo, "baseline").unwrap();

    // Candidate modifies src/calc.mjs, deletes old.txt, adds nested/added.txt.
    git(&repo, &["checkout", "-b", "candidate"]).unwrap();
    fs::write(repo.join("src/calc.mjs"), "export const v = 42\n").unwrap();
    fs::remove_file(repo.join("old.txt")).unwrap();
    fs::write(repo.join("nested/added.txt"), "from-merge\n").unwrap();
    commit_all(&repo, "candidate edits").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    // Set up unrelated user changes across all states: unstaged, staged, new staged, staged+unstaged, untracked.
    fs::write(repo.join("user_unstaged.txt"), "work pending\n").unwrap();
    fs::write(repo.join("user_staged.txt"), "staged edit\n").unwrap();
    git(&repo, &["add", "user_staged.txt"]).unwrap();
    fs::write(repo.join("user_new_staged.txt"), "new staged file\n").unwrap();
    git(&repo, &["add", "user_new_staged.txt"]).unwrap();
    fs::write(repo.join("user_both.txt"), "both-index\n").unwrap();
    git(&repo, &["add", "user_both.txt"]).unwrap();
    fs::write(repo.join("user_both.txt"), "both-worktree\n").unwrap();
    fs::write(repo.join("user_untracked.txt"), "untracked note\n").unwrap();
    fs::create_dir_all(repo.join("nested")).unwrap();
    fs::write(repo.join("nested/keep.txt"), "keep inside nested\n").unwrap();

    let patch_path = sandbox.path().join("merge.patch");
    let MergeOutcome::Applied { merged_commit } =
        merge_branch_safely(&repo, &base, "candidate", &patch_path, "merge candidate").unwrap()
    else {
        panic!("expected clean merge");
    };
    assert_eq!(
        fs::read_to_string(repo.join("src/calc.mjs")).unwrap(),
        "export const v = 42\n"
    );
    assert!(!repo.join("old.txt").exists());
    assert!(repo.join("nested/added.txt").exists());

    let rec_dir = sandbox.path().join("rollback-recovery");
    let report =
        rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_dir)).unwrap();
    assert_eq!(head_commit(&repo).unwrap(), base);
    assert_eq!(report.reverted_files.len(), 3);
    assert!(rec_dir.join("merged.patch").exists());
    assert!(rec_dir.join("diagnostic.txt").exists());

    // Merged changes reverted cleanly.
    assert_eq!(
        fs::read_to_string(repo.join("src/calc.mjs")).unwrap(),
        "export const v = 0\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("old.txt")).unwrap(),
        "old content\n"
    );
    assert!(!repo.join("nested/added.txt").exists());

    // ALL user files preserved byte-for-byte in BOTH worktree and staging index.
    assert_eq!(
        fs::read_to_string(repo.join("user_unstaged.txt")).unwrap(),
        "work pending\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("user_staged.txt")).unwrap(),
        "staged edit\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("user_new_staged.txt")).unwrap(),
        "new staged file\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("user_both.txt")).unwrap(),
        "both-worktree\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("user_untracked.txt")).unwrap(),
        "untracked note\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("nested/keep.txt")).unwrap(),
        "keep inside nested\n"
    );
    assert_eq!(
        git(&repo, &["show", ":user_staged.txt"]).unwrap(),
        "staged edit"
    );
    assert_eq!(
        git(&repo, &["show", ":user_new_staged.txt"]).unwrap(),
        "new staged file"
    );
    assert_eq!(
        git(&repo, &["show", ":user_both.txt"]).unwrap(),
        "both-index"
    );
}

#[test]
fn p0_1_rollback_refuses_same_file_conflict_or_ambiguous_ownership_and_saves_recovery() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(repo.join("code.txt"), "base\n").unwrap();
    let base = commit_all(&repo, "base").unwrap();

    git(&repo, &["checkout", "-b", "candidate"]).unwrap();
    fs::write(repo.join("code.txt"), "merged\n").unwrap();
    commit_all(&repo, "cand").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    let patch_path = sandbox.path().join("cand.patch");
    let MergeOutcome::Applied { merged_commit } =
        merge_branch_safely(&repo, &base, "candidate", &patch_path, "merge").unwrap()
    else {
        panic!("expected Applied");
    };

    // Case A: User edits same file changed by merge (unstaged) -> refuse + keep HEAD + save recovery.
    fs::write(repo.join("code.txt"), "user post-merge edit\n").unwrap();
    let rec_a = sandbox.path().join("rec-a");
    let err_a =
        rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_a)).unwrap_err();
    assert!(matches!(err_a, GitOpError::RollbackRefused { .. }));
    assert_eq!(head_commit(&repo).unwrap(), merged_commit);
    assert_eq!(
        fs::read_to_string(repo.join("code.txt")).unwrap(),
        "user post-merge edit\n"
    );
    assert!(fs::metadata(rec_a.join("merged.patch")).unwrap().len() > 0);
    assert!(fs::metadata(rec_a.join("diagnostic.txt")).unwrap().len() > 0);

    // Case A2: Staged edit on same file -> still refuse.
    git(&repo, &["add", "code.txt"]).unwrap();
    let rec_a2 = sandbox.path().join("rec-a2");
    let err_a2 =
        rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_a2)).unwrap_err();
    assert!(matches!(err_a2, GitOpError::RollbackRefused { .. }));
    assert_eq!(head_commit(&repo).unwrap(), merged_commit);

    // Restore code.txt cleanly, then test Case C: wrong expected_baseline (ambiguous ownership).
    git(&repo, &["reset", "HEAD", "--", "code.txt"]).unwrap();
    git(&repo, &["checkout", &merged_commit, "--", "code.txt"]).unwrap();
    let rec_c = sandbox.path().join("rec-c");
    let err_c = rollback_merge_with_artifacts(&repo, &merged_commit, &merged_commit, Some(&rec_c))
        .unwrap_err();
    assert!(matches!(err_c, GitOpError::RollbackRefused { .. }));
    assert_eq!(head_commit(&repo).unwrap(), merged_commit);
    assert!(rec_c.join("diagnostic.txt").exists());

    // Case B: HEAD moved after merge -> refuse + keep HEAD + save recovery.
    fs::write(repo.join("after.txt"), "later commit\n").unwrap();
    let moved = commit_all(&repo, "after merge").unwrap();
    let rec_b = sandbox.path().join("rec-b");
    let err_b =
        rollback_merge_with_artifacts(&repo, &base, &merged_commit, Some(&rec_b)).unwrap_err();
    assert!(matches!(err_b, GitOpError::RollbackRefused { .. }));
    assert_eq!(head_commit(&repo).unwrap(), moved);
    assert!(rec_b.join("merged.patch").exists());
    assert!(rec_b.join("diagnostic.txt").exists());
}

#[test]
fn p0_4_reject_non_conflicting_drift_and_toctou_concurrent_commit() {
    use std::thread;

    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo).unwrap();
    fs::write(repo.join("user.txt"), "base\n").unwrap();
    let base = commit_all(&repo, "base").unwrap();

    git(&repo, &["checkout", "-b", "candidate"]).unwrap();
    fs::write(repo.join("candidate.txt"), "from candidate\n").unwrap();
    commit_all(&repo, "cand").unwrap();
    git(&repo, &["checkout", "main"]).unwrap();

    // 1. Deterministic TOCTOU race: concurrent commit lands AFTER pre-check & merge-tree,
    //    immediately BEFORE atomic `git update-ref` CAS.
    let patch_toctou = sandbox.path().join("toctou.patch");
    let hook = |r: &std::path::Path| {
        fs::write(r.join("concurrent.txt"), "from concurrent writer\n").unwrap();
        let _ = commit_all(r, "concurrent advance before CAS").unwrap();
    };
    let outcome = merge_branch_safely_with_hook(
        &repo,
        &base,
        "candidate",
        &patch_toctou,
        "merge candidate",
        Some(&hook),
    )
    .unwrap();
    let concurrent_head = head_commit(&repo).unwrap();
    assert_ne!(concurrent_head, base);
    match outcome {
        MergeOutcome::Drifted {
            expected_baseline,
            observed_head,
            patch_path,
            ..
        } => {
            assert_eq!(expected_baseline, base);
            assert_eq!(observed_head, concurrent_head);
            assert!(std::path::Path::new(&patch_path).exists());
        }
        other => panic!("expected Drifted from CAS race, got {other:?}"),
    }
    assert!(repo.join("concurrent.txt").exists());
    assert!(!repo.join("candidate.txt").exists());
    assert!(std::path::PathBuf::from(format!("{}.diag.txt", patch_toctou.display())).exists());

    // 2. Non-conflicting baseline drift rejected directly.
    let patch_drift = sandbox.path().join("drift.patch");
    let drift = merge_branch_safely(&repo, &base, "candidate", &patch_drift, "stale").unwrap();
    assert!(matches!(drift, MergeOutcome::Drifted { .. }));
    assert_eq!(head_commit(&repo).unwrap(), concurrent_head);
    assert!(patch_drift.exists());

    // 3. Real multi-threaded race: background commit races with merge against initial base.
    let repo2 = sandbox.path().join("repo-race");
    fs::create_dir_all(&repo2).unwrap();
    init_temp_git_repo(&repo2).unwrap();
    fs::write(repo2.join("a.txt"), "base\n").unwrap();
    let base2 = commit_all(&repo2, "base2").unwrap();
    git(&repo2, &["checkout", "-b", "cand2"]).unwrap();
    fs::write(repo2.join("cand2.txt"), "cand2\n").unwrap();
    commit_all(&repo2, "cand2").unwrap();
    git(&repo2, &["checkout", "main"]).unwrap();

    let repo2_bg = repo2.clone();
    let bg = thread::spawn(move || {
        fs::write(repo2_bg.join("bg.txt"), "bg\n").unwrap();
        let _ = commit_all(&repo2_bg, "bg commit");
    });
    let race_patch = sandbox.path().join("race.patch");
    let race_res = merge_branch_safely(&repo2, &base2, "cand2", &race_patch, "race merge").unwrap();
    bg.join().unwrap();

    match race_res {
        MergeOutcome::Applied { merged_commit } => {
            let p1 = git(&repo2, &["rev-parse", &format!("{merged_commit}^1")]).unwrap();
            assert_eq!(p1, base2, "CAS merge must only apply on expected baseline");
        }
        MergeOutcome::Drifted { patch_path, .. } => {
            assert!(std::path::Path::new(&patch_path).exists());
        }
        other => panic!("unexpected race outcome: {other:?}"),
    }
}
