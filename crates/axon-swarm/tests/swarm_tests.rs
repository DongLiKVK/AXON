//! Integration tests for DAG validation, concurrent 2-worker delivery, baseline drift,
//! and targeted rollback preserving uncommitted user edits and untracked files.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command as ProcCommand;

use axon_core::{DeliveryStatus, MergeStatus};
use axon_store::SqliteStore;
use axon_swarm::{
    DagTaskSpec, SwarmDag, SwarmError, WorkerSpec, run_concurrent_demo, run_swarm_wave,
    verify_diff_within_ownership,
};
use tempfile::TempDir;

fn init_fixture_repo(dir: &Path, integration_test: &str) {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    for args in [
        vec!["init", "-b", "main"],
        vec!["config", "user.name", "AXON Test"],
        vec!["config", "user.email", "test@example.invalid"],
        vec!["config", "core.autocrlf", "false"],
    ] {
        assert!(
            ProcCommand::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .unwrap()
                .success()
        );
    }
    fs::write(
        dir.join("src/alpha.mjs"),
        "export function alpha(x) { return x - 1 }\n",
    )
    .unwrap();
    fs::write(
        dir.join("src/beta.mjs"),
        "export function beta(x) { return x + 1 }\n",
    )
    .unwrap();
    fs::write(dir.join("src/user_wip.mjs"), "export const wip = 'base'\n").unwrap();
    fs::write(
        dir.join("test/alpha.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\ntest('alpha', () => assert.equal(alpha(4), 8))\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/beta.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { beta } from '../src/beta.mjs'\ntest('beta', () => assert.equal(beta(4), 12))\n",
    )
    .unwrap();
    fs::write(dir.join("test/integration.test.mjs"), integration_test).unwrap();
    assert!(
        ProcCommand::new("git")
            .args(["add", "-A"])
            .current_dir(dir)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        ProcCommand::new("git")
            .args(["commit", "-m", "init"])
            .current_dir(dir)
            .status()
            .unwrap()
            .success()
    );
}

fn task_spec(id: &str, deps: Vec<&str>, owned: &[&str]) -> DagTaskSpec {
    DagTaskSpec {
        task_id: id.into(),
        title: id.into(),
        depends_on: deps.into_iter().map(ToOwned::to_owned).collect(),
        owned_files: owned.iter().map(|s| s.to_string()).collect(),
        budget_unit: "demo_logical_units".into(),
        reserve_amount: 20,
    }
}

#[test]
fn dag_validation_cycles_and_ownership_conflicts() {
    // Disjoint concurrent wave allowed.
    let ok_dag = SwarmDag {
        tasks: vec![
            task_spec("a", vec![], &["src/a.mjs"]),
            task_spec("b", vec![], &["src/b.mjs"]),
            task_spec("c", vec!["a", "b"], &["src/a.mjs"]), // sequential overlap allowed
        ],
    };
    let waves = ok_dag.validate().unwrap();
    assert_eq!(waves, vec![vec!["a", "b"], vec!["c"]]);

    // Cycle rejected.
    let cycle = SwarmDag {
        tasks: vec![
            task_spec("a", vec!["b"], &["src/a.mjs"]),
            task_spec("b", vec!["a"], &["src/b.mjs"]),
        ],
    };
    assert!(matches!(
        cycle.validate(),
        Err(SwarmError::CycleDetected { .. })
    ));

    // Overlapping concurrent ownership rejected (case-insensitive).
    let overlap = SwarmDag {
        tasks: vec![
            task_spec("a", vec![], &["src/Shared.mjs"]),
            task_spec("b", vec![], &["SRC/shared.mjs"]),
        ],
    };
    assert!(matches!(
        overlap.validate(),
        Err(SwarmError::OwnershipConflict { .. })
    ));

    // Diff outside owned_files rejected.
    let err = verify_diff_within_ownership(
        "a",
        &["src/a.mjs".into(), "src/other.mjs".into()],
        &BTreeSet::from(["src/a.mjs".into()]),
    )
    .unwrap_err();
    assert!(matches!(err, SwarmError::OwnedFilesViolation { .. }));
}

#[test]
fn two_concurrent_workers_deliver_and_preserve_user_edits() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("swarm.db");
    let report = run_concurrent_demo(&db).unwrap();
    assert!(report.ok, "concurrent demo failed: {report:?}");
    assert!(report.user_wip_intact);
    assert!(report.user_untracked_intact);
    assert_eq!(
        (
            report.available_budget,
            report.settled_budget,
            report.reserved_budget
        ),
        (76, 24, 0)
    );
    assert_eq!(report.workers.len(), 2);
    assert!(
        report
            .workers
            .iter()
            .all(|w| w.delivery_status == DeliveryStatus::Delivered)
    );

    // Verify full read-only replay.
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let verify = ro.replay_verify(&report.run_id).unwrap();
    assert!(verify.ok);
}

#[test]
fn baseline_drift_aborts_merge_preserves_patches_and_user_work() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    let patches = sandbox.path().join("patches");
    let db = sandbox.path().join("drift.db");
    init_fixture_repo(
        &repo,
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\nimport { beta } from '../src/beta.mjs'\ntest('ok', () => assert.equal(alpha(4) + beta(4), 20))\n",
    );
    fs::write(repo.join("USER_NOTES.txt"), "keep user note\n").unwrap();

    let workers = vec![
        WorkerSpec {
            task: task_spec("w1", vec![], &["src/alpha.mjs"]),
            edits: vec![(
                "src/alpha.mjs".into(),
                "export function alpha(x) { return x * 2 }\n".into(),
            )],
            unit_tests: vec!["test/alpha.test.mjs".into()],
            actual_cost: 9,
        },
        WorkerSpec {
            task: task_spec("w2", vec![], &["src/beta.mjs"]),
            edits: vec![(
                "src/beta.mjs".into(),
                "export function beta(x) { return x * 3 }\n".into(),
            )],
            unit_tests: vec!["test/beta.test.mjs".into()],
            actual_cost: 10,
        },
    ];

    let report = run_swarm_wave(
        &repo,
        &patches,
        &db,
        100,
        "demo_logical_units",
        &workers,
        &["test/integration.test.mjs".into()],
        Some(&|r: &Path| {
            fs::write(r.join("USER_COMMITTED.txt"), "concurrent user commit\n").unwrap();
            let _ = ProcCommand::new("git")
                .args(["add", "USER_COMMITTED.txt"])
                .current_dir(r)
                .status();
            let _ = ProcCommand::new("git")
                .args(["commit", "-m", "user commit"])
                .current_dir(r)
                .status();
        }),
    )
    .unwrap();

    assert!(!report.ok);
    assert!(
        report
            .workers
            .iter()
            .all(|w| w.merge_status == MergeStatus::Drifted)
    );
    assert!(
        report
            .workers
            .iter()
            .all(|w| w.delivery_status == DeliveryStatus::Blocked)
    );
    assert!(patches.join("w1.patch").exists());
    assert!(patches.join("w2.patch").exists());
    assert_eq!(
        fs::read_to_string(repo.join("USER_NOTES.txt")).unwrap(),
        "keep user note\n"
    );
    assert!(repo.join("USER_COMMITTED.txt").exists());
}

#[test]
fn post_merge_integration_regression_triggers_targeted_rollback_preserving_user_edits() {
    let sandbox = TempDir::new().unwrap();
    let repo = sandbox.path().join("repo");
    let patches = sandbox.path().join("patches");
    let db = sandbox.path().join("rb.db");
    // Integration test intentionally disagrees with the combined alpha+beta values to force rollback
    // AFTER both isolated worker unit tests pass and both branches merge cleanly!
    init_fixture_repo(
        &repo,
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\nimport { beta } from '../src/beta.mjs'\ntest('strict integration contract', () => assert.equal(alpha(4) + beta(4), 999))\n",
    );
    let wip_content = "export const wip = 'precious-uncommitted-user-edit'\n";
    let staged_content = "staged user file must survive rollback\n";
    let note_content = "do not delete untracked notes\n";
    fs::write(repo.join("src/user_wip.mjs"), wip_content).unwrap();
    fs::write(repo.join("USER_STAGED.txt"), staged_content).unwrap();
    assert!(
        ProcCommand::new("git")
            .args(["add", "USER_STAGED.txt"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    fs::write(repo.join("USER_NOTES.txt"), note_content).unwrap();

    let workers = vec![
        WorkerSpec {
            task: task_spec("w1", vec![], &["src/alpha.mjs"]),
            edits: vec![(
                "src/alpha.mjs".into(),
                "export function alpha(x) { return x * 2 }\n".into(),
            )],
            unit_tests: vec!["test/alpha.test.mjs".into()],
            actual_cost: 9,
        },
        WorkerSpec {
            task: task_spec("w2", vec![], &["src/beta.mjs"]),
            edits: vec![(
                "src/beta.mjs".into(),
                "export function beta(x) { return x * 3 }\n".into(),
            )],
            unit_tests: vec!["test/beta.test.mjs".into()],
            actual_cost: 10,
        },
    ];

    let report = run_swarm_wave(
        &repo,
        &patches,
        &db,
        100,
        "demo_logical_units",
        &workers,
        &["test/integration.test.mjs".into()],
        None,
    )
    .unwrap();

    assert!(!report.ok);
    assert!(report.rolled_back);
    assert_eq!(report.final_head, report.pre_swarm_head);
    assert!(
        report
            .workers
            .iter()
            .all(|w| w.merge_status == MergeStatus::RolledBack)
    );
    assert!(
        report
            .workers
            .iter()
            .all(|w| w.delivery_status == DeliveryStatus::RolledBack)
    );
    assert!(patches.join("w1.rollback.patch").exists());
    assert!(patches.join("w2.rollback.patch").exists());

    // Swarm-owned files reverted cleanly to pre-swarm baseline.
    assert_eq!(
        fs::read_to_string(repo.join("src/alpha.mjs")).unwrap(),
        "export function alpha(x) { return x - 1 }\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("src/beta.mjs")).unwrap(),
        "export function beta(x) { return x + 1 }\n"
    );
    // Uncommitted tracked user edit, staged user file, AND untracked user file survived byte-for-byte intact!
    assert_eq!(
        fs::read_to_string(repo.join("src/user_wip.mjs")).unwrap(),
        wip_content
    );
    assert_eq!(
        fs::read_to_string(repo.join("USER_STAGED.txt")).unwrap(),
        staged_content
    );
    let staged_blob = ProcCommand::new("git")
        .args(["show", ":USER_STAGED.txt"])
        .current_dir(&repo)
        .output()
        .unwrap();
    assert!(staged_blob.status.success());
    assert_eq!(String::from_utf8_lossy(&staged_blob.stdout), staged_content);
    assert_eq!(
        fs::read_to_string(repo.join("USER_NOTES.txt")).unwrap(),
        note_content
    );

    let ro = SqliteStore::open_read_only(&db).unwrap();
    assert!(ro.replay_verify(&report.run_id).unwrap().ok);
}
