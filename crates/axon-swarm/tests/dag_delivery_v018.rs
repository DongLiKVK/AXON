//! Multi-wave DAG swarm delivery and workspace protection tests (`v0.1.8`).

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;

use axon_swarm::{DagTaskSpec, DagWorkerStatus, SwarmError, WorkerSpec, run_swarm_dag};
use tempfile::TempDir;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_dag_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "AXON DAG Test"]);
    git(dir, &["config", "user.email", "dag@example.invalid"]);
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(dir.join(".gitignore"), "*.ignored\n").unwrap();
    fs::write(dir.join("src/a.mjs"), "export const a = () => 0;\n").unwrap();
    fs::write(dir.join("src/b.mjs"), "export const b = () => 0;\n").unwrap();
    fs::write(
        dir.join("src/c.mjs"),
        "import { a } from './a.mjs';\nimport { b } from './b.mjs';\nexport const c = () => a() + b();\n",
    )
    .unwrap();
    fs::write(dir.join("src/user_wip.mjs"), "export const wip = 'base';\n").unwrap();
    fs::write(
        dir.join("test/a.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { a } from '../src/a.mjs'; test('a', () => assert.equal(a(), 2));\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/b.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { b } from '../src/b.mjs'; test('b', () => assert.equal(b(), 3));\n",
    )
    .unwrap();
    fs::write(
        dir.join("test/joint.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { c } from '../src/c.mjs'; test('c', () => assert.equal(c(), 10));\n",
    )
    .unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init dag repo"]);
    git(dir, &["rev-parse", "HEAD"])
}

fn make_workers(a_val: i32, b_val: i32, c_expr: &str) -> Vec<WorkerSpec> {
    vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-a".into(),
                title: "A".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/a.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/a.mjs".into(),
                format!("export const a = () => {a_val};\n"),
            )],
            unit_tests: vec!["test/a.test.mjs".into()],
            actual_cost: 5,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-b".into(),
                title: "B".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/b.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/b.mjs".into(),
                format!("export const b = () => {b_val};\n"),
            )],
            unit_tests: vec!["test/b.test.mjs".into()],
            actual_cost: 6,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-c".into(),
                title: "C".into(),
                depends_on: vec!["w-a".into(), "w-b".into()],
                owned_files: BTreeSet::from(["src/c.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/c.mjs".into(),
                format!(
                    "import {{ a }} from './a.mjs';\nimport {{ b }} from './b.mjs';\nexport const c = () => {c_expr};\n"
                ),
            )],
            unit_tests: vec!["test/joint.test.mjs".into()],
            actual_cost: 7,
        },
    ]
}

#[test]
fn v018_multi_wave_happy_path_preserves_user_wip_untracked_and_ignored() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_dag_repo(&repo);
    fs::write(
        repo.join("src/user_wip.mjs"),
        "export const wip = 'dirty';\n",
    )
    .unwrap();
    fs::write(repo.join("USER_NOTE.txt"), "keep me\n").unwrap();
    fs::write(repo.join("local.ignored"), "ignored data\n").unwrap();

    let rep = run_swarm_dag(
        &repo,
        &tmp.path().join("patches"),
        &tmp.path().join("dag.db"),
        100,
        "units",
        &make_workers(2, 3, "(a() + b()) * 2"),
        &["test/a.test.mjs".into(), "test/b.test.mjs".into()],
        None,
        None,
    )
    .unwrap();

    assert!(rep.ok, "report={rep:?}");
    assert_eq!(rep.waves.len(), 2);
    assert!(rep.replay_ok);
    assert_eq!(rep.settled_budget, 18);
    assert_eq!(
        fs::read_to_string(repo.join("src/user_wip.mjs")).unwrap(),
        "export const wip = 'dirty';\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("USER_NOTE.txt")).unwrap(),
        "keep me\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("local.ignored")).unwrap(),
        "ignored data\n"
    );
}

#[test]
fn v018_upstream_failure_skips_downstream_and_cycle_or_overlap_rejected_early() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_dag_repo(&repo);

    // 1. Upstream worker A fails -> downstream C skipped (never merged).
    let rep = run_swarm_dag(
        &repo,
        &tmp.path().join("p1"),
        &tmp.path().join("d1.db"),
        100,
        "units",
        &make_workers(99, 3, "(a() + b()) * 2"),
        &["test/b.test.mjs".into()],
        None,
        None,
    )
    .unwrap();
    assert!(!rep.ok);
    assert!(rep.replay_ok);
    let c_out = &rep.waves[1].workers[0];
    assert_eq!(c_out.task_id, "w-c");
    assert_eq!(c_out.status, DagWorkerStatus::SkippedUpstreamFailed);

    // 2. Cycle rejected before any worktree creation.
    let cyc = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "x".into(),
                title: "x".into(),
                depends_on: vec!["y".into()],
                owned_files: BTreeSet::from(["src/a.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: vec![],
            unit_tests: vec![],
            actual_cost: 0,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "y".into(),
                title: "y".into(),
                depends_on: vec!["x".into()],
                owned_files: BTreeSet::from(["src/b.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: vec![],
            unit_tests: vec![],
            actual_cost: 0,
        },
    ];
    assert!(matches!(
        run_swarm_dag(
            &repo,
            &tmp.path().join("p2"),
            &tmp.path().join("d2.db"),
            100,
            "units",
            &cyc,
            &[],
            None,
            None
        ),
        Err(SwarmError::CycleDetected { .. })
    ));

    // 3. Overlapping ownership rejected up front.
    let ov = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "o1".into(),
                title: "o1".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/a.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: vec![],
            unit_tests: vec![],
            actual_cost: 0,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "o2".into(),
                title: "o2".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/a.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 10,
            },
            edits: vec![],
            unit_tests: vec![],
            actual_cost: 0,
        },
    ];
    assert!(matches!(
        run_swarm_dag(
            &repo,
            &tmp.path().join("p3"),
            &tmp.path().join("d3.db"),
            100,
            "units",
            &ov,
            &[],
            None,
            None
        ),
        Err(SwarmError::OwnershipConflict { .. })
    ));
}

#[test]
fn v018_parent_interrupt_joint_regression_rollback_and_late_edit_guard() {
    let tmp = TempDir::new().unwrap();

    // 1. Simulated parent interrupt after wave 0 halts wave 1 cleanly.
    let r_int = tmp.path().join("r-int");
    init_dag_repo(&r_int);
    let rep_int = run_swarm_dag(
        &r_int,
        &tmp.path().join("pi"),
        &tmp.path().join("di.db"),
        100,
        "units",
        &make_workers(2, 3, "(a() + b()) * 2"),
        &["test/a.test.mjs".into(), "test/b.test.mjs".into()],
        None,
        Some(0),
    )
    .unwrap();
    assert!(!rep_int.ok);
    assert_eq!(rep_int.interrupted_after_wave, Some(0));
    assert!(rep_int.replay_ok);
    assert!(!rep_int.recovery_commands.is_empty());
    assert_eq!(
        rep_int.waves[1].workers[0].status,
        DagWorkerStatus::InterruptedPending
    );

    // 2. Joint post-merge regression rolls back cleanly preserving user WIP/ignored.
    let r_rb = tmp.path().join("r-rb");
    let base_rb = init_dag_repo(&r_rb);
    fs::write(r_rb.join("local.ignored"), "keep-ignored\n").unwrap();
    fs::write(r_rb.join("USER_NOTE.txt"), "keep-note\n").unwrap();
    let rep_rb = run_swarm_dag(
        &r_rb,
        &tmp.path().join("prb"),
        &tmp.path().join("drb.db"),
        100,
        "units",
        &make_workers(2, 3, "(a() + b()) * 2"),
        &["test/joint.test.mjs".into()], // a=2, b=3, c=a+b=5 != 10 at wave 0!
        None,
        None,
    )
    .unwrap();
    assert!(!rep_rb.ok);
    assert!(rep_rb.rolled_back);
    assert!(rep_rb.replay_ok);
    assert_eq!(git(&r_rb, &["rev-parse", "HEAD"]), base_rb);
    assert_eq!(
        fs::read_to_string(r_rb.join("local.ignored")).unwrap(),
        "keep-ignored\n"
    );
    assert_eq!(
        fs::read_to_string(r_rb.join("USER_NOTE.txt")).unwrap(),
        "keep-note\n"
    );
    assert!(rep_rb.artifacts.iter().any(|p| p.ends_with(".diag.txt")));

    // 3. Late same-file save during merge hook refuses merge and preserves user's edit.
    let r_late = tmp.path().join("r-late");
    init_dag_repo(&r_late);
    let rep_late = run_swarm_dag(
        &r_late,
        &tmp.path().join("plate"),
        &tmp.path().join("dlate.db"),
        100,
        "units",
        &make_workers(2, 3, "(a() + b()) * 2")[..1],
        &["test/a.test.mjs".into()],
        Some(&|repo| {
            fs::write(repo.join("src/a.mjs"), "export const a = () => 777;\n").unwrap();
        }),
        None,
    )
    .unwrap();
    assert!(!rep_late.ok);
    assert_eq!(
        rep_late.waves[0].workers[0].status,
        DagWorkerStatus::Conflict
    );
    assert_eq!(
        fs::read_to_string(r_late.join("src/a.mjs")).unwrap(),
        "export const a = () => 777;\n"
    );
}

#[test]
fn v018_partial_and_overrun_budget_compensation_and_nested_tests() {
    let tmp = TempDir::new().unwrap();

    // 1. Partial budget (30 available for two workers reserving 20 each):
    //    no worker dispatched or merged, reserved/settled/unknown all 0, healthy recovery diagnosis.
    let r_partial = tmp.path().join("r-partial");
    let base_partial = init_dag_repo(&r_partial);
    let db_partial = tmp.path().join("partial.db");
    let two_workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-a".into(),
                title: "A".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/a.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![("src/a.mjs".into(), "export const a = () => 2;\n".into())],
            unit_tests: vec!["test/a.test.mjs".into()],
            actual_cost: 5,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-b".into(),
                title: "B".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/b.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![("src/b.mjs".into(), "export const b = () => 3;\n".into())],
            unit_tests: vec!["test/b.test.mjs".into()],
            actual_cost: 5,
        },
    ];
    let rep_partial = run_swarm_dag(
        &r_partial,
        &tmp.path().join("p-partial"),
        &db_partial,
        30,
        "units",
        &two_workers,
        &["test/a.test.mjs".into(), "test/b.test.mjs".into()],
        None,
        None,
    )
    .unwrap();
    assert!(!rep_partial.ok, "rep_partial={rep_partial:?}");
    assert!(rep_partial.replay_ok);
    assert_eq!(rep_partial.settled_budget, 0);
    assert_eq!(rep_partial.reserved_budget, 0);
    assert_eq!(git(&r_partial, &["rev-parse", "HEAD"]), base_partial);
    let ro_partial = axon_store::SqliteStore::open_read_only(&db_partial).unwrap();
    let rv_partial = ro_partial.replay_verify(&rep_partial.run_id).unwrap();
    assert!(rv_partial.ok);
    assert_eq!(rv_partial.budgets[0].reserved, 0);
    assert_eq!(rv_partial.budgets[0].unknown_held, 0);
    assert!(
        rv_partial
            .tasks
            .iter()
            .all(|t| t.execution_status == "not_started" && t.delivery_status == "pending")
    );
    let diag_partial = ro_partial
        .diagnose_recovery(&db_partial, &rep_partial.run_id, 999_999)
        .unwrap();
    assert!(diag_partial.ok);

    // 2. Overrun budget (initial 60, two reserves of 20, actual costs 73 and 5):
    //    nothing merged, affordable worker settled (5), overrun worker held unknown (20).
    let r_over = tmp.path().join("r-over");
    let base_over = init_dag_repo(&r_over);
    let db_over = tmp.path().join("over.db");
    let mut over_workers = two_workers.clone();
    over_workers[0].actual_cost = 73;
    over_workers[1].actual_cost = 5;
    let rep_over = run_swarm_dag(
        &r_over,
        &tmp.path().join("p-over"),
        &db_over,
        60,
        "units",
        &over_workers,
        &["test/a.test.mjs".into(), "test/b.test.mjs".into()],
        None,
        None,
    )
    .unwrap();
    assert!(!rep_over.ok, "rep_over={rep_over:?}");
    assert!(rep_over.replay_ok);
    assert_eq!(rep_over.settled_budget, 5);
    assert_eq!(rep_over.reserved_budget, 20);
    assert_eq!(git(&r_over, &["rev-parse", "HEAD"]), base_over);
    let ro_over = axon_store::SqliteStore::open_read_only(&db_over).unwrap();
    let rv_over = ro_over.replay_verify(&rep_over.run_id).unwrap();
    assert!(rv_over.ok);
    assert_eq!(rv_over.budgets[0].unknown_held, 20);
    assert!(
        rv_over
            .tasks
            .iter()
            .all(|t| t.delivery_status != "delivered")
    );

    // 3. Normal control with nested non-`src` directory file (`lib/nested/helper.mjs`).
    let r_nested = tmp.path().join("r-nested");
    fs::create_dir_all(r_nested.join("lib/nested")).unwrap();
    fs::create_dir_all(r_nested.join("test")).unwrap();
    git(&r_nested, &["init", "-b", "main"]);
    git(&r_nested, &["config", "user.name", "AXON DAG Test"]);
    git(&r_nested, &["config", "user.email", "dag@example.invalid"]);
    git(&r_nested, &["config", "core.autocrlf", "false"]);
    fs::write(
        r_nested.join("lib/nested/helper.mjs"),
        "export const h = () => 0;\n",
    )
    .unwrap();
    fs::write(
        r_nested.join("lib/nested/other.mjs"),
        "export const o = () => 0;\n",
    )
    .unwrap();
    fs::write(
        r_nested.join("test/h.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { h } from '../lib/nested/helper.mjs'; test('h', () => assert.equal(h(), 11));\n",
    )
    .unwrap();
    fs::write(
        r_nested.join("test/o.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { o } from '../lib/nested/other.mjs'; test('o', () => assert.equal(o(), 22));\n",
    )
    .unwrap();
    git(&r_nested, &["add", "-A"]);
    git(&r_nested, &["commit", "-m", "init nested repo"]);

    let nested_workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-h".into(),
                title: "H".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["lib/nested/helper.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "lib/nested/helper.mjs".into(),
                "export const h = () => 11;\n".into(),
            )],
            unit_tests: vec!["test/h.test.mjs".into()],
            actual_cost: 5,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "w-o".into(),
                title: "O".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["lib/nested/other.mjs".into()]),
                budget_unit: "units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "lib/nested/other.mjs".into(),
                "export const o = () => 22;\n".into(),
            )],
            unit_tests: vec!["test/o.test.mjs".into()],
            actual_cost: 5,
        },
    ];
    let rep_nested = run_swarm_dag(
        &r_nested,
        &tmp.path().join("p-nested"),
        &tmp.path().join("nested.db"),
        60,
        "units",
        &nested_workers,
        &["test/h.test.mjs".into(), "test/o.test.mjs".into()],
        None,
        None,
    )
    .unwrap();
    assert!(rep_nested.ok, "rep_nested={rep_nested:?}");
    assert!(rep_nested.replay_ok);
    assert_eq!(rep_nested.settled_budget, 10);
    assert_eq!(rep_nested.reserved_budget, 0);
}
