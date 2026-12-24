use super::*;

use crate::worktree::{head_commit, init_temp_git_repo};
use axon_core::BudgetUnitSpec;
use std::collections::BTreeSet;
use tempfile::TempDir;

fn worker(id: &str, reserve_amount: u64, actual_cost: u64) -> WorkerSpec {
    WorkerSpec {
        task: DagTaskSpec {
            task_id: id.into(),
            title: id.into(),
            depends_on: Vec::new(),
            owned_files: BTreeSet::from([format!("{id}.js")]),
            budget_unit: "units".into(),
            reserve_amount,
        },
        edits: vec![(format!("{id}.js"), "changed".into())],
        unit_tests: Vec::new(),
        actual_cost,
    }
}

#[test]
fn single_wave_rejects_empty_writer_and_settles_cost() {
    let repo = TempDir::new().unwrap();
    let out = TempDir::new().unwrap();
    let root = repo.path();
    init_temp_git_repo(root).unwrap();
    fs::write(root.join("base.js"), "base").unwrap();
    let head = commit_all(root, "base").unwrap();
    fs::write(root.join("base.js"), "user edit").unwrap();
    let mut empty = worker("empty", 10, 3);
    empty.edits.clear();
    let report = run_swarm_wave(
        root,
        out.path(),
        &out.path().join("run.db"),
        20,
        "units",
        &[empty],
        &[],
        None,
    )
    .unwrap();
    assert!(!report.ok);
    assert_eq!(report.workers[0].execution_status, ExecutionStatus::Failed);
    assert_eq!(report.workers[0].merge_status, MergeStatus::NotApplicable);
    assert_eq!(report.final_head, head);
    assert_eq!((report.reserved_budget, report.settled_budget), (0, 3));
    assert_eq!(
        fs::read_to_string(root.join("base.js")).unwrap(),
        "user edit"
    );
}

#[test]
fn dag_accepts_new_file_then_rejects_identical_rewrite() {
    let repo = TempDir::new().unwrap();
    let out = TempDir::new().unwrap();
    let root = repo.path();
    init_temp_git_repo(root).unwrap();
    fs::write(
        root.join("check.test.js"),
        "require('node:test')('ok', () => {});",
    )
    .unwrap();
    commit_all(root, "base").unwrap();
    let tests = vec!["check.test.js".to_string()];
    let mut create = worker("create", 10, 3);
    create.unit_tests = tests.clone();
    let mut repeat = create.clone();
    repeat.task.task_id = "repeat".into();
    repeat.task.depends_on.push("create".into());
    let report = run_swarm_dag(
        root,
        out.path(),
        &out.path().join("run.db"),
        30,
        "units",
        &[create, repeat],
        &tests,
        None,
        None,
    )
    .unwrap();
    assert!(!report.ok && report.replay_ok);
    assert_eq!(
        report.waves[0].workers[0].status,
        DagWorkerStatus::Delivered
    );
    let failed = &report.waves[1].workers[0];
    assert_eq!(failed.status, DagWorkerStatus::Failed);
    let reason = failed.diagnostic.as_deref().unwrap();
    assert!(reason.contains("repeat") && reason.contains("empty Git diff"));
    assert_eq!(report.final_head, report.waves[0].wave_end_head);
    assert_eq!((report.reserved_budget, report.settled_budget), (0, 6));
    assert_eq!(
        fs::read_to_string(root.join("create.js")).unwrap(),
        "changed"
    );
}

#[test]
fn wave_capacity_includes_reservations_and_fails_closed_on_overflow() {
    let a = worker("a", 15, 12);
    let b = worker("b", 5, 15);
    let mut wave = ReservedWave {
        workers: &[&a, &b],
        run_id: "run",
        baseline: "base",
        index: None,
    };
    assert!(!wave.cost(7).is_overrun());
    assert!(wave.cost(6).is_overrun());
    assert!(wave.cost(u64::MAX).is_overrun());
    let huge = worker("big", 0, u64::MAX);
    let overflow = [&a, &huge];
    wave.workers = &overflow;
    assert!(wave.cost(0).is_overrun());
}

#[test]
fn control_cancellation_removes_only_the_prepared_worktrees() {
    struct Cancel;
    impl SwarmControl for Cancel {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Err(SwarmError::Invariant("cancelled by test".into()))
        }
    }
    let repo = TempDir::new().unwrap();
    let root = repo.path();
    init_temp_git_repo(root).unwrap();
    fs::write(root.join("base.js"), "base").unwrap();
    let head = commit_all(root, "base").unwrap();
    fs::write(root.join("base.js"), "user edit").unwrap();
    let list = || crate::worktree::git(root, &["worktree", "list", "--porcelain"]).unwrap();
    let before = list();
    let worker = worker("one", 1, 1);
    let wave = ReservedWave {
        workers: &[&worker],
        run_id: "run",
        baseline: &head,
        index: Some(2),
    };
    let parent = TempDir::new().unwrap();
    let result = wave.prepare(root, parent.path(), &Cancel, &BenchConfig::default());
    assert!(matches!(result,Err(SwarmError::Invariant(msg)) if msg=="cancelled by test"));
    assert_eq!(list(), before);
    assert!(!parent.path().join("wt-one").exists());
    assert_eq!(
        fs::read_to_string(root.join("base.js")).unwrap(),
        "user edit"
    );
    assert_eq!(head_commit(root).unwrap(), head);
}

#[test]
fn dispatch_conflict_releases_only_the_undispatched_suffix() {
    let dir = TempDir::new().unwrap();
    let mut store = SqliteStore::open(dir.path().join("dispatch.db")).unwrap();
    let mut ts = 0;
    let mut tick = || {
        ts += 1;
        ts
    };
    let mut state = store
        .execute_command(
            "run",
            None,
            tick(),
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "units".into(),
                    initial: 100,
                    is_real_currency: false,
                }],
            },
        )
        .unwrap()
        .state;
    let workers = [worker("a", 10, 1), worker("b", 20, 1), worker("c", 30, 1)];
    for w in &workers {
        let id = &w.task.task_id;
        // Reusing the second dispatch key for another command forces the
        // store to reject that dispatch after the first one succeeded.
        let key = (id == "b").then_some("disp-b");
        store
            .execute_command(
                "run",
                key,
                tick(),
                Command::CreateTask {
                    task_id: id.clone(),
                    title: id.clone(),
                },
            )
            .unwrap();
        state = store
            .execute_command(
                "run",
                None,
                tick(),
                Command::ReserveBudget {
                    reservation_id: format!("res-{id}"),
                    task_id: id.clone(),
                    unit: "units".into(),
                    amount: w.task.reserve_amount,
                },
            )
            .unwrap()
            .state;
    }
    let wave = ReservedWave {
        workers: &workers.iter().collect::<Vec<_>>(),
        run_id: "run",
        baseline: "base",
        index: Some(0),
    };
    let err = wave
        .dispatch(&mut store, &mut state, &mut tick)
        .unwrap_err();
    assert!(matches!(
        err,
        SwarmError::Store(axon_store::StoreError::IdempotencyConflict { .. })
    ));
    let replay = store.replay_verify("run").unwrap();
    assert!(replay.ok);
    assert_eq!(replay.budgets[0].reserved, 10);
    assert_eq!(replay.budgets[0].available, 90);
    let restored = axon_core::replay_events(None, &store.load_events("run", 0).unwrap()).unwrap();
    assert_eq!(restored.reservations["res-a"].status.label(), "active");
    for id in ["res-b", "res-c"] {
        assert_eq!(restored.reservations[id].status.label(), "released");
    }
}
