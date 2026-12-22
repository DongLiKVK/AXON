//! Integration tests for SQLite WAL persistence, idempotency, concurrency, cross-process replay,
//! real process-kill crash recovery, and corrupted/incompatible checkpoints.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command as ProcCommand, Stdio};
use std::sync::{Arc, Barrier};
use std::thread;

use axon_core::{
    BudgetUnitSpec, Command, CoreError, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::{CrashHook, CrashStage, SqliteStore, StoreError};
use tempfile::TempDir;

struct KillSignalHook {
    target: CrashStage,
}

impl CrashHook for KillSignalHook {
    fn on_stage(&mut self, stage: CrashStage) {
        if stage == self.target {
            let stdout = std::io::stdout();
            let mut lock = stdout.lock();
            let _ = writeln!(lock, "AXON_CRASH_READY");
            let _ = lock.flush();
            // Wait to be terminated by parent process via child.kill().
            thread::sleep(std::time::Duration::from_secs(30));
        }
    }
}

/// Child helper for real OS process-kill crash tests.
#[test]
fn crash_helper_child() {
    let Ok(db_path) = std::env::var("AXON_TEST_DB") else {
        return;
    };
    let stage_name = std::env::var("AXON_CRASH_STAGE").expect("AXON_CRASH_STAGE required");
    let run_id = std::env::var("AXON_TEST_RUN_ID").expect("AXON_TEST_RUN_ID required");
    let mut store = SqliteStore::open(&db_path).expect("open db");

    match stage_name.as_str() {
        "before_reserve_commit" => {
            let mut hook = KillSignalHook {
                target: CrashStage::BeforeCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("idem-res-1"),
                10,
                Command::ReserveBudget {
                    reservation_id: "res-1".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 30,
                },
                &mut hook,
            );
        }
        "after_reserve_commit" => {
            let mut hook = KillSignalHook {
                target: CrashStage::AfterCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("idem-res-1"),
                10,
                Command::ReserveBudget {
                    reservation_id: "res-1".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 30,
                },
                &mut hook,
            );
        }
        "before_settle_commit" => {
            let mut hook = KillSignalHook {
                target: CrashStage::BeforeCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("idem-settle-1"),
                20,
                Command::SettleBudget {
                    reservation_id: "res-1".into(),
                    actual_amount: 12,
                    note: None,
                },
                &mut hook,
            );
        }
        "after_settle_commit" => {
            let mut hook = KillSignalHook {
                target: CrashStage::AfterCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("idem-settle-1"),
                20,
                Command::SettleBudget {
                    reservation_id: "res-1".into(),
                    actual_amount: 12,
                    note: None,
                },
                &mut hook,
            );
        }
        "readonly_replay_child" => {
            let ro = SqliteStore::open_read_only(&db_path).expect("open read-only");
            let report = ro.replay_verify(&run_id).expect("replay verify");
            assert!(report.ok, "replay mismatch: {report:?}");
            println!("{}", serde_json::to_string(&report).unwrap());
        }
        "contend_reserve_child" => {
            let task_id = std::env::var("AXON_TEST_TASK").expect("task required");
            let res_id = std::env::var("AXON_TEST_RES").expect("res required");
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            let res = store.execute_command(
                &run_id,
                Some(&format!("idem-{res_id}")),
                50,
                Command::ReserveBudget {
                    reservation_id: res_id,
                    task_id,
                    unit: "demo_logical_units".into(),
                    amount: 10,
                },
            );
            match res {
                Ok(_) => println!("WON"),
                Err(StoreError::Core(CoreError::InsufficientBudget { .. })) => println!("LOST"),
                Err(e) => panic!("unexpected contention error: {e}"),
            }
        }
        other => panic!("unknown stage {other}"),
    }
}

fn spawn_and_kill_at_stage(db_path: &Path, run_id: &str, stage: &str) {
    let exe = std::env::current_exe().unwrap();
    let mut child = ProcCommand::new(exe)
        .args(["--exact", "crash_helper_child", "--nocapture"])
        .env("AXON_TEST_DB", db_path)
        .env("AXON_CRASH_STAGE", stage)
        .env("AXON_TEST_RUN_ID", run_id)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn crash helper");

    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);
    let mut ready = false;
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap() > 0 {
        if line.contains("AXON_CRASH_READY") {
            ready = true;
            break;
        }
        line.clear();
    }
    assert!(ready, "child did not reach crash stage {stage}");
    child.kill().expect("terminate child process");
    let _ = child.wait().expect("wait terminated child");
}

fn setup_run(store: &mut SqliteStore, run_id: &str, initial: u64) {
    store
        .execute_command(
            run_id,
            Some("init"),
            1,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "demo_logical_units".into(),
                    is_real_currency: false,
                    initial,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("create-t1"),
            2,
            Command::CreateTask {
                task_id: "t1".into(),
                title: "Crash test task".into(),
            },
        )
        .unwrap();
}

#[test]
fn real_process_kill_crash_recovery_all_four_boundaries() {
    for stage in [
        "before_reserve_commit",
        "after_reserve_commit",
        "before_settle_commit",
        "after_settle_commit",
    ] {
        let dir = TempDir::new().unwrap();
        let db = dir.path().join("crash.db");
        let run_id = format!("run_{stage}");
        {
            let mut store = SqliteStore::open(&db).unwrap();
            setup_run(&mut store, &run_id, 100);
            if stage.contains("settle") {
                store
                    .execute_command(
                        &run_id,
                        Some("idem-res-1"),
                        5,
                        Command::ReserveBudget {
                            reservation_id: "res-1".into(),
                            task_id: "t1".into(),
                            unit: "demo_logical_units".into(),
                            amount: 30,
                        },
                    )
                    .unwrap();
            }
            store.checkpoint_wal().unwrap();
        }

        spawn_and_kill_at_stage(&db, &run_id, stage);

        let mut store = SqliteStore::open(&db).unwrap();
        store.integrity_check().unwrap();
        let verify = store.replay_verify(&run_id).unwrap();
        assert!(verify.ok, "replay failed after {stage}: {verify:?}");

        let acct = &verify.budgets[0];
        match stage {
            "before_reserve_commit" => {
                // Transaction rolled back cleanly; retry succeeds once.
                assert_eq!((acct.available, acct.reserved, acct.settled), (100, 0, 0));
                let out = store
                    .execute_command(
                        &run_id,
                        Some("idem-res-1"),
                        11,
                        Command::ReserveBudget {
                            reservation_id: "res-1".into(),
                            task_id: "t1".into(),
                            unit: "demo_logical_units".into(),
                            amount: 30,
                        },
                    )
                    .unwrap();
                assert!(!out.replayed_idempotently);
                assert_eq!(out.state.budgets["demo_logical_units"].available, 70);
            }
            "after_reserve_commit" => {
                // Committed; retry with same idempotency key does NOT reserve twice.
                assert_eq!((acct.available, acct.reserved, acct.settled), (70, 30, 0));
                let out = store
                    .execute_command(
                        &run_id,
                        Some("idem-res-1"),
                        11,
                        Command::ReserveBudget {
                            reservation_id: "res-1".into(),
                            task_id: "t1".into(),
                            unit: "demo_logical_units".into(),
                            amount: 30,
                        },
                    )
                    .unwrap();
                assert!(out.replayed_idempotently);
                assert_eq!(out.state.budgets["demo_logical_units"].available, 70);
            }
            "before_settle_commit" => {
                // Settlement rolled back; reservation still active; retry settles once.
                assert_eq!((acct.available, acct.reserved, acct.settled), (70, 30, 0));
                let out = store
                    .execute_command(
                        &run_id,
                        Some("idem-settle-1"),
                        21,
                        Command::SettleBudget {
                            reservation_id: "res-1".into(),
                            actual_amount: 12,
                            note: None,
                        },
                    )
                    .unwrap();
                assert!(!out.replayed_idempotently);
                let a = &out.state.budgets["demo_logical_units"];
                assert_eq!((a.available, a.reserved, a.settled), (88, 0, 12));
            }
            "after_settle_commit" => {
                // Settlement committed; retry with same idempotency key does NOT double-deduct.
                assert_eq!((acct.available, acct.reserved, acct.settled), (88, 0, 12));
                let out = store
                    .execute_command(
                        &run_id,
                        Some("idem-settle-1"),
                        21,
                        Command::SettleBudget {
                            reservation_id: "res-1".into(),
                            actual_amount: 12,
                            note: None,
                        },
                    )
                    .unwrap();
                assert!(out.replayed_idempotently);
                let a = &out.state.budgets["demo_logical_units"];
                assert_eq!((a.available, a.reserved, a.settled), (88, 0, 12));
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn cross_process_concurrent_contention_for_last_balance() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("contend.db");
    let run_id = "run_contend";
    {
        let mut store = SqliteStore::open(&db).unwrap();
        setup_run(&mut store, run_id, 10);
        store
            .execute_command(
                run_id,
                Some("create-t2"),
                3,
                Command::CreateTask {
                    task_id: "t2".into(),
                    title: "Contender 2".into(),
                },
            )
            .unwrap();
        store.checkpoint_wal().unwrap();
    }

    let exe = std::env::current_exe().unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let mut children = Vec::new();
    for (task_id, res_id) in [("t1", "res-a"), ("t2", "res-b")] {
        let mut child = ProcCommand::new(&exe)
            .args(["--exact", "crash_helper_child", "--nocapture"])
            .env("AXON_TEST_DB", &db)
            .env("AXON_CRASH_STAGE", "contend_reserve_child")
            .env("AXON_TEST_RUN_ID", run_id)
            .env("AXON_TEST_TASK", task_id)
            .env("AXON_TEST_RES", res_id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let b = Arc::clone(&barrier);
        let mut stdin = child.stdin.take().unwrap();
        let handle = thread::spawn(move || {
            b.wait();
            let _ = writeln!(stdin, "GO");
            let _ = stdin.flush();
            let out = child.wait_with_output().unwrap();
            assert!(
                out.status.success(),
                "child failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).to_string()
        });
        children.push(handle);
    }
    barrier.wait();
    let outputs: Vec<String> = children.into_iter().map(|h| h.join().unwrap()).collect();
    let winners = outputs.iter().filter(|o| o.contains("WON")).count();
    let losers = outputs.iter().filter(|o| o.contains("LOST")).count();
    assert_eq!(winners, 1, "expected strictly 1 winner, got {outputs:?}");
    assert_eq!(losers, 1, "expected strictly 1 loser, got {outputs:?}");

    let store = SqliteStore::open_read_only(&db).unwrap();
    let report = store.replay_verify(run_id).unwrap();
    assert!(report.ok);
    let acct = &report.budgets[0];
    assert_eq!((acct.available, acct.reserved, acct.settled), (0, 10, 0));
}

#[test]
fn cross_process_readonly_replay_idempotency_conflict_timeout_cancel_and_corruption() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("full.db");
    let run_id = "run_full";
    {
        let mut store = SqliteStore::open(&db).unwrap();
        setup_run(&mut store, run_id, 100);
        // Reserve 30, dispatch, timeout, settle 10
        store
            .execute_command(
                run_id,
                Some("r1"),
                3,
                Command::ReserveBudget {
                    reservation_id: "r1".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 30,
                },
            )
            .unwrap();
        // Conflicting payload on same idempotency key MUST fail.
        let conflict = store.execute_command(
            run_id,
            Some("r1"),
            3,
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 25,
            },
        );
        assert!(matches!(
            conflict,
            Err(StoreError::IdempotencyConflict { .. })
        ));

        store
            .execute_command(
                run_id,
                Some("d1"),
                4,
                Command::DispatchAttempt {
                    task_id: "t1".into(),
                    attempt_id: "a1".into(),
                    reservation_id: "r1".into(),
                    baseline_commit: "base0".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("f1"),
                5,
                Command::FinishExecution {
                    task_id: "t1".into(),
                    attempt_id: "a1".into(),
                    status: ExecutionStatus::TimedOut,
                    summary: "timed out".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("s1"),
                6,
                Command::SettleBudget {
                    reservation_id: "r1".into(),
                    actual_amount: 10,
                    note: None,
                },
            )
            .unwrap();
        // Duplicate settlement with different key fails as not active.
        assert!(
            store
                .execute_command(
                    run_id,
                    Some("s1-dup"),
                    7,
                    Command::SettleBudget {
                        reservation_id: "r1".into(),
                        actual_amount: 10,
                        note: None,
                    },
                )
                .is_err()
        );
        store.save_checkpoint(run_id, 7).unwrap();

        // Tail events after checkpoint: reserve, succeed, verify, merge, re-verify, deliver, settle
        store
            .execute_command(
                run_id,
                Some("r2"),
                8,
                Command::ReserveBudget {
                    reservation_id: "r2".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 40,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("d2"),
                9,
                Command::DispatchAttempt {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    reservation_id: "r2".into(),
                    baseline_commit: "base0".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("f2"),
                10,
                Command::FinishExecution {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    status: ExecutionStatus::Succeeded,
                    summary: "ok".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("v2"),
                11,
                Command::RecordVerification {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    status: VerificationStatus::Passed,
                    exit_code: Some(0),
                    tests_run: 3,
                    tests_failed: 0,
                    summary: "ok".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("b2"),
                12,
                Command::RecordBaselineCheck {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    observed_commit: "base0".into(),
                    clean: true,
                    reason: None,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("m2"),
                13,
                Command::RecordMerge {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    status: MergeStatus::Applied,
                    merged_commit: Some("merge1".into()),
                    patch_path: None,
                    diagnostic: None,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("pm2"),
                14,
                Command::RecordPostMergeVerification {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                    status: VerificationStatus::Passed,
                    exit_code: Some(0),
                    tests_run: 3,
                    tests_failed: 0,
                    summary: "ok".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("del2"),
                15,
                Command::RecordDelivery {
                    task_id: "t1".into(),
                    attempt_id: "a2".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("s2"),
                16,
                Command::SettleBudget {
                    reservation_id: "r2".into(),
                    actual_amount: 25,
                    note: None,
                },
            )
            .unwrap();

        // Cancel a separate task releases its active reservation automatically.
        store
            .execute_command(
                run_id,
                Some("create-t2"),
                17,
                Command::CreateTask {
                    task_id: "t2".into(),
                    title: "To cancel".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("r3"),
                18,
                Command::ReserveBudget {
                    reservation_id: "r3".into(),
                    task_id: "t2".into(),
                    unit: "demo_logical_units".into(),
                    amount: 15,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("c2"),
                19,
                Command::CancelTask {
                    task_id: "t2".into(),
                    reason: "obsolete".into(),
                },
            )
            .unwrap();
        store.checkpoint_wal().unwrap();
    }

    // Spawn second OS process to verify read-only replay.
    let exe = std::env::current_exe().unwrap();
    let out = ProcCommand::new(exe)
        .args(["--exact", "crash_helper_child", "--nocapture"])
        .env("AXON_TEST_DB", &db)
        .env("AXON_CRASH_STAGE", "readonly_replay_child")
        .env("AXON_TEST_RUN_ID", run_id)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "readonly replay child failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Corrupt checkpoint digest and ensure replay catches it.
    let store = SqliteStore::open(&db).unwrap();
    store
        .execute_raw_sql_for_test(
            "UPDATE checkpoints SET state_sha256 = 'deadbeef' WHERE run_id = 'run_full';",
        )
        .unwrap();
    assert!(matches!(
        store.replay_verify(run_id),
        Err(StoreError::Core(CoreError::CorruptedCheckpoint { .. }))
    ));

    // Incompatible schema_version checkpoint caught.
    store
        .execute_raw_sql_for_test(
            "UPDATE checkpoints SET schema_version = 999 WHERE run_id = 'run_full';",
        )
        .unwrap();
    assert!(matches!(
        store.replay_verify(run_id),
        Err(StoreError::Core(
            CoreError::IncompatibleSchemaVersion { .. }
        ))
    ));

    // Out-of-order / missing seq event caught.
    store
        .execute_raw_sql_for_test("DELETE FROM checkpoints; DELETE FROM events WHERE seq = 2;")
        .unwrap();
    assert!(matches!(
        store.replay_verify(run_id),
        Err(StoreError::Core(CoreError::OutOfOrderSequence { .. }))
    ));
}

#[test]
fn adopted_ec5_i64_max_boundary_checked_atomically() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("i64.db");
    let mut store = SqliteStore::open(&db).unwrap();

    // i64::MAX + 1 must fail atomically without writing a corrupted run row.
    let err = store.execute_command(
        "run_over_i64",
        Some("init-over"),
        1,
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "tokens".into(),
                is_real_currency: false,
                initial: (i64::MAX as u64) + 1,
            }],
        },
    );
    assert!(matches!(err, Err(StoreError::AmountOutOfRange { .. })));
    assert!(matches!(
        store.replay_verify("run_over_i64"),
        Err(StoreError::RunNotFound { .. })
    ));

    // Exact i64::MAX succeeds and replays cleanly.
    store
        .execute_command(
            "run_exact_i64",
            Some("init-max"),
            1,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "tokens".into(),
                    is_real_currency: false,
                    initial: i64::MAX as u64,
                }],
            },
        )
        .unwrap();
    let v = store.replay_verify("run_exact_i64").unwrap();
    assert!(v.ok);
    assert_eq!(v.budgets[0].available, i64::MAX as u64);
}

#[test]
fn p0_2_p0_3_restart_recovery_idempotency_and_concurrent_single_dispatch() {
    use axon_core::TaskPhase;

    let dir = TempDir::new().unwrap();
    let db = dir.path().join("cancel-dispatch.db");
    let run_id = "run_p02_p03";
    let cancel_cmd = Command::CancelTask {
        task_id: "t1".into(),
        reason: "abort while running".into(),
    };

    {
        let mut store = SqliteStore::open(&db).unwrap();
        setup_run(&mut store, run_id, 100);
        store
            .execute_command(
                run_id,
                Some("res-1"),
                3,
                Command::ReserveBudget {
                    reservation_id: "r1".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 100,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("disp-1"),
                4,
                Command::DispatchAttempt {
                    task_id: "t1".into(),
                    attempt_id: "a1".into(),
                    reservation_id: "r1".into(),
                    baseline_commit: "base0".into(),
                },
            )
            .unwrap();
        let out = store
            .execute_command(run_id, Some("cancel-1"), 5, cancel_cmd.clone())
            .unwrap();
        assert_eq!(
            out.state.tasks["t1"].phase,
            TaskPhase::ReconciliationPending
        );
        assert_eq!(out.state.budgets["demo_logical_units"].unknown_held, 100);
        store.save_checkpoint(run_id, 5).unwrap();
        store.checkpoint_wal().unwrap();
    }

    // Reopen fresh store to simulate restart recovery.
    {
        let mut store = SqliteStore::open(&db).unwrap();
        let ro = SqliteStore::open_read_only(&db).unwrap();
        let verify = ro.replay_verify(run_id).unwrap();
        assert!(verify.ok, "replay failed after restart: {verify:?}");
        assert_eq!(verify.budgets[0].available, 0);
        assert_eq!(verify.budgets[0].reserved, 100);
        assert_eq!(verify.budgets[0].unknown_held, 100);

        // Duplicate cancel with same idempotency key replays idempotently.
        let dup_idem = store
            .execute_command(run_id, Some("cancel-1"), 6, cancel_cmd.clone())
            .unwrap();
        assert!(dup_idem.replayed_idempotently);
        assert_eq!(
            dup_idem.state.budgets["demo_logical_units"].unknown_held,
            100
        );

        // Duplicate cancel with new key fails.
        assert!(
            store
                .execute_command(run_id, Some("cancel-2"), 6, cancel_cmd)
                .is_err()
        );
        // Late response fails.
        assert!(
            store
                .execute_command(
                    run_id,
                    Some("late-finish"),
                    7,
                    Command::FinishExecution {
                        task_id: "t1".into(),
                        attempt_id: "a1".into(),
                        status: ExecutionStatus::Succeeded,
                        summary: "too late".into(),
                    },
                )
                .is_err()
        );
        // Reconcile once settles once and survives replay.
        let rec = store
            .execute_command(
                run_id,
                Some("rec-1"),
                8,
                Command::ReconcileBudgetUnknown {
                    reservation_id: "r1".into(),
                    actual_amount: 33,
                    note: Some("final invoice".into()),
                },
            )
            .unwrap();
        assert_eq!(rec.state.tasks["t1"].phase, TaskPhase::Cancelled);
        let acct = &rec.state.budgets["demo_logical_units"];
        assert_eq!((acct.available, acct.reserved, acct.settled), (67, 0, 33));
        assert!(
            store
                .execute_command(
                    run_id,
                    Some("rec-2"),
                    9,
                    Command::ReconcileBudgetUnknown {
                        reservation_id: "r1".into(),
                        actual_amount: 0,
                        note: None,
                    },
                )
                .is_err()
        );
        store.checkpoint_wal().unwrap();
        let ro2 = SqliteStore::open_read_only(&db).unwrap();
        assert!(ro2.replay_verify(run_id).unwrap().ok);
    }

    // Two concurrent threads trying to reserve/dispatch the same task: strictly 1 wins.
    let db2 = dir.path().join("single-dispatch.db");
    let run2 = "run_single_dispatch";
    {
        let mut store = SqliteStore::open(&db2).unwrap();
        setup_run(&mut store, run2, 200);
        store.checkpoint_wal().unwrap();
    }
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for idx in 1..=2 {
        let db_clone = db2.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut store = SqliteStore::open(&db_clone).unwrap();
            b.wait();
            let res_id = format!("r-{idx}");
            let att_id = format!("a-{idx}");
            if store
                .execute_command(
                    run2,
                    Some(&format!("idem-r-{idx}")),
                    10,
                    Command::ReserveBudget {
                        reservation_id: res_id.clone(),
                        task_id: "t1".into(),
                        unit: "demo_logical_units".into(),
                        amount: 50,
                    },
                )
                .is_ok()
            {
                store
                    .execute_command(
                        run2,
                        Some(&format!("idem-d-{idx}")),
                        11,
                        Command::DispatchAttempt {
                            task_id: "t1".into(),
                            attempt_id: att_id,
                            reservation_id: res_id,
                            baseline_commit: "base0".into(),
                        },
                    )
                    .is_ok()
            } else {
                false
            }
        }));
    }
    let wins = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|&ok| ok)
        .count();
    assert_eq!(
        wins, 1,
        "strictly one concurrent caller may reserve+dispatch t1"
    );
    let ro = SqliteStore::open_read_only(&db2).unwrap();
    let v = ro.replay_verify(run2).unwrap();
    assert!(v.ok);
    assert_eq!((v.budgets[0].available, v.budgets[0].reserved), (150, 50));
}

#[test]
fn p1_6_replay_reconciles_all_tables_and_detects_fault_injections_readonly() {
    let dir = TempDir::new().unwrap();
    let base_db = dir.path().join("base.db");
    let run_id = "run_p16";
    {
        let mut store = SqliteStore::open(&base_db).unwrap();
        setup_run(&mut store, run_id, 100);
        store
            .execute_command(
                run_id,
                Some("k-res1"),
                3,
                Command::ReserveBudget {
                    reservation_id: "r1".into(),
                    task_id: "t1".into(),
                    unit: "demo_logical_units".into(),
                    amount: 40,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-disp1"),
                4,
                Command::DispatchAttempt {
                    task_id: "t1".into(),
                    attempt_id: "a1".into(),
                    reservation_id: "r1".into(),
                    baseline_commit: "b0".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-fin1"),
                5,
                Command::FinishExecution {
                    task_id: "t1".into(),
                    attempt_id: "a1".into(),
                    status: ExecutionStatus::Failed,
                    summary: "failed once".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-set1"),
                6,
                Command::SettleBudget {
                    reservation_id: "r1".into(),
                    actual_amount: 12,
                    note: Some("attempt 1 cost".into()),
                },
            )
            .unwrap();
        store.save_checkpoint(run_id, 6).unwrap();
        store
            .execute_command(
                run_id,
                Some("k-t2"),
                7,
                Command::CreateTask {
                    task_id: "t2".into(),
                    title: "Cancel after dispatch".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-res2"),
                8,
                Command::ReserveBudget {
                    reservation_id: "r2".into(),
                    task_id: "t2".into(),
                    unit: "demo_logical_units".into(),
                    amount: 30,
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-disp2"),
                9,
                Command::DispatchAttempt {
                    task_id: "t2".into(),
                    attempt_id: "a2".into(),
                    reservation_id: "r2".into(),
                    baseline_commit: "b0".into(),
                },
            )
            .unwrap();
        // Multi-event keyed command (CancelTask emits ExecutionFinished + TaskCancelled + BudgetMarkedUnknown)
        store
            .execute_command(
                run_id,
                Some("k-cancel2"),
                10,
                Command::CancelTask {
                    task_id: "t2".into(),
                    reason: "operator cancel".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                Some("k-rec2"),
                11,
                Command::ReconcileBudgetUnknown {
                    reservation_id: "r2".into(),
                    actual_amount: 8,
                    note: Some("reconciled".into()),
                },
            )
            .unwrap();
        store.checkpoint_wal().unwrap();
    }

    let cases: Vec<(&str, Option<&str>, &str)> = vec![
        ("pristine", None, ""),
        (
            "ledger_missing",
            Some("DELETE FROM budget_ledger WHERE run_id = 'run_p16';"),
            "budget_ledger",
        ),
        (
            "ledger_tampered",
            Some(
                "UPDATE budget_ledger SET amount = amount + 1 WHERE run_id = 'run_p16' AND entry_kind = 'settle';",
            ),
            "budget_ledger",
        ),
        (
            "attempts_missing",
            Some("DELETE FROM attempts WHERE run_id = 'run_p16';"),
            "attempts",
        ),
        (
            "attempts_tampered",
            Some(
                "UPDATE attempts SET execution_status = 'succeeded' WHERE run_id = 'run_p16' AND attempt_id = 'a1';",
            ),
            "attempts",
        ),
        (
            "idempotency_missing",
            Some("DELETE FROM idempotency_keys WHERE run_id = 'run_p16';"),
            "idempotency_keys",
        ),
        (
            "idempotency_seq_tampered",
            Some(
                "UPDATE idempotency_keys SET result_seq = 1 WHERE run_id = 'run_p16' AND idempotency_key = 'k-rec2';",
            ),
            "idempotency_keys",
        ),
        (
            "last_seq_mismatch",
            Some("UPDATE runs SET last_seq = 90 WHERE run_id = 'run_p16';"),
            "runs.last_seq",
        ),
        (
            "event_type_tampered",
            Some(
                "UPDATE events SET event_type = 'wrong_type' WHERE run_id = 'run_p16' AND seq = 1;",
            ),
            "events.event_type",
        ),
        (
            "task_diag_tampered",
            Some(
                "UPDATE tasks SET last_diagnostic = 'tampered' WHERE run_id = 'run_p16' AND task_id = 't1';",
            ),
            "tasks column mismatch",
        ),
    ];

    for (name, sql_opt, expected_needle) in cases {
        let copy_path = dir.path().join(format!("{name}.db"));
        std::fs::copy(&base_db, &copy_path).unwrap();
        if let Some(sql) = sql_opt {
            let rw = SqliteStore::open(&copy_path).unwrap();
            rw.execute_raw_sql_for_test(sql).unwrap();
            rw.checkpoint_wal().unwrap();
        }
        let bytes_before = std::fs::read(&copy_path).unwrap();
        let ro = SqliteStore::open_read_only(&copy_path).unwrap();
        let report = ro.replay_verify(run_id).unwrap();
        drop(ro);
        let bytes_after = std::fs::read(&copy_path).unwrap();
        assert_eq!(
            bytes_before, bytes_after,
            "case `{name}`: read-only replay must not modify database bytes"
        );
        if name == "pristine" {
            assert!(report.ok, "pristine replay failed: {report:?}");
            assert!(report.mismatches.is_empty());
            assert!(report.table_checks.runs_match);
            assert!(report.table_checks.events_match);
            assert!(report.table_checks.checkpoints_match);
            assert!(report.table_checks.budget_accounts_match);
            assert!(report.table_checks.budget_ledger_match);
            assert!(report.table_checks.tasks_match);
            assert!(report.table_checks.attempts_match);
            assert!(report.table_checks.idempotency_keys_match);
        } else {
            assert!(
                !report.ok,
                "case `{name}` must fail replay reconciliation, got ok=true"
            );
            assert!(!report.db_tables_match, "case `{name}` db_tables_match");
            assert!(
                report
                    .mismatches
                    .iter()
                    .any(|m| m.contains(expected_needle)),
                "case `{name}` mismatches {:?} missing `{expected_needle}`",
                report.mismatches
            );
        }
    }
}
