//! Integration tests for persistent scheduler, fenced leases, reaper, and real OS crash
//! recovery (`v0.1.5`).

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command as ProcCommand, Stdio};

use axon_core::{BudgetUnitSpec, Command, ReservationStatus};
use axon_store::{CrashHook, CrashStage, QueueStatus, SqliteStore, StoreError};
use tempfile::TempDir;

struct KillReadyHook {
    target: CrashStage,
}

impl CrashHook for KillReadyHook {
    fn on_stage(&mut self, stage: CrashStage) {
        if stage == self.target {
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "AXON_V015_READY");
            let _ = out.flush();
            std::thread::sleep(std::time::Duration::from_secs(30));
        }
    }
}

/// Self-invoked child helper for multi-process claim contention and OS `child.kill()` tests.
#[test]
fn v015_child_helper() {
    let Ok(mode) = std::env::var("AXON_V015_MODE") else {
        return;
    };
    let db_path = std::env::var("AXON_V015_DB").unwrap();
    let run_id = std::env::var("AXON_V015_RUN").unwrap();
    let mut store = SqliteStore::open(&db_path).unwrap();

    match mode.as_str() {
        "claim_race" => {
            let worker = std::env::var("AXON_V015_WORKER").unwrap();
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();
            match store.claim_next_task(&run_id, &worker, 1_000, 5_000, 2) {
                Ok(Some(lease)) => println!("WON:{}:{}", lease.worker_id, lease.fencing_epoch),
                Ok(None) => println!("EMPTY:{worker}"),
                Err(e) => println!("ERR:{worker}:{e}"),
            }
        }
        "crash_reserve_before_commit" => {
            let mut hook = KillReadyHook {
                target: CrashStage::BeforeCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("res-1-idem"),
                1_000,
                Command::ReserveBudget {
                    reservation_id: "res-1".into(),
                    task_id: "t1".into(),
                    unit: "offline_units".into(),
                    amount: 30,
                },
                &mut hook,
            );
        }
        "crash_in_flight_after_dispatch" => {
            let lease = store
                .claim_next_task(&run_id, "worker-crash", 1_000, 500, 1)
                .unwrap()
                .expect("claimed lease");
            store
                .execute_command(
                    &run_id,
                    Some("res-inflight"),
                    1_010,
                    Command::ReserveBudget {
                        reservation_id: "res-inflight".into(),
                        task_id: "t1".into(),
                        unit: "offline_units".into(),
                        amount: 40,
                    },
                )
                .unwrap();
            store
                .execute_command(
                    &run_id,
                    Some("disp-inflight"),
                    1_020,
                    Command::DispatchAttempt {
                        task_id: "t1".into(),
                        attempt_id: "att-inflight".into(),
                        reservation_id: "res-inflight".into(),
                        baseline_commit: "0000000".into(),
                    },
                )
                .unwrap();
            let _ = store
                .mark_lease_dispatched(&lease, Some("res-inflight"), 1_030)
                .unwrap();
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "AXON_V015_READY");
            let _ = out.flush();
            std::thread::sleep(std::time::Duration::from_secs(30));
        }
        "crash_write_result_before_commit" => {
            let mut hook = KillReadyHook {
                target: CrashStage::BeforeCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("finish-1-idem"),
                1_100,
                Command::FinishExecution {
                    task_id: "t1".into(),
                    attempt_id: "att-1".into(),
                    status: axon_core::ExecutionStatus::Succeeded,
                    summary: "result".into(),
                },
                &mut hook,
            );
        }
        "crash_settle_before_commit" => {
            let mut hook = KillReadyHook {
                target: CrashStage::BeforeCommit,
            };
            let _ = store.execute_command_with_hook(
                &run_id,
                Some("settle-1-idem"),
                1_200,
                Command::SettleBudget {
                    reservation_id: "res-1".into(),
                    actual_amount: 12,
                    note: None,
                },
                &mut hook,
            );
        }
        other => panic!("unexpected mode: {other}"),
    }
}

fn spawn_child(mode: &str, db: &Path, run_id: &str, extra: &[(&str, &str)]) -> std::process::Child {
    let exe = std::env::current_exe().unwrap();
    let mut cmd = ProcCommand::new(exe);
    cmd.args(["--exact", "v015_child_helper", "--nocapture"])
        .env("AXON_V015_MODE", mode)
        .env("AXON_V015_DB", db)
        .env("AXON_V015_RUN", run_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in extra {
        cmd.env(k, v);
    }
    cmd.spawn().unwrap()
}

fn wait_ready_and_kill(mut child: std::process::Child) {
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let mut saw_ready = false;
    while reader.read_line(&mut line).unwrap() > 0 {
        if line.contains("AXON_V015_READY") {
            saw_ready = true;
            break;
        }
        line.clear();
    }
    assert!(saw_ready, "child exited before signaling AXON_V015_READY");
    child.kill().unwrap();
    let _ = child.wait().unwrap();
}

fn init_basic_run(db: &Path, run_id: &str) -> SqliteStore {
    let mut s = SqliteStore::open(db).unwrap();
    s.execute_command(
        run_id,
        Some("init"),
        100,
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "offline_units".into(),
                is_real_currency: false,
                initial: 100,
            }],
        },
    )
    .unwrap();
    s.execute_command(
        run_id,
        Some("create-t1"),
        110,
        Command::CreateTask {
            task_id: "t1".into(),
            title: "Task 1".into(),
        },
    )
    .unwrap();
    s
}

#[test]
fn v015_two_process_claim_contention_has_single_winner() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("race.db");
    let run_id = "run_race";
    let mut store = init_basic_run(&db, run_id);
    assert!(store.enqueue_task(run_id, "t1", 1, 2, None, 200).unwrap());

    let mut c1 = spawn_child("claim_race", &db, run_id, &[("AXON_V015_WORKER", "w1")]);
    let mut c2 = spawn_child("claim_race", &db, run_id, &[("AXON_V015_WORKER", "w2")]);

    let mut i1 = c1.stdin.take().unwrap();
    let mut i2 = c2.stdin.take().unwrap();
    let _ = writeln!(i1, "go");
    let _ = writeln!(i2, "go");
    drop(i1);
    drop(i2);

    let o1 = c1.wait_with_output().unwrap();
    let o2 = c2.wait_with_output().unwrap();
    let s1 = String::from_utf8_lossy(&o1.stdout);
    let s2 = String::from_utf8_lossy(&o2.stdout);
    let winners = [s1.as_ref(), s2.as_ref()]
        .iter()
        .filter(|s| s.contains("WON:"))
        .count();
    let empties = [s1.as_ref(), s2.as_ref()]
        .iter()
        .filter(|s| s.contains("EMPTY:"))
        .count();
    assert_eq!(winners, 1, "s1={s1} s2={s2}");
    assert_eq!(empties, 1, "s1={s1} s2={s2}");
    assert!(s1.contains(":1") || s2.contains(":1"));
}

#[test]
fn v015_concurrency_cap_heartbeat_reaper_and_stale_lease_rejection() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("sched.db");
    let run_id = "run_sched";
    let mut store = init_basic_run(&db, run_id);
    store.enqueue_task(run_id, "t1", 10, 2, None, 100).unwrap();
    store.enqueue_task(run_id, "t2", 5, 2, None, 101).unwrap();

    let l1 = store
        .claim_next_task(run_id, "w1", 1_000, 1_000, 1)
        .unwrap()
        .expect("w1 claims t1");
    assert_eq!(l1.task_id, "t1");
    assert_eq!(l1.fencing_epoch, 1);

    // Concurrency cap = 1 rejects second claim while t1 is live.
    let err = store
        .claim_next_task(run_id, "w2", 1_200, 1_000, 1)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::ConcurrencyLimitReached {
            active: 1,
            limit: 1
        }
    ));

    // Heartbeat extends t1 past initial expiry (2_000 -> 3_000).
    let l1 = store.heartbeat_lease(&l1, 1_800, 1_200).unwrap();
    assert_eq!(l1.lease_until_ms, 3_000);
    let r_alive = store.reclaim_expired_leases(run_id, 2_500).unwrap();
    assert_eq!(r_alive.expired_leases, 0);

    // After 3_000 expires, reaper requeues undispatched t1.
    let r_exp = store.reclaim_expired_leases(run_id, 3_500).unwrap();
    assert_eq!(r_exp.expired_leases, 1);
    assert_eq!(r_exp.requeued_tasks, vec!["t1"]);

    // w2 now claims t1 with fencing_epoch = 2.
    let l2 = store
        .claim_next_task(run_id, "w2", 3_600, 1_000, 1)
        .unwrap()
        .expect("w2 reclaims t1");
    assert_eq!(l2.task_id, "t1");
    assert_eq!(l2.fencing_epoch, 2);

    // Stale worker w1 attempting late completion MUST be rejected.
    let stale_err = store
        .complete_leased_task(&l1, QueueStatus::Completed, None, 3_700)
        .unwrap_err();
    assert!(matches!(stale_err, StoreError::StaleLease { .. }));

    // Current owner w2 completes cleanly.
    store
        .complete_leased_task(&l2, QueueStatus::Completed, None, 3_800)
        .unwrap();
}

#[test]
fn v015_real_os_kill_at_four_boundaries_and_recovery_diagnosis() {
    let tmp = TempDir::new().unwrap();

    // Boundary 1: crash before ReserveBudget commit -> clean rollback, full balance intact.
    let db1 = tmp.path().join("b1.db");
    let _ = init_basic_run(&db1, "r1");
    wait_ready_and_kill(spawn_child("crash_reserve_before_commit", &db1, "r1", &[]));
    let ro1 = SqliteStore::open_read_only(&db1).unwrap();
    let v1 = ro1.replay_verify("r1").unwrap();
    assert!(v1.ok);
    assert_eq!(v1.budgets[0].available, 100);
    assert_eq!(v1.budgets[0].reserved, 0);

    // Boundary 2: crash in-flight AFTER mark_lease_dispatched -> reconciliation_pending + UnknownPending, NEVER blind redispatch.
    let db2 = tmp.path().join("b2.db");
    let mut s2 = init_basic_run(&db2, "r2");
    s2.enqueue_task("r2", "t1", 10, 3, None, 100).unwrap();
    drop(s2);
    wait_ready_and_kill(spawn_child(
        "crash_in_flight_after_dispatch",
        &db2,
        "r2",
        &[],
    ));
    let mut s2 = SqliteStore::open(&db2).unwrap();
    let diag_before = s2.diagnose_recovery(&db2, "r2", 5_000).unwrap();
    assert!(!diag_before.ok);
    assert_eq!(diag_before.expired_leases.len(), 1);
    assert!(!diag_before.recommended_commands.is_empty());

    let rec = s2.reclaim_expired_leases("r2", 5_000).unwrap();
    assert_eq!(rec.reconciliation_pending_tasks, vec!["t1"]);
    assert_eq!(rec.reservations_marked_unknown, vec!["res-inflight"]);
    assert!(rec.requeued_tasks.is_empty());
    // Claiming again returns None — no blind re-dispatch!
    assert!(
        s2.claim_next_task("r2", "w-new", 5_100, 1_000, 2)
            .unwrap()
            .is_none()
    );
    let diag_after = s2.diagnose_recovery(&db2, "r2", 5_100).unwrap();
    assert!(!diag_after.ok);
    assert_eq!(diag_after.unknown_reservations.len(), 1);
    assert!(
        diag_after
            .recommended_commands
            .iter()
            .any(|c| c.contains("--reconcile"))
    );

    // Operator reconciles unknown hold -> DB becomes healthy.
    s2.reconcile_unknown_and_close_queue("r2", "res-inflight", 15, Some("confirmed".into()), 5_200)
        .unwrap();
    let diag_done = s2.diagnose_recovery(&db2, "r2", 5_300).unwrap();
    assert!(diag_done.ok);
    let cp = s2.load_latest_checkpoint("r2").unwrap();
    let after = cp.as_ref().map_or(0, |c| c.last_seq);
    let evs = s2.load_events("r2", after).unwrap();
    let st = axon_core::replay_events(cp.as_ref(), &evs).unwrap();
    assert!(matches!(
        st.reservations["res-inflight"].status,
        ReservationStatus::Settled { .. }
    ));

    // Boundary 3: crash before FinishExecution commit -> attempt stays Running cleanly.
    let db3 = tmp.path().join("b3.db");
    let mut s3 = init_basic_run(&db3, "r3");
    s3.execute_command(
        "r3",
        Some("r3-res"),
        200,
        Command::ReserveBudget {
            reservation_id: "res-1".into(),
            task_id: "t1".into(),
            unit: "offline_units".into(),
            amount: 30,
        },
    )
    .unwrap();
    s3.execute_command(
        "r3",
        Some("r3-disp"),
        210,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            reservation_id: "res-1".into(),
            baseline_commit: "abc".into(),
        },
    )
    .unwrap();
    drop(s3);
    wait_ready_and_kill(spawn_child(
        "crash_write_result_before_commit",
        &db3,
        "r3",
        &[],
    ));
    let v3 = SqliteStore::open_read_only(&db3)
        .unwrap()
        .replay_verify("r3")
        .unwrap();
    assert!(v3.ok);
    assert_eq!(v3.tasks[0].execution_status, "running");

    // Boundary 4: crash before SettleBudget commit -> reservation remains Active, no lost funds.
    let db4 = tmp.path().join("b4.db");
    let mut s4 = init_basic_run(&db4, "r4");
    s4.execute_command(
        "r4",
        Some("r4-res"),
        200,
        Command::ReserveBudget {
            reservation_id: "res-1".into(),
            task_id: "t1".into(),
            unit: "offline_units".into(),
            amount: 30,
        },
    )
    .unwrap();
    s4.execute_command(
        "r4",
        Some("r4-disp"),
        210,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            reservation_id: "res-1".into(),
            baseline_commit: "abc".into(),
        },
    )
    .unwrap();
    s4.execute_command(
        "r4",
        Some("r4-fin"),
        220,
        Command::FinishExecution {
            task_id: "t1".into(),
            attempt_id: "att-1".into(),
            status: axon_core::ExecutionStatus::Succeeded,
            summary: "ok".into(),
        },
    )
    .unwrap();
    drop(s4);
    wait_ready_and_kill(spawn_child("crash_settle_before_commit", &db4, "r4", &[]));
    let v4 = SqliteStore::open_read_only(&db4)
        .unwrap()
        .replay_verify("r4")
        .unwrap();
    assert!(v4.ok);
    assert_eq!(v4.budgets[0].reserved, 30);
    assert_eq!(v4.budgets[0].settled, 0);
}

#[test]
fn v015_diagnose_recovery_works_readonly_on_legacy_db_and_reclaim_is_idempotent() {
    let tmp = TempDir::new().unwrap();

    // Simulate legacy v0.1.0-v0.1.4 DB lacking task_queue and worker_leases tables.
    let legacy_db = tmp.path().join("legacy.db");
    let s = init_basic_run(&legacy_db, "run_legacy");
    s.execute_raw_sql_for_test("DROP TABLE worker_leases; DROP TABLE task_queue;")
        .unwrap();
    drop(s);

    let ro = SqliteStore::open_read_only(&legacy_db).unwrap();
    let diag = ro
        .diagnose_recovery(&legacy_db, "run_legacy", 2_000)
        .unwrap();
    assert!(!diag.has_scheduler_tables);
    assert!(diag.ok);
    assert!(diag.replay.ok);
    drop(ro);

    // Simulate crash strictly between lease reap commit and MarkBudgetUnknown:
    // task_queue is already reconciliation_pending while reservation res-pend is still Active.
    let db_pend = tmp.path().join("pend.db");
    let mut sp = init_basic_run(&db_pend, "run_pend");
    sp.enqueue_task("run_pend", "t1", 1, 2, None, 100).unwrap();
    let lease = sp
        .claim_next_task("run_pend", "w1", 200, 500, 1)
        .unwrap()
        .unwrap();
    sp.execute_command(
        "run_pend",
        Some("rp-res"),
        210,
        Command::ReserveBudget {
            reservation_id: "res-pend".into(),
            task_id: "t1".into(),
            unit: "offline_units".into(),
            amount: 25,
        },
    )
    .unwrap();
    sp.execute_command(
        "run_pend",
        Some("rp-disp"),
        220,
        Command::DispatchAttempt {
            task_id: "t1".into(),
            attempt_id: "att-pend".into(),
            reservation_id: "res-pend".into(),
            baseline_commit: "abc".into(),
        },
    )
    .unwrap();
    let _ = sp
        .mark_lease_dispatched(&lease, Some("res-pend"), 230)
        .unwrap();
    sp.execute_raw_sql_for_test(
        "UPDATE worker_leases SET released_at_ms = 800, outcome = 'expired_reconciliation_pending' WHERE run_id = 'run_pend';
         UPDATE task_queue SET status = 'reconciliation_pending' WHERE run_id = 'run_pend';",
    )
    .unwrap();

    // Retry reclaim_expired_leases: even with 0 newly expired leases, it heals res-pend to UnknownPending.
    let rec = sp.reclaim_expired_leases("run_pend", 900).unwrap();
    assert_eq!(rec.expired_leases, 0);
    assert_eq!(rec.reservations_marked_unknown, vec!["res-pend"]);
    // Calling reclaim again is a clean no-op.
    let rec2 = sp.reclaim_expired_leases("run_pend", 950).unwrap();
    assert!(rec2.reservations_marked_unknown.is_empty());
}
