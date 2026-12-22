//! End-to-end CLI test for `axon recover` (`v0.1.5`).

use std::process::Command;

use axon_core::{BudgetUnitSpec, Command as CoreCmd};
use axon_store::SqliteStore;
use tempfile::TempDir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

#[test]
fn v015_cli_recover_reclaims_in_flight_lease_and_reconciles_unknown_hold() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("recover.db");
    let run_id = "run_cli_recover";

    let mut store = SqliteStore::open(&db).unwrap();
    store
        .execute_command(
            run_id,
            Some("init"),
            100,
            CoreCmd::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "offline_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("create"),
            110,
            CoreCmd::CreateTask {
                task_id: "t1".into(),
                title: "CLI recover task".into(),
            },
        )
        .unwrap();
    store.enqueue_task(run_id, "t1", 1, 2, None, 120).unwrap();
    let lease = store
        .claim_next_task(run_id, "w-dead", 1_000, 500, 1)
        .unwrap()
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("res"),
            1_010,
            CoreCmd::ReserveBudget {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "offline_units".into(),
                amount: 35,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("disp"),
            1_020,
            CoreCmd::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                reservation_id: "res-1".into(),
                baseline_commit: "deadbeef".into(),
            },
        )
        .unwrap();
    let _ = store
        .mark_lease_dispatched(&lease, Some("res-1"), 1_030)
        .unwrap();
    store.checkpoint_wal().unwrap();
    drop(store);

    // 1. Read-only diagnosis before reclaim detects expired lease and exits non-zero.
    let diag_out = Command::new(axon_bin())
        .args([
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--now-ms",
            "5000",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!diag_out.status.success());
    let d1: serde_json::Value = serde_json::from_slice(&diag_out.stdout).unwrap();
    assert_eq!(d1["ok"], false);
    assert_eq!(
        d1["diagnosis"]["expiredLeases"].as_array().unwrap().len(),
        1
    );

    // 2. Reclaim moves task to reconciliation_pending and holds reservation as UnknownPending.
    let rec_out = Command::new(axon_bin())
        .args([
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--reclaim-now-ms",
            "5000",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!rec_out.status.success());
    let d2: serde_json::Value = serde_json::from_slice(&rec_out.stdout).unwrap();
    assert_eq!(d2["reclaim"]["expiredLeases"], 1);
    assert_eq!(d2["reclaim"]["reservationsMarkedUnknown"][0], "res-1");
    assert_eq!(
        d2["diagnosis"]["unknownReservations"][0]["reservationId"],
        "res-1"
    );

    // 3. Reconcile settles the unknown reservation and closes the queue row cleanly.
    let fin_out = Command::new(axon_bin())
        .args([
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "18",
            "--note",
            "confirmed offline",
            "--now-ms",
            "5500",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        fin_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&fin_out.stderr)
    );
    let d3: serde_json::Value = serde_json::from_slice(&fin_out.stdout).unwrap();
    assert_eq!(d3["ok"], true);
    assert_eq!(d3["diagnosis"]["replay"]["ok"], true);
    assert_eq!(d3["diagnosis"]["replay"]["budgets"][0]["settled"], 18);
    assert_eq!(d3["diagnosis"]["replay"]["budgets"][0]["available"], 82);
}
