//! v0.2.2 integration test verifying standalone `axon emergency-stop` works without `axon daemon`.

#![cfg(windows)]

use std::process::Command;

use axon_store::{ManagedJobRecord, ManagedJobStatus, SqliteStore};
use serde_json::Value;
use tempfile::TempDir;

#[test]
fn wp2_cli_emergency_stop_runs_offline_and_marks_user_cancelled() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");

    let mut child = Command::new("powershell")
        .args(["-NoProfile", "-Command", "Start-Sleep -Seconds 30"])
        .spawn()
        .expect("spawn target process");
    let pid = child.id();
    let ct = axon_sandbox::process_create_time_100ns(pid)
        .expect("query create time")
        .expect("target running");

    {
        let mut store = SqliteStore::open(&db).unwrap();
        store
            .execute_command(
                "run-cli-estop",
                Some("init"),
                900,
                axon_core::Command::InitializeRun {
                    budgets: vec![axon_core::BudgetUnitSpec {
                        unit: "offline_units".into(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )
            .unwrap();
        store
            .register_managed_job(&ManagedJobRecord {
                run_id: "run-cli-estop".into(),
                pid,
                process_create_time: ct,
                job_object_name: None,
                workspace_id: "ws-cli".into(),
                status: ManagedJobStatus::Running,
                stop_reason: None,
                created_at_ms: 1_000,
                updated_at_ms: 1_000,
            })
            .unwrap();
        store
            .enqueue_task("run-cli-estop", "t1", 0, 3, None, 1_000)
            .unwrap();
    }

    let axon_bin = env!("CARGO_BIN_EXE_axon");
    let out = Command::new(axon_bin)
        .args([
            "emergency-stop",
            "--run-id",
            "run-cli-estop",
            "--db",
            db.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run axon emergency-stop");
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).expect("parse json");
    assert_eq!(parsed["ok"], true);
    assert_eq!(parsed["stopped"], true);
    assert_eq!(parsed["daemonIndependent"], true);
    assert_eq!(parsed["results"][0]["state"], "stopped");

    let _ = child.wait();

    // Verify ledger updated to Stopped and queued task marked user_cancelled.
    let mut store = SqliteStore::open(&db).unwrap();
    let rec = store.get_managed_job("run-cli-estop").unwrap().unwrap();
    assert_eq!(rec.status, ManagedJobStatus::Stopped);
    let claim = store
        .claim_next_task("run-cli-estop", "worker-after", 2_000, 10_000, 4)
        .unwrap();
    assert!(
        claim.is_none(),
        "user_cancelled task must never be re-claimed"
    );
}

#[test]
fn wp2_cli_emergency_stop_missing_run_and_all_flag_behavior() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");
    let axon_bin = env!("CARGO_BIN_EXE_axon");

    // Non-existent --run-id MUST fail with stopped=false and state=unknown.
    let missing_out = Command::new(axon_bin)
        .args([
            "emergency-stop",
            "--run-id",
            "nonexistent-run",
            "--db",
            db.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run emergency-stop missing");
    assert!(!missing_out.status.success());
    let missing_json: Value = serde_json::from_slice(&missing_out.stdout).expect("parse json");
    assert_eq!(missing_json["ok"], false);
    assert_eq!(missing_json["stopped"], false);
    assert_eq!(missing_json["state"], "unknown");
    assert_eq!(missing_json["daemonIndependent"], true);

    // Register an active managed job pointing to a live child, then stop via --all --json.
    let mut child = Command::new("powershell")
        .args(["-NoProfile", "-Command", "Start-Sleep -Seconds 30"])
        .spawn()
        .expect("spawn target process");
    let pid = child.id();
    let ct = axon_sandbox::process_create_time_100ns(pid)
        .expect("query create time")
        .expect("target running");
    {
        let mut store = SqliteStore::open(&db).unwrap();
        store
            .register_managed_job(&ManagedJobRecord {
                run_id: "run-cli-all".into(),
                pid,
                process_create_time: ct,
                job_object_name: None,
                workspace_id: "ws-all".into(),
                status: ManagedJobStatus::Running,
                stop_reason: None,
                created_at_ms: 1_000,
                updated_at_ms: 1_000,
            })
            .unwrap();
    }

    let all_out = Command::new(axon_bin)
        .args([
            "emergency-stop",
            "--all",
            "--db",
            db.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run emergency-stop --all");
    assert!(
        all_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&all_out.stderr)
    );
    let all_json: Value = serde_json::from_slice(&all_out.stdout).expect("parse json");
    assert_eq!(all_json["ok"], true);
    assert_eq!(all_json["stopped"], true);
    assert_eq!(all_json["summary"]["total"], 1);
    assert_eq!(all_json["summary"]["stopped"], 1);
    let _ = child.wait();
}
