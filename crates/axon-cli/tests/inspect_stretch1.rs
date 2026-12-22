//! Tests for read-only `axon inspect`, secret redaction, HTML escaping, and legacy DB safety.

use std::fs;
use std::process::Command;

use axon_core::{BudgetUnitSpec, Command as CoreCmd, sha256_hex};
use axon_store::SqliteStore;
use tempfile::TempDir;

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

#[test]
fn stretch1_inspect_redacts_secrets_escapes_html_and_preserves_db_bytes() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("inspect.db");
    let run_id = "run_inspect_secret";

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
                    initial: 50,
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
                title: "<script>alert(1)</script> Bearer eyJhbGciOi.TOPSECRET sk-live987654321 tk_abc123456 mdcg1.xyz987654 api_key=mysecret123".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("res"),
            120,
            CoreCmd::ReserveBudget {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "offline_units".into(),
                amount: 20,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("unk"),
            130,
            CoreCmd::MarkBudgetUnknown {
                reservation_id: "res-1".into(),
                reason: "Authorization: Bearer AUTHSECRET999".into(),
            },
        )
        .unwrap();
    store.checkpoint_wal().unwrap();
    // Drop scheduler tables to simulate legacy v0.1.0-v0.1.4 DB compatibility.
    store
        .execute_raw_sql_for_test("DROP TABLE worker_leases; DROP TABLE task_queue;")
        .unwrap();
    drop(store);

    let bytes_before = sha256_hex(&fs::read(&db).unwrap());

    for fmt in ["json", "text", "html"] {
        let out = Command::new(axon_bin())
            .args([
                "inspect",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                run_id,
                "--format",
                fmt,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "fmt={fmt} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let body = String::from_utf8_lossy(&out.stdout);
        for leaked in [
            "TOPSECRET",
            "sk-live987654321",
            "tk_abc123456",
            "mdcg1.xyz987654",
            "mysecret123",
            "AUTHSECRET999",
        ] {
            assert!(
                !body.contains(leaked),
                "fmt={fmt} leaked `{leaked}`: {body}"
            );
        }
        assert!(body.contains("<REDACTED>") || body.contains("&lt;REDACTED&gt;"));
        if fmt == "html" {
            assert!(!body.contains("<script>"));
            assert!(body.contains("&lt;script&gt;"));
        }
    }

    let bytes_after = sha256_hex(&fs::read(&db).unwrap());
    assert_eq!(
        bytes_before, bytes_after,
        "inspect must NEVER modify DB bytes"
    );
}
