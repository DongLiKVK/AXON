//! Permanent v0.1.2 tests for idempotency request-to-event correlation and legacy DB compatibility.

use axon_core::{BudgetUnitSpec, Command, ExecutionStatus};
use axon_store::SqliteStore;
use rusqlite::Connection;
use tempfile::TempDir;

fn build_demo_run(db: &std::path::Path, run_id: &str) {
    let mut store = SqliteStore::open(db).unwrap();
    store
        .execute_command(
            run_id,
            Some("k-init"),
            1,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "demo_logical_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("k-t1"),
            2,
            Command::CreateTask {
                task_id: "t1".into(),
                title: "first".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("k-r1"),
            3,
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 30,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("k-d1"),
            4,
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: "base0".into(),
            },
        )
        .unwrap();
    // Multi-event CancelTask exercises 3-event correlation.
    store
        .execute_command(
            run_id,
            Some("k-cancel"),
            5,
            Command::CancelTask {
                task_id: "t1".into(),
                reason: "abort".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            Some("k-rec"),
            6,
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 10,
                note: Some("settled".into()),
            },
        )
        .unwrap();
    store.checkpoint_wal().unwrap();
}

#[test]
fn v012_detects_swapped_fingerprints_and_swapped_request_json_pairs_readonly() {
    let dir = TempDir::new().unwrap();
    let base = dir.path().join("base.db");
    let run_id = "run_corr";
    build_demo_run(&base, run_id);

    // Positive control.
    let ro_ok = SqliteStore::open_read_only(&base).unwrap();
    let ok_rep = ro_ok.replay_verify(run_id).unwrap();
    assert!(ok_rep.ok, "pristine replay failed: {ok_rep:?}");
    assert!(ok_rep.table_checks.idempotency_keys_match);
    drop(ro_ok);

    // Case 1: Swap request_fingerprint only between k-t1 and k-r1.
    let db_fp = dir.path().join("swap-fp.db");
    std::fs::copy(&base, &db_fp).unwrap();
    {
        let rw = SqliteStore::open(&db_fp).unwrap();
        rw.execute_raw_sql_for_test(
            "UPDATE idempotency_keys SET request_fingerprint = CASE idempotency_key \
             WHEN 'k-t1' THEN (SELECT request_fingerprint FROM idempotency_keys WHERE idempotency_key='k-r1') \
             WHEN 'k-r1' THEN (SELECT request_fingerprint FROM idempotency_keys WHERE idempotency_key='k-t1') \
             ELSE request_fingerprint END;",
        )
        .unwrap();
        rw.checkpoint_wal().unwrap();
    }
    let before = std::fs::read(&db_fp).unwrap();
    let rep_fp = SqliteStore::open_read_only(&db_fp)
        .unwrap()
        .replay_verify(run_id)
        .unwrap();
    assert_eq!(before, std::fs::read(&db_fp).unwrap());
    assert!(!rep_fp.ok);
    assert!(!rep_fp.table_checks.idempotency_keys_match);
    assert!(
        rep_fp
            .mismatches
            .iter()
            .any(|m| m.contains("request_fingerprint mismatch"))
    );

    // Case 2: Swap (request_fingerprint, request_json) pair together (locally self-consistent!).
    let db_pair = dir.path().join("swap-pair.db");
    std::fs::copy(&base, &db_pair).unwrap();
    {
        let conn = Connection::open(&db_pair).unwrap();
        let (fp1, json1): (String, String) = conn
            .query_row(
                "SELECT request_fingerprint, request_json FROM idempotency_keys WHERE idempotency_key='k-t1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let (fp2, json2): (String, String) = conn
            .query_row(
                "SELECT request_fingerprint, request_json FROM idempotency_keys WHERE idempotency_key='k-r1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.execute(
            "UPDATE idempotency_keys SET request_fingerprint=?1, request_json=?2 WHERE idempotency_key='k-t1'",
            rusqlite::params![fp2, json2],
        )
        .unwrap();
        conn.execute(
            "UPDATE idempotency_keys SET request_fingerprint=?1, request_json=?2 WHERE idempotency_key='k-r1'",
            rusqlite::params![fp1, json1],
        )
        .unwrap();
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
    }
    let rep_pair = SqliteStore::open_read_only(&db_pair)
        .unwrap()
        .replay_verify(run_id)
        .unwrap();
    assert!(!rep_pair.ok);
    assert!(!rep_pair.table_checks.idempotency_keys_match);

    // Case 3: Duplicate keyed command with exact payload replays idempotently without new events.
    let mut rw = SqliteStore::open(&base).unwrap();
    let dup = rw
        .execute_command(
            run_id,
            Some("k-rec"),
            99,
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 10,
                note: Some("settled".into()),
            },
        )
        .unwrap();
    assert!(dup.replayed_idempotently);
    assert_eq!(dup.events.len(), 0);
}

#[test]
fn v012_legacy_db_without_request_json_column_replays_readonly_and_migrates_safely() {
    let dir = TempDir::new().unwrap();
    let legacy_db = dir.path().join("legacy.db");
    let run_id = "run_legacy";
    build_demo_run(&legacy_db, run_id);

    // Simulate legacy v0.1.0/v0.1.1 schema by rebuilding idempotency_keys without request_json.
    {
        let conn = Connection::open(&legacy_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE idempotency_keys_old (
                run_id TEXT NOT NULL,
                idempotency_key TEXT NOT NULL,
                request_fingerprint TEXT NOT NULL,
                result_seq INTEGER NOT NULL CHECK (result_seq >= 1),
                created_at_ms INTEGER NOT NULL,
                PRIMARY KEY (run_id, idempotency_key),
                FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
            );
            INSERT INTO idempotency_keys_old SELECT run_id, idempotency_key, request_fingerprint, result_seq, created_at_ms FROM idempotency_keys;
            DROP TABLE idempotency_keys;
            ALTER TABLE idempotency_keys_old RENAME TO idempotency_keys;
            PRAGMA wal_checkpoint(TRUNCATE);",
        )
        .unwrap();
    }

    // Strict read-only replay succeeds without altering legacy DB bytes.
    let bytes_before = std::fs::read(&legacy_db).unwrap();
    let rep = SqliteStore::open_read_only(&legacy_db)
        .unwrap()
        .replay_verify(run_id)
        .unwrap();
    assert_eq!(bytes_before, std::fs::read(&legacy_db).unwrap());
    assert!(rep.ok, "legacy read-only replay failed: {rep:?}");

    // Opening RW migrates additively without losing existing rows, and new commands persist request_json.
    let mut rw = SqliteStore::open(&legacy_db).unwrap();
    rw.execute_command(
        run_id,
        Some("k-t2"),
        7,
        Command::CreateTask {
            task_id: "t2".into(),
            title: "post-migration".into(),
        },
    )
    .unwrap();
    rw.execute_command(
        run_id,
        Some("k-r2"),
        8,
        Command::ReserveBudget {
            reservation_id: "r2".into(),
            task_id: "t2".into(),
            unit: "demo_logical_units".into(),
            amount: 5,
        },
    )
    .unwrap();
    rw.execute_command(
        run_id,
        Some("k-d2"),
        9,
        Command::DispatchAttempt {
            task_id: "t2".into(),
            attempt_id: "a2".into(),
            reservation_id: "r2".into(),
            baseline_commit: "base0".into(),
        },
    )
    .unwrap();
    rw.execute_command(
        run_id,
        Some("k-f2"),
        10,
        Command::FinishExecution {
            task_id: "t2".into(),
            attempt_id: "a2".into(),
            status: ExecutionStatus::Failed,
            summary: "failed".into(),
        },
    )
    .unwrap();
    rw.checkpoint_wal().unwrap();
    let rep_after = SqliteStore::open_read_only(&legacy_db)
        .unwrap()
        .replay_verify(run_id)
        .unwrap();
    assert!(rep_after.ok, "post-migration replay failed: {rep_after:?}");
}
