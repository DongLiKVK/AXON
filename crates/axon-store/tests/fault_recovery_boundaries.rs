//! Deterministic fault-recovery and boundary regression tests for `axon-store`.
//!
//! Covers:
//! 1. Read-only database boundary (`open_read_only` rejects writes while preserving ledger rows).
//! 2. Exclusive SQLite lock contention boundary (short `busy_timeout`, clean error propagation,
//!    and intact recovery once the lock is released).
//! 3. Corrupted `events.payload_json` and `idempotency_keys.request_json` replay verification
//!    boundaries (diagnostics reported with `ok == false`, no panics, no silent row mutation).

use std::time::{Duration, Instant};

use axon_core::{BudgetUnitSpec, Command};
use axon_store::{SqliteStore, StoreError};
use rusqlite::{Connection, ErrorCode, params};
use tempfile::TempDir;

fn populate_sample_run(store: &mut SqliteStore, run_id: &str) {
    store
        .execute_command(
            run_id,
            Some("init-1"),
            100,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "demo_logical_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .expect("initialize run");
    store
        .execute_command(
            run_id,
            Some("create-t1"),
            200,
            Command::CreateTask {
                task_id: "t1".into(),
                title: "Fault recovery boundary task".into(),
            },
        )
        .expect("create task");
    store
        .execute_command(
            run_id,
            Some("reserve-1"),
            300,
            Command::ReserveBudget {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "demo_logical_units".into(),
                amount: 35,
            },
        )
        .expect("reserve budget");
    store
        .execute_command(
            run_id,
            Some("settle-1"),
            400,
            Command::SettleBudget {
                reservation_id: "res-1".into(),
                actual_amount: 15,
                note: Some("settled cleanly".into()),
            },
        )
        .expect("settle budget");
    store
        .save_checkpoint(run_id, 450)
        .expect("save initial checkpoint");
    store.checkpoint_wal().expect("checkpoint WAL");
}

#[test]
fn read_only_database_boundary_rejects_writes_and_preserves_ledger() {
    let dir = TempDir::new().expect("create tempdir");
    let db_path = dir.path().join("readonly_boundary.db");
    let run_id = "run_ro_boundary";

    let baseline = {
        let mut store = SqliteStore::open(&db_path).expect("open rw store");
        populate_sample_run(&mut store, run_id);
        let report = store.replay_verify(run_id).expect("baseline replay_verify");
        assert!(report.ok, "baseline replay must pass: {report:?}");
        report
    };

    // Reopen strictly read-only and verify all write paths fail cleanly without panicking.
    {
        let mut ro = SqliteStore::open_read_only(&db_path).expect("open read-only store");

        let cmd_err = ro
            .execute_command(
                run_id,
                Some("ro-create-t2"),
                500,
                Command::CreateTask {
                    task_id: "t2".into(),
                    title: "Should fail on read-only store".into(),
                },
            )
            .expect_err("execute_command must fail on read-only store");
        assert!(
            matches!(
                cmd_err,
                StoreError::Sqlite(rusqlite::Error::SqliteFailure(ref err, _))
                    if err.code == ErrorCode::ReadOnly
            ),
            "expected SQLITE_READONLY error from execute_command, got: {cmd_err:?}"
        );

        let cp_err = ro
            .save_checkpoint(run_id, 501)
            .expect_err("save_checkpoint must fail on read-only store");
        assert!(
            matches!(
                cp_err,
                StoreError::Sqlite(rusqlite::Error::SqliteFailure(ref err, _))
                    if err.code == ErrorCode::ReadOnly
            ),
            "expected SQLITE_READONLY error from save_checkpoint, got: {cp_err:?}"
        );

        let ro_report = ro
            .replay_verify(run_id)
            .expect("read-only replay_verify should still succeed");
        assert!(ro_report.ok, "read-only replay failed: {ro_report:?}");
        assert_eq!(ro_report.state_sha256, baseline.state_sha256);
    }

    // Reopen read-write and verify ledger, events, tasks, and budgets are completely intact.
    let rw = SqliteStore::open(&db_path).expect("reopen rw store");
    rw.integrity_check()
        .expect("integrity check after ro writes");
    let after = rw
        .replay_verify(run_id)
        .expect("replay_verify after reopening rw");
    assert!(after.ok, "replay after rw reopen failed: {after:?}");
    assert_eq!(after.event_count, baseline.event_count);
    assert_eq!(after.final_seq, baseline.final_seq);
    assert_eq!(after.state_sha256, baseline.state_sha256);
    assert_eq!(after.budgets, baseline.budgets);
    assert_eq!(after.tasks, baseline.tasks);
    assert_eq!(after.budgets[0].available, 85);
    assert_eq!(after.budgets[0].reserved, 0);
    assert_eq!(after.budgets[0].settled, 15);
}

#[test]
fn lock_contention_boundary_propagates_busy_error_and_recovers_after_release() {
    let dir = TempDir::new().expect("create tempdir");
    let db_path = dir.path().join("lock_contention.db");
    let run_id = "run_lock_contention";

    let mut store = SqliteStore::open(&db_path).expect("open store");
    populate_sample_run(&mut store, run_id);
    let baseline = store.replay_verify(run_id).expect("baseline replay");
    assert!(baseline.ok);

    // Use a short busy timeout so contention fails fast and deterministically.
    store
        .execute_raw_sql_for_test("PRAGMA busy_timeout = 100;")
        .expect("set short busy_timeout");

    // Hold an EXCLUSIVE transaction on a separate rusqlite connection.
    let blocker = Connection::open(&db_path).expect("open blocker connection");
    blocker
        .execute_batch("BEGIN EXCLUSIVE TRANSACTION;")
        .expect("acquire exclusive lock");

    let start = Instant::now();
    let write_err = store
        .save_checkpoint(run_id, 600)
        .expect_err("write must fail while EXCLUSIVE lock is held");
    let elapsed = start.elapsed();

    assert!(
        matches!(
            write_err,
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(ref err, _))
                if matches!(err.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
        ),
        "expected SQLite busy/locked error, got: {write_err:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "busy_timeout=100ms write took too long: {elapsed:?}"
    );

    // Release the exclusive lock and verify committed rows remain intact and writes resume.
    blocker
        .execute_batch("ROLLBACK;")
        .expect("release exclusive lock");
    drop(blocker);

    store
        .integrity_check()
        .expect("integrity check after lock release");
    let after_release = store
        .replay_verify(run_id)
        .expect("replay_verify after lock release");
    assert!(
        after_release.ok,
        "replay failed after lock release: {after_release:?}"
    );
    assert_eq!(after_release.state_sha256, baseline.state_sha256);
    assert_eq!(after_release.event_count, baseline.event_count);

    // Confirm a subsequent write succeeds cleanly once contention is gone.
    let outcome = store
        .execute_command(
            run_id,
            Some("create-t2"),
            700,
            Command::CreateTask {
                task_id: "t2".into(),
                title: "Post-lock recovery task".into(),
            },
        )
        .expect("write should succeed after exclusive lock release");
    assert_eq!(outcome.result_seq, baseline.final_seq + 1);
    let final_report = store
        .replay_verify(run_id)
        .expect("final replay_verify after recovery write");
    assert!(final_report.ok, "final replay failed: {final_report:?}");
    assert_eq!(final_report.tasks.len(), 2);
}

#[test]
fn corrupted_event_payload_json_fails_replay_verification_without_mutation() {
    let dir = TempDir::new().expect("create tempdir");
    let db_path = dir.path().join("corrupt_event_payload.db");
    let run_id = "run_corrupt_event_payload";

    {
        let mut store = SqliteStore::open(&db_path).expect("open store");
        populate_sample_run(&mut store, run_id);
        let baseline = store.replay_verify(run_id).expect("baseline replay");
        assert!(baseline.ok);
    }

    let corrupted_payload = "{corrupted_payload_json";
    {
        let raw = Connection::open(&db_path).expect("open raw rusqlite connection");
        let updated = raw
            .execute(
                "UPDATE events SET payload_json = ?1 WHERE run_id = ?2 AND seq = 2",
                params![corrupted_payload, run_id],
            )
            .expect("corrupt events.payload_json");
        assert_eq!(updated, 1, "expected exactly 1 event row to be corrupted");
    }

    let ro = SqliteStore::open_read_only(&db_path).expect("open read-only store");
    let report = ro
        .replay_verify(run_id)
        .expect("replay_verify should return mismatch report without panicking");
    assert!(
        !report.ok,
        "replay_verify must report ok == false for corrupted events.payload_json"
    );
    assert!(
        !report.table_checks.events_match,
        "events_match must be false when payload_json is corrupted"
    );
    assert!(
        report
            .mismatches
            .iter()
            .any(|msg| msg.contains("events.payload_json")),
        "expected mismatch diagnostic for events.payload_json, got: {:?}",
        report.mismatches
    );

    // Ensure replay_verify did not silently mutate or repair the stored row.
    let raw = Connection::open(&db_path).expect("reopen raw connection");
    let stored: String = raw
        .query_row(
            "SELECT payload_json FROM events WHERE run_id = ?1 AND seq = 2",
            params![run_id],
            |row| row.get(0),
        )
        .expect("read corrupted payload_json");
    assert_eq!(stored, corrupted_payload);
}

#[test]
fn corrupted_idempotency_request_json_fails_replay_verification_without_mutation() {
    let dir = TempDir::new().expect("create tempdir");
    let db_path = dir.path().join("corrupt_idem_request.db");
    let run_id = "run_corrupt_idem_request";

    {
        let mut store = SqliteStore::open(&db_path).expect("open store");
        populate_sample_run(&mut store, run_id);
        let baseline = store.replay_verify(run_id).expect("baseline replay");
        assert!(baseline.ok);
    }

    let corrupted_request = "{not-valid-command-json";
    {
        let raw = Connection::open(&db_path).expect("open raw rusqlite connection");
        let updated = raw
            .execute(
                "UPDATE idempotency_keys SET request_json = ?1 WHERE run_id = ?2 AND idempotency_key = 'reserve-1'",
                params![corrupted_request, run_id],
            )
            .expect("corrupt idempotency_keys.request_json");
        assert_eq!(
            updated, 1,
            "expected exactly 1 idempotency_keys row to be corrupted"
        );
    }

    let ro = SqliteStore::open_read_only(&db_path).expect("open read-only store");
    let report = ro
        .replay_verify(run_id)
        .expect("replay_verify should return mismatch report without panicking");
    assert!(
        !report.ok,
        "replay_verify must report ok == false for corrupted idempotency_keys.request_json"
    );
    assert!(
        !report.table_checks.idempotency_keys_match,
        "idempotency_keys_match must be false when request_json is corrupted"
    );
    assert!(
        report
            .mismatches
            .iter()
            .any(|msg| msg.contains("idempotency_keys.request_json")),
        "expected mismatch diagnostic for idempotency_keys.request_json, got: {:?}",
        report.mismatches
    );

    // Ensure replay_verify did not silently mutate or repair the stored row.
    let raw = Connection::open(&db_path).expect("reopen raw connection");
    let stored: String = raw
        .query_row(
            "SELECT request_json FROM idempotency_keys WHERE run_id = ?1 AND idempotency_key = 'reserve-1'",
            params![run_id],
            |row| row.get(0),
        )
        .expect("read corrupted request_json");
    assert_eq!(stored, corrupted_request);
}
