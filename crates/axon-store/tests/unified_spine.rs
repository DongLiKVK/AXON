//! Round 1 tests for unified `axon-store` spine, backward compatibility with legacy DBs,
//! additive migration of standalone 18-column `pool.db`, and logical-task cost aggregation.

use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::{
    DispatchFailureClass, SqliteStore, StageTimings, StoredDispatchFinish, StoredDispatchStart,
};
use rusqlite::Connection;
use tempfile::TempDir;

#[test]
fn legacy_v010_db_without_request_json_scheduler_or_pool_tables_passes_readonly_replay_and_recover()
{
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("legacy_v010.db");

    // Populate using current store, then strip request_json, task_queue, worker_leases,
    // dispatch_log, and slot_health to mirror a real v0.1.0 database.
    {
        let mut store = SqliteStore::open(&db_path).unwrap();
        store
            .execute_command(
                "run_legacy",
                Some("init-1"),
                1_000,
                Command::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "logical_units".into(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )
            .unwrap();
        store
            .execute_command(
                "run_legacy",
                Some("task-1"),
                1_100,
                Command::CreateTask {
                    task_id: "t1".into(),
                    title: "Legacy task".into(),
                },
            )
            .unwrap();
        store.checkpoint_wal().unwrap();
    }

    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             DROP TABLE IF EXISTS dispatch_log;
             DROP TABLE IF EXISTS slot_health;
             DROP TABLE IF EXISTS worker_leases;
             DROP TABLE IF EXISTS task_queue;
             ALTER TABLE idempotency_keys RENAME TO idempotency_keys_new;
             CREATE TABLE idempotency_keys (
                 run_id TEXT NOT NULL,
                 idempotency_key TEXT NOT NULL,
                 request_fingerprint TEXT NOT NULL,
                 result_seq INTEGER NOT NULL CHECK (result_seq >= 1),
                 created_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (run_id, idempotency_key)
             );
             INSERT INTO idempotency_keys (run_id, idempotency_key, request_fingerprint, result_seq, created_at_ms)
             SELECT run_id, idempotency_key, request_fingerprint, result_seq, created_at_ms FROM idempotency_keys_new;
             DROP TABLE idempotency_keys_new;
             PRAGMA foreign_keys = ON;",
        )
        .unwrap();
    }

    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    assert!(!ro.has_pool_tables().unwrap());
    assert!(ro.recent_dispatches(10).unwrap().is_empty());
    assert!(ro.load_slot_health().unwrap().is_empty());
    assert!(ro.pool_summary_counts().unwrap().total_dispatches == 0);
    assert!(
        ro.summarize_logical_task_cost("lt1")
            .unwrap()
            .total_attempts
            == 0
    );

    let replay = ro.replay_verify("run_legacy").unwrap();
    assert!(replay.ok, "mismatches: {:?}", replay.mismatches);

    let diag = ro.diagnose_recovery(&db_path, "run_legacy", 2_000).unwrap();
    assert!(diag.replay.ok);
    assert!(!diag.has_scheduler_tables);
}

#[test]
fn legacy_18_col_pool_db_migrates_additively_without_losing_rows() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("legacy_pool.db");

    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE dispatch_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL UNIQUE,
                backend_kind TEXT NOT NULL,
                slot_id TEXT NOT NULL,
                family TEXT NOT NULL,
                model TEXT NOT NULL,
                cost_tier TEXT NOT NULL,
                status TEXT NOT NULL,
                prompt_tokens INTEGER,
                completion_tokens INTEGER,
                total_tokens INTEGER,
                cost_known INTEGER NOT NULL DEFAULT 0,
                cost_unit TEXT,
                cost_amount INTEGER,
                latency_ms INTEGER NOT NULL DEFAULT 0,
                error_code TEXT,
                created_at_ms INTEGER NOT NULL,
                finished_at_ms INTEGER
            );
            CREATE TABLE slot_health (
                slot_id TEXT PRIMARY KEY,
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                last_error_code TEXT,
                last_ok_at_ms INTEGER,
                last_failed_at_ms INTEGER
            );
            INSERT INTO dispatch_log (
                request_id, backend_kind, slot_id, family, model, cost_tier, status,
                prompt_tokens, completion_tokens, total_tokens, cost_known, latency_ms, created_at_ms, finished_at_ms
            ) VALUES (
                'old_req_1', 'openai_compat', 'slot-legacy', 'openai', 'gpt-test', 'free_pool', 'completed',
                10, 20, 30, 0, 123, 5000, 5123
            );
            INSERT INTO slot_health (slot_id, consecutive_failures, cooldown_until_ms, last_ok_at_ms)
            VALUES ('slot-legacy', 0, 0, 5123);",
        )
        .unwrap();
    }

    // Strict read-only read works even BEFORE migration.
    {
        let ro_before = SqliteStore::open_read_only(&db_path).unwrap();
        assert!(ro_before.has_pool_tables().unwrap());
        let rows = ro_before.recent_dispatches(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].request_id, "old_req_1");
        assert_eq!(rows[0].total_tokens, Some(30));
        assert!(!rows[0].cost_known);
    }

    // Opening RW migrates additively without touching the legacy row.
    {
        let rw = SqliteStore::open(&db_path).unwrap();
        let rows = rw.recent_dispatches(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].request_id, "old_req_1");
        assert_eq!(rows[0].run_id, None);
        rw.record_dispatch_start(&StoredDispatchStart {
            request_id: "new_req_2",
            backend_kind: "openai_compat",
            slot_id: "slot-new",
            family: "openai",
            model: "m",
            cost_tier: "free_pool",
            created_at_ms: 6_000,
            run_id: None,
            logical_task_id: Some("lt_1"),
            task_id: None,
            attempt_id: Some("att_1"),
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: Some("online_prefer"),
            routing_snapshot_sha256: None,
        })
        .unwrap();
        rw.record_dispatch_finish(&StoredDispatchFinish {
            request_id: "new_req_2",
            status: "completed",
            prompt_tokens: Some(5),
            completion_tokens: Some(7),
            total_tokens: Some(12),
            cost_known: true,
            cost_unit: Some("pool_logical_units"),
            cost_amount: Some(3),
            latency_ms: 40,
            error_code: None,
            finished_at_ms: 6_040,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            timings: StageTimings {
                queue_wait_ms: 1,
                worktree_ms: 0,
                llm_wait_ms: 39,
                verify_ms: 0,
                teardown_ms: 0,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
        rw.checkpoint_wal().unwrap();
    }

    let ro_after = SqliteStore::open_read_only(&db_path).unwrap();
    let rows = ro_after.recent_dispatches(10).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].request_id, "new_req_2");
    assert_eq!(rows[1].request_id, "old_req_1");
}

#[test]
fn logical_task_cost_rollup_and_replay_rejects_zero_settled_unknown_cost() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("unified.db");
    let mut store = SqliteStore::open(&db_path).unwrap();

    let run_id = "run_agg";
    store
        .execute_command(
            run_id,
            None,
            1_000,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "pool_logical_units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_010,
            Command::CreateTask {
                task_id: "task_1".into(),
                title: "pool task lt_42".into(),
            },
        )
        .unwrap();

    // Attempt 1: empty receipt (capability failure), known cost 2
    store
        .execute_command(
            run_id,
            None,
            1_020,
            Command::ReserveBudget {
                reservation_id: "res_1".into(),
                task_id: "task_1".into(),
                unit: "pool_logical_units".into(),
                amount: 10,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_030,
            Command::DispatchAttempt {
                task_id: "task_1".into(),
                attempt_id: "att_1".into(),
                reservation_id: "res_1".into(),
                baseline_commit: "pool-readonly".into(),
            },
        )
        .unwrap();
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req_1",
            backend_kind: "openai_compat",
            slot_id: "s1",
            family: "openai",
            model: "m",
            cost_tier: "free_pool",
            created_at_ms: 1_030,
            run_id: Some(run_id),
            logical_task_id: Some("lt_42"),
            task_id: Some("task_1"),
            attempt_id: Some("att_1"),
            reservation_id: Some("res_1"),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: Some(
                "0123456789abcdef000000000000000000000000000000000000000000000000",
            ),
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req_1",
            status: "empty_output",
            prompt_tokens: Some(10),
            completion_tokens: Some(0),
            total_tokens: Some(10),
            cost_known: true,
            cost_unit: Some("pool_logical_units"),
            cost_amount: Some(2),
            latency_ms: 15,
            error_code: Some("empty_output"),
            finished_at_ms: 1_045,
            empty_output: true,
            failure_class: Some(DispatchFailureClass::Capability.as_str()),
            failure_reason: Some("empty_receipt"),
            timings: StageTimings {
                queue_wait_ms: 2,
                worktree_ms: 0,
                llm_wait_ms: 13,
                verify_ms: 0,
                teardown_ms: 0,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_045,
            Command::FinishExecution {
                task_id: "task_1".into(),
                attempt_id: "att_1".into(),
                status: ExecutionStatus::Failed,
                summary: "empty receipt [route snap=0123456789abcdef]".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_045,
            Command::SettleBudget {
                reservation_id: "res_1".into(),
                actual_amount: 2,
                note: None,
            },
        )
        .unwrap();

    // Attempt 2: 429 transient failure with unknown cost falsely settled to 0 should FAIL replay!
    store
        .execute_command(
            run_id,
            None,
            1_100,
            Command::ReserveBudget {
                reservation_id: "res_2".into(),
                task_id: "task_1".into(),
                unit: "pool_logical_units".into(),
                amount: 10,
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_110,
            Command::DispatchAttempt {
                task_id: "task_1".into(),
                attempt_id: "att_2".into(),
                reservation_id: "res_2".into(),
                baseline_commit: "pool-readonly".into(),
            },
        )
        .unwrap();
    store
        .record_dispatch_start(&StoredDispatchStart {
            request_id: "req_2",
            backend_kind: "openai_compat",
            slot_id: "s1",
            family: "openai",
            model: "m",
            cost_tier: "free_pool",
            created_at_ms: 1_110,
            run_id: Some(run_id),
            logical_task_id: Some("lt_42"),
            task_id: Some("task_1"),
            attempt_id: Some("att_2"),
            reservation_id: Some("res_2"),
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req_2",
            status: "failed",
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms: 5,
            error_code: Some("http_429"),
            finished_at_ms: 1_115,
            empty_output: false,
            failure_class: Some(DispatchFailureClass::Transient.as_str()),
            failure_reason: Some("rate_limited_429"),
            timings: StageTimings {
                queue_wait_ms: 1,
                worktree_ms: 0,
                llm_wait_ms: 4,
                verify_ms: 0,
                teardown_ms: 0,
            },
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_115,
            Command::FinishExecution {
                task_id: "task_1".into(),
                attempt_id: "att_2".into(),
                status: ExecutionStatus::Failed,
                summary: "429".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            1_115,
            Command::SettleBudget {
                reservation_id: "res_2".into(),
                actual_amount: 0,
                note: None,
            },
        )
        .unwrap();
    store.checkpoint_wal().unwrap();

    let _ = (
        DeliveryStatus::Pending,
        MergeStatus::Pending,
        VerificationStatus::NotRun,
    );

    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    let cost = ro.summarize_logical_task_cost("lt_42").unwrap();
    assert_eq!(cost.total_attempts, 2);
    assert_eq!(cost.capability_failures, 1);
    assert_eq!(cost.transient_failures, 1);
    assert_eq!(cost.empty_receipts, 1);
    assert_eq!(cost.known_cost_by_unit.get("pool_logical_units"), Some(&2));
    assert_eq!(cost.unknown_cost_attempts, 1);
    assert_eq!(cost.timings.llm_wait_ms, 17);
    assert!(!cost.delivered_successfully);

    let rv = ro.replay_verify(run_id).unwrap();
    assert!(!rv.ok);
    assert!(
        rv.mismatches
            .iter()
            .any(|m| m.contains("settled to 0 without explicit reconciliation")),
        "expected unknown-cost zero-settlement rejection, got: {:?}",
        rv.mismatches
    );
}
