//! Round 1 tests for unified `axon-store` spine, backward compatibility with legacy DBs,
//! additive migration of standalone 18-column `pool.db`, and logical-task cost aggregation.

use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::{
    DispatchFailureClass, MAX_NEGATIVE_SUMMARY_BYTES, NewNegativeResult, SqliteStore, StageTimings,
    StoredDispatchFinish, StoredDispatchStart, StoredDispatchVerification, VerificationOutcome,
    accumulate_logical_task_cost, sanitize_and_truncate_summary,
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
            task_profile_key: None,
        })
        .unwrap();
        rw.record_dispatch_finish(&StoredDispatchFinish {
            request_id: "new_req_2",
            status: "completed",
            prompt_tokens: Some(5),
            completion_tokens: Some(7),
            total_tokens: Some(12),
            cached_prompt_tokens: None,
            finish_reason: None,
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
            task_profile_key: None,
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req_1",
            status: "empty_output",
            prompt_tokens: Some(10),
            completion_tokens: Some(0),
            total_tokens: Some(10),
            cached_prompt_tokens: None,
            finish_reason: None,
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
            task_profile_key: None,
        })
        .unwrap();
    store
        .record_dispatch_finish(&StoredDispatchFinish {
            request_id: "req_2",
            status: "failed",
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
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

#[test]
fn v020_rc1_36col_db_opens_readonly_and_new_db_aggregates_three_segment_tokens() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("v020_rc1.db");

    // Simulate a v0.2.0-rc.1 database with 36-col dispatch_log (no cached_prompt_tokens or finish_reason).
    {
        let mut store = SqliteStore::open(&db_path).unwrap();
        store
            .execute_command(
                "run_rc1",
                Some("init-rc1"),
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
                "run_rc1",
                Some("task-rc1"),
                1_050,
                Command::CreateTask {
                    task_id: "t1".into(),
                    title: "RC1 task".into(),
                },
            )
            .unwrap();
        store.checkpoint_wal().unwrap();
    }
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "DROP TABLE dispatch_log;
             CREATE TABLE dispatch_log (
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
                finished_at_ms INTEGER,
                run_id TEXT,
                logical_task_id TEXT,
                task_id TEXT,
                attempt_id TEXT,
                reservation_id TEXT,
                empty_output INTEGER NOT NULL DEFAULT 0,
                failure_class TEXT,
                failure_reason TEXT,
                queue_wait_ms INTEGER NOT NULL DEFAULT 0,
                worktree_ms INTEGER NOT NULL DEFAULT 0,
                llm_wait_ms INTEGER NOT NULL DEFAULT 0,
                verify_ms INTEGER NOT NULL DEFAULT 0,
                teardown_ms INTEGER NOT NULL DEFAULT 0,
                prefix_hash TEXT,
                prefix_bytes INTEGER NOT NULL DEFAULT 0,
                redaction_hits INTEGER NOT NULL DEFAULT 0,
                redaction_categories TEXT,
                routing_reason TEXT,
                routing_snapshot_sha256 TEXT
            );
            INSERT INTO dispatch_log (
                request_id, backend_kind, slot_id, family, model, cost_tier, status,
                prompt_tokens, completion_tokens, total_tokens, cost_known, latency_ms,
                created_at_ms, finished_at_ms, run_id, logical_task_id
            ) VALUES (
                'rc1_row', 'openai_compat', 's1', 'openai', 'm', 'free_pool', 'completed',
                100, 20, 120, 0, 15, 1_100, 1_115, 'run_rc1', 'lt_rc1'
            );",
        )
        .unwrap();
    }

    // Strict read-only open BEFORE migration must succeed with zero errors and keep cache split unknown.
    {
        let ro = SqliteStore::open_read_only(&db_path).unwrap();
        let rows = ro.recent_dispatches(10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cached_prompt_tokens, None);
        assert_eq!(rows[0].finish_reason, None);
        let sum = ro.pool_summary_counts().unwrap();
        assert_eq!(sum.total_dispatches, 1);
        assert_eq!(sum.uncached_prompt_tokens, None);
        assert_eq!(sum.cached_prompt_tokens, None);
        assert_eq!(sum.completion_tokens, Some(20));
        assert_eq!(sum.token_breakdown.known_cache_split_rows, 0);
        assert_eq!(sum.token_breakdown.unknown_cache_split_rows, 1);
        let rv = ro.replay_verify("run_rc1").unwrap();
        assert!(rv.ok, "mismatches: {:?}", rv.mismatches);
    }

    // Opening RW migrates additively and persists cached_prompt_tokens + finish_reason.
    {
        let rw = SqliteStore::open(&db_path).unwrap();
        for (req_id, prompt, cached, completion, finish_reason, status) in [
            (
                "cache_known_1",
                Some(120),
                Some(80),
                Some(25),
                Some("stop"),
                "completed",
            ),
            (
                "cache_known_2",
                Some(90),
                Some(60),
                Some(15),
                Some("length"),
                "truncated",
            ),
            (
                "cache_unknown",
                Some(50),
                None,
                Some(10),
                Some("stop"),
                "completed",
            ),
        ] {
            rw.record_dispatch_start(&StoredDispatchStart {
                request_id: req_id,
                backend_kind: "openai_compat",
                slot_id: "s1",
                family: "openai",
                model: "m",
                cost_tier: "free_pool",
                created_at_ms: 2_000,
                run_id: None,
                logical_task_id: Some("lt_3seg"),
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: None,
            })
            .unwrap();
            rw.record_dispatch_finish(&StoredDispatchFinish {
                request_id: req_id,
                status,
                prompt_tokens: prompt,
                completion_tokens: completion,
                total_tokens: prompt.zip(completion).map(|(p, c)| p + c),
                cached_prompt_tokens: cached,
                finish_reason,
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 10,
                error_code: None,
                finished_at_ms: 2_010,
                empty_output: false,
                failure_class: (status == "truncated")
                    .then_some(DispatchFailureClass::Capability.as_str()),
                failure_reason: (status == "truncated").then_some("output_truncated"),
                timings: StageTimings::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })
            .unwrap();
        }
        rw.checkpoint_wal().unwrap();
    }

    let ro_after = SqliteStore::open_read_only(&db_path).unwrap();
    let sum = ro_after.pool_summary_counts().unwrap();
    assert_eq!(sum.total_dispatches, 4);
    assert_eq!(sum.completed, 3);
    assert_eq!(sum.failed, 1);
    assert_eq!(sum.truncated_outputs, 1);
    // Only cache_known_1 (120-80=40) and cache_known_2 (90-60=30) contribute to uncached_prompt_tokens.
    assert_eq!(sum.uncached_prompt_tokens, Some(70));
    assert_eq!(sum.cached_prompt_tokens, Some(140));
    assert_eq!(sum.completion_tokens, Some(70));
    assert_eq!(sum.token_breakdown.known_cache_split_rows, 2);
    assert_eq!(sum.token_breakdown.unknown_cache_split_rows, 2);

    let lt = ro_after.summarize_logical_task_cost("lt_3seg").unwrap();
    assert_eq!(lt.token_breakdown.uncached_prompt_tokens, Some(70));
    assert_eq!(lt.token_breakdown.cached_prompt_tokens, Some(140));
    assert_eq!(lt.token_breakdown.completion_tokens, Some(50));
    assert_eq!(lt.token_breakdown.known_cache_split_rows, 2);
    assert_eq!(lt.token_breakdown.unknown_cache_split_rows, 1);

    let latest = ro_after.recent_dispatches(10).unwrap();
    let trunc = latest
        .iter()
        .find(|r| r.request_id == "cache_known_2")
        .unwrap();
    assert_eq!(trunc.cached_prompt_tokens, Some(60));
    assert_eq!(trunc.finish_reason.as_deref(), Some("length"));
}

#[test]
fn v03_38col_db_opens_readonly_and_migrates_additively_for_verification_and_negatives() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("v03_38col.db");

    // Create base schema, then downgrade dispatch_log to 38 cols and drop negative_results.
    {
        let mut store = SqliteStore::open(&db_path).unwrap();
        store
            .execute_command(
                "run_v03",
                Some("init-v03"),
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
        store.checkpoint_wal().unwrap();
    }
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "DROP TABLE IF EXISTS negative_results;
             DROP TABLE dispatch_log;
             CREATE TABLE dispatch_log (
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
                finished_at_ms INTEGER,
                run_id TEXT,
                logical_task_id TEXT,
                task_id TEXT,
                attempt_id TEXT,
                reservation_id TEXT,
                empty_output INTEGER NOT NULL DEFAULT 0,
                failure_class TEXT,
                failure_reason TEXT,
                queue_wait_ms INTEGER NOT NULL DEFAULT 0,
                worktree_ms INTEGER NOT NULL DEFAULT 0,
                llm_wait_ms INTEGER NOT NULL DEFAULT 0,
                verify_ms INTEGER NOT NULL DEFAULT 0,
                teardown_ms INTEGER NOT NULL DEFAULT 0,
                prefix_hash TEXT,
                prefix_bytes INTEGER NOT NULL DEFAULT 0,
                redaction_hits INTEGER NOT NULL DEFAULT 0,
                redaction_categories TEXT,
                routing_reason TEXT,
                routing_snapshot_sha256 TEXT,
                cached_prompt_tokens INTEGER,
                finish_reason TEXT
            );
            INSERT INTO dispatch_log (
                request_id, backend_kind, slot_id, family, model, cost_tier, status,
                prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                cost_amount, latency_ms, created_at_ms, finished_at_ms, run_id,
                logical_task_id, cached_prompt_tokens, finish_reason
            ) VALUES (
                'v03_row_1', 'openai_compat', 'slot-v03', 'openai', 'm', 'free_pool', 'completed',
                80, 20, 100, 1, 'pool_logical_units', 7, 55, 2_000, 2_055, 'run_v03',
                'lt_v03', 40, 'stop'
            );",
        )
        .unwrap();
    }

    // Strict read-only open BEFORE migration succeeds without errors.
    {
        let ro = SqliteStore::open_read_only(&db_path).unwrap();
        assert!(!ro.has_negative_results_table().unwrap());
        assert_eq!(ro.find_failed_patch("abc", "def").unwrap(), None);
        assert_eq!(ro.count_negative_results(None).unwrap(), 0);
        assert!(ro.recent_negative_results("lt_v03", 5).unwrap().is_empty());
        assert!(ro.query_negative_results(None, 5).unwrap().is_empty());
        assert!(ro.has_dispatch_request("v03_row_1").unwrap());
        assert!(!ro.has_dispatch_request("missing").unwrap());
        let rows = ro.query_dispatch_logs(None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].verification_outcome, "unverified");
        assert_eq!(rows[0].failure_signature, None);
        assert_eq!(rows[0].tests_run, None);
        assert_eq!(rows[0].baseline_tests_run, None);
        assert_eq!(rows[0].task_profile_key, None);
        let (scoped, global) = ro
            .load_scoped_slot_observations("writer_rust", 5, None)
            .unwrap();
        assert!(scoped.is_empty());
        assert_eq!(global.get("slot-v03").unwrap().len(), 1);
        assert_eq!(
            global.get("slot-v03").unwrap()[0].verification_outcome,
            "unverified"
        );
    }

    // Opening RW migrates additively, preserves old rows, and updates only verification cols.
    {
        let rw = SqliteStore::open(&db_path).unwrap();
        assert!(rw.has_negative_results_table().unwrap());
        let updated = rw
            .record_dispatch_verification(
                "v03_row_1",
                &StoredDispatchVerification {
                    outcome: VerificationOutcome::VerifyFailed,
                    failure_signature: Some("compile_err api_key=fakeSecretValue12345"),
                    tests_run: Some(12),
                    baseline_tests_run: Some(14),
                    verify_ms: Some(321),
                },
            )
            .unwrap();
        assert!(updated);
        assert!(
            !rw.record_dispatch_verification(
                "nonexistent",
                &StoredDispatchVerification {
                    outcome: VerificationOutcome::VerifiedOk,
                    failure_signature: None,
                    tests_run: None,
                    baseline_tests_run: None,
                    verify_ms: None,
                },
            )
            .unwrap()
        );
        rw.checkpoint_wal().unwrap();
    }

    let ro_after = SqliteStore::open_read_only(&db_path).unwrap();
    let rows = ro_after.query_dispatch_logs(Some("run_v03")).unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    // Original dispatch columns must be untouched.
    assert_eq!(r.status, "completed");
    assert_eq!(r.cost_amount, Some(7));
    assert_eq!(r.latency_ms, 55);
    assert_eq!(r.created_at_ms, 2_000);
    assert_eq!(r.finished_at_ms, Some(2_055));
    assert_eq!(r.total_tokens, Some(100));
    // Verification columns updated and sanitized.
    assert_eq!(r.verification_outcome, "verify_failed");
    assert_eq!(r.tests_run, Some(12));
    assert_eq!(r.baseline_tests_run, Some(14));
    assert_eq!(r.timings.verify_ms, 321);
    let sig = r.failure_signature.as_deref().unwrap();
    assert!(!sig.contains("fakeSecretValue12345"));
    assert!(sig.contains("<REDACTED:secret_assignment>"));

    // Verify completed-but-verify_failed row is NOT marked delivered_successfully.
    let agg = accumulate_logical_task_cost("lt_v03", &rows);
    assert_eq!(agg.completed_attempts, 1);
    assert_eq!(agg.verify_failures, 1);
    assert!(!agg.delivered_successfully);
    assert_eq!(agg.verified_ok_attempts, 0);
}

#[test]
fn negative_results_dedup_redacts_secrets_and_truncates_utf8() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("negatives.db");
    let store = SqliteStore::open(&db_path).unwrap();

    let fake_sk = ["sk-", "fakeOpenAiToken12345678"].concat();
    let fake_bearer = "fakeBearerSecretToken987654";
    let fake_pem_body = "MIIEfakePrivateKeyMaterialABC123";
    let fake_api_key = "fakeAssignedKey999888";
    let pem_begin = ["-----BEGIN ", "RSA PRIVATE KEY-----"].concat();
    let pem_end = ["-----END ", "RSA PRIVATE KEY-----"].concat();

    let raw_summary = format!(
        "失败🧪 {} Authorization: Bearer {} {pem_begin}\n{}\n{pem_end} api_key={} api_key_env=OPENAI_API_KEY secret::Helper password=None {}",
        fake_sk,
        fake_bearer,
        fake_pem_body,
        fake_api_key,
        "汉字🚀".repeat(80),
    );
    let sanitized = sanitize_and_truncate_summary(&raw_summary, MAX_NEGATIVE_SUMMARY_BYTES);
    assert!(sanitized.len() <= MAX_NEGATIVE_SUMMARY_BYTES);
    assert!(!sanitized.contains(fake_sk.as_str()));
    assert!(!sanitized.contains(fake_bearer));
    assert!(!sanitized.contains(fake_pem_body));
    assert!(!sanitized.contains(fake_api_key));
    assert!(sanitized.contains("<REDACTED:openai_key>"));
    assert!(sanitized.contains("Bearer <REDACTED:authorization_header>"));
    assert!(sanitized.contains("<REDACTED:pem_private_key>"));
    assert!(sanitized.contains("api_key=<REDACTED:secret_assignment>"));
    assert!(sanitized.contains("api_key_env=OPENAI_API_KEY"));
    assert!(sanitized.contains("secret::Helper"));
    assert!(sanitized.contains("password=None"));

    // Verify tiny max_bytes boundary truncation never panics on multibyte UTF-8.
    let tiny = sanitize_and_truncate_summary("🚀测试", 2);
    assert!(tiny.len() <= 2);

    // Record multiple rows to verify dedup lookup and (logical_task_id, id DESC) ordering.
    let id1 = store
        .record_negative_result(&NewNegativeResult {
            run_id: Some("run_n1"),
            logical_task_id: Some("lt_n1"),
            repo_baseline: "base_aaa",
            patch_sha256: "patch_111",
            failure_stage: "verify",
            failure_class: "capability",
            failure_signature: &format!("sig {fake_sk}"),
            summary: &raw_summary,
            slot_id: Some(&format!("slot Bearer {fake_bearer}")),
            created_at_ms: 1_000,
        })
        .unwrap();
    let id2 = store
        .record_negative_result(&NewNegativeResult {
            run_id: Some("run_n1"),
            logical_task_id: Some("lt_n1"),
            repo_baseline: "base_aaa",
            patch_sha256: "patch_222",
            failure_stage: "verify",
            failure_class: "capability",
            failure_signature: "sig_second",
            summary: "second failure",
            slot_id: Some("s2"),
            created_at_ms: 2_000,
        })
        .unwrap();
    let id3 = store
        .record_negative_result(&NewNegativeResult {
            run_id: Some("run_n2"),
            logical_task_id: Some("lt_n1"),
            repo_baseline: "base_aaa",
            patch_sha256: "patch_111",
            failure_stage: "apply",
            failure_class: "transient",
            failure_signature: "sig_third",
            summary: "third failure",
            slot_id: Some("s3"),
            created_at_ms: 3_000,
        })
        .unwrap();
    assert!(id1 < id2 && id2 < id3);
    store.checkpoint_wal().unwrap();

    // Dedup hit returns newest row for (repo_baseline, patch_sha256); miss returns None.
    let hit = store
        .find_failed_patch("base_aaa", "patch_111")
        .unwrap()
        .unwrap();
    assert_eq!(hit.id, id3);
    assert_eq!(
        store
            .find_failed_patch("base_aaa", "patch_missing")
            .unwrap(),
        None
    );

    // Recent negative results ordered by id DESC with limit.
    let recent = store.recent_negative_results("lt_n1", 2).unwrap();
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0].id, id3);
    assert_eq!(recent[1].id, id2);
    assert!(
        store
            .recent_negative_results("lt_n1", 0)
            .unwrap()
            .is_empty()
    );

    assert_eq!(store.count_negative_results(None).unwrap(), 3);
    assert_eq!(store.count_negative_results(Some("run_n1")).unwrap(), 2);
    assert_eq!(
        store
            .query_negative_results(Some("run_n2"), 10)
            .unwrap()
            .len(),
        1
    );

    // Ensure SQLite file bytes contain zero plaintext secrets.
    drop(store);
    let raw_db_bytes = std::fs::read(&db_path).unwrap();
    let raw_db_lossy = String::from_utf8_lossy(&raw_db_bytes);
    for secret in [fake_sk.as_str(), fake_bearer, fake_pem_body, fake_api_key] {
        assert!(
            !raw_db_lossy.contains(secret),
            "plaintext secret leaked into SQLite file bytes: {secret}"
        );
    }
}

#[test]
fn scoped_slot_observations_isolates_writer_history_from_readonly_flood() {
    let store = SqliteStore::open_in_memory().unwrap();

    // Insert 4 older writer_rust rows on slot-a.
    for i in 0..4u64 {
        let req = format!("writer_{i}");
        store
            .record_dispatch_start(&StoredDispatchStart {
                request_id: &req,
                backend_kind: "openai_compat",
                slot_id: "slot-a",
                family: "openai",
                model: "m",
                cost_tier: "free_pool",
                created_at_ms: 1_000 + i,
                run_id: Some("run_scope"),
                logical_task_id: Some("lt_scope"),
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some("writer_rust"),
            })
            .unwrap();
        store
            .record_dispatch_finish(&StoredDispatchFinish {
                request_id: &req,
                status: "completed",
                prompt_tokens: Some(10),
                completion_tokens: Some(5),
                total_tokens: Some(15),
                cached_prompt_tokens: None,
                finish_reason: Some("stop"),
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 20,
                error_code: None,
                finished_at_ms: 1_010 + i,
                empty_output: false,
                failure_class: None,
                failure_reason: None,
                timings: StageTimings::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })
            .unwrap();
    }

    // Flood slot-a with 60 newer readonly rows.
    for i in 0..60u64 {
        let req = format!("ro_{i}");
        store
            .record_dispatch_start(&StoredDispatchStart {
                request_id: &req,
                backend_kind: "openai_compat",
                slot_id: "slot-a",
                family: "openai",
                model: "m",
                cost_tier: "free_pool",
                created_at_ms: 2_000 + i,
                run_id: Some("run_scope"),
                logical_task_id: Some("lt_ro"),
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some("readonly"),
            })
            .unwrap();
        store
            .record_dispatch_finish(&StoredDispatchFinish {
                request_id: &req,
                status: "completed",
                prompt_tokens: Some(5),
                completion_tokens: Some(5),
                total_tokens: Some(10),
                cached_prompt_tokens: None,
                finish_reason: Some("stop"),
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 10,
                error_code: None,
                finished_at_ms: 2_010 + i,
                empty_output: false,
                failure_class: None,
                failure_reason: None,
                timings: StageTimings::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })
            .unwrap();
    }

    let (scoped, global) = store
        .load_scoped_slot_observations("writer_rust", 5, None)
        .unwrap();
    let writer_obs = scoped.get("slot-a").unwrap();
    assert_eq!(writer_obs.len(), 4);
    assert!(
        writer_obs
            .iter()
            .all(|o| o.task_profile_key.as_deref() == Some("writer_rust"))
    );

    let global_obs = global.get("slot-a").unwrap();
    assert_eq!(global_obs.len(), 5);
    assert!(
        global_obs
            .iter()
            .all(|o| o.task_profile_key.as_deref() == Some("readonly"))
    );
}
