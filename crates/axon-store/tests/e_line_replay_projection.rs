//! Integration tests for pure `axon_store::replay_projection` verification and
//! WAL-backed multi-restart / repeated-settlement round-trip replay.

use std::path::Path;

use axon_core::{
    BudgetUnitSpec, Command, EventEnvelope, ExecutionStatus, KernelState, SCHEMA_VERSION,
    sha256_hex,
};
use axon_store::replay_projection::{
    BudgetLedgerRow, FullAttemptDbRow, FullBudgetDbRow, FullTaskDbRow, ReplaySnapshot,
    StoredEventRow, StoredIdempotencyRow, event_kind_label, project_budget_ledger_row,
    reconstruct_command_group, verify_replay_snapshot,
};
use axon_store::{ReplayTableChecks, SqliteStore, StoreError};
use rusqlite::{Connection, OpenFlags, params};
use serde::Serialize;
use tempfile::TempDir;

fn enum_label<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .expect("serialize enum value")
        .as_str()
        .expect("enum serialized as string")
        .to_owned()
}

fn all_true_table_checks() -> ReplayTableChecks {
    ReplayTableChecks {
        runs_match: true,
        events_match: true,
        checkpoints_match: true,
        budget_accounts_match: true,
        budget_ledger_match: true,
        tasks_match: true,
        attempts_match: true,
        idempotency_keys_match: true,
    }
}

fn budget_ledger_count(db_path: &Path, run_id: &str) -> i64 {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .expect("open read-only sqlite connection");
    conn.query_row(
        "SELECT COUNT(*) FROM budget_ledger WHERE run_id = ?1",
        params![run_id],
        |row| row.get(0),
    )
    .expect("count budget_ledger rows")
}

#[test]
fn replay_projection_standalone_pure_api_and_tamper_check() {
    let run_id = "run_eline_standalone";
    let event_prefix = format!("{run_id}-ev");

    let scripted: Vec<(Option<&str>, u64, Command)> = vec![
        (
            None,
            1_000,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "units".to_string(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        ),
        (
            None,
            1_010,
            Command::CreateTask {
                task_id: "t1".to_string(),
                title: "standalone replay projection task".to_string(),
            },
        ),
        (
            Some("key-reserve-1"),
            1_020,
            Command::ReserveBudget {
                reservation_id: "res-1".to_string(),
                task_id: "t1".to_string(),
                unit: "units".to_string(),
                amount: 30,
            },
        ),
        (
            None,
            1_030,
            Command::DispatchAttempt {
                task_id: "t1".to_string(),
                attempt_id: "att-1".to_string(),
                reservation_id: "res-1".to_string(),
                baseline_commit: "base-sha".to_string(),
            },
        ),
        (
            None,
            1_040,
            Command::FinishExecution {
                task_id: "t1".to_string(),
                attempt_id: "att-1".to_string(),
                status: ExecutionStatus::Failed,
                summary: "synthetic failure".to_string(),
            },
        ),
        (
            Some("key-settle-1"),
            1_050,
            Command::SettleBudget {
                reservation_id: "res-1".to_string(),
                actual_amount: 10,
                note: Some("partial".to_string()),
            },
        ),
    ];

    let mut state = KernelState::new_empty();
    let mut all_events: Vec<EventEnvelope> = Vec::new();
    let mut idempotency_keys: Vec<StoredIdempotencyRow> = Vec::new();

    for (key, ts, cmd) in &scripted {
        let out = state
            .transition(
                cmd.clone(),
                run_id,
                &event_prefix,
                key.map(ToOwned::to_owned),
                *ts,
            )
            .expect("transition should succeed");
        if let Some(key_str) = key {
            let request_json = serde_json::to_string(cmd).expect("serialize command");
            let request_fingerprint = sha256_hex(request_json.as_bytes());
            idempotency_keys.push(StoredIdempotencyRow {
                idempotency_key: (*key_str).to_string(),
                request_fingerprint,
                request_json: Some(request_json),
                result_seq: i64::try_from(out.state.last_seq).expect("seq fits i64"),
                created_at_ms: i64::try_from(*ts).expect("ts fits i64"),
            });
        }
        all_events.extend(out.events);
        state = out.state;
    }
    idempotency_keys.sort_by(|a, b| a.idempotency_key.cmp(&b.idempotency_key));

    assert_eq!(all_events.len(), scripted.len());

    // Verify pure ledger projection for non-budget, reserve, and settle events.
    assert!(
        project_budget_ledger_row(&all_events[1])
            .expect("project create_task")
            .is_none()
    );

    let reserve_row: BudgetLedgerRow = project_budget_ledger_row(&all_events[2])
        .expect("project reserve")
        .expect("reserve produces ledger row");
    assert_eq!(reserve_row.seq, 3);
    assert_eq!(reserve_row.unit, "units");
    assert_eq!(reserve_row.reservation_id, "res-1");
    assert_eq!(reserve_row.task_id, "t1");
    assert_eq!(reserve_row.entry_kind, "reserve");
    assert_eq!(reserve_row.delta_available, -30);
    assert_eq!(reserve_row.delta_reserved, 30);
    assert_eq!(reserve_row.delta_settled, 0);
    assert_eq!(reserve_row.amount, 30);
    assert!(reserve_row.note.is_none());
    assert_eq!(reserve_row.created_at_ms, 1_020);

    let settle_row: BudgetLedgerRow = project_budget_ledger_row(&all_events[5])
        .expect("project settle")
        .expect("settle produces ledger row");
    assert_eq!(settle_row.seq, 6);
    assert_eq!(settle_row.unit, "units");
    assert_eq!(settle_row.reservation_id, "res-1");
    assert_eq!(settle_row.task_id, "t1");
    assert_eq!(settle_row.entry_kind, "settle");
    assert_eq!(settle_row.delta_available, 20);
    assert_eq!(settle_row.delta_reserved, -30);
    assert_eq!(settle_row.delta_settled, 10);
    assert_eq!(settle_row.amount, 10);
    assert_eq!(settle_row.note.as_deref(), Some("partial"));
    assert_eq!(settle_row.created_at_ms, 1_050);

    // Verify bijective command reconstruction on every event slice.
    for (idx, (_, _, expected_cmd)) in scripted.iter().enumerate() {
        let (group_len, reconstructed) = reconstruct_command_group(&all_events[idx..]);
        assert_eq!(group_len, 1, "expected 1-event group at index {idx}");
        assert_eq!(reconstructed.as_ref(), Some(expected_cmd));
    }

    // Build a complete, valid ReplaySnapshot from the in-memory events and final KernelState.
    let event_rows: Vec<StoredEventRow> = all_events
        .iter()
        .map(|env| StoredEventRow {
            seq: i64::try_from(env.seq).expect("seq fits i64"),
            event_id: env.event_id.clone(),
            idempotency_key: env.idempotency_key.clone(),
            timestamp_ms: i64::try_from(env.timestamp_ms).expect("ts fits i64"),
            event_type: event_kind_label(&env.payload).to_string(),
            payload_json: serde_json::to_string(&env.payload).expect("serialize payload"),
            envelope_json: serde_json::to_string(env).expect("serialize envelope"),
        })
        .collect();

    let budget_accounts: Vec<FullBudgetDbRow> = state
        .budgets
        .values()
        .map(|acct| FullBudgetDbRow {
            unit: acct.unit.clone(),
            is_real_currency: i64::from(acct.is_real_currency),
            initial: i64::try_from(acct.initial).expect("initial fits i64"),
            available: i64::try_from(acct.available).expect("available fits i64"),
            reserved: i64::try_from(acct.reserved).expect("reserved fits i64"),
            settled: i64::try_from(acct.settled).expect("settled fits i64"),
            unknown_pending_count: i64::try_from(acct.unknown_pending_count)
                .expect("unknown_pending_count fits i64"),
            unknown_held: i64::try_from(acct.unknown_held).expect("unknown_held fits i64"),
        })
        .collect();

    let budget_ledger: Vec<BudgetLedgerRow> = all_events
        .iter()
        .filter_map(|env| project_budget_ledger_row(env).expect("project ledger row"))
        .collect();
    assert_eq!(budget_ledger.len(), 2);

    let tasks: Vec<FullTaskDbRow> = state
        .tasks
        .values()
        .map(|task| FullTaskDbRow {
            task_id: task.task_id.clone(),
            title: task.title.clone(),
            phase: enum_label(&task.phase),
            execution_status: enum_label(&task.four_state.execution_status),
            verification_status: enum_label(&task.four_state.verification_status),
            merge_status: enum_label(&task.four_state.merge_status),
            delivery_status: enum_label(&task.four_state.delivery_status),
            attempt_count: i64::from(task.attempt_count),
            active_attempt_id: task.active_attempt_id.clone(),
            active_reservation_id: task.active_reservation_id.clone(),
            baseline_commit: task.baseline_commit.clone(),
            baseline_clean: task.baseline_clean.map(i64::from),
            merged_commit: task.merged_commit.clone(),
            post_merge_verified: task.post_merge_verified.map(i64::from),
            patch_path: task.patch_path.clone(),
            last_diagnostic: task.last_diagnostic.clone(),
            unknown_pending_reservations: i64::try_from(task.unknown_pending_reservations)
                .expect("unknown_pending_reservations fits i64"),
            created_at_ms: i64::try_from(task.created_at_ms).expect("created_at_ms fits i64"),
            updated_at_ms: i64::try_from(task.updated_at_ms).expect("updated_at_ms fits i64"),
        })
        .collect();

    let attempts: Vec<FullAttemptDbRow> = state
        .attempts
        .values()
        .map(|att| FullAttemptDbRow {
            attempt_id: att.attempt_id.clone(),
            task_id: att.task_id.clone(),
            attempt_number: i64::from(att.attempt_number),
            reservation_id: att.reservation_id.clone(),
            baseline_commit: att.baseline_commit.clone(),
            observed_baseline_commit: att.observed_baseline_commit.clone(),
            baseline_clean: att.baseline_clean.map(i64::from),
            merged_commit: att.merged_commit.clone(),
            patch_path: att.patch_path.clone(),
            execution_status: enum_label(&att.execution_status),
            verification_status: enum_label(&att.verification_status),
            verification_exit_code: att.verification_exit_code,
            verification_tests_run: i64::from(att.verification_tests_run),
            verification_tests_failed: i64::from(att.verification_tests_failed),
            merge_status: enum_label(&att.merge_status),
            post_merge_verification_status: enum_label(&att.post_merge_verification_status),
            post_merge_exit_code: att.post_merge_exit_code,
            post_merge_tests_run: i64::from(att.post_merge_tests_run),
            post_merge_tests_failed: i64::from(att.post_merge_tests_failed),
            delivery_status: enum_label(&att.delivery_status),
            diagnostic: att.diagnostic.clone(),
            started_at_ms: i64::try_from(att.started_at_ms).expect("started_at_ms fits i64"),
            updated_at_ms: i64::try_from(att.updated_at_ms).expect("updated_at_ms fits i64"),
        })
        .collect();

    let valid = ReplaySnapshot {
        run_id: run_id.to_string(),
        run_schema_version: SCHEMA_VERSION,
        run_last_seq: i64::try_from(state.last_seq).expect("last_seq fits i64"),
        event_rows,
        checkpoints: vec![state.create_checkpoint(1_060).expect("create checkpoint")],
        budget_accounts,
        budget_ledger,
        tasks,
        attempts,
        idempotency_keys,
        linked_dispatches: Vec::new(),
    };

    let report = verify_replay_snapshot(&valid).expect("verify valid snapshot");
    assert!(
        report.ok,
        "valid snapshot should verify cleanly, mismatches: {:?}",
        report.mismatches
    );
    assert!(report.states_match);
    assert!(report.db_tables_match);
    assert!(report.conservation_ok);
    assert_eq!(report.table_checks, all_true_table_checks());
    assert!(report.mismatches.is_empty());

    // Tamper budget_ledger[1].delta_available by +1 and verify detection.
    let mut tampered = valid.clone();
    tampered.budget_ledger[1].delta_available += 1;
    let tampered_report = verify_replay_snapshot(&tampered).expect("verify tampered snapshot");
    assert!(!tampered_report.ok);
    assert!(!tampered_report.table_checks.budget_ledger_match);
    assert!(!tampered_report.mismatches.is_empty());
}

#[test]
fn one_failure_two_restarts_and_repeated_settlement_wal_round_trip() {
    let tmp = TempDir::new().expect("create temp dir");
    let db = tmp.path().join("wal_round_trip.db");
    let run_id = "run_eline_r3_wal";

    // Open #1: initialize, fail attempt 1, settle partial budget, save checkpoint, WAL checkpoint.
    {
        let mut store = SqliteStore::open(&db).expect("open #1");
        store
            .execute_command(
                run_id,
                None,
                2_000,
                Command::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "units".to_string(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )
            .expect("initialize run");
        store
            .execute_command(
                run_id,
                None,
                2_010,
                Command::CreateTask {
                    task_id: "t1".to_string(),
                    title: "wal round-trip task".to_string(),
                },
            )
            .expect("create task");
        store
            .execute_command(
                run_id,
                None,
                2_020,
                Command::ReserveBudget {
                    reservation_id: "res-1".to_string(),
                    task_id: "t1".to_string(),
                    unit: "units".to_string(),
                    amount: 30,
                },
            )
            .expect("reserve res-1");
        store
            .execute_command(
                run_id,
                None,
                2_030,
                Command::DispatchAttempt {
                    task_id: "t1".to_string(),
                    attempt_id: "att-1".to_string(),
                    reservation_id: "res-1".to_string(),
                    baseline_commit: "base".to_string(),
                },
            )
            .expect("dispatch att-1");
        store
            .execute_command(
                run_id,
                None,
                2_040,
                Command::FinishExecution {
                    task_id: "t1".to_string(),
                    attempt_id: "att-1".to_string(),
                    status: ExecutionStatus::Failed,
                    summary: "first failure".to_string(),
                },
            )
            .expect("finish att-1 failed");
        let settle1 = store
            .execute_command(
                run_id,
                Some("settle-1"),
                2_050,
                Command::SettleBudget {
                    reservation_id: "res-1".to_string(),
                    actual_amount: 10,
                    note: Some("partial".to_string()),
                },
            )
            .expect("settle res-1");
        assert!(!settle1.replayed_idempotently);
        assert_eq!(settle1.result_seq, 6);
        assert_eq!(settle1.state.last_seq, 6);

        let cp = store
            .save_checkpoint(run_id, 2_060)
            .expect("save checkpoint");
        assert_eq!(cp.last_seq, 6);
        store.checkpoint_wal().expect("checkpoint wal #1");
    }

    // Open #2 (after Restart #1): repeat settlement, test idempotency conflict, start att-2 and
    // mark unknown without saving a new checkpoint so Restart #2 exercises checkpoint + tail replay.
    {
        let ledger_before = budget_ledger_count(&db, run_id);
        assert_eq!(ledger_before, 2);

        let mut store = SqliteStore::open(&db).expect("open #2");
        let repeat_settle = store
            .execute_command(
                run_id,
                Some("settle-1"),
                2_070,
                Command::SettleBudget {
                    reservation_id: "res-1".to_string(),
                    actual_amount: 10,
                    note: Some("partial".to_string()),
                },
            )
            .expect("idempotent repeat settle");
        assert!(repeat_settle.replayed_idempotently);
        assert_eq!(repeat_settle.result_seq, 6);
        assert_eq!(repeat_settle.state.last_seq, 6);
        assert!(repeat_settle.events.is_empty());
        assert_eq!(budget_ledger_count(&db, run_id), ledger_before);

        let conflict = store.execute_command(
            run_id,
            Some("settle-1"),
            2_080,
            Command::SettleBudget {
                reservation_id: "res-1".to_string(),
                actual_amount: 12,
                note: Some("partial".to_string()),
            },
        );
        assert!(matches!(
            conflict,
            Err(StoreError::IdempotencyConflict { run_id: rid, key })
                if rid == run_id && key == "settle-1"
        ));
        let events_after_conflict = store.load_events(run_id, 0).expect("load events");
        assert_eq!(events_after_conflict.last().map(|e| e.seq), Some(6));
        assert_eq!(budget_ledger_count(&db, run_id), ledger_before);

        store
            .execute_command(
                run_id,
                None,
                2_090,
                Command::ReserveBudget {
                    reservation_id: "res-2".to_string(),
                    task_id: "t1".to_string(),
                    unit: "units".to_string(),
                    amount: 30,
                },
            )
            .expect("reserve res-2");
        store
            .execute_command(
                run_id,
                None,
                2_100,
                Command::DispatchAttempt {
                    task_id: "t1".to_string(),
                    attempt_id: "att-2".to_string(),
                    reservation_id: "res-2".to_string(),
                    baseline_commit: "base".to_string(),
                },
            )
            .expect("dispatch att-2");
        let unk = store
            .execute_command(
                run_id,
                Some("unk-2"),
                2_110,
                Command::MarkBudgetUnknown {
                    reservation_id: "res-2".to_string(),
                    reason: "billing timeout".to_string(),
                },
            )
            .expect("mark res-2 unknown");
        assert!(!unk.replayed_idempotently);
        assert_eq!(unk.result_seq, 10);
        assert_eq!(unk.state.last_seq, 10);

        store.checkpoint_wal().expect("checkpoint wal #2");
    }

    // Open #3 (after Restart #2): reconcile unknown budget, repeat idempotently, then verify ro.
    {
        let mut store = SqliteStore::open(&db).expect("open #3 rw");
        let recon = store
            .execute_command(
                run_id,
                Some("recon-2"),
                2_120,
                Command::ReconcileBudgetUnknown {
                    reservation_id: "res-2".to_string(),
                    actual_amount: 18,
                    note: Some("confirmed".to_string()),
                },
            )
            .expect("reconcile res-2");
        assert!(!recon.replayed_idempotently);
        assert_eq!(recon.result_seq, 11);
        assert_eq!(recon.state.last_seq, 11);

        let recon_repeat = store
            .execute_command(
                run_id,
                Some("recon-2"),
                2_130,
                Command::ReconcileBudgetUnknown {
                    reservation_id: "res-2".to_string(),
                    actual_amount: 18,
                    note: Some("confirmed".to_string()),
                },
            )
            .expect("idempotent repeat reconcile");
        assert!(recon_repeat.replayed_idempotently);
        assert_eq!(recon_repeat.result_seq, 11);
        assert_eq!(recon_repeat.state.last_seq, 11);
        assert!(recon_repeat.events.is_empty());

        store.checkpoint_wal().expect("checkpoint wal #3");
    }

    let ro = SqliteStore::open_read_only(&db).expect("open #3 ro");
    let report = ro.replay_verify(run_id).expect("read-only replay_verify");
    assert!(
        report.ok,
        "replay_verify failed with mismatches: {:?}",
        report.mismatches
    );
    assert!(report.states_match);
    assert!(report.db_tables_match);
    assert!(report.conservation_ok);
    assert_eq!(report.table_checks, all_true_table_checks());
    assert!(report.mismatches.is_empty());
    assert_eq!(report.checkpoint_seq, Some(6));
    assert!(report.tail_event_count > 0);
    assert_eq!(report.tail_event_count, 5);
    assert_eq!(report.event_count, 11);
    assert_eq!(report.final_seq, 11);

    assert_eq!(report.budgets.len(), 1);
    let budget = &report.budgets[0];
    assert_eq!(budget.unit, "units");
    assert!(!budget.is_real_currency);
    assert_eq!(budget.initial, 100);
    assert_eq!(budget.available, 72);
    assert_eq!(budget.reserved, 0);
    assert_eq!(budget.settled, 28);
    assert_eq!(budget.unknown_held, 0);
    assert_eq!(budget.unknown_pending_count, 0);

    assert_eq!(report.tasks.len(), 1);
    let task = &report.tasks[0];
    assert_eq!(task.task_id, "t1");
    assert_eq!(task.phase, "failed");
    assert_eq!(task.execution_status, "failed");
    assert_eq!(task.verification_status, "not_run");
    assert_eq!(task.merge_status, "not_applicable");
    assert_eq!(task.delivery_status, "failed");
    assert_eq!(task.attempt_count, 2);

    let events = ro.load_events(run_id, 0).expect("load full event stream");
    let observed_order: Vec<(u64, &'static str)> = events
        .iter()
        .map(|ev| (ev.seq, event_kind_label(&ev.payload)))
        .collect();
    assert_eq!(
        observed_order,
        vec![
            (1, "run_initialized"),
            (2, "task_created"),
            (3, "budget_reserved"),
            (4, "attempt_dispatched"),
            (5, "execution_finished"),
            (6, "budget_settled"),
            (7, "budget_reserved"),
            (8, "attempt_dispatched"),
            (9, "execution_finished"),
            (10, "budget_marked_unknown"),
            (11, "budget_unknown_reconciled"),
        ]
    );
}
