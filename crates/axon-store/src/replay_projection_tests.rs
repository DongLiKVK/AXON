use super::*;
use crate::pool_ledger::StageTimings;
use axon_core::{BudgetUnitSpec, ExecutionStatus};

fn make_envelope(
    seq: u64,
    idempotency_key: Option<&str>,
    timestamp_ms: u64,
    payload: EventPayload,
) -> EventEnvelope {
    EventEnvelope {
        run_id: "run-test".into(),
        seq,
        event_id: format!("run-test-ev-{seq}"),
        idempotency_key: idempotency_key.map(ToOwned::to_owned),
        timestamp_ms,
        payload,
    }
}

fn build_event_and_budget_rows(
    state: &KernelState,
    all_events: &[EventEnvelope],
) -> (
    Vec<StoredEventRow>,
    Vec<FullBudgetDbRow>,
    Vec<BudgetLedgerRow>,
) {
    let event_rows = all_events
        .iter()
        .map(|ev| StoredEventRow {
            seq: ev.seq as i64,
            event_id: ev.event_id.clone(),
            idempotency_key: ev.idempotency_key.clone(),
            timestamp_ms: ev.timestamp_ms as i64,
            event_type: event_kind_label(&ev.payload).to_string(),
            payload_json: serde_json::to_string(&ev.payload).expect("payload json"),
            envelope_json: serde_json::to_string(ev).expect("envelope json"),
        })
        .collect();

    let budget_accounts = state
        .budgets
        .values()
        .map(|b| FullBudgetDbRow {
            unit: b.unit.clone(),
            is_real_currency: i64::from(b.is_real_currency),
            initial: b.initial as i64,
            available: b.available as i64,
            reserved: b.reserved as i64,
            settled: b.settled as i64,
            unknown_pending_count: b.unknown_pending_count as i64,
            unknown_held: b.unknown_held as i64,
        })
        .collect();

    let mut budget_ledger = Vec::new();
    for ev in all_events {
        if let Some(row) = project_budget_ledger_row(ev).expect("project ledger") {
            budget_ledger.push(row);
        }
    }

    (event_rows, budget_accounts, budget_ledger)
}

fn build_task_db_rows(state: &KernelState) -> Vec<FullTaskDbRow> {
    state
        .tasks
        .values()
        .map(|t| FullTaskDbRow {
            task_id: t.task_id.clone(),
            title: t.title.clone(),
            phase: enum_label(&t.phase).expect("phase"),
            execution_status: enum_label(&t.four_state.execution_status).expect("exec"),
            verification_status: enum_label(&t.four_state.verification_status).expect("ver"),
            merge_status: enum_label(&t.four_state.merge_status).expect("merge"),
            delivery_status: enum_label(&t.four_state.delivery_status).expect("deliv"),
            attempt_count: i64::from(t.attempt_count),
            active_attempt_id: t.active_attempt_id.clone(),
            active_reservation_id: t.active_reservation_id.clone(),
            baseline_commit: t.baseline_commit.clone(),
            baseline_clean: t.baseline_clean.map(i64::from),
            merged_commit: t.merged_commit.clone(),
            post_merge_verified: t.post_merge_verified.map(i64::from),
            patch_path: t.patch_path.clone(),
            last_diagnostic: t.last_diagnostic.clone(),
            unknown_pending_reservations: t.unknown_pending_reservations as i64,
            created_at_ms: t.created_at_ms as i64,
            updated_at_ms: t.updated_at_ms as i64,
        })
        .collect()
}

fn build_attempt_db_rows(state: &KernelState) -> Vec<FullAttemptDbRow> {
    state
        .attempts
        .values()
        .map(|a| FullAttemptDbRow {
            attempt_id: a.attempt_id.clone(),
            task_id: a.task_id.clone(),
            attempt_number: i64::from(a.attempt_number),
            reservation_id: a.reservation_id.clone(),
            baseline_commit: a.baseline_commit.clone(),
            observed_baseline_commit: a.observed_baseline_commit.clone(),
            baseline_clean: a.baseline_clean.map(i64::from),
            merged_commit: a.merged_commit.clone(),
            patch_path: a.patch_path.clone(),
            execution_status: enum_label(&a.execution_status).expect("exec"),
            verification_status: enum_label(&a.verification_status).expect("ver"),
            verification_exit_code: a.verification_exit_code,
            verification_tests_run: i64::from(a.verification_tests_run),
            verification_tests_failed: i64::from(a.verification_tests_failed),
            merge_status: enum_label(&a.merge_status).expect("merge"),
            post_merge_verification_status: enum_label(&a.post_merge_verification_status)
                .expect("pm_ver"),
            post_merge_exit_code: a.post_merge_exit_code,
            post_merge_tests_run: i64::from(a.post_merge_tests_run),
            post_merge_tests_failed: i64::from(a.post_merge_tests_failed),
            delivery_status: enum_label(&a.delivery_status).expect("deliv"),
            diagnostic: a.diagnostic.clone(),
            started_at_ms: a.started_at_ms as i64,
            updated_at_ms: a.updated_at_ms as i64,
        })
        .collect()
}

fn build_snapshot_from_commands(
    run_id: &str,
    commands: Vec<(Option<&str>, u64, Command)>,
    checkpoint_after_indices: &[usize],
) -> (KernelState, ReplaySnapshot) {
    let mut state = KernelState::new_empty();
    let mut all_events = Vec::new();
    let mut checkpoints = Vec::new();
    let mut idempotency_keys = Vec::new();
    let event_prefix = format!("{run_id}-ev");

    for (idx, (key, ts, cmd)) in commands.into_iter().enumerate() {
        let req_json = serde_json::to_string(&cmd).expect("serialize command");
        let fp = sha256_hex(req_json.as_bytes());
        let out = state
            .transition(cmd, run_id, &event_prefix, key.map(ToOwned::to_owned), ts)
            .expect("command transition");
        if let Some(k) = key {
            idempotency_keys.push(StoredIdempotencyRow {
                idempotency_key: k.to_string(),
                request_fingerprint: fp,
                request_json: Some(req_json),
                result_seq: out.state.last_seq as i64,
                created_at_ms: ts as i64,
            });
        }
        all_events.extend(out.events);
        state = out.state;
        if checkpoint_after_indices.contains(&idx) {
            checkpoints.push(state.create_checkpoint(ts).expect("create checkpoint"));
        }
    }

    let (event_rows, budget_accounts, budget_ledger) =
        build_event_and_budget_rows(&state, &all_events);
    let tasks = build_task_db_rows(&state);
    let attempts = build_attempt_db_rows(&state);
    idempotency_keys.sort_by(|a, b| a.idempotency_key.cmp(&b.idempotency_key));

    let snapshot = ReplaySnapshot {
        run_id: run_id.to_string(),
        run_schema_version: SCHEMA_VERSION,
        run_last_seq: state.last_seq as i64,
        event_rows,
        checkpoints,
        budget_accounts,
        budget_ledger,
        tasks,
        attempts,
        idempotency_keys,
        linked_dispatches: Vec::new(),
    };
    (state, snapshot)
}

fn sample_dispatch_row(
    request_id: &str,
    task_id: Option<&str>,
    attempt_id: Option<&str>,
    reservation_id: Option<&str>,
    cost_known: bool,
    routing_snapshot_sha256: Option<&str>,
) -> StoredDispatchRow {
    StoredDispatchRow {
        request_id: request_id.into(),
        backend_kind: "openai_compat".into(),
        slot_id: "slot-1".into(),
        family: "test".into(),
        model: "test-model".into(),
        cost_tier: "free_pool".into(),
        status: "ok".into(),
        prompt_tokens: Some(10),
        completion_tokens: Some(5),
        total_tokens: Some(15),
        cost_known,
        cost_unit: Some("tokens".into()),
        cost_amount: if cost_known { Some(15) } else { None },
        latency_ms: 42,
        error_code: None,
        created_at_ms: 1000,
        finished_at_ms: Some(1042),
        run_id: Some("run-1".into()),
        logical_task_id: None,
        task_id: task_id.map(ToOwned::to_owned),
        attempt_id: attempt_id.map(ToOwned::to_owned),
        reservation_id: reservation_id.map(ToOwned::to_owned),
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        timings: StageTimings::default(),
        prefix_hash: None,
        prefix_bytes: 0,
        redaction_hits: 0,
        redaction_categories: None,
        routing_reason: None,
        routing_snapshot_sha256: routing_snapshot_sha256.map(ToOwned::to_owned),
        cached_prompt_tokens: None,
        finish_reason: Some("stop".into()),
        verification_outcome: "unverified".into(),
        failure_signature: None,
        tests_run: None,
        baseline_tests_run: None,
        task_profile_key: None,
    }
}

fn sample_happy_snapshot() -> (&'static str, ReplaySnapshot) {
    let snap_sha = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let snap_prefix = &snap_sha[..16];

    let commands = vec![
        (
            Some("k-init"),
            1000,
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "tokens".into(),
                    is_real_currency: false,
                    initial: 1000,
                }],
            },
        ),
        (
            Some("k-create"),
            1010,
            Command::CreateTask {
                task_id: "t1".into(),
                title: format!("task one snap={snap_prefix}"),
            },
        ),
        (
            Some("k-reserve"),
            1020,
            Command::ReserveBudget {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "tokens".into(),
                amount: 300,
            },
        ),
        (
            Some("k-dispatch"),
            1030,
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                reservation_id: "res-1".into(),
                baseline_commit: "deadbeef".into(),
            },
        ),
        (
            Some("k-finish"),
            1040,
            Command::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                status: ExecutionStatus::Succeeded,
                summary: format!("done snap={snap_prefix}"),
            },
        ),
        (
            Some("k-settle"),
            1050,
            Command::SettleBudget {
                reservation_id: "res-1".into(),
                actual_amount: 0,
                note: Some(format!("settled snap={snap_prefix}")),
            },
        ),
    ];

    let (_state, base_snapshot) = build_snapshot_from_commands("run-1", commands, &[2, 4]);
    (snap_sha, base_snapshot)
}

#[test]
fn project_budget_ledger_row_covers_reserve_and_settle_variants() {
    let reserve = make_envelope(
        1,
        Some("k1"),
        100,
        EventPayload::BudgetReserved {
            reservation_id: "res-1".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            amount: 500,
        },
    );
    let row = project_budget_ledger_row(&reserve)
        .expect("reserve")
        .expect("some");
    assert_eq!(row.entry_kind, "reserve");
    assert_eq!(row.delta_available, -500);
    assert_eq!(row.delta_reserved, 500);
    assert_eq!(row.delta_settled, 0);
    assert_eq!(row.amount, 500);
    assert_eq!(row.note, None);

    // Settle with refund (actual < reserved)
    let settle_refund = make_envelope(
        2,
        Some("k2"),
        200,
        EventPayload::BudgetSettled {
            reservation_id: "res-1".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            reserved_amount: 500,
            actual_amount: 320,
            note: Some("refund".into()),
        },
    );
    let row = project_budget_ledger_row(&settle_refund)
        .expect("settle refund")
        .expect("some");
    assert_eq!(row.entry_kind, "settle");
    assert_eq!(row.delta_available, 180);
    assert_eq!(row.delta_reserved, -500);
    assert_eq!(row.delta_settled, 320);
    assert_eq!(row.amount, 320);
    assert_eq!(row.note.as_deref(), Some("refund"));

    // Settle with overrun (actual > reserved)
    let settle_overrun = make_envelope(
        3,
        Some("k3"),
        300,
        EventPayload::BudgetSettled {
            reservation_id: "res-2".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            reserved_amount: 500,
            actual_amount: 650,
            note: Some("overrun".into()),
        },
    );
    let row = project_budget_ledger_row(&settle_overrun)
        .expect("settle overrun")
        .expect("some");
    assert_eq!(row.entry_kind, "settle");
    assert_eq!(row.delta_available, -150);
    assert_eq!(row.delta_reserved, -500);
    assert_eq!(row.delta_settled, 650);
    assert_eq!(row.amount, 650);
}

#[test]
fn project_budget_ledger_row_covers_unknown_release_and_non_budget() {
    // Mark unknown
    let mark_unknown = make_envelope(
        4,
        Some("k4"),
        400,
        EventPayload::BudgetMarkedUnknown {
            reservation_id: "res-3".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            held_amount: 400,
            reason: "timeout".into(),
        },
    );
    let row = project_budget_ledger_row(&mark_unknown)
        .expect("mark unknown")
        .expect("some");
    assert_eq!(row.entry_kind, "mark_unknown");
    assert_eq!(row.delta_available, 0);
    assert_eq!(row.delta_reserved, 0);
    assert_eq!(row.delta_settled, 0);
    assert_eq!(row.amount, 400);
    assert_eq!(row.note.as_deref(), Some("timeout"));

    // Reconcile unknown
    let reconcile = make_envelope(
        5,
        Some("k5"),
        500,
        EventPayload::BudgetUnknownReconciled {
            reservation_id: "res-3".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            held_amount: 400,
            actual_amount: 125,
            note: Some("billing csv".into()),
        },
    );
    let row = project_budget_ledger_row(&reconcile)
        .expect("reconcile")
        .expect("some");
    assert_eq!(row.entry_kind, "reconcile_unknown");
    assert_eq!(row.delta_available, 275);
    assert_eq!(row.delta_reserved, -400);
    assert_eq!(row.delta_settled, 125);
    assert_eq!(row.amount, 125);
    assert_eq!(row.note.as_deref(), Some("billing csv"));

    // Release
    let release = make_envelope(
        6,
        Some("k6"),
        600,
        EventPayload::BudgetReleased {
            reservation_id: "res-4".into(),
            task_id: "t1".into(),
            unit: "tokens".into(),
            released_amount: 250,
            reason: "cancelled".into(),
        },
    );
    let row = project_budget_ledger_row(&release)
        .expect("release")
        .expect("some");
    assert_eq!(row.entry_kind, "release");
    assert_eq!(row.delta_available, 250);
    assert_eq!(row.delta_reserved, -250);
    assert_eq!(row.delta_settled, 0);
    assert_eq!(row.amount, 250);
    assert_eq!(row.note.as_deref(), Some("cancelled"));

    // Non-budget event
    let non_budget = make_envelope(
        7,
        Some("k7"),
        700,
        EventPayload::TaskCreated {
            task_id: "t1".into(),
            title: "demo".into(),
        },
    );
    assert!(
        project_budget_ledger_row(&non_budget)
            .expect("non-budget")
            .is_none()
    );
}

#[test]
fn reconstruct_command_group_empty_single_and_cancel_running() {
    // Empty slice
    assert_eq!(reconstruct_command_group(&[]), (0, None));

    // Single-event command
    let create_ev = [make_envelope(
        1,
        Some("k-create"),
        10,
        EventPayload::TaskCreated {
            task_id: "t1".into(),
            title: "hello".into(),
        },
    )];
    assert_eq!(
        reconstruct_command_group(&create_ev),
        (
            1,
            Some(Command::CreateTask {
                task_id: "t1".into(),
                title: "hello".into(),
            })
        )
    );

    // 1. CancelTask while running: [ExecutionFinished(Cancelled), TaskCancelled, BudgetMarkedUnknown]
    let cancel_running = [
        make_envelope(
            10,
            Some("k-cancel-run"),
            100,
            EventPayload::ExecutionFinished {
                task_id: "t1".into(),
                attempt_id: "att-1".into(),
                status: ExecutionStatus::Cancelled,
                summary: "task cancelled while running: user stop".into(),
            },
        ),
        make_envelope(
            11,
            None,
            100,
            EventPayload::TaskCancelled {
                task_id: "t1".into(),
                reason: "user stop".into(),
            },
        ),
        make_envelope(
            12,
            None,
            100,
            EventPayload::BudgetMarkedUnknown {
                reservation_id: "res-1".into(),
                task_id: "t1".into(),
                unit: "tokens".into(),
                held_amount: 100,
                reason: "cancelled".into(),
            },
        ),
    ];
    assert_eq!(
        reconstruct_command_group(&cancel_running),
        (
            3,
            Some(Command::CancelTask {
                task_id: "t1".into(),
                reason: "user stop".into(),
            })
        )
    );
}

#[test]
fn reconstruct_command_group_cancel_pre_post_and_mark_unknown() {
    // 2. CancelTask pre-dispatch: [BudgetReleased, TaskCancelled]
    let cancel_pre = [
        make_envelope(
            20,
            Some("k-cancel-pre"),
            200,
            EventPayload::BudgetReleased {
                reservation_id: "res-2".into(),
                task_id: "t2".into(),
                unit: "tokens".into(),
                released_amount: 100,
                reason: "task cancelled before dispatch: skipped".into(),
            },
        ),
        make_envelope(
            21,
            None,
            200,
            EventPayload::TaskCancelled {
                task_id: "t2".into(),
                reason: "skipped".into(),
            },
        ),
    ];
    assert_eq!(
        reconstruct_command_group(&cancel_pre),
        (
            2,
            Some(Command::CancelTask {
                task_id: "t2".into(),
                reason: "skipped".into(),
            })
        )
    );

    // 3. CancelTask post-dispatch without running attempt: [TaskCancelled, BudgetMarkedUnknown]
    let cancel_post = [
        make_envelope(
            30,
            Some("k-cancel-post"),
            300,
            EventPayload::TaskCancelled {
                task_id: "t3".into(),
                reason: "abort".into(),
            },
        ),
        make_envelope(
            31,
            None,
            300,
            EventPayload::BudgetMarkedUnknown {
                reservation_id: "res-3".into(),
                task_id: "t3".into(),
                unit: "tokens".into(),
                held_amount: 100,
                reason: "task cancelled after dispatch before cost confirmation: abort".into(),
            },
        ),
    ];
    assert_eq!(
        reconstruct_command_group(&cancel_post),
        (
            2,
            Some(Command::CancelTask {
                task_id: "t3".into(),
                reason: "abort".into(),
            })
        )
    );

    // 4. MarkBudgetUnknown while running: [ExecutionFinished(Failed), BudgetMarkedUnknown]
    let mark_unknown_running = [
        make_envelope(
            40,
            Some("k-mark-unk"),
            400,
            EventPayload::ExecutionFinished {
                task_id: "t4".into(),
                attempt_id: "att-4".into(),
                status: ExecutionStatus::Failed,
                summary: "execution stopped with unknown cost: socket dropped".into(),
            },
        ),
        make_envelope(
            41,
            None,
            400,
            EventPayload::BudgetMarkedUnknown {
                reservation_id: "res-4".into(),
                task_id: "t4".into(),
                unit: "tokens".into(),
                held_amount: 200,
                reason: "socket dropped".into(),
            },
        ),
    ];
    assert_eq!(
        reconstruct_command_group(&mark_unknown_running),
        (
            2,
            Some(Command::MarkBudgetUnknown {
                reservation_id: "res-4".into(),
                reason: "socket dropped".into(),
            })
        )
    );
}

#[test]
fn verify_replay_snapshot_happy_path() {
    let (snap_sha, mut happy) = sample_happy_snapshot();
    happy.linked_dispatches.push(sample_dispatch_row(
        "req-1",
        Some("t1"),
        Some("att-1"),
        Some("res-1"),
        true,
        Some(snap_sha),
    ));
    let report = verify_replay_snapshot(&happy).expect("happy verify");
    assert!(report.ok, "mismatches: {:?}", report.mismatches);
    assert!(report.states_match);
    assert!(report.db_tables_match);
    assert!(report.conservation_ok);
    assert_eq!(report.checkpoint_seq, Some(5));
    assert_eq!(report.tail_event_count, 1);
    assert_eq!(report.budgets.len(), 1);
    assert_eq!(report.tasks.len(), 1);
}

#[test]
fn verify_replay_snapshot_detects_ledger_budget_and_checkpoint_tamper() {
    let (_snap_sha, base_snapshot) = sample_happy_snapshot();

    // 1. Ledger delta tamper
    let mut tampered = base_snapshot.clone();
    tampered.budget_ledger[0].delta_available -= 1;
    let report = verify_replay_snapshot(&tampered).expect("ledger tamper");
    assert!(!report.ok);
    assert!(!report.table_checks.budget_ledger_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("budget_ledger row mismatch"))
    );
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("budget_ledger delta sum mismatch"))
    );

    // 2. Negative i64 tamper on budget_accounts
    let mut tampered = base_snapshot.clone();
    tampered.budget_accounts[0].available = -5;
    let report = verify_replay_snapshot(&tampered).expect("negative i64 tamper");
    assert!(!report.ok);
    assert!(!report.table_checks.budget_accounts_match);
    assert_eq!(report.budgets[0].available, 0);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("budget_accounts mismatch for unit `tokens`"))
    );

    // 3. Checkpoint prefix divergence
    let mut tampered = base_snapshot;
    // Replace first checkpoint (seq=3) with state from second checkpoint (seq=5) but keep last_seq=3
    let mut diverged_state =
        KernelState::restore_checkpoint(&tampered.checkpoints[1]).expect("restore cp1");
    diverged_state.last_seq = tampered.checkpoints[0].last_seq;
    tampered.checkpoints[0] = diverged_state
        .create_checkpoint(1020)
        .expect("create diverged cp");
    let report = verify_replay_snapshot(&tampered).expect("cp divergence");
    assert!(!report.ok);
    assert!(!report.table_checks.checkpoints_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("does not match event prefix replay"))
    );
}

#[test]
fn verify_replay_snapshot_detects_idempotency_and_dispatch_tamper() {
    let (snap_sha, base_snapshot) = sample_happy_snapshot();

    // 4a. Missing idempotency key
    let mut tampered = base_snapshot.clone();
    tampered.idempotency_keys.pop();
    let report = verify_replay_snapshot(&tampered).expect("missing idemp key");
    assert!(!report.ok);
    assert!(!report.table_checks.idempotency_keys_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("idempotency_keys missing expected key"))
    );

    // 4b. Corrupted idempotency key request_json
    let mut tampered = base_snapshot.clone();
    tampered.idempotency_keys[0].request_json = Some("{not valid json".into());
    let report = verify_replay_snapshot(&tampered).expect("corrupt idemp key");
    assert!(!report.ok);
    assert!(!report.table_checks.idempotency_keys_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("idempotency_keys.request_json parse error"))
    );

    // 5. Unknown-cost zero-settle guard
    let mut tampered = base_snapshot.clone();
    tampered.linked_dispatches.push(sample_dispatch_row(
        "req-unk",
        Some("t1"),
        Some("att-1"),
        Some("res-1"),
        false,
        Some(snap_sha),
    ));
    let report = verify_replay_snapshot(&tampered).expect("unknown-cost zero-settle");
    assert!(!report.ok);
    assert!(!report.db_tables_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("settled to 0 without explicit reconciliation"))
    );

    // 6. Missing routing_snapshot_sha256 prefix in events stream
    let mut tampered = base_snapshot;
    tampered.linked_dispatches.push(sample_dispatch_row(
        "req-snap",
        Some("t1"),
        Some("att-1"),
        Some("res-1"),
        true,
        Some("ffffffffffffffff000000000000000000000000000000000000000000000000"),
    ));
    let report = verify_replay_snapshot(&tampered).expect("missing snap prefix");
    assert!(!report.ok);
    assert!(!report.db_tables_match);
    assert!(
        report
            .mismatches
            .iter()
            .any(|m| m.contains("routing_snapshot_sha256 prefix `ffffffffffffffff` missing"))
    );
}
