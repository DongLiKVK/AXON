//! Pure, zero-SQLite replay verification and ledger projection logic.
//!
//! All functions in this module operate strictly on in-memory snapshot structs
//! extracted from SQLite (or constructed directly in unit tests) without any
//! `rusqlite` dependency.

use std::collections::BTreeMap;

use axon_core::{
    CheckpointData, Command, EventEnvelope, EventPayload, KernelState, SCHEMA_VERSION,
    replay_events, sha256_hex,
};
use serde::Serialize;

use crate::error::StoreError;
use crate::pool_ledger::StoredDispatchRow;
use crate::store::{ReplayTableChecks, ReplayVerification, StoredBudgetRow, StoredTaskRow};

/// Projected or stored row in the `budget_ledger` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetLedgerRow {
    pub seq: i64,
    pub unit: String,
    pub reservation_id: String,
    pub task_id: String,
    pub entry_kind: String,
    pub delta_available: i64,
    pub delta_reserved: i64,
    pub delta_settled: i64,
    pub amount: i64,
    pub note: Option<String>,
    pub created_at_ms: i64,
}

/// Raw row read from the `events` table for replay verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEventRow {
    pub seq: i64,
    pub event_id: String,
    pub idempotency_key: Option<String>,
    pub timestamp_ms: i64,
    pub event_type: String,
    pub payload_json: String,
    pub envelope_json: String,
}

/// Raw row read from the `budget_accounts` table for replay verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullBudgetDbRow {
    pub unit: String,
    pub is_real_currency: i64,
    pub initial: i64,
    pub available: i64,
    pub reserved: i64,
    pub settled: i64,
    pub unknown_pending_count: i64,
    pub unknown_held: i64,
}

/// Raw row read from the `tasks` table for replay verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullTaskDbRow {
    pub task_id: String,
    pub title: String,
    pub phase: String,
    pub execution_status: String,
    pub verification_status: String,
    pub merge_status: String,
    pub delivery_status: String,
    pub attempt_count: i64,
    pub active_attempt_id: Option<String>,
    pub active_reservation_id: Option<String>,
    pub baseline_commit: Option<String>,
    pub baseline_clean: Option<i64>,
    pub merged_commit: Option<String>,
    pub post_merge_verified: Option<i64>,
    pub patch_path: Option<String>,
    pub last_diagnostic: Option<String>,
    pub unknown_pending_reservations: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Raw row read from the `attempts` table for replay verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullAttemptDbRow {
    pub attempt_id: String,
    pub task_id: String,
    pub attempt_number: i64,
    pub reservation_id: String,
    pub baseline_commit: String,
    pub observed_baseline_commit: Option<String>,
    pub baseline_clean: Option<i64>,
    pub merged_commit: Option<String>,
    pub patch_path: Option<String>,
    pub execution_status: String,
    pub verification_status: String,
    pub verification_exit_code: Option<i32>,
    pub verification_tests_run: i64,
    pub verification_tests_failed: i64,
    pub merge_status: String,
    pub post_merge_verification_status: String,
    pub post_merge_exit_code: Option<i32>,
    pub post_merge_tests_run: i64,
    pub post_merge_tests_failed: i64,
    pub delivery_status: String,
    pub diagnostic: Option<String>,
    pub started_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Raw row read from the `idempotency_keys` table for replay verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIdempotencyRow {
    pub idempotency_key: String,
    pub request_fingerprint: String,
    pub request_json: Option<String>,
    pub result_seq: i64,
    pub created_at_ms: i64,
}

/// Complete read-only snapshot of all run tables needed for pure replay verification.
#[derive(Debug, Clone)]
pub struct ReplaySnapshot {
    pub run_id: String,
    pub run_schema_version: u32,
    pub run_last_seq: i64,
    pub event_rows: Vec<StoredEventRow>,
    pub checkpoints: Vec<CheckpointData>,
    pub budget_accounts: Vec<FullBudgetDbRow>,
    pub budget_ledger: Vec<BudgetLedgerRow>,
    pub tasks: Vec<FullTaskDbRow>,
    pub attempts: Vec<FullAttemptDbRow>,
    pub idempotency_keys: Vec<StoredIdempotencyRow>,
    pub linked_dispatches: Vec<StoredDispatchRow>,
}

struct ExpectedIdempotencyEntry {
    first_seq: u64,
    expected_result_seq: u64,
    event_ts: u64,
    expected_fp: Option<String>,
    pre_state: KernelState,
    group_events: Vec<EventEnvelope>,
}

/// Convert a `u64` into signed SQLite `i64`, rejecting values exceeding `i64::MAX`.
pub(crate) fn to_i64(context: &str, value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::AmountOutOfRange {
        context: context.to_string(),
        value,
    })
}

/// Serialize a string-backed enum into its canonical JSON string label.
pub(crate) fn enum_label<T: Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_value(value)
        .map_err(|e| StoreError::Serialization(e.to_string()))?
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| StoreError::Serialization("expected string enum label".into()))
}

/// Return the canonical `events.event_type` label for an [`EventPayload`].
pub fn event_kind_label(payload: &EventPayload) -> &'static str {
    match payload {
        EventPayload::RunInitialized { .. } => "run_initialized",
        EventPayload::TaskCreated { .. } => "task_created",
        EventPayload::BudgetReserved { .. } => "budget_reserved",
        EventPayload::AttemptDispatched { .. } => "attempt_dispatched",
        EventPayload::ExecutionFinished { .. } => "execution_finished",
        EventPayload::VerificationRecorded { .. } => "verification_recorded",
        EventPayload::BaselineChecked { .. } => "baseline_checked",
        EventPayload::MergeRecorded { .. } => "merge_recorded",
        EventPayload::PostMergeVerificationRecorded { .. } => "post_merge_verification_recorded",
        EventPayload::DeliveryRecorded { .. } => "delivery_recorded",
        EventPayload::BudgetSettled { .. } => "budget_settled",
        EventPayload::BudgetMarkedUnknown { .. } => "budget_marked_unknown",
        EventPayload::BudgetUnknownReconciled { .. } => "budget_unknown_reconciled",
        EventPayload::BudgetReleased { .. } => "budget_released",
        EventPayload::TaskCancelled { .. } => "task_cancelled",
    }
}

/// Project an [`EventEnvelope`] into its expected [`BudgetLedgerRow`], if it affects the budget ledger.
pub fn project_budget_ledger_row(
    env: &EventEnvelope,
) -> Result<Option<BudgetLedgerRow>, StoreError> {
    let seq = to_i64("seq", env.seq)?;
    let ts = to_i64("timestamp_ms", env.timestamp_ms)?;
    let row = match &env.payload {
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => {
            let amt = to_i64("reserve_amount", *amount)?;
            Some(BudgetLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "reserve".into(),
                delta_available: -amt,
                delta_reserved: amt,
                delta_settled: 0,
                amount: amt,
                note: None,
                created_at_ms: ts,
            })
        }
        EventPayload::BudgetSettled {
            reservation_id,
            task_id,
            unit,
            reserved_amount,
            actual_amount,
            note,
        }
        | EventPayload::BudgetUnknownReconciled {
            reservation_id,
            task_id,
            unit,
            held_amount: reserved_amount,
            actual_amount,
            note,
        } => {
            let held = to_i64("reserved_amount", *reserved_amount)?;
            let actual = to_i64("actual_amount", *actual_amount)?;
            let entry_kind = if matches!(env.payload, EventPayload::BudgetSettled { .. }) {
                "settle"
            } else {
                "reconcile_unknown"
            };
            Some(BudgetLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: entry_kind.into(),
                delta_available: held - actual,
                delta_reserved: -held,
                delta_settled: actual,
                amount: actual,
                note: note.clone(),
                created_at_ms: ts,
            })
        }
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            task_id,
            unit,
            held_amount,
            reason,
        } => {
            let held = to_i64("held_amount", *held_amount)?;
            Some(BudgetLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "mark_unknown".into(),
                delta_available: 0,
                delta_reserved: 0,
                delta_settled: 0,
                amount: held,
                note: Some(reason.clone()),
                created_at_ms: ts,
            })
        }
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            unit,
            released_amount,
            reason,
        } => {
            let rel = to_i64("released_amount", *released_amount)?;
            Some(BudgetLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "release".into(),
                delta_available: rel,
                delta_reserved: -rel,
                delta_settled: 0,
                amount: rel,
                note: Some(reason.clone()),
                created_at_ms: ts,
            })
        }
        _ => None,
    };
    Ok(row)
}

/// Bijectively reconstruct the originating [`Command`] and event-group length from a slice
/// starting at the first event emitted by that command (where `idempotency_key` is attached).
pub fn reconstruct_command_group(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let Some(first) = slice.first() else {
        return (0, None);
    };
    let next_is_unkeyed =
        |idx: usize| -> bool { slice.get(idx).is_some_and(|e| e.idempotency_key.is_none()) };
    match &first.payload {
        EventPayload::RunInitialized { budgets } => (
            1,
            Some(Command::InitializeRun {
                budgets: budgets.clone(),
            }),
        ),
        EventPayload::TaskCreated { task_id, title } => (
            1,
            Some(Command::CreateTask {
                task_id: task_id.clone(),
                title: title.clone(),
            }),
        ),
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => (
            1,
            Some(Command::ReserveBudget {
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                unit: unit.clone(),
                amount: *amount,
            }),
        ),
        EventPayload::AttemptDispatched {
            task_id,
            attempt_id,
            reservation_id,
            attempt_number: _,
            baseline_commit,
        } => (
            1,
            Some(Command::DispatchAttempt {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                reservation_id: reservation_id.clone(),
                baseline_commit: baseline_commit.clone(),
            }),
        ),
        EventPayload::ExecutionFinished {
            task_id,
            attempt_id,
            status,
            summary,
        } => {
            // Check multi-event CancelTask: [ExecutionFinished(Cancelled), TaskCancelled, BudgetMarkedUnknown]
            if *status == axon_core::ExecutionStatus::Cancelled
                && next_is_unkeyed(1)
                && next_is_unkeyed(2)
                && let EventPayload::TaskCancelled {
                    task_id: ct_tid,
                    reason,
                } = &slice[1].payload
                && ct_tid == task_id
                && matches!(slice[2].payload, EventPayload::BudgetMarkedUnknown { .. })
                && summary == &format!("task cancelled while running: {reason}")
            {
                return (
                    3,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            // Check multi-event MarkBudgetUnknown: [ExecutionFinished(Failed), BudgetMarkedUnknown]
            if *status == axon_core::ExecutionStatus::Failed
                && next_is_unkeyed(1)
                && let EventPayload::BudgetMarkedUnknown {
                    reservation_id,
                    task_id: bu_tid,
                    reason,
                    ..
                } = &slice[1].payload
                && bu_tid == task_id
                && summary == &format!("execution stopped with unknown cost: {reason}")
            {
                return (
                    2,
                    Some(Command::MarkBudgetUnknown {
                        reservation_id: reservation_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::FinishExecution {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    status: *status,
                    summary: summary.clone(),
                }),
            )
        }
        EventPayload::VerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => (
            1,
            Some(Command::RecordVerification {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                exit_code: *exit_code,
                tests_run: *tests_run,
                tests_failed: *tests_failed,
                summary: summary.clone(),
            }),
        ),
        EventPayload::BaselineChecked {
            task_id,
            attempt_id,
            observed_commit,
            clean,
            reason,
        } => (
            1,
            Some(Command::RecordBaselineCheck {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                observed_commit: observed_commit.clone(),
                clean: *clean,
                reason: reason.clone(),
            }),
        ),
        EventPayload::MergeRecorded {
            task_id,
            attempt_id,
            status,
            merged_commit,
            patch_path,
            diagnostic,
        } => (
            1,
            Some(Command::RecordMerge {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                merged_commit: merged_commit.clone(),
                patch_path: patch_path.clone(),
                diagnostic: diagnostic.clone(),
            }),
        ),
        EventPayload::PostMergeVerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => (
            1,
            Some(Command::RecordPostMergeVerification {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                exit_code: *exit_code,
                tests_run: *tests_run,
                tests_failed: *tests_failed,
                summary: summary.clone(),
            }),
        ),
        EventPayload::DeliveryRecorded {
            task_id,
            attempt_id,
        } => (
            1,
            Some(Command::RecordDelivery {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
            }),
        ),
        EventPayload::BudgetSettled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => (
            1,
            Some(Command::SettleBudget {
                reservation_id: reservation_id.clone(),
                actual_amount: *actual_amount,
                note: note.clone(),
            }),
        ),
        EventPayload::BudgetUnknownReconciled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => (
            1,
            Some(Command::ReconcileBudgetUnknown {
                reservation_id: reservation_id.clone(),
                actual_amount: *actual_amount,
                note: note.clone(),
            }),
        ),
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            reason,
            ..
        } => (
            1,
            Some(Command::MarkBudgetUnknown {
                reservation_id: reservation_id.clone(),
                reason: reason.clone(),
            }),
        ),
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            reason: rel_reason,
            ..
        } => {
            // Check multi-event CancelTask before dispatch: [BudgetReleased, TaskCancelled]
            if next_is_unkeyed(1)
                && let EventPayload::TaskCancelled {
                    task_id: ct_tid,
                    reason,
                } = &slice[1].payload
                && ct_tid == task_id
                && rel_reason == &format!("task cancelled before dispatch: {reason}")
            {
                return (
                    2,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::ReleaseBudget {
                    reservation_id: reservation_id.clone(),
                    reason: rel_reason.clone(),
                }),
            )
        }
        EventPayload::TaskCancelled { task_id, reason } => {
            // Check multi-event CancelTask after dispatch without running attempt: [TaskCancelled, BudgetMarkedUnknown]
            if next_is_unkeyed(1)
                && let EventPayload::BudgetMarkedUnknown {
                    task_id: bu_tid,
                    reason: bu_reason,
                    ..
                } = &slice[1].payload
                && bu_tid == task_id
                && bu_reason
                    == &format!("task cancelled after dispatch before cost confirmation: {reason}")
            {
                return (
                    2,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::CancelTask {
                    task_id: task_id.clone(),
                    reason: reason.clone(),
                }),
            )
        }
    }
}

/// Perform pure replay verification across all tables captured in a [`ReplaySnapshot`].
///
/// Checks run metadata, event column integrity, checkpoint prefix and tail equivalence,
/// kernel conservation invariants, budget accounts, budget ledger reconstruction and net
/// delta sums, full task and attempt columns, idempotency keys, and linked pool dispatches.
pub fn verify_replay_snapshot(snapshot: &ReplaySnapshot) -> Result<ReplayVerification, StoreError> {
    let run_id = snapshot.run_id.as_str();
    let mut mismatches = Vec::new();

    // 1 & 2. Parse event envelopes and reconcile columns against parsed envelope_json.
    let mut all_events = Vec::with_capacity(snapshot.event_rows.len());
    for row in &snapshot.event_rows {
        let env: EventEnvelope = serde_json::from_str(&row.envelope_json)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        all_events.push(env);
    }
    let full_state = replay_events(None, &all_events)?;

    let mut runs_match = true;
    if snapshot.run_schema_version != SCHEMA_VERSION {
        runs_match = false;
        mismatches.push(format!(
            "runs.schema_version mismatch: db={}, expected={SCHEMA_VERSION}",
            snapshot.run_schema_version
        ));
    }
    if snapshot.run_last_seq < 0 || snapshot.run_last_seq as u64 != full_state.last_seq {
        runs_match = false;
        mismatches.push(format!(
            "runs.last_seq mismatch: db={}, replayed={}",
            snapshot.run_last_seq, full_state.last_seq
        ));
    }

    let mut events_match = true;
    if all_events.is_empty() || !full_state.initialized {
        events_match = false;
        mismatches.push(format!(
            "events stream is empty or run `{run_id}` is uninitialized"
        ));
    }
    for (row, env) in snapshot.event_rows.iter().zip(all_events.iter()) {
        let expected_type = event_kind_label(&env.payload);
        let payload_parsed = serde_json::from_str::<EventPayload>(&row.payload_json).ok();
        if row.seq < 0 || row.seq as u64 != env.seq {
            events_match = false;
            mismatches.push(format!(
                "events.seq mismatch at seq={}: db={}",
                env.seq, row.seq
            ));
        }
        if row.event_id != env.event_id {
            events_match = false;
            mismatches.push(format!(
                "events.event_id mismatch at seq={}: db={}, envelope={}",
                env.seq, row.event_id, env.event_id
            ));
        }
        if row.idempotency_key != env.idempotency_key {
            events_match = false;
            mismatches.push(format!(
                "events.idempotency_key mismatch at seq={}: db={:?}, envelope={:?}",
                env.seq, row.idempotency_key, env.idempotency_key
            ));
        }
        if row.timestamp_ms < 0 || row.timestamp_ms as u64 != env.timestamp_ms {
            events_match = false;
            mismatches.push(format!(
                "events.timestamp_ms mismatch at seq={}: db={}, envelope={}",
                env.seq, row.timestamp_ms, env.timestamp_ms
            ));
        }
        if row.event_type != expected_type {
            events_match = false;
            mismatches.push(format!(
                "events.event_type mismatch at seq={}: db={}, expected={expected_type}",
                env.seq, row.event_type
            ));
        }
        if payload_parsed.as_ref() != Some(&env.payload) {
            events_match = false;
            mismatches.push(format!(
                "events.payload_json mismatch with envelope_json at seq={}",
                env.seq
            ));
        }
    }

    // 3. Reconcile ALL checkpoints against event prefixes and latest checkpoint+tail vs full replay.
    let mut checkpoints_match = true;
    let full_hash = full_state.state_hash()?;
    let (checkpoint_seq, tail_count, states_match) = if let Some(latest_cp) =
        snapshot.checkpoints.last()
    {
        for cp in &snapshot.checkpoints {
            let restored = KernelState::restore_checkpoint(cp)?;
            if cp.last_seq > full_state.last_seq {
                checkpoints_match = false;
                mismatches.push(format!(
                    "checkpoint last_seq={} exceeds replayed last_seq={}",
                    cp.last_seq, full_state.last_seq
                ));
                continue;
            }
            let prefix: Vec<EventEnvelope> = all_events
                .iter()
                .filter(|ev| ev.seq <= cp.last_seq)
                .cloned()
                .collect();
            let prefix_state = replay_events(None, &prefix)?;
            if prefix_state != restored || prefix_state.state_hash()? != restored.state_hash()? {
                checkpoints_match = false;
                mismatches.push(format!(
                    "checkpoint at last_seq={} does not match event prefix replay",
                    cp.last_seq
                ));
            }
        }
        let tail: Vec<EventEnvelope> = all_events
            .iter()
            .filter(|ev| ev.seq > latest_cp.last_seq)
            .cloned()
            .collect();
        let n = tail.len();
        let cp_state = replay_events(Some(latest_cp), &tail)?;
        let matched = full_state == cp_state && full_hash == cp_state.state_hash()?;
        if !matched {
            checkpoints_match = false;
            mismatches.push(format!(
                "latest checkpoint (last_seq={}) + tail replay differs from full event replay",
                latest_cp.last_seq
            ));
        }
        (Some(latest_cp.last_seq), n, matched)
    } else {
        (None, all_events.len(), true)
    };

    let conservation_ok = match full_state.verify_invariants() {
        Ok(()) => true,
        Err(err) => {
            mismatches.push(format!("kernel invariant violation: {err}"));
            false
        }
    };

    // 4. budget_accounts
    let budgets: Vec<StoredBudgetRow> = snapshot
        .budget_accounts
        .iter()
        .map(|row| StoredBudgetRow {
            unit: row.unit.clone(),
            is_real_currency: row.is_real_currency != 0,
            initial: row.initial.max(0) as u64,
            available: row.available.max(0) as u64,
            reserved: row.reserved.max(0) as u64,
            settled: row.settled.max(0) as u64,
            unknown_pending_count: row.unknown_pending_count.max(0) as u64,
            unknown_held: row.unknown_held.max(0) as u64,
        })
        .collect();
    let budget_accounts_match =
        verify_budget_accounts(&snapshot.budget_accounts, &full_state, &mut mismatches);

    // 5. budget_ledger
    let budget_ledger_match = verify_budget_ledger(
        &snapshot.budget_ledger,
        &full_state,
        &all_events,
        &mut mismatches,
    )?;

    // 6. tasks (all columns)
    let tasks: Vec<StoredTaskRow> = snapshot
        .tasks
        .iter()
        .map(|row| StoredTaskRow {
            task_id: row.task_id.clone(),
            phase: row.phase.clone(),
            execution_status: row.execution_status.clone(),
            verification_status: row.verification_status.clone(),
            merge_status: row.merge_status.clone(),
            delivery_status: row.delivery_status.clone(),
            attempt_count: row.attempt_count.max(0) as u32,
        })
        .collect();
    let tasks_match = verify_tasks(&snapshot.tasks, &full_state, &mut mismatches)?;

    // 7. attempts (all columns)
    let attempts_match = verify_attempts(&snapshot.attempts, &full_state, &mut mismatches)?;

    // 8. idempotency_keys
    let idempotency_keys_match = verify_idempotency_keys(
        run_id,
        &snapshot.idempotency_keys,
        &full_state,
        &all_events,
        &mut mismatches,
    );

    // 9. Additive cross-check for linked pool dispatch_log rows (no-op on legacy DBs).
    let dispatch_cross_ok = verify_linked_pool_dispatches(
        &snapshot.linked_dispatches,
        &full_state,
        &all_events,
        &mut mismatches,
    );

    let table_checks = ReplayTableChecks {
        runs_match,
        events_match,
        checkpoints_match,
        budget_accounts_match,
        budget_ledger_match,
        tasks_match,
        attempts_match,
        idempotency_keys_match,
    };
    let db_tables_match = table_checks.runs_match
        && table_checks.events_match
        && table_checks.checkpoints_match
        && table_checks.budget_accounts_match
        && table_checks.budget_ledger_match
        && table_checks.tasks_match
        && table_checks.attempts_match
        && table_checks.idempotency_keys_match
        && dispatch_cross_ok;
    let ok = states_match && conservation_ok && db_tables_match && mismatches.is_empty();

    Ok(ReplayVerification {
        ok,
        run_id: snapshot.run_id.clone(),
        event_count: all_events.len(),
        checkpoint_seq,
        tail_event_count: tail_count,
        final_seq: full_state.last_seq,
        states_match,
        db_tables_match,
        conservation_ok,
        table_checks,
        mismatches,
        state_sha256: full_hash,
        tasks,
        budgets,
    })
}

fn i64_eq_u64(db_val: i64, expected: u64) -> bool {
    db_val >= 0 && db_val as u64 == expected
}

fn opt_i64_eq_bool(db_val: Option<i64>, expected: Option<bool>) -> bool {
    matches!(
        (db_val, expected),
        (None, None) | (Some(0), Some(false)) | (Some(1), Some(true))
    )
}

fn verify_budget_accounts(
    rows: &[FullBudgetDbRow],
    state: &KernelState,
    mismatches: &mut Vec<String>,
) -> bool {
    let mut ok = true;
    if rows.len() != state.budgets.len() {
        ok = false;
        mismatches.push(format!(
            "budget_accounts row count mismatch: db={}, replayed={}",
            rows.len(),
            state.budgets.len()
        ));
    }
    for row in rows {
        let Some(acct) = state.budgets.get(&row.unit) else {
            ok = false;
            mismatches.push(format!(
                "budget_accounts contains unexpected unit `{}`",
                row.unit
            ));
            continue;
        };
        let matches_vals = (row.is_real_currency == 0 || row.is_real_currency == 1)
            && (row.is_real_currency != 0) == acct.is_real_currency
            && i64_eq_u64(row.initial, acct.initial)
            && i64_eq_u64(row.available, acct.available)
            && i64_eq_u64(row.reserved, acct.reserved)
            && i64_eq_u64(row.settled, acct.settled)
            && i64_eq_u64(row.unknown_pending_count, acct.unknown_pending_count)
            && i64_eq_u64(row.unknown_held, acct.unknown_held);
        if !matches_vals {
            ok = false;
            mismatches.push(format!("budget_accounts mismatch for unit `{}`", row.unit));
        }
    }
    ok
}

fn verify_budget_ledger(
    actual: &[BudgetLedgerRow],
    state: &KernelState,
    all_events: &[EventEnvelope],
    mismatches: &mut Vec<String>,
) -> Result<bool, StoreError> {
    let mut expected = Vec::new();
    for env in all_events {
        if let Some(row) = project_budget_ledger_row(env)? {
            expected.push(row);
        }
    }

    let mut ok = true;
    if actual.len() != expected.len() {
        ok = false;
        mismatches.push(format!(
            "budget_ledger row count mismatch: db={}, expected_from_events={}",
            actual.len(),
            expected.len()
        ));
    }
    for (idx, (db_row, exp_row)) in actual.iter().zip(expected.iter()).enumerate() {
        if db_row != exp_row {
            ok = false;
            mismatches.push(format!(
                "budget_ledger row mismatch at index={idx} (db seq={}, kind={}; expected seq={}, kind={})",
                db_row.seq, db_row.entry_kind, exp_row.seq, exp_row.entry_kind
            ));
        }
    }

    // Verify per-unit net ledger sums match budget_accounts balances.
    let mut sums: BTreeMap<String, (i128, i128, i128)> = BTreeMap::new();
    for row in actual {
        let entry = sums.entry(row.unit.clone()).or_insert((0, 0, 0));
        entry.0 += i128::from(row.delta_available);
        entry.1 += i128::from(row.delta_reserved);
        entry.2 += i128::from(row.delta_settled);
    }
    for (unit, acct) in &state.budgets {
        let (da, dr, ds) = sums.get(unit).copied().unwrap_or((0, 0, 0));
        let exp_da = i128::from(acct.available) - i128::from(acct.initial);
        let exp_dr = i128::from(acct.reserved);
        let exp_ds = i128::from(acct.settled);
        if (da, dr, ds) != (exp_da, exp_dr, exp_ds) {
            ok = false;
            mismatches.push(format!(
                "budget_ledger delta sum mismatch for unit `{unit}`: db=({da},{dr},{ds}), expected=({exp_da},{exp_dr},{exp_ds})"
            ));
        }
    }
    Ok(ok)
}

fn verify_tasks(
    rows: &[FullTaskDbRow],
    state: &KernelState,
    mismatches: &mut Vec<String>,
) -> Result<bool, StoreError> {
    let mut ok = true;
    if rows.len() != state.tasks.len() {
        ok = false;
        mismatches.push(format!(
            "tasks row count mismatch: db={}, replayed={}",
            rows.len(),
            state.tasks.len()
        ));
    }
    for row in rows {
        let Some(task) = state.tasks.get(&row.task_id) else {
            ok = false;
            mismatches.push(format!(
                "tasks contains unexpected task_id `{}`",
                row.task_id
            ));
            continue;
        };
        let phase = enum_label(&task.phase)?;
        let exec = enum_label(&task.four_state.execution_status)?;
        let ver = enum_label(&task.four_state.verification_status)?;
        let merge = enum_label(&task.four_state.merge_status)?;
        let deliv = enum_label(&task.four_state.delivery_status)?;
        if row.title != task.title
            || row.phase != phase
            || row.execution_status != exec
            || row.verification_status != ver
            || row.merge_status != merge
            || row.delivery_status != deliv
            || !i64_eq_u64(row.attempt_count, u64::from(task.attempt_count))
            || row.active_attempt_id != task.active_attempt_id
            || row.active_reservation_id != task.active_reservation_id
            || row.baseline_commit != task.baseline_commit
            || !opt_i64_eq_bool(row.baseline_clean, task.baseline_clean)
            || row.merged_commit != task.merged_commit
            || !opt_i64_eq_bool(row.post_merge_verified, task.post_merge_verified)
            || row.patch_path != task.patch_path
            || row.last_diagnostic != task.last_diagnostic
            || !i64_eq_u64(
                row.unknown_pending_reservations,
                task.unknown_pending_reservations,
            )
            || !i64_eq_u64(row.created_at_ms, task.created_at_ms)
            || !i64_eq_u64(row.updated_at_ms, task.updated_at_ms)
        {
            ok = false;
            mismatches.push(format!(
                "tasks column mismatch for task_id `{}`",
                row.task_id
            ));
        }
    }
    Ok(ok)
}

fn verify_attempts(
    rows: &[FullAttemptDbRow],
    state: &KernelState,
    mismatches: &mut Vec<String>,
) -> Result<bool, StoreError> {
    let mut ok = true;
    if rows.len() != state.attempts.len() {
        ok = false;
        mismatches.push(format!(
            "attempts row count mismatch: db={}, replayed={}",
            rows.len(),
            state.attempts.len()
        ));
    }
    for row in rows {
        let Some(att) = state.attempts.get(&row.attempt_id) else {
            ok = false;
            mismatches.push(format!(
                "attempts contains unexpected attempt_id `{}`",
                row.attempt_id
            ));
            continue;
        };
        let exec = enum_label(&att.execution_status)?;
        let ver = enum_label(&att.verification_status)?;
        let merge = enum_label(&att.merge_status)?;
        let pm_ver = enum_label(&att.post_merge_verification_status)?;
        let deliv = enum_label(&att.delivery_status)?;
        if row.task_id != att.task_id
            || !i64_eq_u64(row.attempt_number, u64::from(att.attempt_number))
            || row.reservation_id != att.reservation_id
            || row.baseline_commit != att.baseline_commit
            || row.observed_baseline_commit != att.observed_baseline_commit
            || !opt_i64_eq_bool(row.baseline_clean, att.baseline_clean)
            || row.merged_commit != att.merged_commit
            || row.patch_path != att.patch_path
            || row.execution_status != exec
            || row.verification_status != ver
            || row.verification_exit_code != att.verification_exit_code
            || !i64_eq_u64(
                row.verification_tests_run,
                u64::from(att.verification_tests_run),
            )
            || !i64_eq_u64(
                row.verification_tests_failed,
                u64::from(att.verification_tests_failed),
            )
            || row.merge_status != merge
            || row.post_merge_verification_status != pm_ver
            || row.post_merge_exit_code != att.post_merge_exit_code
            || !i64_eq_u64(
                row.post_merge_tests_run,
                u64::from(att.post_merge_tests_run),
            )
            || !i64_eq_u64(
                row.post_merge_tests_failed,
                u64::from(att.post_merge_tests_failed),
            )
            || row.delivery_status != deliv
            || row.diagnostic != att.diagnostic
            || !i64_eq_u64(row.started_at_ms, att.started_at_ms)
            || !i64_eq_u64(row.updated_at_ms, att.updated_at_ms)
        {
            ok = false;
            mismatches.push(format!(
                "attempts column mismatch for attempt_id `{}`",
                row.attempt_id
            ));
        }
    }
    Ok(ok)
}

fn verify_idempotency_keys(
    run_id: &str,
    rows: &[StoredIdempotencyRow],
    state: &KernelState,
    all_events: &[EventEnvelope],
    mismatches: &mut Vec<String>,
) -> bool {
    let mut ok = true;
    // Walk the event stream deterministically to capture each keyed command's exact
    // event slice `[start_idx..end_idx]`, pre-command state, and reconstructed Command.
    let mut expected_keys: BTreeMap<String, ExpectedIdempotencyEntry> = BTreeMap::new();
    let mut pre_state = KernelState::new_empty();
    let mut i = 0usize;
    while i < all_events.len() {
        let ev = &all_events[i];
        if let Some(key) = ev.idempotency_key.as_deref() {
            let (group_len, reconstructed_cmd) = reconstruct_command_group(&all_events[i..]);
            let end_idx = i + group_len;
            let group_events = &all_events[i..end_idx];
            let expected_result_seq = group_events.last().map(|e| e.seq).unwrap_or(ev.seq);
            let expected_fp = reconstructed_cmd.as_ref().and_then(|cmd| {
                serde_json::to_string(cmd)
                    .ok()
                    .map(|j| sha256_hex(j.as_bytes()))
            });
            if expected_keys
                .insert(
                    key.to_string(),
                    ExpectedIdempotencyEntry {
                        first_seq: ev.seq,
                        expected_result_seq,
                        event_ts: ev.timestamp_ms,
                        expected_fp,
                        pre_state: pre_state.clone(),
                        group_events: group_events.to_vec(),
                    },
                )
                .is_some()
            {
                ok = false;
                mismatches.push(format!(
                    "duplicate idempotency_key `{key}` found in events stream"
                ));
            }
        }
        let _ = pre_state.apply_envelope(ev);
        i += 1;
    }

    if rows.len() != expected_keys.len() {
        ok = false;
        mismatches.push(format!(
            "idempotency_keys row count mismatch: db={}, expected_from_events={}",
            rows.len(),
            expected_keys.len()
        ));
    }

    let mut seen_db = BTreeMap::new();
    for row in rows {
        let key = &row.idempotency_key;
        let fp = &row.request_fingerprint;
        let result_seq_i64 = row.result_seq;
        let created_at_i64 = row.created_at_ms;
        seen_db.insert(key.clone(), ());
        let Some(exp) = expected_keys.get(key) else {
            ok = false;
            mismatches.push(format!("idempotency_keys contains unexpected key `{key}`"));
            continue;
        };
        let valid_fp = fp.len() == 64 && fp.bytes().all(|b| b.is_ascii_hexdigit());
        if !valid_fp {
            ok = false;
            mismatches.push(format!(
                "idempotency_keys invalid request_fingerprint for key `{key}`"
            ));
        }
        if result_seq_i64 < 0
            || result_seq_i64 as u64 != exp.expected_result_seq
            || (result_seq_i64 as u64) < exp.first_seq
            || (result_seq_i64 as u64) > state.last_seq
        {
            ok = false;
            mismatches.push(format!(
                "idempotency_keys.result_seq mismatch for key `{key}`: db={result_seq_i64}, expected={}",
                exp.expected_result_seq
            ));
        }
        if !i64_eq_u64(created_at_i64, exp.event_ts) {
            ok = false;
            mismatches.push(format!(
                "idempotency_keys.created_at_ms mismatch for key `{key}`: db={created_at_i64}, expected={}",
                exp.event_ts
            ));
        }
        match &exp.expected_fp {
            Some(expected_fp) if expected_fp != fp => {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys.request_fingerprint mismatch with correlated events for key `{key}`: db={fp}, expected={expected_fp}"
                ));
            }
            None => {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys could not correlate events for key `{key}`"
                ));
            }
            _ => {}
        }
        if let Some(raw_req) = row.request_json.as_deref() {
            let raw_fp = sha256_hex(raw_req.as_bytes());
            if raw_fp != *fp {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys.request_json digest mismatch for key `{key}`: request_sha256={raw_fp}, stored_fp={fp}"
                ));
            }
            match serde_json::from_str::<Command>(raw_req) {
                Ok(cmd) => {
                    let event_prefix = format!("{run_id}-ev");
                    match exp.pre_state.transition(
                        cmd,
                        run_id,
                        &event_prefix,
                        Some(key.clone()),
                        exp.event_ts,
                    ) {
                        Ok(out) => {
                            let expected_payloads: Vec<&EventPayload> =
                                exp.group_events.iter().map(|e| &e.payload).collect();
                            let actual_payloads: Vec<&EventPayload> =
                                out.events.iter().map(|e| &e.payload).collect();
                            if actual_payloads != expected_payloads
                                || out.state.last_seq != exp.expected_result_seq
                            {
                                ok = false;
                                mismatches.push(format!(
                                    "idempotency_keys.request_json transition mismatch for key `{key}`"
                                ));
                            }
                        }
                        Err(err) => {
                            ok = false;
                            mismatches.push(format!(
                                "idempotency_keys.request_json replay error for key `{key}`: {err}"
                            ));
                        }
                    }
                }
                Err(err) => {
                    ok = false;
                    mismatches.push(format!(
                        "idempotency_keys.request_json parse error for key `{key}`: {err}"
                    ));
                }
            }
        }
    }
    for key in expected_keys.keys() {
        if !seen_db.contains_key(key) {
            ok = false;
            mismatches.push(format!("idempotency_keys missing expected key `{key}`"));
        }
    }
    ok
}

fn verify_linked_pool_dispatches(
    rows: &[StoredDispatchRow],
    state: &KernelState,
    all_events: &[EventEnvelope],
    mismatches: &mut Vec<String>,
) -> bool {
    if rows.is_empty() {
        return true;
    }
    let mut ok = true;
    for row in rows {
        if let Some(tid) = row.task_id.as_deref()
            && !state.tasks.contains_key(tid)
        {
            ok = false;
            mismatches.push(format!(
                "dispatch_log `{}` references missing task_id `{tid}`",
                row.request_id
            ));
        }
        if let Some(aid) = row.attempt_id.as_deref()
            && !state.attempts.contains_key(aid)
        {
            ok = false;
            mismatches.push(format!(
                "dispatch_log `{}` references missing attempt_id `{aid}`",
                row.request_id
            ));
        }
        if let Some(rid) = row.reservation_id.as_deref() {
            let Some(res) = state.reservations.get(rid) else {
                ok = false;
                mismatches.push(format!(
                    "dispatch_log `{}` references missing reservation_id `{rid}`",
                    row.request_id
                ));
                continue;
            };
            if !row.cost_known
                && row.status != "blocked_l0"
                && matches!(
                    res.status,
                    axon_core::ReservationStatus::Settled { actual: 0, .. }
                )
            {
                let has_explicit_reconcile = all_events.iter().any(|ev| {
                    matches!(
                        &ev.payload,
                        EventPayload::BudgetUnknownReconciled {
                            reservation_id,
                            ..
                        } if reservation_id == rid
                    )
                });
                if !has_explicit_reconcile {
                    ok = false;
                    mismatches.push(format!(
                        "dispatch_log `{}` has unknown cost yet reservation `{rid}` was settled to 0 without explicit reconciliation",
                        row.request_id
                    ));
                }
            }
        }
        if let Some(snap_sha) = row.routing_snapshot_sha256.as_deref()
            && !snap_sha.is_empty()
        {
            let snap_prefix: String = snap_sha.chars().take(16).collect();
            let found_in_events = all_events.iter().any(|ev| match &ev.payload {
                EventPayload::ExecutionFinished { summary, .. } => {
                    summary.contains(&format!("snap={snap_prefix}"))
                }
                EventPayload::TaskCreated { title, .. } => {
                    title.contains(&format!("snap={snap_prefix}"))
                }
                EventPayload::BudgetSettled {
                    note: Some(note), ..
                }
                | EventPayload::BudgetUnknownReconciled {
                    note: Some(note), ..
                } => note.contains(&format!("snap={snap_prefix}")),
                EventPayload::BudgetMarkedUnknown { reason, .. } => {
                    reason.contains(&format!("snap={snap_prefix}"))
                }
                _ => false,
            });
            if !found_in_events {
                ok = false;
                mismatches.push(format!(
                    "dispatch_log `{}` routing_snapshot_sha256 prefix `{snap_prefix}` missing from immutable events stream",
                    row.request_id
                ));
            }
        }
    }
    ok
}

#[cfg(test)]
mod tests {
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

        let event_rows: Vec<StoredEventRow> = all_events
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

        let budget_accounts: Vec<FullBudgetDbRow> = state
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
        for ev in &all_events {
            if let Some(row) = project_budget_ledger_row(ev).expect("project ledger") {
                budget_ledger.push(row);
            }
        }

        let tasks: Vec<FullTaskDbRow> = state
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
            .collect();

        let attempts: Vec<FullAttemptDbRow> = state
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
            .collect();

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

    #[test]
    fn project_budget_ledger_row_covers_all_variants() {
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
    fn reconstruct_command_group_single_and_all_multi_event_sequences() {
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
    fn verify_replay_snapshot_happy_path_and_tamper_detection() {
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

        // Happy path (with linked dispatch matching known cost and snapshot prefix)
        let mut happy = base_snapshot.clone();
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
        let mut tampered = base_snapshot.clone();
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
}
