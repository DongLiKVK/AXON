//! Pure, zero-SQLite replay verification and ledger projection logic.
//!
//! All functions in this module operate strictly on in-memory snapshot structs
//! extracted from SQLite (or constructed directly in unit tests) without any
//! `rusqlite` dependency.

mod command_group;
mod table_checks;

pub use command_group::reconstruct_command_group;

use axon_core::{
    CheckpointData, EventEnvelope, EventPayload, KernelState, SCHEMA_VERSION, replay_events,
};
#[cfg(test)]
use axon_core::{Command, sha256_hex};
use serde::Serialize;

use crate::error::StoreError;
use crate::pool_ledger::StoredDispatchRow;
use crate::store::{ReplayTableChecks, ReplayVerification, StoredBudgetRow, StoredTaskRow};

use table_checks::{
    verify_attempts, verify_budget_accounts, verify_budget_ledger, verify_idempotency_keys,
    verify_linked_pool_dispatches, verify_tasks,
};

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

#[allow(clippy::too_many_arguments)]
fn make_ledger_row(
    seq: i64,
    unit: &str,
    reservation_id: &str,
    task_id: &str,
    entry_kind: &str,
    deltas: (i64, i64, i64),
    amount: i64,
    note: Option<String>,
    created_at_ms: i64,
) -> BudgetLedgerRow {
    BudgetLedgerRow {
        seq,
        unit: unit.to_string(),
        reservation_id: reservation_id.to_string(),
        task_id: task_id.to_string(),
        entry_kind: entry_kind.to_string(),
        delta_available: deltas.0,
        delta_reserved: deltas.1,
        delta_settled: deltas.2,
        amount,
        note,
        created_at_ms,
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
            Some(make_ledger_row(
                seq,
                unit,
                reservation_id,
                task_id,
                "reserve",
                (-amt, amt, 0),
                amt,
                None,
                ts,
            ))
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
            let kind = if matches!(env.payload, EventPayload::BudgetSettled { .. }) {
                "settle"
            } else {
                "reconcile_unknown"
            };
            Some(make_ledger_row(
                seq,
                unit,
                reservation_id,
                task_id,
                kind,
                (held - actual, -held, actual),
                actual,
                note.clone(),
                ts,
            ))
        }
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            task_id,
            unit,
            held_amount,
            reason,
        } => {
            let held = to_i64("held_amount", *held_amount)?;
            Some(make_ledger_row(
                seq,
                unit,
                reservation_id,
                task_id,
                "mark_unknown",
                (0, 0, 0),
                held,
                Some(reason.clone()),
                ts,
            ))
        }
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            unit,
            released_amount,
            reason,
        } => {
            let rel = to_i64("released_amount", *released_amount)?;
            Some(make_ledger_row(
                seq,
                unit,
                reservation_id,
                task_id,
                "release",
                (rel, -rel, 0),
                rel,
                Some(reason.clone()),
                ts,
            ))
        }
        _ => None,
    };
    Ok(row)
}

fn verify_run_metadata(
    snapshot: &ReplaySnapshot,
    full_state: &KernelState,
    mismatches: &mut Vec<String>,
) -> bool {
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
    runs_match
}

fn verify_event_rows(
    run_id: &str,
    event_rows: &[StoredEventRow],
    all_events: &[EventEnvelope],
    full_state: &KernelState,
    mismatches: &mut Vec<String>,
) -> bool {
    let mut events_match = true;
    if all_events.is_empty() || !full_state.initialized {
        events_match = false;
        mismatches.push(format!(
            "events stream is empty or run `{run_id}` is uninitialized"
        ));
    }
    for (row, env) in event_rows.iter().zip(all_events.iter()) {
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
    events_match
}

fn verify_checkpoints(
    checkpoints: &[CheckpointData],
    all_events: &[EventEnvelope],
    full_state: &KernelState,
    full_hash: &str,
    mismatches: &mut Vec<String>,
) -> Result<(bool, Option<u64>, usize, bool), StoreError> {
    let Some(latest_cp) = checkpoints.last() else {
        return Ok((true, None, all_events.len(), true));
    };
    let mut checkpoints_match = true;
    for cp in checkpoints {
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
    let tail_count = tail.len();
    let cp_state = replay_events(Some(latest_cp), &tail)?;
    let states_match = *full_state == cp_state && full_hash == cp_state.state_hash()?;
    if !states_match {
        checkpoints_match = false;
        mismatches.push(format!(
            "latest checkpoint (last_seq={}) + tail replay differs from full event replay",
            latest_cp.last_seq
        ));
    }
    Ok((
        checkpoints_match,
        Some(latest_cp.last_seq),
        tail_count,
        states_match,
    ))
}

fn to_stored_budgets(rows: &[FullBudgetDbRow]) -> Vec<StoredBudgetRow> {
    rows.iter()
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
        .collect()
}

fn to_stored_tasks(rows: &[FullTaskDbRow]) -> Vec<StoredTaskRow> {
    rows.iter()
        .map(|row| StoredTaskRow {
            task_id: row.task_id.clone(),
            phase: row.phase.clone(),
            execution_status: row.execution_status.clone(),
            verification_status: row.verification_status.clone(),
            merge_status: row.merge_status.clone(),
            delivery_status: row.delivery_status.clone(),
            attempt_count: row.attempt_count.max(0) as u32,
        })
        .collect()
}

/// Perform pure replay verification across all tables captured in a [`ReplaySnapshot`].
///
/// Checks run metadata, event column integrity, checkpoint prefix and tail equivalence,
/// kernel conservation invariants, budget accounts, budget ledger reconstruction and net
/// delta sums, full task and attempt columns, idempotency keys, and linked pool dispatches.
pub fn verify_replay_snapshot(snapshot: &ReplaySnapshot) -> Result<ReplayVerification, StoreError> {
    let run_id = snapshot.run_id.as_str();
    let mut mismatches = Vec::new();

    let mut all_events = Vec::with_capacity(snapshot.event_rows.len());
    for row in &snapshot.event_rows {
        let env: EventEnvelope = serde_json::from_str(&row.envelope_json)
            .map_err(|e| StoreError::Serialization(e.to_string()))?;
        all_events.push(env);
    }
    let full_state = replay_events(None, &all_events)?;
    let full_hash = full_state.state_hash()?;

    let runs_match = verify_run_metadata(snapshot, &full_state, &mut mismatches);
    let events_match = verify_event_rows(
        run_id,
        &snapshot.event_rows,
        &all_events,
        &full_state,
        &mut mismatches,
    );
    let (checkpoints_match, checkpoint_seq, tail_count, states_match) = verify_checkpoints(
        &snapshot.checkpoints,
        &all_events,
        &full_state,
        &full_hash,
        &mut mismatches,
    )?;

    let conservation_ok = match full_state.verify_invariants() {
        Ok(()) => true,
        Err(err) => {
            mismatches.push(format!("kernel invariant violation: {err}"));
            false
        }
    };

    let budgets = to_stored_budgets(&snapshot.budget_accounts);
    let budget_accounts_match =
        verify_budget_accounts(&snapshot.budget_accounts, &full_state, &mut mismatches);
    let budget_ledger_match = verify_budget_ledger(
        &snapshot.budget_ledger,
        &full_state,
        &all_events,
        &mut mismatches,
    )?;
    let tasks = to_stored_tasks(&snapshot.tasks);
    let tasks_match = verify_tasks(&snapshot.tasks, &full_state, &mut mismatches)?;
    let attempts_match = verify_attempts(&snapshot.attempts, &full_state, &mut mismatches)?;
    let idempotency_keys_match = verify_idempotency_keys(
        run_id,
        &snapshot.idempotency_keys,
        &full_state,
        &all_events,
        &mut mismatches,
    );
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

#[cfg(test)]
#[path = "replay_projection_tests.rs"]
mod tests;
