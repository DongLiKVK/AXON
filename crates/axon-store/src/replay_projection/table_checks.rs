//! Pure per-table replay verification checks for projected SQLite rows.

use std::collections::BTreeMap;

use axon_core::{Command, EventEnvelope, EventPayload, KernelState, sha256_hex};

use crate::error::StoreError;
use crate::pool_ledger::StoredDispatchRow;

use super::command_group::reconstruct_command_group;
use super::{
    BudgetLedgerRow, FullAttemptDbRow, FullBudgetDbRow, FullTaskDbRow, StoredIdempotencyRow,
    enum_label, project_budget_ledger_row,
};

struct ExpectedIdempotencyEntry {
    first_seq: u64,
    expected_result_seq: u64,
    event_ts: u64,
    expected_fp: Option<String>,
    pre_state: KernelState,
    group_events: Vec<EventEnvelope>,
}

pub(crate) fn i64_eq_u64(db_val: i64, expected: u64) -> bool {
    db_val >= 0 && db_val as u64 == expected
}

pub(crate) fn opt_i64_eq_bool(db_val: Option<i64>, expected: Option<bool>) -> bool {
    matches!(
        (db_val, expected),
        (None, None) | (Some(0), Some(false)) | (Some(1), Some(true))
    )
}

pub(crate) fn verify_budget_accounts(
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

pub(crate) fn verify_budget_ledger(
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

pub(crate) fn verify_tasks(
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

pub(crate) fn verify_attempts(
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

fn collect_expected_idempotency_entries(
    all_events: &[EventEnvelope],
    mismatches: &mut Vec<String>,
) -> (bool, BTreeMap<String, ExpectedIdempotencyEntry>) {
    let mut ok = true;
    // Walk the event stream deterministically to capture each keyed command's exact
    // event slice `[start_idx..end_idx]`, pre-command state, and reconstructed Command.
    let mut expected_keys: BTreeMap<String, ExpectedIdempotencyEntry> = BTreeMap::new();
    let mut pre_state = KernelState::new_empty();
    for (i, ev) in all_events.iter().enumerate() {
        if let Some(key) = ev.idempotency_key.as_deref() {
            let (group_len, reconstructed_cmd) = reconstruct_command_group(&all_events[i..]);
            let group_events = &all_events[i..i + group_len];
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
    }
    (ok, expected_keys)
}

fn verify_idempotency_request_json(
    run_id: &str,
    key: &str,
    fp: &str,
    raw_req: &str,
    exp: &ExpectedIdempotencyEntry,
    mismatches: &mut Vec<String>,
) -> bool {
    let mut ok = true;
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
                Some(key.to_string()),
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
    ok
}

fn verify_idempotency_row(
    run_id: &str,
    row: &StoredIdempotencyRow,
    exp: &ExpectedIdempotencyEntry,
    state: &KernelState,
    mismatches: &mut Vec<String>,
) -> bool {
    let mut ok = true;
    let key = &row.idempotency_key;
    let fp = &row.request_fingerprint;
    let valid_fp = fp.len() == 64 && fp.bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_fp {
        ok = false;
        mismatches.push(format!(
            "idempotency_keys invalid request_fingerprint for key `{key}`"
        ));
    }
    if row.result_seq < 0
        || row.result_seq as u64 != exp.expected_result_seq
        || (row.result_seq as u64) < exp.first_seq
        || (row.result_seq as u64) > state.last_seq
    {
        ok = false;
        mismatches.push(format!(
            "idempotency_keys.result_seq mismatch for key `{key}`: db={}, expected={}",
            row.result_seq, exp.expected_result_seq
        ));
    }
    if !i64_eq_u64(row.created_at_ms, exp.event_ts) {
        ok = false;
        mismatches.push(format!(
            "idempotency_keys.created_at_ms mismatch for key `{key}`: db={}, expected={}",
            row.created_at_ms, exp.event_ts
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
    if let Some(raw_req) = row.request_json.as_deref()
        && !verify_idempotency_request_json(run_id, key, fp, raw_req, exp, mismatches)
    {
        ok = false;
    }
    ok
}

pub(crate) fn verify_idempotency_keys(
    run_id: &str,
    rows: &[StoredIdempotencyRow],
    state: &KernelState,
    all_events: &[EventEnvelope],
    mismatches: &mut Vec<String>,
) -> bool {
    let (mut ok, expected_keys) = collect_expected_idempotency_entries(all_events, mismatches);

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
        seen_db.insert(key.clone(), ());
        let Some(exp) = expected_keys.get(key) else {
            ok = false;
            mismatches.push(format!("idempotency_keys contains unexpected key `{key}`"));
            continue;
        };
        if !verify_idempotency_row(run_id, row, exp, state, mismatches) {
            ok = false;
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

pub(crate) fn verify_linked_pool_dispatches(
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
            let snap_needle = format!("snap={snap_prefix}");
            let found_in_events = all_events.iter().any(|ev| match &ev.payload {
                EventPayload::ExecutionFinished { summary, .. } => summary.contains(&snap_needle),
                EventPayload::TaskCreated { title, .. } => title.contains(&snap_needle),
                EventPayload::BudgetSettled {
                    note: Some(note), ..
                }
                | EventPayload::BudgetUnknownReconciled {
                    note: Some(note), ..
                } => note.contains(&snap_needle),
                EventPayload::BudgetMarkedUnknown { reason, .. } => reason.contains(&snap_needle),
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
