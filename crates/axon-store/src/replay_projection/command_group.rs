//! Bijective command-group reconstruction from an immutable event slice.

use axon_core::{Command, EventEnvelope, EventPayload};

fn next_is_unkeyed(slice: &[EventEnvelope], idx: usize) -> bool {
    slice.get(idx).is_some_and(|e| e.idempotency_key.is_none())
}

fn reconstruct_task_and_run_command(payload: &EventPayload) -> Option<Command> {
    match payload {
        EventPayload::RunInitialized { budgets } => Some(Command::InitializeRun {
            budgets: budgets.clone(),
        }),
        EventPayload::TaskCreated { task_id, title } => Some(Command::CreateTask {
            task_id: task_id.clone(),
            title: title.clone(),
        }),
        EventPayload::AttemptDispatched {
            task_id,
            attempt_id,
            reservation_id,
            attempt_number: _,
            baseline_commit,
        } => Some(Command::DispatchAttempt {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
            reservation_id: reservation_id.clone(),
            baseline_commit: baseline_commit.clone(),
        }),
        EventPayload::DeliveryRecorded {
            task_id,
            attempt_id,
        } => Some(Command::RecordDelivery {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
        }),
        _ => None,
    }
}

fn reconstruct_verification_and_merge_command(payload: &EventPayload) -> Option<Command> {
    match payload {
        EventPayload::VerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => Some(Command::RecordVerification {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
            status: *status,
            exit_code: *exit_code,
            tests_run: *tests_run,
            tests_failed: *tests_failed,
            summary: summary.clone(),
        }),
        EventPayload::BaselineChecked {
            task_id,
            attempt_id,
            observed_commit,
            clean,
            reason,
        } => Some(Command::RecordBaselineCheck {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
            observed_commit: observed_commit.clone(),
            clean: *clean,
            reason: reason.clone(),
        }),
        EventPayload::MergeRecorded {
            task_id,
            attempt_id,
            status,
            merged_commit,
            patch_path,
            diagnostic,
        } => Some(Command::RecordMerge {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
            status: *status,
            merged_commit: merged_commit.clone(),
            patch_path: patch_path.clone(),
            diagnostic: diagnostic.clone(),
        }),
        EventPayload::PostMergeVerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => Some(Command::RecordPostMergeVerification {
            task_id: task_id.clone(),
            attempt_id: attempt_id.clone(),
            status: *status,
            exit_code: *exit_code,
            tests_run: *tests_run,
            tests_failed: *tests_failed,
            summary: summary.clone(),
        }),
        _ => None,
    }
}

fn reconstruct_budget_command(payload: &EventPayload) -> Option<Command> {
    match payload {
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => Some(Command::ReserveBudget {
            reservation_id: reservation_id.clone(),
            task_id: task_id.clone(),
            unit: unit.clone(),
            amount: *amount,
        }),
        EventPayload::BudgetSettled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => Some(Command::SettleBudget {
            reservation_id: reservation_id.clone(),
            actual_amount: *actual_amount,
            note: note.clone(),
        }),
        EventPayload::BudgetUnknownReconciled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => Some(Command::ReconcileBudgetUnknown {
            reservation_id: reservation_id.clone(),
            actual_amount: *actual_amount,
            note: note.clone(),
        }),
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            reason,
            ..
        } => Some(Command::MarkBudgetUnknown {
            reservation_id: reservation_id.clone(),
            reason: reason.clone(),
        }),
        _ => None,
    }
}

fn reconstruct_execution_finished(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let EventPayload::ExecutionFinished {
        task_id,
        attempt_id,
        status,
        summary,
    } = &slice[0].payload
    else {
        return (0, None);
    };
    // Check multi-event CancelTask: [ExecutionFinished(Cancelled), TaskCancelled, BudgetMarkedUnknown]
    if *status == axon_core::ExecutionStatus::Cancelled
        && next_is_unkeyed(slice, 1)
        && next_is_unkeyed(slice, 2)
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
        && next_is_unkeyed(slice, 1)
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

fn reconstruct_budget_released(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let EventPayload::BudgetReleased {
        reservation_id,
        task_id,
        reason: rel_reason,
        ..
    } = &slice[0].payload
    else {
        return (0, None);
    };
    // Check multi-event CancelTask before dispatch: [BudgetReleased, TaskCancelled]
    if next_is_unkeyed(slice, 1)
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

fn reconstruct_task_cancelled(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let EventPayload::TaskCancelled { task_id, reason } = &slice[0].payload else {
        return (0, None);
    };
    // Check multi-event CancelTask after dispatch without running attempt: [TaskCancelled, BudgetMarkedUnknown]
    if next_is_unkeyed(slice, 1)
        && let EventPayload::BudgetMarkedUnknown {
            task_id: bu_tid,
            reason: bu_reason,
            ..
        } = &slice[1].payload
        && bu_tid == task_id
        && bu_reason == &format!("task cancelled after dispatch before cost confirmation: {reason}")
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

/// Bijectively reconstruct the originating [`Command`] and event-group length from a slice
/// starting at the first event emitted by that command (where `idempotency_key` is attached).
pub fn reconstruct_command_group(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let Some(first) = slice.first() else {
        return (0, None);
    };
    match &first.payload {
        EventPayload::ExecutionFinished { .. } => reconstruct_execution_finished(slice),
        EventPayload::BudgetReleased { .. } => reconstruct_budget_released(slice),
        EventPayload::TaskCancelled { .. } => reconstruct_task_cancelled(slice),
        payload => {
            let cmd = reconstruct_task_and_run_command(payload)
                .or_else(|| reconstruct_verification_and_merge_command(payload))
                .or_else(|| reconstruct_budget_command(payload));
            (1, cmd)
        }
    }
}
