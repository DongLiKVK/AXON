//! Command planning for run, task, reservation, execution, and verification transitions,
//! plus kernel state invariant checks.

use std::collections::BTreeSet;

use super::{
    AttemptRecord, KernelState, TaskRecord, check_execution_finish_preconditions,
    check_verification_preconditions,
};
use crate::budget::{BudgetAccount, BudgetUnitSpec, ReservationStatus};
use crate::error::CoreError;
use crate::events::{Command, Effect, EventPayload};
use crate::types::{DeliveryStatus, ExecutionStatus, TaskPhase, VerificationStatus, validate_id};

struct VerificationInput {
    task_id: String,
    attempt_id: String,
    status: VerificationStatus,
    exit_code: Option<i32>,
    tests_run: u32,
    tests_failed: u32,
    summary: String,
}

impl KernelState {
    pub(super) fn verify_budget_invariants(&self) -> Result<(), CoreError> {
        for account in self.budgets.values() {
            account.verify_conservation()?;
        }
        Ok(())
    }

    pub(super) fn verify_reservation_invariants(&self) -> Result<(), CoreError> {
        for account in self.budgets.values() {
            self.verify_unit_reservation_totals(account)?;
        }
        Ok(())
    }

    fn verify_unit_reservation_totals(&self, account: &BudgetAccount) -> Result<(), CoreError> {
        let mut reserved_sum = 0u64;
        let mut unknown_held_sum = 0u64;
        let mut unknown_count = 0u64;
        for res in self.reservations.values() {
            if res.unit != account.unit {
                continue;
            }
            match res.status {
                ReservationStatus::Active { amount } => {
                    reserved_sum = reserved_sum.checked_add(amount).ok_or_else(|| {
                        CoreError::ArithmeticOverflow {
                            context: format!("reservation sum for unit {}", account.unit),
                        }
                    })?;
                }
                ReservationStatus::UnknownPending { held, .. } => {
                    reserved_sum = reserved_sum.checked_add(held).ok_or_else(|| {
                        CoreError::ArithmeticOverflow {
                            context: format!("reservation sum for unit {}", account.unit),
                        }
                    })?;
                    unknown_held_sum = unknown_held_sum.checked_add(held).ok_or_else(|| {
                        CoreError::ArithmeticOverflow {
                            context: format!("unknown reservation sum for unit {}", account.unit),
                        }
                    })?;
                    unknown_count = unknown_count.checked_add(1).ok_or_else(|| {
                        CoreError::ArithmeticOverflow {
                            context: format!("unknown reservation count for unit {}", account.unit),
                        }
                    })?;
                }
                ReservationStatus::Settled { .. } | ReservationStatus::Released { .. } => {}
            }
        }
        if reserved_sum != account.reserved
            || unknown_held_sum != account.unknown_held
            || unknown_count != account.unknown_pending_count
        {
            return Err(CoreError::ConservationViolated {
                unit: account.unit.clone(),
                initial: account.initial,
                available: account.available,
                reserved: account.reserved,
                settled: account.settled,
                unknown_held: account.unknown_held,
            });
        }
        Ok(())
    }

    pub(super) fn verify_task_invariants(&self) -> Result<(), CoreError> {
        for task in self.tasks.values() {
            self.verify_single_task_invariants(task)?;
        }
        Ok(())
    }

    fn verify_single_task_invariants(&self, task: &TaskRecord) -> Result<(), CoreError> {
        task.four_state
            .check_invariants(task.baseline_clean, task.post_merge_verified)
            .map_err(|reason| CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason,
            })?;
        if task.four_state.delivery_status == DeliveryStatus::Delivered
            && task.unknown_pending_reservations > 0
        {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: "delivery_status cannot be delivered while unknown-cost reservation awaits reconciliation".into(),
            });
        }

        let running_attempts: Vec<&AttemptRecord> = self
            .attempts
            .values()
            .filter(|a| a.task_id == task.task_id && a.execution_status == ExecutionStatus::Running)
            .collect();
        if running_attempts.len() > 1 {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: format!(
                    "task has {} simultaneously running attempts (maximum 1)",
                    running_attempts.len()
                ),
            });
        }
        if let Some(att) = running_attempts.first() {
            self.verify_running_attempt_binding(task, att)?;
        } else if task.phase == TaskPhase::Running {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: "task is in Running phase with no running attempt".into(),
            });
        }
        Ok(())
    }

    fn verify_running_attempt_binding(
        &self,
        task: &TaskRecord,
        att: &AttemptRecord,
    ) -> Result<(), CoreError> {
        if task.phase != TaskPhase::Running {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: format!(
                    "attempt {} is running while task phase is {:?}",
                    att.attempt_id, task.phase
                ),
            });
        }
        if task.active_attempt_id.as_deref() != Some(att.attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: format!(
                    "running attempt {} does not match active_attempt_id {:?}",
                    att.attempt_id, task.active_attempt_id
                ),
            });
        }
        let valid_res = self
            .reservations
            .get(&att.reservation_id)
            .is_some_and(|r| matches!(r.status, ReservationStatus::Active { .. }));
        if !valid_res {
            return Err(CoreError::InvalidTransition {
                task_id: task.task_id.clone(),
                reason: format!(
                    "running attempt {} does not hold an active budget reservation ({})",
                    att.attempt_id, att.reservation_id
                ),
            });
        }
        Ok(())
    }

    pub(super) fn plan_command(
        &self,
        run_id: &str,
        cmd: Command,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        match cmd {
            Command::InitializeRun { budgets } => self.plan_initialize_run(budgets),
            Command::CreateTask { task_id, title } => self.plan_create_task(run_id, task_id, title),
            Command::ReserveBudget {
                reservation_id,
                task_id,
                unit,
                amount,
            } => self.plan_reserve_budget(run_id, reservation_id, task_id, unit, amount),
            Command::DispatchAttempt {
                task_id,
                attempt_id,
                reservation_id,
                baseline_commit,
            } => self.plan_dispatch_attempt(
                run_id,
                task_id,
                attempt_id,
                reservation_id,
                baseline_commit,
            ),
            Command::FinishExecution {
                task_id,
                attempt_id,
                status,
                summary,
            } => self.plan_finish_execution(run_id, task_id, attempt_id, status, summary),
            Command::RecordVerification {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => self.plan_record_verification(
                run_id,
                VerificationInput {
                    task_id,
                    attempt_id,
                    status,
                    exit_code,
                    tests_run,
                    tests_failed,
                    summary,
                },
            ),
            Command::CancelTask { task_id, reason } => {
                self.plan_cancel_task(run_id, task_id, reason)
            }
            Command::RecordBaselineCheck { .. }
            | Command::RecordMerge { .. }
            | Command::RecordPostMergeVerification { .. }
            | Command::RecordDelivery { .. } => self.plan_delivery_command(run_id, cmd),
            Command::SettleBudget { .. }
            | Command::MarkBudgetUnknown { .. }
            | Command::ReconcileBudgetUnknown { .. }
            | Command::ReleaseBudget { .. } => self.plan_budget_lifecycle_command(run_id, cmd),
        }
    }

    fn plan_initialize_run(
        &self,
        budgets: Vec<BudgetUnitSpec>,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        if self.initialized {
            return Err(CoreError::RunAlreadyInitialized {
                run_id: self.run_id.clone(),
            });
        }
        let mut seen = BTreeSet::new();
        for spec in &budgets {
            validate_id("budget_unit", &spec.unit)?;
            if !seen.insert(&spec.unit) {
                return Err(CoreError::BudgetUnitAlreadyExists {
                    unit: spec.unit.clone(),
                });
            }
        }
        Ok((vec![EventPayload::RunInitialized { budgets }], vec![]))
    }

    fn plan_create_task(
        &self,
        run_id: &str,
        task_id: String,
        title: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        validate_id("task_id", &task_id)?;
        if self.tasks.contains_key(&task_id) {
            return Err(CoreError::TaskAlreadyExists { task_id });
        }
        Ok((vec![EventPayload::TaskCreated { task_id, title }], vec![]))
    }

    fn plan_reserve_budget(
        &self,
        run_id: &str,
        reservation_id: String,
        task_id: String,
        unit: String,
        amount: u64,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        validate_id("reservation_id", &reservation_id)?;
        validate_id("task_id", &task_id)?;
        validate_id("budget_unit", &unit)?;
        let task = self.require_task(&task_id)?;
        if !matches!(task.phase, TaskPhase::Pending | TaskPhase::Failed) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: format!("cannot reserve budget when task phase is {:?}", task.phase),
            });
        }
        if task.unknown_pending_reservations > 0 {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "task has unknown-cost reservation pending reconciliation".into(),
            });
        }
        if task.active_reservation_id.is_some() {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "task already has an active reservation".into(),
            });
        }
        if self
            .attempts
            .values()
            .any(|a| a.task_id == task_id && a.execution_status == ExecutionStatus::Running)
        {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "cannot reserve budget while an attempt is still running".into(),
            });
        }
        if self.reservations.values().any(|r| {
            r.task_id == task_id
                && matches!(
                    r.status,
                    ReservationStatus::Active { .. } | ReservationStatus::UnknownPending { .. }
                )
        }) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "task already has an active or unknown-pending reservation".into(),
            });
        }
        if self.reservations.contains_key(&reservation_id) {
            return Err(CoreError::ReservationAlreadyExists { reservation_id });
        }
        let account = self
            .budgets
            .get(&unit)
            .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
        if amount == 0 {
            return Err(CoreError::InvalidAmount {
                field: "reserve_amount",
                reason: "must be greater than zero".into(),
            });
        }
        if account.available < amount {
            return Err(CoreError::InsufficientBudget {
                unit,
                requested: amount,
                available: account.available,
            });
        }
        Ok((
            vec![EventPayload::BudgetReserved {
                reservation_id,
                task_id,
                unit,
                amount,
            }],
            vec![],
        ))
    }

    fn plan_dispatch_attempt(
        &self,
        run_id: &str,
        task_id: String,
        attempt_id: String,
        reservation_id: String,
        baseline_commit: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        validate_id("task_id", &task_id)?;
        validate_id("attempt_id", &attempt_id)?;
        validate_id("reservation_id", &reservation_id)?;
        validate_id("baseline_commit", &baseline_commit)?;
        let task = self.require_task(&task_id)?;
        if self.attempts.contains_key(&attempt_id) {
            return Err(CoreError::AttemptAlreadyExists { attempt_id });
        }
        if task.unknown_pending_reservations > 0 {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "cannot dispatch while unknown cost awaits reconciliation".into(),
            });
        }
        if !matches!(task.phase, TaskPhase::Reserved) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: format!(
                    "task must be in reserved phase before dispatch (got {:?})",
                    task.phase
                ),
            });
        }
        if task.active_reservation_id.as_deref() != Some(reservation_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "reservation does not match task's active reservation".into(),
            });
        }
        if self
            .attempts
            .values()
            .any(|a| a.task_id == task_id && a.execution_status == ExecutionStatus::Running)
        {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "cannot dispatch while another attempt is still running".into(),
            });
        }
        let res = self.require_reservation(&reservation_id)?;
        if res.task_id != task_id {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "reservation belongs to a different task".into(),
            });
        }
        if !matches!(res.status, ReservationStatus::Active { .. }) || res.attempt_id.is_some() {
            return Err(CoreError::ReservationNotActive {
                reservation_id,
                status: res.status.label().to_string(),
            });
        }
        let attempt_number =
            task.attempt_count
                .checked_add(1)
                .ok_or_else(|| CoreError::ArithmeticOverflow {
                    context: format!("attempt_count for task {task_id}"),
                })?;
        Ok((
            vec![EventPayload::AttemptDispatched {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                reservation_id,
                attempt_number,
                baseline_commit: baseline_commit.clone(),
            }],
            vec![Effect::ExecuteCandidate {
                task_id,
                attempt_id,
                baseline_commit,
            }],
        ))
    }

    fn plan_finish_execution(
        &self,
        run_id: &str,
        task_id: String,
        attempt_id: String,
        status: ExecutionStatus,
        summary: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let task = self.require_task(&task_id)?;
        let attempt = self.require_attempt(&task_id, &attempt_id)?;
        if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "attempt is not currently running".into(),
            });
        }
        check_execution_finish_preconditions(task.phase, attempt.execution_status, status)
            .map_err(|reason| CoreError::InvalidTransition {
                task_id: task_id.clone(),
                reason: reason.into(),
            })?;
        let effects = if status == ExecutionStatus::Succeeded {
            vec![Effect::RunVerification {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
            }]
        } else {
            vec![]
        };
        Ok((
            vec![EventPayload::ExecutionFinished {
                task_id,
                attempt_id,
                status,
                summary,
            }],
            effects,
        ))
    }

    fn plan_record_verification(
        &self,
        run_id: &str,
        input: VerificationInput,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        let VerificationInput {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } = input;
        self.require_initialized(run_id)?;
        let task = self.require_task(&task_id)?;
        let attempt = self.require_attempt(&task_id, &attempt_id)?;
        if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "verification requires a succeeded active attempt in verifying phase"
                    .into(),
            });
        }
        check_verification_preconditions(
            task.phase,
            attempt.execution_status,
            status,
            exit_code,
            tests_run,
            tests_failed,
        )
        .map_err(|reason| CoreError::InvalidTransition {
            task_id: task_id.clone(),
            reason: reason.into(),
        })?;
        let effects = if status == VerificationStatus::Passed {
            vec![Effect::CheckBaseline {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                expected_commit: attempt.baseline_commit.clone(),
            }]
        } else {
            vec![]
        };
        Ok((
            vec![EventPayload::VerificationRecorded {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            }],
            effects,
        ))
    }

    fn plan_cancel_task(
        &self,
        run_id: &str,
        task_id: String,
        reason: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let task = self.require_task(&task_id)?;
        if matches!(
            task.phase,
            TaskPhase::Completed | TaskPhase::Cancelled | TaskPhase::ReconciliationPending
        ) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: format!("cannot cancel task in phase {:?}", task.phase),
            });
        }
        if task.unknown_pending_reservations > 0 {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "cannot cancel task while unknown-cost reservation awaits reconciliation"
                    .into(),
            });
        }
        let active_res = task
            .active_reservation_id
            .as_deref()
            .and_then(|res_id| self.reservations.get(res_id))
            .and_then(|res| match res.status {
                ReservationStatus::Active { amount } => Some((res, amount)),
                _ => None,
            });
        if let Some((res, amount)) = active_res
            && res.attempt_id.is_some()
        {
            let mut payloads = Vec::new();
            if let Some(aid) = &task.active_attempt_id
                && self
                    .attempts
                    .get(aid)
                    .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
            {
                payloads.push(EventPayload::ExecutionFinished {
                    task_id: task_id.clone(),
                    attempt_id: aid.clone(),
                    status: ExecutionStatus::Cancelled,
                    summary: format!("task cancelled while running: {reason}"),
                });
            }
            payloads.push(EventPayload::TaskCancelled {
                task_id: task_id.clone(),
                reason: reason.clone(),
            });
            payloads.push(EventPayload::BudgetMarkedUnknown {
                reservation_id: res.reservation_id.clone(),
                task_id: task_id.clone(),
                unit: res.unit.clone(),
                held_amount: amount,
                reason: format!("task cancelled after dispatch before cost confirmation: {reason}"),
            });
            return Ok((
                payloads,
                vec![Effect::AwaitReconciliation {
                    task_id,
                    reservation_id: res.reservation_id.clone(),
                    unit: res.unit.clone(),
                    held_amount: amount,
                    reason,
                }],
            ));
        }
        let mut payloads = Vec::new();
        if let Some((res, amount)) = active_res {
            payloads.push(EventPayload::BudgetReleased {
                reservation_id: res.reservation_id.clone(),
                task_id: task_id.clone(),
                unit: res.unit.clone(),
                released_amount: amount,
                reason: format!("task cancelled before dispatch: {reason}"),
            });
        }
        payloads.push(EventPayload::TaskCancelled { task_id, reason });
        Ok((payloads, vec![]))
    }
}
