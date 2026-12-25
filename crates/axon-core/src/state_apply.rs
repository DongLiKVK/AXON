//! Deterministic event-payload application for [`KernelState`].

use super::{AttemptRecord, KernelState, TaskRecord};
use crate::budget::{BudgetAccount, Reservation, ReservationStatus};
use crate::error::CoreError;
use crate::events::EventPayload;
use crate::types::{
    DeliveryStatus, ExecutionStatus, FourState, MergeStatus, TaskPhase, VerificationStatus,
};

impl KernelState {
    fn budget_mut(&mut self, unit: &str) -> Result<&mut BudgetAccount, CoreError> {
        self.budgets
            .get_mut(unit)
            .ok_or_else(|| CoreError::BudgetUnitNotFound {
                unit: unit.to_string(),
            })
    }

    fn reservation_mut(&mut self, reservation_id: &str) -> Result<&mut Reservation, CoreError> {
        self.reservations
            .get_mut(reservation_id)
            .ok_or_else(|| CoreError::ReservationNotFound {
                reservation_id: reservation_id.to_string(),
            })
    }

    fn task_mut(&mut self, task_id: &str) -> Result<&mut TaskRecord, CoreError> {
        self.tasks
            .get_mut(task_id)
            .ok_or_else(|| CoreError::TaskNotFound {
                task_id: task_id.to_string(),
            })
    }

    fn attempt_mut(&mut self, attempt_id: &str) -> Result<&mut AttemptRecord, CoreError> {
        self.attempts
            .get_mut(attempt_id)
            .ok_or_else(|| CoreError::AttemptNotFound {
                attempt_id: attempt_id.to_string(),
            })
    }

    pub(super) fn apply_payload(
        &mut self,
        run_id: &str,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::RunInitialized { .. }
            | EventPayload::TaskCreated { .. }
            | EventPayload::TaskCancelled { .. } => {
                self.apply_run_and_task_event(run_id, timestamp_ms, payload)
            }
            EventPayload::BudgetReserved { .. }
            | EventPayload::BudgetSettled { .. }
            | EventPayload::BudgetMarkedUnknown { .. }
            | EventPayload::BudgetUnknownReconciled { .. }
            | EventPayload::BudgetReleased { .. } => self.apply_budget_event(timestamp_ms, payload),
            EventPayload::AttemptDispatched { .. }
            | EventPayload::ExecutionFinished { .. }
            | EventPayload::VerificationRecorded { .. } => {
                self.apply_attempt_and_verify_event(timestamp_ms, payload)
            }
            EventPayload::BaselineChecked { .. }
            | EventPayload::MergeRecorded { .. }
            | EventPayload::PostMergeVerificationRecorded { .. }
            | EventPayload::DeliveryRecorded { .. } => {
                self.apply_delivery_event(timestamp_ms, payload)
            }
        }
    }

    fn apply_run_and_task_event(
        &mut self,
        run_id: &str,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::RunInitialized { budgets } => {
                if self.initialized {
                    return Err(CoreError::RunAlreadyInitialized {
                        run_id: self.run_id.clone(),
                    });
                }
                self.initialized = true;
                self.run_id = run_id.to_string();
                for spec in budgets {
                    if self.budgets.contains_key(&spec.unit) {
                        return Err(CoreError::BudgetUnitAlreadyExists {
                            unit: spec.unit.clone(),
                        });
                    }
                    let account = BudgetAccount::new(spec.clone())?;
                    self.budgets.insert(spec.unit.clone(), account);
                }
            }
            EventPayload::TaskCreated { task_id, title } => {
                if self.tasks.contains_key(task_id) {
                    return Err(CoreError::TaskAlreadyExists {
                        task_id: task_id.clone(),
                    });
                }
                self.tasks.insert(
                    task_id.clone(),
                    TaskRecord {
                        task_id: task_id.clone(),
                        title: title.clone(),
                        phase: TaskPhase::Pending,
                        four_state: FourState::default(),
                        attempt_count: 0,
                        active_attempt_id: None,
                        active_reservation_id: None,
                        baseline_commit: None,
                        baseline_clean: None,
                        merged_commit: None,
                        post_merge_verified: None,
                        patch_path: None,
                        last_diagnostic: None,
                        unknown_pending_reservations: 0,
                        cancel_requested: false,
                        created_at_ms: timestamp_ms,
                        updated_at_ms: timestamp_ms,
                    },
                );
            }
            EventPayload::TaskCancelled { task_id, reason } => {
                let task = self.task_mut(task_id)?;
                task.cancel_requested = true;
                task.phase = TaskPhase::Cancelled;
                if matches!(
                    task.four_state.execution_status,
                    ExecutionStatus::NotStarted | ExecutionStatus::Running
                ) {
                    task.four_state.execution_status = ExecutionStatus::Cancelled;
                }
                if task.four_state.merge_status == MergeStatus::Pending {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                }
                if task.four_state.delivery_status == DeliveryStatus::Pending {
                    task.four_state.delivery_status = DeliveryStatus::Failed;
                }
                task.last_diagnostic = Some(format!("cancelled: {reason}"));
                task.updated_at_ms = timestamp_ms;
            }
            _ => unreachable!("non-run/task payload routed to apply_run_and_task_event"),
        }
        Ok(())
    }

    fn apply_budget_event(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::BudgetReserved {
                reservation_id,
                task_id,
                unit,
                amount,
            } => {
                self.budget_mut(unit)?.apply_reserve(*amount)?;
                self.reservations.insert(
                    reservation_id.clone(),
                    Reservation {
                        reservation_id: reservation_id.clone(),
                        task_id: task_id.clone(),
                        attempt_id: None,
                        unit: unit.clone(),
                        reserved_amount: *amount,
                        status: ReservationStatus::Active { amount: *amount },
                        created_at_ms: timestamp_ms,
                        updated_at_ms: timestamp_ms,
                    },
                );
                let task = self.task_mut(task_id)?;
                task.active_reservation_id = Some(reservation_id.clone());
                task.phase = TaskPhase::Reserved;
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            EventPayload::BudgetSettled {
                reservation_id,
                task_id,
                unit,
                reserved_amount,
                actual_amount,
                note: _,
            } => {
                self.budget_mut(unit)?
                    .apply_settle(*reserved_amount, *actual_amount)?;
                let res = self.reservation_mut(reservation_id)?;
                res.status = ReservationStatus::Settled {
                    reserved: *reserved_amount,
                    actual: *actual_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self.task_mut(task_id)?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            EventPayload::BudgetMarkedUnknown { .. }
            | EventPayload::BudgetUnknownReconciled { .. } => {
                self.apply_budget_unknown_event(timestamp_ms, payload)
            }
            EventPayload::BudgetReleased {
                reservation_id,
                task_id,
                unit,
                released_amount,
                reason: _,
            } => {
                self.budget_mut(unit)?.apply_release(*released_amount)?;
                let res = self.reservation_mut(reservation_id)?;
                res.status = ReservationStatus::Released {
                    amount: *released_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self.task_mut(task_id)?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                if task.phase == TaskPhase::Reserved {
                    task.phase = if task.attempt_count == 0 {
                        TaskPhase::Pending
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            _ => unreachable!("non-budget payload routed to apply_budget_event"),
        }
    }

    fn apply_budget_unknown_event(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::BudgetMarkedUnknown {
                reservation_id,
                task_id,
                unit,
                held_amount,
                reason,
            } => {
                self.budget_mut(unit)?.apply_mark_unknown(*held_amount)?;
                let res = self.reservation_mut(reservation_id)?;
                res.status = ReservationStatus::UnknownPending {
                    held: *held_amount,
                    reason: reason.clone(),
                };
                res.updated_at_ms = timestamp_ms;
                let task = self.task_mut(task_id)?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                task.unknown_pending_reservations = task
                    .unknown_pending_reservations
                    .checked_add(1)
                    .ok_or_else(|| CoreError::ArithmeticOverflow {
                        context: format!("unknown_pending_reservations for task {task_id}"),
                    })?;
                task.phase = TaskPhase::ReconciliationPending;
                task.last_diagnostic = Some(format!("budget unknown: {reason}"));
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BudgetUnknownReconciled {
                reservation_id,
                task_id,
                unit,
                held_amount,
                actual_amount,
                note: _,
            } => {
                self.budget_mut(unit)?
                    .apply_reconcile_unknown(*held_amount, *actual_amount)?;
                let res = self.reservation_mut(reservation_id)?;
                res.status = ReservationStatus::Settled {
                    reserved: *held_amount,
                    actual: *actual_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self.task_mut(task_id)?;
                task.unknown_pending_reservations =
                    task.unknown_pending_reservations.saturating_sub(1);
                if task.phase == TaskPhase::ReconciliationPending
                    && task.unknown_pending_reservations == 0
                {
                    task.phase = if task.four_state.delivery_status == DeliveryStatus::Delivered {
                        TaskPhase::Completed
                    } else if task.cancel_requested
                        || task.four_state.execution_status == ExecutionStatus::Cancelled
                    {
                        TaskPhase::Cancelled
                    } else if task.four_state.merge_status == MergeStatus::Applied
                        && task.post_merge_verified.is_none()
                    {
                        TaskPhase::Reverifying
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
            }
            _ => unreachable!("non-unknown-budget payload routed to apply_budget_unknown_event"),
        }
        Ok(())
    }

    fn apply_attempt_and_verify_event(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::AttemptDispatched { .. } => {
                self.apply_attempt_dispatched(timestamp_ms, payload)
            }
            EventPayload::ExecutionFinished {
                task_id,
                attempt_id,
                status,
                summary,
            } => {
                let attempt = self.attempt_mut(attempt_id)?;
                attempt.execution_status = *status;
                attempt.diagnostic = Some(summary.clone());
                if *status != ExecutionStatus::Succeeded {
                    attempt.merge_status = MergeStatus::NotApplicable;
                    attempt.delivery_status = DeliveryStatus::Failed;
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self.task_mut(task_id)?;
                task.four_state.execution_status = *status;
                task.four_state.verification_status = VerificationStatus::NotRun;
                task.last_diagnostic = Some(summary.clone());
                if *status == ExecutionStatus::Succeeded {
                    task.phase = TaskPhase::Verifying;
                } else {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                    task.four_state.delivery_status = DeliveryStatus::Failed;
                    task.phase = if *status == ExecutionStatus::Cancelled {
                        TaskPhase::Cancelled
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            EventPayload::VerificationRecorded {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                let attempt = self.attempt_mut(attempt_id)?;
                attempt.verification_status = *status;
                attempt.verification_exit_code = *exit_code;
                attempt.verification_tests_run = *tests_run;
                attempt.verification_tests_failed = *tests_failed;
                attempt.diagnostic = Some(summary.clone());
                if *status == VerificationStatus::Failed {
                    attempt.merge_status = MergeStatus::NotApplicable;
                    attempt.delivery_status = DeliveryStatus::Pending;
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self.task_mut(task_id)?;
                task.four_state.verification_status = *status;
                task.last_diagnostic = Some(summary.clone());
                if *status == VerificationStatus::Passed {
                    task.phase = TaskPhase::Merging;
                } else {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                    task.four_state.delivery_status = DeliveryStatus::Pending;
                    task.phase = TaskPhase::Failed;
                }
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            _ => unreachable!("non-attempt/verify payload routed to apply_attempt_and_verify"),
        }
    }

    fn apply_attempt_dispatched(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        let EventPayload::AttemptDispatched {
            task_id,
            attempt_id,
            reservation_id,
            attempt_number,
            baseline_commit,
        } = payload
        else {
            unreachable!("non-dispatch payload routed to apply_attempt_dispatched");
        };

        let res = self.reservation_mut(reservation_id)?;
        res.attempt_id = Some(attempt_id.clone());
        res.updated_at_ms = timestamp_ms;

        self.attempts.insert(
            attempt_id.clone(),
            AttemptRecord {
                attempt_id: attempt_id.clone(),
                task_id: task_id.clone(),
                attempt_number: *attempt_number,
                reservation_id: reservation_id.clone(),
                baseline_commit: baseline_commit.clone(),
                observed_baseline_commit: None,
                baseline_clean: None,
                merged_commit: None,
                patch_path: None,
                execution_status: ExecutionStatus::Running,
                verification_status: VerificationStatus::NotRun,
                verification_exit_code: None,
                verification_tests_run: 0,
                verification_tests_failed: 0,
                merge_status: MergeStatus::Pending,
                post_merge_verification_status: VerificationStatus::NotRun,
                post_merge_exit_code: None,
                post_merge_tests_run: 0,
                post_merge_tests_failed: 0,
                delivery_status: DeliveryStatus::Pending,
                diagnostic: None,
                started_at_ms: timestamp_ms,
                updated_at_ms: timestamp_ms,
            },
        );
        let task = self.task_mut(task_id)?;
        task.attempt_count = *attempt_number;
        task.active_attempt_id = Some(attempt_id.clone());
        task.baseline_commit = Some(baseline_commit.clone());
        task.baseline_clean = None;
        task.merged_commit = None;
        task.post_merge_verified = None;
        task.patch_path = None;
        task.last_diagnostic = None;
        task.phase = TaskPhase::Running;
        task.four_state = FourState {
            execution_status: ExecutionStatus::Running,
            verification_status: VerificationStatus::NotRun,
            merge_status: MergeStatus::Pending,
            delivery_status: DeliveryStatus::Pending,
        };
        task.updated_at_ms = timestamp_ms;
        Ok(())
    }

    fn apply_delivery_event(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::BaselineChecked {
                task_id,
                attempt_id,
                observed_commit,
                clean,
                reason,
            } => {
                let attempt = self.attempt_mut(attempt_id)?;
                attempt.observed_baseline_commit = Some(observed_commit.clone());
                attempt.baseline_clean = Some(*clean);
                if !clean {
                    attempt.merge_status = MergeStatus::Drifted;
                    attempt.delivery_status = DeliveryStatus::Blocked;
                    attempt.diagnostic = reason.clone();
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self.task_mut(task_id)?;
                task.baseline_clean = Some(*clean);
                if !clean {
                    task.four_state.merge_status = MergeStatus::Drifted;
                    task.four_state.delivery_status = DeliveryStatus::Blocked;
                    task.last_diagnostic = reason.clone();
                    task.phase = TaskPhase::Failed;
                }
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            EventPayload::MergeRecorded { .. } => self.apply_merge_recorded(timestamp_ms, payload),
            EventPayload::PostMergeVerificationRecorded {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                let attempt = self.attempt_mut(attempt_id)?;
                attempt.post_merge_verification_status = *status;
                attempt.post_merge_exit_code = *exit_code;
                attempt.post_merge_tests_run = *tests_run;
                attempt.post_merge_tests_failed = *tests_failed;
                attempt.diagnostic = Some(summary.clone());
                attempt.updated_at_ms = timestamp_ms;

                let task = self.task_mut(task_id)?;
                task.post_merge_verified = Some(*status == VerificationStatus::Passed);
                task.last_diagnostic = Some(summary.clone());
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            EventPayload::DeliveryRecorded {
                task_id,
                attempt_id,
            } => {
                let attempt = self.attempt_mut(attempt_id)?;
                attempt.delivery_status = DeliveryStatus::Delivered;
                attempt.updated_at_ms = timestamp_ms;

                let task = self.task_mut(task_id)?;
                task.four_state.delivery_status = DeliveryStatus::Delivered;
                task.phase = TaskPhase::Completed;
                task.updated_at_ms = timestamp_ms;
                Ok(())
            }
            _ => unreachable!("non-delivery payload routed to apply_delivery_event"),
        }
    }

    fn apply_merge_recorded(
        &mut self,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        let EventPayload::MergeRecorded {
            task_id,
            attempt_id,
            status,
            merged_commit,
            patch_path,
            diagnostic,
        } = payload
        else {
            unreachable!("non-merge payload routed to apply_merge_recorded");
        };

        let attempt = self.attempt_mut(attempt_id)?;
        attempt.merge_status = *status;
        if let Some(c) = merged_commit {
            attempt.merged_commit = Some(c.clone());
        }
        if let Some(p) = patch_path {
            attempt.patch_path = Some(p.clone());
        }
        if let Some(d) = diagnostic {
            attempt.diagnostic = Some(d.clone());
        }
        match status {
            MergeStatus::Conflict | MergeStatus::Drifted => {
                attempt.delivery_status = DeliveryStatus::Blocked;
            }
            MergeStatus::Failed => {
                attempt.delivery_status = DeliveryStatus::Failed;
            }
            MergeStatus::RolledBack => {
                attempt.delivery_status = DeliveryStatus::RolledBack;
            }
            _ => {}
        }
        attempt.updated_at_ms = timestamp_ms;

        let task = self.task_mut(task_id)?;
        task.four_state.merge_status = *status;
        if let Some(c) = merged_commit {
            task.merged_commit = Some(c.clone());
        }
        if let Some(p) = patch_path {
            task.patch_path = Some(p.clone());
        }
        if let Some(d) = diagnostic {
            task.last_diagnostic = Some(d.clone());
        }
        match status {
            MergeStatus::Applied => {
                task.phase = TaskPhase::Reverifying;
            }
            MergeStatus::Conflict | MergeStatus::Drifted => {
                task.four_state.delivery_status = DeliveryStatus::Blocked;
                task.phase = TaskPhase::Failed;
            }
            MergeStatus::Failed => {
                task.four_state.delivery_status = DeliveryStatus::Failed;
                task.phase = TaskPhase::Failed;
            }
            MergeStatus::RolledBack => {
                task.four_state.delivery_status = DeliveryStatus::RolledBack;
                task.phase = if task.unknown_pending_reservations > 0 {
                    TaskPhase::ReconciliationPending
                } else {
                    TaskPhase::Failed
                };
            }
            MergeStatus::Pending | MergeStatus::NotApplicable => {}
        }
        task.updated_at_ms = timestamp_ms;
        Ok(())
    }
}
