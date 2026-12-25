//! Delivery-phase and budget-lifecycle command planning for [`KernelState`].

use super::{
    KernelState, check_baseline_check_preconditions, check_delivery_preconditions,
    check_mark_unknown_preconditions, check_merge_preconditions, check_post_merge_preconditions,
};
use crate::budget::ReservationStatus;
use crate::error::CoreError;
use crate::events::{Command, Effect, EventPayload};
use crate::types::{ExecutionStatus, MergeStatus, TaskPhase, VerificationStatus, validate_id};

struct BaselineCheckInput {
    task_id: String,
    attempt_id: String,
    observed_commit: String,
    clean: bool,
    reason: Option<String>,
}

struct MergeInput {
    task_id: String,
    attempt_id: String,
    status: MergeStatus,
    merged_commit: Option<String>,
    patch_path: Option<String>,
    diagnostic: Option<String>,
}

struct PostMergeVerificationInput {
    task_id: String,
    attempt_id: String,
    status: VerificationStatus,
    exit_code: Option<i32>,
    tests_run: u32,
    tests_failed: u32,
    summary: String,
}

impl KernelState {
    pub(super) fn plan_delivery_command(
        &self,
        run_id: &str,
        cmd: Command,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        match cmd {
            Command::RecordBaselineCheck {
                task_id,
                attempt_id,
                observed_commit,
                clean,
                reason,
            } => self.plan_record_baseline_check(
                run_id,
                BaselineCheckInput {
                    task_id,
                    attempt_id,
                    observed_commit,
                    clean,
                    reason,
                },
            ),
            Command::RecordMerge {
                task_id,
                attempt_id,
                status,
                merged_commit,
                patch_path,
                diagnostic,
            } => self.plan_record_merge(
                run_id,
                MergeInput {
                    task_id,
                    attempt_id,
                    status,
                    merged_commit,
                    patch_path,
                    diagnostic,
                },
            ),
            Command::RecordPostMergeVerification {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => self.plan_record_post_merge_verification(
                run_id,
                PostMergeVerificationInput {
                    task_id,
                    attempt_id,
                    status,
                    exit_code,
                    tests_run,
                    tests_failed,
                    summary,
                },
            ),
            Command::RecordDelivery {
                task_id,
                attempt_id,
            } => self.plan_record_delivery(run_id, task_id, attempt_id),
            _ => unreachable!("non-delivery command routed to plan_delivery_command"),
        }
    }

    pub(super) fn plan_budget_lifecycle_command(
        &self,
        run_id: &str,
        cmd: Command,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        match cmd {
            Command::SettleBudget {
                reservation_id,
                actual_amount,
                note,
            } => self.plan_settle_budget(run_id, reservation_id, actual_amount, note),
            Command::MarkBudgetUnknown {
                reservation_id,
                reason,
            } => self.plan_mark_budget_unknown(run_id, reservation_id, reason),
            Command::ReconcileBudgetUnknown {
                reservation_id,
                actual_amount,
                note,
            } => self.plan_reconcile_budget_unknown(run_id, reservation_id, actual_amount, note),
            Command::ReleaseBudget {
                reservation_id,
                reason,
            } => self.plan_release_budget(run_id, reservation_id, reason),
            _ => unreachable!("non-budget command routed to plan_budget_lifecycle_command"),
        }
    }

    fn plan_record_baseline_check(
        &self,
        run_id: &str,
        input: BaselineCheckInput,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        let BaselineCheckInput {
            task_id,
            attempt_id,
            observed_commit,
            clean,
            reason,
        } = input;
        self.require_initialized(run_id)?;
        validate_id("observed_commit", &observed_commit)?;
        let task = self.require_task(&task_id)?;
        let attempt = self.require_attempt(&task_id, &attempt_id)?;
        if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "baseline check requires passed verification in merging phase".into(),
            });
        }
        check_baseline_check_preconditions(
            task.phase,
            attempt.verification_status,
            clean,
            observed_commit == attempt.baseline_commit,
        )
        .map_err(|reason| CoreError::InvalidTransition {
            task_id: task_id.clone(),
            reason: reason.into(),
        })?;
        let effects = if clean {
            vec![Effect::MergeCandidate {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
            }]
        } else {
            vec![Effect::PreservePatch {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                patch_path: None,
                reason: reason.clone().unwrap_or_else(|| "baseline drifted".into()),
            }]
        };
        Ok((
            vec![EventPayload::BaselineChecked {
                task_id,
                attempt_id,
                observed_commit,
                clean,
                reason,
            }],
            effects,
        ))
    }

    fn plan_record_merge(
        &self,
        run_id: &str,
        input: MergeInput,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let task = self.require_task(&input.task_id)?;
        let attempt = self.require_attempt(&input.task_id, &input.attempt_id)?;
        if task.active_attempt_id.as_deref() != Some(input.attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id: input.task_id,
                reason: "merge requires passed verification for the active attempt".into(),
            });
        }
        check_merge_preconditions(
            task.phase,
            attempt.verification_status,
            attempt.baseline_clean,
            attempt.merge_status,
            task.unknown_pending_reservations,
            input.status,
            input.merged_commit.is_some(),
        )
        .map_err(|reason| CoreError::InvalidTransition {
            task_id: input.task_id.clone(),
            reason: reason.into(),
        })?;
        build_merge_plan(input)
    }

    fn plan_record_post_merge_verification(
        &self,
        run_id: &str,
        input: PostMergeVerificationInput,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        let PostMergeVerificationInput {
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
                reason: "post-merge verification requires an applied merge in reverifying phase"
                    .into(),
            });
        }
        check_post_merge_preconditions(
            task.phase,
            attempt.merge_status,
            status,
            exit_code,
            tests_run,
            tests_failed,
        )
        .map_err(|reason| CoreError::InvalidTransition {
            task_id: task_id.clone(),
            reason: reason.into(),
        })?;
        let effects = if status == VerificationStatus::Failed {
            vec![Effect::RollbackMerge {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                merged_commit: attempt.merged_commit.clone(),
            }]
        } else {
            vec![]
        };
        Ok((
            vec![EventPayload::PostMergeVerificationRecorded {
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

    fn plan_record_delivery(
        &self,
        run_id: &str,
        task_id: String,
        attempt_id: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let task = self.require_task(&task_id)?;
        let attempt = self.require_attempt(&task_id, &attempt_id)?;
        if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
            return Err(CoreError::InvalidTransition {
                task_id,
                reason: "delivery must reference the active attempt".into(),
            });
        }
        check_delivery_preconditions(
            attempt.execution_status,
            attempt.verification_status,
            attempt.baseline_clean,
            attempt.merge_status,
            attempt.post_merge_verification_status,
            task.unknown_pending_reservations,
        )
        .map_err(|reason| CoreError::InvalidTransition {
            task_id: task_id.clone(),
            reason: reason.into(),
        })?;
        Ok((
            vec![EventPayload::DeliveryRecorded {
                task_id,
                attempt_id,
            }],
            vec![],
        ))
    }

    fn plan_settle_budget(
        &self,
        run_id: &str,
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let res = self.require_reservation(&reservation_id)?;
        let held = match &res.status {
            ReservationStatus::Active { amount } => *amount,
            other => {
                return Err(CoreError::ReservationNotActive {
                    reservation_id,
                    status: other.label().to_string(),
                });
            }
        };
        if let Some(aid) = &res.attempt_id
            && self
                .attempts
                .get(aid)
                .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
        {
            return Err(CoreError::InvalidTransition {
                task_id: res.task_id.clone(),
                reason: "cannot settle budget while dispatched attempt is still running; finish execution or mark budget unknown first".into(),
            });
        }
        let account = self
            .budgets
            .get(&res.unit)
            .ok_or_else(|| CoreError::BudgetUnitNotFound {
                unit: res.unit.clone(),
            })?;
        if actual_amount > held {
            let extra = actual_amount - held;
            if account.available < extra {
                return Err(CoreError::BudgetOverrun {
                    unit: res.unit.clone(),
                    reserved: held,
                    actual: actual_amount,
                    available: account.available,
                });
            }
        }
        Ok((
            vec![EventPayload::BudgetSettled {
                reservation_id,
                task_id: res.task_id.clone(),
                unit: res.unit.clone(),
                reserved_amount: held,
                actual_amount,
                note,
            }],
            vec![],
        ))
    }

    fn plan_mark_budget_unknown(
        &self,
        run_id: &str,
        reservation_id: String,
        reason: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let res = self.require_reservation(&reservation_id)?;
        let held = match &res.status {
            ReservationStatus::Active { amount } => *amount,
            other => {
                return Err(CoreError::ReservationNotActive {
                    reservation_id,
                    status: other.label().to_string(),
                });
            }
        };
        let task = self.require_task(&res.task_id)?;
        let attempt_delivery = res
            .attempt_id
            .as_deref()
            .and_then(|aid| self.attempts.get(aid))
            .map(|a| a.delivery_status);
        check_mark_unknown_preconditions(task.four_state.delivery_status, attempt_delivery)
            .map_err(|reason| CoreError::InvalidTransition {
                task_id: res.task_id.clone(),
                reason: reason.into(),
            })?;
        let mut payloads = Vec::new();
        if let Some(aid) = &res.attempt_id
            && self
                .attempts
                .get(aid)
                .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
        {
            payloads.push(EventPayload::ExecutionFinished {
                task_id: res.task_id.clone(),
                attempt_id: aid.clone(),
                status: ExecutionStatus::Failed,
                summary: format!("execution stopped with unknown cost: {reason}"),
            });
        }
        payloads.push(EventPayload::BudgetMarkedUnknown {
            reservation_id: reservation_id.clone(),
            task_id: res.task_id.clone(),
            unit: res.unit.clone(),
            held_amount: held,
            reason: reason.clone(),
        });
        Ok((
            payloads,
            vec![Effect::AwaitReconciliation {
                task_id: res.task_id.clone(),
                reservation_id,
                unit: res.unit.clone(),
                held_amount: held,
                reason,
            }],
        ))
    }

    fn plan_reconcile_budget_unknown(
        &self,
        run_id: &str,
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let res = self.require_reservation(&reservation_id)?;
        let held = match &res.status {
            ReservationStatus::UnknownPending { held, .. } => *held,
            other => {
                return Err(CoreError::ReservationNotUnknownPending {
                    reservation_id,
                    status: other.label().to_string(),
                });
            }
        };
        let account = self
            .budgets
            .get(&res.unit)
            .ok_or_else(|| CoreError::BudgetUnitNotFound {
                unit: res.unit.clone(),
            })?;
        if actual_amount > held {
            let extra = actual_amount - held;
            if account.available < extra {
                return Err(CoreError::BudgetOverrun {
                    unit: res.unit.clone(),
                    reserved: held,
                    actual: actual_amount,
                    available: account.available,
                });
            }
        }
        Ok((
            vec![EventPayload::BudgetUnknownReconciled {
                reservation_id,
                task_id: res.task_id.clone(),
                unit: res.unit.clone(),
                held_amount: held,
                actual_amount,
                note,
            }],
            vec![],
        ))
    }

    fn plan_release_budget(
        &self,
        run_id: &str,
        reservation_id: String,
        reason: String,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        self.require_initialized(run_id)?;
        let res = self.require_reservation(&reservation_id)?;
        let held = match &res.status {
            ReservationStatus::Active { amount } => *amount,
            other => {
                return Err(CoreError::ReservationNotActive {
                    reservation_id,
                    status: other.label().to_string(),
                });
            }
        };
        if res.attempt_id.is_some() {
            return Err(CoreError::InvalidTransition {
                task_id: res.task_id.clone(),
                reason: "cannot release budget reservation after attempt was dispatched; settle confirmed cost or mark budget unknown instead".into(),
            });
        }
        let task = self.require_task(&res.task_id)?;
        if task.phase != TaskPhase::Reserved
            || self
                .attempts
                .values()
                .any(|a| a.task_id == res.task_id && a.execution_status == ExecutionStatus::Running)
        {
            return Err(CoreError::InvalidTransition {
                task_id: res.task_id.clone(),
                reason: format!(
                    "cannot release budget when task phase is {:?} or an attempt is running",
                    task.phase
                ),
            });
        }
        Ok((
            vec![EventPayload::BudgetReleased {
                reservation_id,
                task_id: res.task_id.clone(),
                unit: res.unit.clone(),
                released_amount: held,
                reason,
            }],
            vec![],
        ))
    }
}

fn build_merge_plan(input: MergeInput) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
    let MergeInput {
        task_id,
        attempt_id,
        status,
        merged_commit,
        patch_path,
        diagnostic,
    } = input;
    match status {
        MergeStatus::Applied => {
            let commit = merged_commit
                .clone()
                .ok_or_else(|| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: "applied merge requires merged_commit".into(),
                })?;
            validate_id("merged_commit", &commit)?;
            Ok((
                vec![EventPayload::MergeRecorded {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    status,
                    merged_commit: Some(commit.clone()),
                    patch_path,
                    diagnostic,
                }],
                vec![Effect::RunPostMergeVerification {
                    task_id,
                    attempt_id,
                    merged_commit: commit,
                }],
            ))
        }
        MergeStatus::Conflict | MergeStatus::Drifted | MergeStatus::Failed => {
            let reason = diagnostic
                .clone()
                .unwrap_or_else(|| format!("merge {status:?}"));
            Ok((
                vec![EventPayload::MergeRecorded {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    status,
                    merged_commit,
                    patch_path: patch_path.clone(),
                    diagnostic,
                }],
                vec![Effect::PreservePatch {
                    task_id,
                    attempt_id,
                    patch_path,
                    reason,
                }],
            ))
        }
        MergeStatus::RolledBack => Ok((
            vec![EventPayload::MergeRecorded {
                task_id,
                attempt_id,
                status,
                merged_commit,
                patch_path,
                diagnostic,
            }],
            vec![],
        )),
        MergeStatus::Pending | MergeStatus::NotApplicable => Err(CoreError::InvalidTransition {
            task_id,
            reason: format!("invalid recorded merge status: {status:?}"),
        }),
    }
}
