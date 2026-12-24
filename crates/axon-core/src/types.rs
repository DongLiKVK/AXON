//! Core identifier aliases, lifecycle phase, and four-state trusted delivery types.

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Cross-language string identifier for a run.
pub type RunId = String;
/// Cross-language string identifier for a task.
pub type TaskId = String;
/// Cross-language string identifier for an execution attempt.
pub type AttemptId = String;
/// Cross-language string identifier for a budget reservation.
pub type ReservationId = String;
/// Cross-language string identifier for an event.
pub type EventId = String;
/// Name of a budget unit (for example `demo_logical_units` or `usd_micros`).
pub type BudgetUnit = String;

/// Validate that a caller-provided identifier is non-empty and free of control chars/whitespace edges.
pub(crate) fn validate_id(field: &'static str, value: &str) -> Result<(), CoreError> {
    if value.is_empty() {
        return Err(CoreError::InvalidIdentifier {
            field,
            reason: "must not be empty".to_string(),
        });
    }
    if value.trim() != value {
        return Err(CoreError::InvalidIdentifier {
            field,
            reason: "must not have leading or trailing whitespace".to_string(),
        });
    }
    if value.chars().any(|c| c.is_control()) {
        return Err(CoreError::InvalidIdentifier {
            field,
            reason: "must not contain control characters".to_string(),
        });
    }
    Ok(())
}

/// High-level lifecycle phase for a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Pending,
    Reserved,
    Running,
    Verifying,
    Merging,
    Reverifying,
    Completed,
    Failed,
    Cancelled,
    ReconciliationPending,
}

/// Execution outcome of a worker attempt (never implies verification passed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    NotStarted,
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

/// Outcome of actually running the verification suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStatus {
    NotRun,
    Passed,
    Failed,
}

/// Outcome of checking baseline drift and merging a verified candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeStatus {
    Pending,
    NotApplicable,
    Applied,
    Conflict,
    Drifted,
    Failed,
    RolledBack,
}

/// Final delivery status (only `Delivered` after post-merge re-verification passes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    Pending,
    Delivered,
    Failed,
    RolledBack,
    Blocked,
}

/// Four-state trusted delivery status exposed in camelCase JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FourState {
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub merge_status: MergeStatus,
    pub delivery_status: DeliveryStatus,
}

impl Default for FourState {
    fn default() -> Self {
        Self {
            execution_status: ExecutionStatus::NotStarted,
            verification_status: VerificationStatus::NotRun,
            merge_status: MergeStatus::Pending,
            delivery_status: DeliveryStatus::Pending,
        }
    }
}

impl FourState {
    /// Zero-allocation check that all four-state invariants hold in isolation.
    pub fn check_invariants_static(
        &self,
        baseline_clean: Option<bool>,
        post_merge_verified: Option<bool>,
    ) -> Result<(), &'static str> {
        if self.verification_status == VerificationStatus::Passed
            && self.execution_status != ExecutionStatus::Succeeded
        {
            return Err("verification_status cannot be passed unless execution succeeded");
        }
        if self.merge_status == MergeStatus::Applied
            && (self.verification_status != VerificationStatus::Passed
                || baseline_clean != Some(true))
        {
            return Err(
                "merge_status cannot be applied without passed verification and clean baseline",
            );
        }
        if self.delivery_status == DeliveryStatus::Delivered
            && (self.execution_status != ExecutionStatus::Succeeded
                || self.verification_status != VerificationStatus::Passed
                || baseline_clean != Some(true)
                || self.merge_status != MergeStatus::Applied
                || post_merge_verified != Some(true))
        {
            return Err(
                "delivery_status cannot be delivered unless execution, verification, baseline check, merge, and post-merge verification all passed",
            );
        }
        Ok(())
    }

    /// Returns true if all four-state invariants hold in isolation.
    pub fn check_invariants(
        &self,
        baseline_clean: Option<bool>,
        post_merge_verified: Option<bool>,
    ) -> Result<(), String> {
        self.check_invariants_static(baseline_clean, post_merge_verified)
            .map_err(str::to_string)
    }
}
