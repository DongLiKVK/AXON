//! Typed errors for deterministic kernel validation and state transitions.

use thiserror::Error;

/// Errors returned by `axon-core` when a command, event, or checkpoint violates invariants.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    #[error("invalid identifier for {field}: {reason}")]
    InvalidIdentifier { field: &'static str, reason: String },

    #[error("run is already initialized: {run_id}")]
    RunAlreadyInitialized { run_id: String },

    #[error("run is not initialized: {run_id}")]
    RunNotInitialized { run_id: String },

    #[error("run id mismatch: expected {expected}, got {actual}")]
    RunIdMismatch { expected: String, actual: String },

    #[error("task already exists: {task_id}")]
    TaskAlreadyExists { task_id: String },

    #[error("task not found: {task_id}")]
    TaskNotFound { task_id: String },

    #[error("attempt already exists: {attempt_id}")]
    AttemptAlreadyExists { attempt_id: String },

    #[error("attempt not found: {attempt_id}")]
    AttemptNotFound { attempt_id: String },

    #[error("attempt {attempt_id} does not belong to task {task_id}")]
    AttemptTaskMismatch { task_id: String, attempt_id: String },

    #[error("budget unit already exists: {unit}")]
    BudgetUnitAlreadyExists { unit: String },

    #[error("budget unit not found: {unit}")]
    BudgetUnitNotFound { unit: String },

    #[error("invalid budget amount for {field}: {reason}")]
    InvalidAmount { field: &'static str, reason: String },

    #[error("reservation already exists: {reservation_id}")]
    ReservationAlreadyExists { reservation_id: String },

    #[error("reservation not found: {reservation_id}")]
    ReservationNotFound { reservation_id: String },

    #[error("reservation {reservation_id} is not active (status: {status})")]
    ReservationNotActive {
        reservation_id: String,
        status: String,
    },

    #[error("reservation {reservation_id} is not awaiting reconciliation (status: {status})")]
    ReservationNotUnknownPending {
        reservation_id: String,
        status: String,
    },

    #[error("insufficient budget in unit {unit}: requested {requested}, available {available}")]
    InsufficientBudget {
        unit: String,
        requested: u64,
        available: u64,
    },

    #[error(
        "budget overrun in unit {unit}: reserved {reserved}, actual {actual}, available {available}"
    )]
    BudgetOverrun {
        unit: String,
        reserved: u64,
        actual: u64,
        available: u64,
    },

    #[error("arithmetic overflow while updating {context}")]
    ArithmeticOverflow { context: String },

    #[error(
        "budget conservation violated in unit {unit}: initial={initial}, available={available}, reserved={reserved}, settled={settled}, unknown_held={unknown_held}"
    )]
    ConservationViolated {
        unit: String,
        initial: u64,
        available: u64,
        reserved: u64,
        settled: u64,
        unknown_held: u64,
    },

    #[error("invalid state transition for task {task_id}: {reason}")]
    InvalidTransition { task_id: String, reason: String },

    #[error("out-of-order event sequence for run {run_id}: expected {expected}, got {actual}")]
    OutOfOrderSequence {
        run_id: String,
        expected: u64,
        actual: u64,
    },

    #[error("conflicting duplicate event at sequence {seq} for run {run_id}")]
    SequenceConflict { run_id: String, seq: u64 },

    #[error("incompatible checkpoint schema version: expected {expected}, got {actual}")]
    IncompatibleSchemaVersion { expected: u32, actual: u32 },

    #[error("corrupted checkpoint: {reason}")]
    CorruptedCheckpoint { reason: String },

    #[error("serialization error: {0}")]
    Serialization(String),
}

impl CoreError {
    /// Returns a stable, deterministic snake_case error code for this variant.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidIdentifier { .. } => "invalid_identifier",
            Self::RunAlreadyInitialized { .. } => "run_already_initialized",
            Self::RunNotInitialized { .. } => "run_not_initialized",
            Self::RunIdMismatch { .. } => "run_id_mismatch",
            Self::TaskAlreadyExists { .. } => "task_already_exists",
            Self::TaskNotFound { .. } => "task_not_found",
            Self::AttemptAlreadyExists { .. } => "attempt_already_exists",
            Self::AttemptNotFound { .. } => "attempt_not_found",
            Self::AttemptTaskMismatch { .. } => "attempt_task_mismatch",
            Self::BudgetUnitAlreadyExists { .. } => "budget_unit_already_exists",
            Self::BudgetUnitNotFound { .. } => "budget_unit_not_found",
            Self::InvalidAmount { .. } => "invalid_amount",
            Self::ReservationAlreadyExists { .. } => "reservation_already_exists",
            Self::ReservationNotFound { .. } => "reservation_not_found",
            Self::ReservationNotActive { .. } => "reservation_not_active",
            Self::ReservationNotUnknownPending { .. } => "reservation_not_unknown_pending",
            Self::InsufficientBudget { .. } => "insufficient_budget",
            Self::BudgetOverrun { .. } => "budget_overrun",
            Self::ArithmeticOverflow { .. } => "arithmetic_overflow",
            Self::ConservationViolated { .. } => "conservation_violated",
            Self::InvalidTransition { .. } => "invalid_transition",
            Self::OutOfOrderSequence { .. } => "out_of_order_sequence",
            Self::SequenceConflict { .. } => "sequence_conflict",
            Self::IncompatibleSchemaVersion { .. } => "incompatible_schema_version",
            Self::CorruptedCheckpoint { .. } => "corrupted_checkpoint",
            Self::Serialization(_) => "serialization",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CoreError;
    use std::collections::BTreeSet;
    use std::error::Error;

    fn sample_variants() -> Vec<CoreError> {
        vec![
            CoreError::InvalidIdentifier {
                field: "run_id",
                reason: "empty".to_string(),
            },
            CoreError::RunAlreadyInitialized {
                run_id: "run-1".to_string(),
            },
            CoreError::RunNotInitialized {
                run_id: "run-2".to_string(),
            },
            CoreError::RunIdMismatch {
                expected: "run-1".to_string(),
                actual: "run-2".to_string(),
            },
            CoreError::TaskAlreadyExists {
                task_id: "task-1".to_string(),
            },
            CoreError::TaskNotFound {
                task_id: "task-2".to_string(),
            },
            CoreError::AttemptAlreadyExists {
                attempt_id: "att-1".to_string(),
            },
            CoreError::AttemptNotFound {
                attempt_id: "att-2".to_string(),
            },
            CoreError::AttemptTaskMismatch {
                task_id: "task-1".to_string(),
                attempt_id: "att-2".to_string(),
            },
            CoreError::BudgetUnitAlreadyExists {
                unit: "tokens".to_string(),
            },
            CoreError::BudgetUnitNotFound {
                unit: "usd_micros".to_string(),
            },
            CoreError::InvalidAmount {
                field: "amount",
                reason: "must be positive".to_string(),
            },
            CoreError::ReservationAlreadyExists {
                reservation_id: "res-1".to_string(),
            },
            CoreError::ReservationNotFound {
                reservation_id: "res-2".to_string(),
            },
            CoreError::ReservationNotActive {
                reservation_id: "res-1".to_string(),
                status: "settled".to_string(),
            },
            CoreError::ReservationNotUnknownPending {
                reservation_id: "res-1".to_string(),
                status: "active".to_string(),
            },
            CoreError::InsufficientBudget {
                unit: "tokens".to_string(),
                requested: 100,
                available: 40,
            },
            CoreError::BudgetOverrun {
                unit: "tokens".to_string(),
                reserved: 50,
                actual: 90,
                available: 20,
            },
            CoreError::ArithmeticOverflow {
                context: "budget_add".to_string(),
            },
            CoreError::ConservationViolated {
                unit: "tokens".to_string(),
                initial: 100,
                available: 50,
                reserved: 20,
                settled: 20,
                unknown_held: 5,
            },
            CoreError::InvalidTransition {
                task_id: "task-1".to_string(),
                reason: "already completed".to_string(),
            },
            CoreError::OutOfOrderSequence {
                run_id: "run-1".to_string(),
                expected: 3,
                actual: 5,
            },
            CoreError::SequenceConflict {
                run_id: "run-1".to_string(),
                seq: 3,
            },
            CoreError::IncompatibleSchemaVersion {
                expected: 1,
                actual: 2,
            },
            CoreError::CorruptedCheckpoint {
                reason: "checksum mismatch".to_string(),
            },
            CoreError::Serialization("unexpected eof".to_string()),
        ]
    }

    #[test]
    fn core_error_satisfies_std_error_and_thread_safety_bounds() {
        fn assert_bounds<T: Error + Send + Sync + 'static + Clone + PartialEq + Eq>() {}
        assert_bounds::<CoreError>();

        for err in sample_variants() {
            assert!(err.source().is_none());
            assert_eq!(err.clone(), err);
        }
    }

    #[test]
    fn core_error_display_preserves_diagnostic_context() {
        assert_eq!(
            CoreError::InvalidIdentifier {
                field: "run_id",
                reason: "empty".to_string(),
            }
            .to_string(),
            "invalid identifier for run_id: empty"
        );
        assert_eq!(
            CoreError::BudgetOverrun {
                unit: "tokens".to_string(),
                reserved: 50,
                actual: 90,
                available: 20,
            }
            .to_string(),
            "budget overrun in unit tokens: reserved 50, actual 90, available 20"
        );
        assert_eq!(
            CoreError::ConservationViolated {
                unit: "tokens".to_string(),
                initial: 100,
                available: 50,
                reserved: 20,
                settled: 20,
                unknown_held: 5,
            }
            .to_string(),
            "budget conservation violated in unit tokens: initial=100, available=50, reserved=20, settled=20, unknown_held=5"
        );
        assert_eq!(
            CoreError::OutOfOrderSequence {
                run_id: "run-1".to_string(),
                expected: 3,
                actual: 5,
            }
            .to_string(),
            "out-of-order event sequence for run run-1: expected 3, got 5"
        );
        assert_eq!(
            CoreError::Serialization("unexpected eof".to_string()).to_string(),
            "serialization error: unexpected eof"
        );
    }

    #[test]
    fn core_error_codes_are_non_empty_and_unique_across_all_variants() {
        let variants = sample_variants();
        let mut seen = BTreeSet::new();
        for err in &variants {
            let code = err.code();
            assert!(!code.is_empty(), "error code must not be empty");
            assert!(
                code.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
                "error code must be snake_case ASCII: {code}"
            );
            assert!(
                seen.insert(code),
                "duplicate error code {code} for {err:?}"
            );
        }
        assert_eq!(seen.len(), variants.len());
    }

    #[test]
    fn core_error_equality_distinguishes_variants_and_payloads() {
        let a = CoreError::SequenceConflict {
            run_id: "run-1".to_string(),
            seq: 3,
        };
        let b = CoreError::SequenceConflict {
            run_id: "run-1".to_string(),
            seq: 4,
        };
        let c = CoreError::OutOfOrderSequence {
            run_id: "run-1".to_string(),
            expected: 3,
            actual: 4,
        };
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_ne!(a.code(), c.code());
    }
}
