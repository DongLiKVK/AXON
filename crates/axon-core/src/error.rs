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
