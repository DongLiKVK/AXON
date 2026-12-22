//! Typed errors for `axon-store`.

use axon_core::CoreError;
use thiserror::Error;

/// Errors returned by SQLite WAL persistence, idempotency, or replay verification.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("kernel error: {0}")]
    Core(#[from] CoreError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("idempotency key conflict for run {run_id}, key {key}: request payload differs")]
    IdempotencyConflict { run_id: String, key: String },

    #[error("amount exceeds signed SQLite INTEGER range (i64::MAX): {context} = {value}")]
    AmountOutOfRange { context: String, value: u64 },

    #[error("run not found: {run_id}")]
    RunNotFound { run_id: String },

    #[error("database integrity check failed: {detail}")]
    IntegrityFailed { detail: String },

    #[error("replay verification mismatch: {reason}")]
    ReplayMismatch { reason: String },

    #[error("busy timeout exceeded while acquiring write transaction")]
    BusyTimeout,

    #[error("stale or invalid worker lease for task {task_id} (epoch/token mismatch or expired)")]
    StaleLease { task_id: String },

    #[error("concurrency limit reached ({active}/{limit} live leases)")]
    ConcurrencyLimitReached { active: usize, limit: usize },

    #[error("queued task {task_id} not found in run {run_id}")]
    QueueTaskNotFound { run_id: String, task_id: String },
}
