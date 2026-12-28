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

    #[error(
        "invalid dispatch state transition for {request_id}: cannot apply `{attempted_outcome}` when current state is `{from_status}`"
    )]
    InvalidStateTransition {
        request_id: String,
        from_status: String,
        attempted_outcome: String,
    },
}

impl StoreError {
    /// Returns `true` when the error represents SQLite write/lock contention.
    #[must_use]
    pub fn is_busy_or_locked(&self) -> bool {
        match self {
            Self::BusyTimeout => true,
            Self::Sqlite(rusqlite::Error::SqliteFailure(err, _)) => matches!(
                err.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ),
            _ => false,
        }
    }

    /// Returns `true` when the error was caused by attempting a write on a read-only database.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            Self::Sqlite(rusqlite::Error::SqliteFailure(err, _))
                if err.code == rusqlite::ErrorCode::ReadOnly
        )
    }

    /// Returns `true` for transient contention or I/O errors that are safe for callers to retry.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        if self.is_busy_or_locked() {
            return true;
        }
        match self {
            Self::ConcurrencyLimitReached { .. } => true,
            Self::Io(err) => matches!(
                err.kind(),
                std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::TimedOut
            ),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{ErrorCode, ffi};
    use std::error::Error as _;

    fn sqlite_failure(code: ErrorCode, extended_code: i32) -> StoreError {
        StoreError::from(rusqlite::Error::SqliteFailure(
            ffi::Error {
                code,
                extended_code: std::num::NonZeroI32::new(extended_code)
                    .expect("sqlite error code must be non-zero"),
            },
            None,
        ))
    }

    #[test]
    fn busy_and_locked_errors_are_classified_consistently() {
        let busy_timeout = StoreError::BusyTimeout;
        let db_busy = sqlite_failure(ErrorCode::DatabaseBusy, ffi::SQLITE_BUSY);
        let db_locked = sqlite_failure(ErrorCode::DatabaseLocked, ffi::SQLITE_LOCKED);
        let read_only = sqlite_failure(ErrorCode::ReadOnly, ffi::SQLITE_READONLY);

        assert!(busy_timeout.is_busy_or_locked());
        assert!(db_busy.is_busy_or_locked());
        assert!(db_locked.is_busy_or_locked());
        assert!(!read_only.is_busy_or_locked());
        assert!(
            !StoreError::RunNotFound {
                run_id: "r1".into()
            }
            .is_busy_or_locked()
        );
    }

    #[test]
    fn read_only_error_is_detected_without_false_positives() {
        let read_only = sqlite_failure(ErrorCode::ReadOnly, ffi::SQLITE_READONLY);
        let db_busy = sqlite_failure(ErrorCode::DatabaseBusy, ffi::SQLITE_BUSY);

        assert!(read_only.is_read_only());
        assert!(!db_busy.is_read_only());
        assert!(!StoreError::BusyTimeout.is_read_only());
        assert!(
            !StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied"
            ))
            .is_read_only()
        );
    }

    #[test]
    fn retryable_classification_distinguishes_transient_from_terminal_errors() {
        assert!(StoreError::BusyTimeout.is_retryable());
        assert!(sqlite_failure(ErrorCode::DatabaseBusy, ffi::SQLITE_BUSY).is_retryable());
        assert!(sqlite_failure(ErrorCode::DatabaseLocked, ffi::SQLITE_LOCKED).is_retryable());
        assert!(
            StoreError::ConcurrencyLimitReached {
                active: 4,
                limit: 4
            }
            .is_retryable()
        );
        for kind in [
            std::io::ErrorKind::WouldBlock,
            std::io::ErrorKind::Interrupted,
            std::io::ErrorKind::TimedOut,
        ] {
            assert!(StoreError::from(std::io::Error::new(kind, "transient")).is_retryable());
        }

        let non_retryable = [
            sqlite_failure(ErrorCode::ReadOnly, ffi::SQLITE_READONLY),
            StoreError::from(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "denied",
            )),
            StoreError::from(CoreError::RunNotInitialized {
                run_id: "r1".into(),
            }),
            StoreError::Serialization("bad json".into()),
            StoreError::IdempotencyConflict {
                run_id: "r1".into(),
                key: "k1".into(),
            },
            StoreError::AmountOutOfRange {
                context: "budget".into(),
                value: u64::MAX,
            },
            StoreError::RunNotFound {
                run_id: "r1".into(),
            },
            StoreError::IntegrityFailed {
                detail: "corrupt".into(),
            },
            StoreError::ReplayMismatch {
                reason: "hash mismatch".into(),
            },
            StoreError::StaleLease {
                task_id: "t1".into(),
            },
            StoreError::QueueTaskNotFound {
                run_id: "r1".into(),
                task_id: "t1".into(),
            },
        ];
        for err in non_retryable {
            assert!(
                !err.is_retryable(),
                "expected error not to be retryable: {err}"
            );
        }
    }

    #[test]
    fn display_and_source_chain_preserve_structured_context() {
        let core_err = StoreError::from(CoreError::TaskNotFound {
            task_id: "task-7".into(),
        });
        assert!(core_err.source().is_some());
        assert!(core_err.to_string().contains("task-7"));

        let io_err = StoreError::from(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "missing db",
        ));
        assert!(io_err.source().is_some());
        assert!(io_err.to_string().contains("missing db"));

        let sqlite_err = sqlite_failure(ErrorCode::DatabaseBusy, ffi::SQLITE_BUSY);
        assert!(sqlite_err.source().is_some());
        assert!(sqlite_err.to_string().contains("sqlite error:"));

        let conflict = StoreError::IdempotencyConflict {
            run_id: "run-1".into(),
            key: "idem-2".into(),
        };
        assert!(conflict.source().is_none());
        assert_eq!(
            conflict.to_string(),
            "idempotency key conflict for run run-1, key idem-2: request payload differs"
        );

        let queue_missing = StoreError::QueueTaskNotFound {
            run_id: "run-9".into(),
            task_id: "task-3".into(),
        };
        assert_eq!(
            queue_missing.to_string(),
            "queued task task-3 not found in run run-9"
        );
    }
}
