//! SQLite WAL persistence layer for AXON.

pub mod error;
pub mod scheduler;
pub mod schema;
pub mod store;

pub use error::StoreError;
pub use scheduler::{
    LeaseHandle, QueueStatus, QueueTaskRow, ReclaimReport, RecoveryDiagnosis,
    UnknownReservationInfo,
};
pub use store::{
    CommandOutcome, CrashHook, CrashStage, NoopHook, ReplayTableChecks, ReplayVerification,
    SqliteStore, StoredBudgetRow, StoredTaskRow,
};
