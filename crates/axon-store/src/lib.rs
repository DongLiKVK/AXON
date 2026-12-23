//! SQLite WAL persistence layer for AXON.

pub mod error;
pub mod pool_ledger;
pub mod scheduler;
pub mod schema;
pub mod store;
pub mod worktree_git;

pub use error::StoreError;
pub use pool_ledger::{
    DispatchFailureClass, LogicalTaskDeliveryCost, StageTimings, StoredDispatchFinish,
    StoredDispatchRow, StoredDispatchStart, StoredLedgerSummary, StoredSlotHealth,
    StoredSlotObservation, TokenUsageBreakdown,
};
pub use scheduler::{
    LeaseHandle, QueueStatus, QueueTaskRow, ReclaimReport, RecoveryDiagnosis,
    UnknownReservationInfo,
};
pub use store::{
    CommandOutcome, CrashHook, CrashStage, NoopHook, ReplayTableChecks, ReplayVerification,
    SqliteStore, StoredBudgetRow, StoredTaskRow,
};
