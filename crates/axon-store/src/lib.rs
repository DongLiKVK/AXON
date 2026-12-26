//! SQLite WAL persistence layer for AXON.

pub mod error;
pub mod managed_jobs;
pub mod mission_leases;
pub mod negative_results;
pub mod pool_ledger;
mod pool_ledger_telemetry;
pub mod replay_projection;
pub mod scheduler;
pub mod schema;
pub mod slot_ledger;
pub mod store;
pub mod worktree_git;

pub use error::StoreError;
pub use managed_jobs::{ManagedJobRecord, ManagedJobStatus};
pub use mission_leases::{MissionCheckpointRow, WaveLeaseAcquisition, WaveLeaseRecord};
pub use negative_results::{
    MAX_NEGATIVE_SUMMARY_BYTES, NewNegativeResult, StoredNegativeResult,
    sanitize_and_truncate_summary,
};
pub use pool_ledger::{
    DispatchFailureClass, LogicalTaskDeliveryCost, StageTimings, StoredDispatchFinish,
    StoredDispatchRow, StoredDispatchStart, StoredDispatchVerification, StoredLedgerSummary,
    StoredSlotHealth, StoredSlotObservation, TokenUsageBreakdown, VerificationOutcome,
    accumulate_logical_task_cost,
};
pub use scheduler::{
    LeaseHandle, QueueStatus, QueueTaskRow, ReclaimReport, RecoveryDiagnosis,
    UnknownReservationInfo,
};
pub use slot_ledger::{StoredSlotLedgerPage, StoredSlotUsageSummary, StoredSlotUsageWindows};
pub use store::{
    CommandOutcome, CrashHook, CrashStage, NoopHook, ReplayTableChecks, ReplayVerification,
    SqliteStore, StoredBudgetRow, StoredTaskRow,
};
