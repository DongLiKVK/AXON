//! SQLite WAL persistence layer for AXON.

pub mod compute;
pub mod error;
pub mod managed_jobs;
pub mod mission_leases;
pub mod miton_split;
pub mod negative_results;
pub mod pool_ledger;
mod pool_ledger_telemetry;
pub mod replay_projection;
pub mod scheduler;
pub mod schema;
pub mod slot_ledger;
pub mod store;
pub mod synoe_control;
pub mod synoe_cursor;
pub mod worktree_git;

pub use error::StoreError;
pub use managed_jobs::{ManagedJobRecord, ManagedJobStatus};
pub use mission_leases::{MissionCheckpointRow, WaveLeaseAcquisition, WaveLeaseRecord};
pub use miton_split::{AXON_TABLES, DbSplitReport, MITON_TABLES, split_legacy_db_offline};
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
pub use synoe_control::{
    CommandApplyStatus, ComponentDecision, MAX_OVERHEAD_ID_BYTES, MAX_OVERHEAD_REASON_BYTES,
    MAX_OVERHEAD_REF_BYTES, OverheadRecord, RecoveredIntentOutcome, RecoveryReport,
    ReplayConsistencyReport, StageDurationsMs, SynoeCommandResult, SynoeControlStore,
    SynoeStoreError,
};
pub use synoe_cursor::{
    CatchUpOutcome, CursorConfig, CursorError, DEFAULT_RETENTION_WINDOW,
    DEFAULT_SUBSCRIBER_CHANNEL_CAPACITY, EventNotifier, EventRecord, PendingStopCommand, StopGate,
    StopStage, SubscriberCursor, SubscriberHandle,
};
