//! Commands (inputs), events (immutable facts), and effects (external actions) for `axon-core`.

use serde::{Deserialize, Serialize};

use crate::budget::BudgetUnitSpec;
use crate::types::{ExecutionStatus, MergeStatus, VerificationStatus};

/// External command handed to [`crate::KernelState::transition`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Command {
    InitializeRun {
        budgets: Vec<BudgetUnitSpec>,
    },
    CreateTask {
        task_id: String,
        title: String,
    },
    ReserveBudget {
        reservation_id: String,
        task_id: String,
        unit: String,
        amount: u64,
    },
    DispatchAttempt {
        task_id: String,
        attempt_id: String,
        reservation_id: String,
        baseline_commit: String,
    },
    FinishExecution {
        task_id: String,
        attempt_id: String,
        status: ExecutionStatus,
        summary: String,
    },
    RecordVerification {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    RecordBaselineCheck {
        task_id: String,
        attempt_id: String,
        observed_commit: String,
        clean: bool,
        reason: Option<String>,
    },
    RecordMerge {
        task_id: String,
        attempt_id: String,
        status: MergeStatus,
        merged_commit: Option<String>,
        patch_path: Option<String>,
        diagnostic: Option<String>,
    },
    RecordPostMergeVerification {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    RecordDelivery {
        task_id: String,
        attempt_id: String,
    },
    SettleBudget {
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    },
    MarkBudgetUnknown {
        reservation_id: String,
        reason: String,
    },
    ReconcileBudgetUnknown {
        reservation_id: String,
        actual_amount: u64,
        note: Option<String>,
    },
    ReleaseBudget {
        reservation_id: String,
        reason: String,
    },
    CancelTask {
        task_id: String,
        reason: String,
    },
}

/// Pure side-effect descriptor returned by the kernel for outer layers to perform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "effect", rename_all = "snake_case")]
pub enum Effect {
    ExecuteCandidate {
        task_id: String,
        attempt_id: String,
        baseline_commit: String,
    },
    RunVerification {
        task_id: String,
        attempt_id: String,
    },
    CheckBaseline {
        task_id: String,
        attempt_id: String,
        expected_commit: String,
    },
    MergeCandidate {
        task_id: String,
        attempt_id: String,
    },
    RunPostMergeVerification {
        task_id: String,
        attempt_id: String,
        merged_commit: String,
    },
    RollbackMerge {
        task_id: String,
        attempt_id: String,
        merged_commit: Option<String>,
    },
    PreservePatch {
        task_id: String,
        attempt_id: String,
        patch_path: Option<String>,
        reason: String,
    },
    AwaitReconciliation {
        task_id: String,
        reservation_id: String,
        unit: String,
        held_amount: u64,
        reason: String,
    },
}

/// Immutable fact appended to a run's event stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum EventPayload {
    RunInitialized {
        budgets: Vec<BudgetUnitSpec>,
    },
    TaskCreated {
        task_id: String,
        title: String,
    },
    BudgetReserved {
        reservation_id: String,
        task_id: String,
        unit: String,
        amount: u64,
    },
    AttemptDispatched {
        task_id: String,
        attempt_id: String,
        reservation_id: String,
        attempt_number: u32,
        baseline_commit: String,
    },
    ExecutionFinished {
        task_id: String,
        attempt_id: String,
        status: ExecutionStatus,
        summary: String,
    },
    VerificationRecorded {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    BaselineChecked {
        task_id: String,
        attempt_id: String,
        observed_commit: String,
        clean: bool,
        reason: Option<String>,
    },
    MergeRecorded {
        task_id: String,
        attempt_id: String,
        status: MergeStatus,
        merged_commit: Option<String>,
        patch_path: Option<String>,
        diagnostic: Option<String>,
    },
    PostMergeVerificationRecorded {
        task_id: String,
        attempt_id: String,
        status: VerificationStatus,
        exit_code: Option<i32>,
        tests_run: u32,
        tests_failed: u32,
        summary: String,
    },
    DeliveryRecorded {
        task_id: String,
        attempt_id: String,
    },
    BudgetSettled {
        reservation_id: String,
        task_id: String,
        unit: String,
        reserved_amount: u64,
        actual_amount: u64,
        note: Option<String>,
    },
    BudgetMarkedUnknown {
        reservation_id: String,
        task_id: String,
        unit: String,
        held_amount: u64,
        reason: String,
    },
    BudgetUnknownReconciled {
        reservation_id: String,
        task_id: String,
        unit: String,
        held_amount: u64,
        actual_amount: u64,
        note: Option<String>,
    },
    BudgetReleased {
        reservation_id: String,
        task_id: String,
        unit: String,
        released_amount: u64,
        reason: String,
    },
    TaskCancelled {
        task_id: String,
        reason: String,
    },
}

/// Sequenced envelope around an [`EventPayload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventEnvelope {
    pub seq: u64,
    pub run_id: String,
    pub event_id: String,
    pub idempotency_key: Option<String>,
    pub timestamp_ms: u64,
    pub payload: EventPayload,
}
