//! Deterministic kernel state machine, checkpointing, and replay.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::SCHEMA_VERSION;
use crate::budget::{BudgetAccount, Reservation, ReservationStatus, sha256_hex};
use crate::error::CoreError;
use crate::events::{Command, Effect, EventEnvelope, EventPayload};
use crate::types::{
    DeliveryStatus, ExecutionStatus, FourState, MergeStatus, TaskPhase, VerificationStatus,
    validate_id,
};

/// Result of applying a single sequenced event envelope to [`KernelState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied,
    DuplicateIgnored,
}

/// Result of validating an incoming event envelope's run ID and sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeSequenceDecision {
    ApplyNext { expected_seq: u64 },
    DuplicateIgnored,
}

/// Zero-allocation rejection reason from [`classify_envelope_sequence_pure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvelopeSequenceRejection {
    RunIdMismatch,
    ArithmeticOverflow,
    OutOfOrder { expected: u64, actual: u64 },
    SequenceConflict { seq: u64 },
}

/// Pure, zero-allocation classifier for an incoming event envelope's run ID and sequence number.
pub fn classify_envelope_sequence_pure(
    initialized: bool,
    run_id_matches: bool,
    last_seq: u64,
    env_seq: u64,
    existing_digest_matches: bool,
) -> Result<EnvelopeSequenceDecision, EnvelopeSequenceRejection> {
    if initialized && !run_id_matches {
        return Err(EnvelopeSequenceRejection::RunIdMismatch);
    }

    if env_seq == 0 {
        let expected = last_seq
            .checked_add(1)
            .ok_or(EnvelopeSequenceRejection::ArithmeticOverflow)?;
        return Err(EnvelopeSequenceRejection::OutOfOrder {
            expected,
            actual: 0,
        });
    }

    if env_seq <= last_seq {
        return if existing_digest_matches {
            Ok(EnvelopeSequenceDecision::DuplicateIgnored)
        } else {
            Err(EnvelopeSequenceRejection::SequenceConflict { seq: env_seq })
        };
    }

    let expected = last_seq
        .checked_add(1)
        .ok_or(EnvelopeSequenceRejection::ArithmeticOverflow)?;
    if env_seq != expected {
        return Err(EnvelopeSequenceRejection::OutOfOrder {
            expected,
            actual: env_seq,
        });
    }

    Ok(EnvelopeSequenceDecision::ApplyNext {
        expected_seq: expected,
    })
}

/// Pure classifier for an incoming event envelope's run ID and sequence number.
pub fn classify_envelope_sequence(
    initialized: bool,
    state_run_id: &str,
    last_seq: u64,
    env_run_id: &str,
    env_seq: u64,
    existing_digest_matches: bool,
) -> Result<EnvelopeSequenceDecision, CoreError> {
    classify_envelope_sequence_pure(
        initialized,
        env_run_id == state_run_id,
        last_seq,
        env_seq,
        existing_digest_matches,
    )
    .map_err(|rej| match rej {
        EnvelopeSequenceRejection::RunIdMismatch => CoreError::RunIdMismatch {
            expected: state_run_id.to_string(),
            actual: env_run_id.to_string(),
        },
        EnvelopeSequenceRejection::ArithmeticOverflow => CoreError::ArithmeticOverflow {
            context: "expected sequence".to_string(),
        },
        EnvelopeSequenceRejection::OutOfOrder { expected, actual } => {
            CoreError::OutOfOrderSequence {
                run_id: env_run_id.to_string(),
                expected,
                actual,
            }
        }
        EnvelopeSequenceRejection::SequenceConflict { seq } => CoreError::SequenceConflict {
            run_id: env_run_id.to_string(),
            seq,
        },
    })
}

/// Pure precondition check for [`Command::FinishExecution`].
pub fn check_execution_finish_preconditions(
    phase: TaskPhase,
    attempt_exec: ExecutionStatus,
    status: ExecutionStatus,
) -> Result<(), &'static str> {
    if phase != TaskPhase::Running || attempt_exec != ExecutionStatus::Running {
        return Err("attempt is not currently running");
    }
    match status {
        ExecutionStatus::NotStarted => Err("invalid terminal execution status: NotStarted"),
        ExecutionStatus::Running => Err("invalid terminal execution status: Running"),
        ExecutionStatus::Succeeded
        | ExecutionStatus::Failed
        | ExecutionStatus::TimedOut
        | ExecutionStatus::Cancelled => Ok(()),
    }
}

/// Pure precondition check for [`Command::RecordVerification`].
pub fn check_verification_preconditions(
    phase: TaskPhase,
    attempt_exec: ExecutionStatus,
    status: VerificationStatus,
    exit_code: Option<i32>,
    tests_run: u32,
    tests_failed: u32,
) -> Result<(), &'static str> {
    if phase != TaskPhase::Verifying || attempt_exec != ExecutionStatus::Succeeded {
        return Err("verification requires a succeeded active attempt in verifying phase");
    }
    if status == VerificationStatus::NotRun {
        return Err("recorded verification status must be passed or failed");
    }
    if status == VerificationStatus::Passed
        && (exit_code != Some(0) || tests_run == 0 || tests_failed > 0)
    {
        return Err(
            "verification cannot be passed unless exit_code==0, tests_run>0, tests_failed==0",
        );
    }
    Ok(())
}

/// Pure precondition check for [`Command::RecordBaselineCheck`].
pub fn check_baseline_check_preconditions(
    phase: TaskPhase,
    attempt_verif: VerificationStatus,
    clean: bool,
    commits_match: bool,
) -> Result<(), &'static str> {
    if phase != TaskPhase::Merging || attempt_verif != VerificationStatus::Passed {
        return Err("baseline check requires passed verification in merging phase");
    }
    if clean && !commits_match {
        return Err("baseline cannot be clean when observed_commit != baseline_commit");
    }
    Ok(())
}

/// Pure precondition check for [`Command::RecordMerge`].
pub fn check_merge_preconditions(
    phase: TaskPhase,
    attempt_verif: VerificationStatus,
    attempt_baseline_clean: Option<bool>,
    attempt_merge: MergeStatus,
    unknown_pending_reservations: u64,
    status: MergeStatus,
    has_merged_commit: bool,
) -> Result<(), &'static str> {
    if attempt_verif != VerificationStatus::Passed {
        return Err("merge requires passed verification for the active attempt");
    }
    match status {
        MergeStatus::Applied => {
            if phase != TaskPhase::Merging {
                return Err("applied merge requires task to be in merging phase");
            }
            if unknown_pending_reservations > 0 {
                return Err(
                    "cannot mark merge applied while task has unknown-cost reservation pending reconciliation",
                );
            }
            if attempt_baseline_clean != Some(true) {
                return Err("cannot mark merge applied without clean baseline check");
            }
            if !has_merged_commit {
                return Err("applied merge requires merged_commit");
            }
            Ok(())
        }
        MergeStatus::Conflict | MergeStatus::Drifted | MergeStatus::Failed => Ok(()),
        MergeStatus::RolledBack => {
            if phase != TaskPhase::Reverifying && attempt_merge != MergeStatus::Applied {
                return Err("rolled_back merge status requires a previously applied merge");
            }
            Ok(())
        }
        MergeStatus::Pending => Err("invalid recorded merge status: Pending"),
        MergeStatus::NotApplicable => Err("invalid recorded merge status: NotApplicable"),
    }
}

/// Pure precondition check for [`Command::RecordPostMergeVerification`].
pub fn check_post_merge_preconditions(
    phase: TaskPhase,
    attempt_merge: MergeStatus,
    status: VerificationStatus,
    exit_code: Option<i32>,
    tests_run: u32,
    tests_failed: u32,
) -> Result<(), &'static str> {
    if phase != TaskPhase::Reverifying || attempt_merge != MergeStatus::Applied {
        return Err("post-merge verification requires an applied merge in reverifying phase");
    }
    if status == VerificationStatus::NotRun {
        return Err("post-merge verification status must be passed or failed");
    }
    if status == VerificationStatus::Passed
        && (exit_code != Some(0) || tests_run == 0 || tests_failed > 0)
    {
        return Err(
            "post-merge verification cannot pass unless exit_code==0, tests_run>0, tests_failed==0",
        );
    }
    Ok(())
}

/// Pure precondition check for [`Command::RecordDelivery`].
pub fn check_delivery_preconditions(
    execution_status: ExecutionStatus,
    verification_status: VerificationStatus,
    baseline_clean: Option<bool>,
    merge_status: MergeStatus,
    post_merge_verification_status: VerificationStatus,
    unknown_pending_reservations: u64,
) -> Result<(), &'static str> {
    if unknown_pending_reservations > 0 {
        return Err(
            "cannot mark delivered while task has unknown-cost reservation pending reconciliation",
        );
    }
    if execution_status != ExecutionStatus::Succeeded
        || verification_status != VerificationStatus::Passed
        || baseline_clean != Some(true)
        || merge_status != MergeStatus::Applied
        || post_merge_verification_status != VerificationStatus::Passed
    {
        return Err(
            "cannot mark delivered unless execution, verification, baseline check, merge, and post-merge verification all passed",
        );
    }
    Ok(())
}

/// Pure precondition check for [`Command::MarkBudgetUnknown`] against delivery finality.
pub fn check_mark_unknown_preconditions(
    task_delivery_status: DeliveryStatus,
    attempt_delivery_status: Option<DeliveryStatus>,
) -> Result<(), &'static str> {
    if task_delivery_status == DeliveryStatus::Delivered
        || attempt_delivery_status == Some(DeliveryStatus::Delivered)
    {
        return Err("cannot mark budget unknown after task is already delivered");
    }
    Ok(())
}

/// Result of executing a command against [`KernelState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransitionOutput {
    pub state: KernelState,
    pub events: Vec<EventEnvelope>,
    pub effects: Vec<Effect>,
}

/// Per-attempt state tracked deterministically inside a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptRecord {
    pub attempt_id: String,
    pub task_id: String,
    pub attempt_number: u32,
    pub reservation_id: String,
    pub baseline_commit: String,
    pub observed_baseline_commit: Option<String>,
    pub baseline_clean: Option<bool>,
    pub merged_commit: Option<String>,
    pub patch_path: Option<String>,
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub verification_exit_code: Option<i32>,
    pub verification_tests_run: u32,
    pub verification_tests_failed: u32,
    pub merge_status: MergeStatus,
    pub post_merge_verification_status: VerificationStatus,
    pub post_merge_exit_code: Option<i32>,
    pub post_merge_tests_run: u32,
    pub post_merge_tests_failed: u32,
    pub delivery_status: DeliveryStatus,
    pub diagnostic: Option<String>,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Per-task state tracked deterministically inside a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecord {
    pub task_id: String,
    pub title: String,
    pub phase: TaskPhase,
    pub four_state: FourState,
    pub attempt_count: u32,
    pub active_attempt_id: Option<String>,
    pub active_reservation_id: Option<String>,
    pub baseline_commit: Option<String>,
    pub baseline_clean: Option<bool>,
    pub merged_commit: Option<String>,
    pub post_merge_verified: Option<bool>,
    pub patch_path: Option<String>,
    pub last_diagnostic: Option<String>,
    pub unknown_pending_reservations: u64,
    #[serde(default)]
    pub cancel_requested: bool,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Verified, canonical checkpoint snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointData {
    pub schema_version: u32,
    pub run_id: String,
    pub last_seq: u64,
    pub state_json: String,
    pub state_sha256: String,
    pub created_at_ms: u64,
}

/// Complete deterministic state of one run.
///
/// Uses only `BTreeMap` so JSON serialization and SHA-256 digests are identical
/// across processes, runs, and platforms.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KernelState {
    pub schema_version: u32,
    pub initialized: bool,
    pub run_id: String,
    pub last_seq: u64,
    pub event_digests: BTreeMap<u64, String>,
    pub budgets: BTreeMap<String, BudgetAccount>,
    pub reservations: BTreeMap<String, Reservation>,
    pub tasks: BTreeMap<String, TaskRecord>,
    pub attempts: BTreeMap<String, AttemptRecord>,
}

impl Default for KernelState {
    fn default() -> Self {
        Self::new_empty()
    }
}

impl KernelState {
    /// Construct an uninitialized empty kernel state.
    pub fn new_empty() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            initialized: false,
            run_id: String::new(),
            last_seq: 0,
            event_digests: BTreeMap::new(),
            budgets: BTreeMap::new(),
            reservations: BTreeMap::new(),
            tasks: BTreeMap::new(),
            attempts: BTreeMap::new(),
        }
    }

    /// Produce canonical JSON representation of this state.
    pub fn to_canonical_json(&self) -> Result<String, CoreError> {
        serde_json::to_string(self).map_err(|e| CoreError::Serialization(e.to_string()))
    }

    /// Compute SHA-256 digest of the canonical state JSON.
    pub fn state_hash(&self) -> Result<String, CoreError> {
        Ok(sha256_hex(self.to_canonical_json()?.as_bytes()))
    }

    /// Verify all budget conservation, reservation reconciliation, attempt lifecycle,
    /// and task four-state invariants.
    pub fn verify_invariants(&self) -> Result<(), CoreError> {
        for account in self.budgets.values() {
            account.verify_conservation()?;

            let mut reserved_sum = 0u64;
            let mut unknown_held_sum = 0u64;
            let mut unknown_count = 0u64;
            for res in self.reservations.values() {
                if res.unit != account.unit {
                    continue;
                }
                match res.status {
                    ReservationStatus::Active { amount } => {
                        reserved_sum = reserved_sum.checked_add(amount).ok_or_else(|| {
                            CoreError::ArithmeticOverflow {
                                context: format!("reservation sum for unit {}", account.unit),
                            }
                        })?;
                    }
                    ReservationStatus::UnknownPending { held, .. } => {
                        reserved_sum = reserved_sum.checked_add(held).ok_or_else(|| {
                            CoreError::ArithmeticOverflow {
                                context: format!("reservation sum for unit {}", account.unit),
                            }
                        })?;
                        unknown_held_sum = unknown_held_sum.checked_add(held).ok_or_else(|| {
                            CoreError::ArithmeticOverflow {
                                context: format!(
                                    "unknown reservation sum for unit {}",
                                    account.unit
                                ),
                            }
                        })?;
                        unknown_count = unknown_count.checked_add(1).ok_or_else(|| {
                            CoreError::ArithmeticOverflow {
                                context: format!(
                                    "unknown reservation count for unit {}",
                                    account.unit
                                ),
                            }
                        })?;
                    }
                    ReservationStatus::Settled { .. } | ReservationStatus::Released { .. } => {}
                }
            }
            if reserved_sum != account.reserved
                || unknown_held_sum != account.unknown_held
                || unknown_count != account.unknown_pending_count
            {
                return Err(CoreError::ConservationViolated {
                    unit: account.unit.clone(),
                    initial: account.initial,
                    available: account.available,
                    reserved: account.reserved,
                    settled: account.settled,
                    unknown_held: account.unknown_held,
                });
            }
        }
        for task in self.tasks.values() {
            task.four_state
                .check_invariants(task.baseline_clean, task.post_merge_verified)
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task.task_id.clone(),
                    reason,
                })?;
            if task.four_state.delivery_status == DeliveryStatus::Delivered
                && task.unknown_pending_reservations > 0
            {
                return Err(CoreError::InvalidTransition {
                    task_id: task.task_id.clone(),
                    reason: "delivery_status cannot be delivered while unknown-cost reservation awaits reconciliation".into(),
                });
            }

            let running_attempts: Vec<&AttemptRecord> = self
                .attempts
                .values()
                .filter(|a| {
                    a.task_id == task.task_id && a.execution_status == ExecutionStatus::Running
                })
                .collect();
            if running_attempts.len() > 1 {
                return Err(CoreError::InvalidTransition {
                    task_id: task.task_id.clone(),
                    reason: format!(
                        "task has {} simultaneously running attempts (maximum 1)",
                        running_attempts.len()
                    ),
                });
            }
            if let Some(att) = running_attempts.first() {
                if task.phase != TaskPhase::Running {
                    return Err(CoreError::InvalidTransition {
                        task_id: task.task_id.clone(),
                        reason: format!(
                            "attempt {} is running while task phase is {:?}",
                            att.attempt_id, task.phase
                        ),
                    });
                }
                if task.active_attempt_id.as_deref() != Some(att.attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id: task.task_id.clone(),
                        reason: format!(
                            "running attempt {} does not match active_attempt_id {:?}",
                            att.attempt_id, task.active_attempt_id
                        ),
                    });
                }
                let valid_res = self
                    .reservations
                    .get(&att.reservation_id)
                    .is_some_and(|r| matches!(r.status, ReservationStatus::Active { .. }));
                if !valid_res {
                    return Err(CoreError::InvalidTransition {
                        task_id: task.task_id.clone(),
                        reason: format!(
                            "running attempt {} does not hold an active budget reservation ({})",
                            att.attempt_id, att.reservation_id
                        ),
                    });
                }
            } else if task.phase == TaskPhase::Running {
                return Err(CoreError::InvalidTransition {
                    task_id: task.task_id.clone(),
                    reason: "task is in Running phase with no running attempt".into(),
                });
            }
        }
        Ok(())
    }

    /// Create a verified checkpoint of the current state.
    pub fn create_checkpoint(&self, created_at_ms: u64) -> Result<CheckpointData, CoreError> {
        if !self.initialized {
            return Err(CoreError::RunNotInitialized {
                run_id: self.run_id.clone(),
            });
        }
        self.verify_invariants()?;
        let state_json = self.to_canonical_json()?;
        let state_sha256 = sha256_hex(state_json.as_bytes());
        Ok(CheckpointData {
            schema_version: SCHEMA_VERSION,
            run_id: self.run_id.clone(),
            last_seq: self.last_seq,
            state_json,
            state_sha256,
            created_at_ms,
        })
    }

    /// Restore a state from a checkpoint after checking schema version, digest, and invariants.
    pub fn restore_checkpoint(cp: &CheckpointData) -> Result<Self, CoreError> {
        if cp.schema_version != SCHEMA_VERSION {
            return Err(CoreError::IncompatibleSchemaVersion {
                expected: SCHEMA_VERSION,
                actual: cp.schema_version,
            });
        }
        let actual_sha = sha256_hex(cp.state_json.as_bytes());
        if actual_sha != cp.state_sha256 {
            return Err(CoreError::CorruptedCheckpoint {
                reason: format!(
                    "state sha256 mismatch: expected {}, got {}",
                    cp.state_sha256, actual_sha
                ),
            });
        }
        let state: KernelState =
            serde_json::from_str(&cp.state_json).map_err(|e| CoreError::CorruptedCheckpoint {
                reason: format!("invalid state JSON: {e}"),
            })?;
        if state.schema_version != SCHEMA_VERSION {
            return Err(CoreError::IncompatibleSchemaVersion {
                expected: SCHEMA_VERSION,
                actual: state.schema_version,
            });
        }
        if state.run_id != cp.run_id {
            return Err(CoreError::CorruptedCheckpoint {
                reason: format!(
                    "run_id mismatch: checkpoint={}, state={}",
                    cp.run_id, state.run_id
                ),
            });
        }
        if state.last_seq != cp.last_seq {
            return Err(CoreError::CorruptedCheckpoint {
                reason: format!(
                    "last_seq mismatch: checkpoint={}, state={}",
                    cp.last_seq, state.last_seq
                ),
            });
        }
        state.verify_invariants()?;
        Ok(state)
    }

    /// Pure state transition function: validates `cmd`, produces new state, events, and effects.
    pub fn transition(
        &self,
        cmd: Command,
        run_id: &str,
        event_id_prefix: &str,
        idempotency_key: Option<String>,
        timestamp_ms: u64,
    ) -> Result<TransitionOutput, CoreError> {
        validate_id("run_id", run_id)?;
        validate_id("event_id_prefix", event_id_prefix)?;

        let mut next = self.clone();
        let (payloads, effects) = self.plan_command(run_id, cmd)?;

        let mut events = Vec::with_capacity(payloads.len());
        for (idx, payload) in payloads.into_iter().enumerate() {
            let seq =
                next.last_seq
                    .checked_add(1)
                    .ok_or_else(|| CoreError::ArithmeticOverflow {
                        context: "event sequence".to_string(),
                    })?;
            let event_id = if idx == 0 {
                format!("{event_id_prefix}-{seq}")
            } else {
                format!("{event_id_prefix}-{seq}-{idx}")
            };
            let env = EventEnvelope {
                seq,
                run_id: run_id.to_string(),
                event_id,
                idempotency_key: if idx == 0 {
                    idempotency_key.clone()
                } else {
                    None
                },
                timestamp_ms,
                payload,
            };
            next.apply_envelope(&env)?;
            events.push(env);
        }

        next.verify_invariants()?;
        Ok(TransitionOutput {
            state: next,
            events,
            effects,
        })
    }

    /// Apply a sequenced event envelope with strict ordering and duplicate detection.
    pub fn apply_envelope(&mut self, env: &EventEnvelope) -> Result<ApplyOutcome, CoreError> {
        validate_id("run_id", &env.run_id)?;
        validate_id("event_id", &env.event_id)?;

        let digest = envelope_digest(env)?;
        let existing_matches = env.seq <= self.last_seq
            && self
                .event_digests
                .get(&env.seq)
                .is_some_and(|existing| existing == &digest);

        match classify_envelope_sequence(
            self.initialized,
            &self.run_id,
            self.last_seq,
            &env.run_id,
            env.seq,
            existing_matches,
        )? {
            EnvelopeSequenceDecision::DuplicateIgnored => {
                return Ok(ApplyOutcome::DuplicateIgnored);
            }
            EnvelopeSequenceDecision::ApplyNext { .. } => {}
        }

        self.apply_payload(&env.run_id, env.timestamp_ms, &env.payload)?;
        self.last_seq = env.seq;
        self.event_digests.insert(env.seq, digest);
        self.verify_invariants()?;
        Ok(ApplyOutcome::Applied)
    }

    fn require_initialized(&self, run_id: &str) -> Result<(), CoreError> {
        if !self.initialized {
            return Err(CoreError::RunNotInitialized {
                run_id: run_id.to_string(),
            });
        }
        if self.run_id != run_id {
            return Err(CoreError::RunIdMismatch {
                expected: self.run_id.clone(),
                actual: run_id.to_string(),
            });
        }
        Ok(())
    }

    fn require_task(&self, task_id: &str) -> Result<&TaskRecord, CoreError> {
        self.tasks
            .get(task_id)
            .ok_or_else(|| CoreError::TaskNotFound {
                task_id: task_id.to_string(),
            })
    }

    fn require_attempt(
        &self,
        task_id: &str,
        attempt_id: &str,
    ) -> Result<&AttemptRecord, CoreError> {
        let attempt = self
            .attempts
            .get(attempt_id)
            .ok_or_else(|| CoreError::AttemptNotFound {
                attempt_id: attempt_id.to_string(),
            })?;
        if attempt.task_id != task_id {
            return Err(CoreError::AttemptTaskMismatch {
                task_id: task_id.to_string(),
                attempt_id: attempt_id.to_string(),
            });
        }
        Ok(attempt)
    }

    fn require_reservation(&self, reservation_id: &str) -> Result<&Reservation, CoreError> {
        self.reservations
            .get(reservation_id)
            .ok_or_else(|| CoreError::ReservationNotFound {
                reservation_id: reservation_id.to_string(),
            })
    }

    fn plan_command(
        &self,
        run_id: &str,
        cmd: Command,
    ) -> Result<(Vec<EventPayload>, Vec<Effect>), CoreError> {
        match cmd {
            Command::InitializeRun { budgets } => {
                if self.initialized {
                    return Err(CoreError::RunAlreadyInitialized {
                        run_id: self.run_id.clone(),
                    });
                }
                let mut seen = std::collections::BTreeSet::new();
                for spec in &budgets {
                    validate_id("budget_unit", &spec.unit)?;
                    if !seen.insert(&spec.unit) {
                        return Err(CoreError::BudgetUnitAlreadyExists {
                            unit: spec.unit.clone(),
                        });
                    }
                }
                Ok((vec![EventPayload::RunInitialized { budgets }], vec![]))
            }
            Command::CreateTask { task_id, title } => {
                self.require_initialized(run_id)?;
                validate_id("task_id", &task_id)?;
                if self.tasks.contains_key(&task_id) {
                    return Err(CoreError::TaskAlreadyExists { task_id });
                }
                Ok((vec![EventPayload::TaskCreated { task_id, title }], vec![]))
            }
            Command::ReserveBudget {
                reservation_id,
                task_id,
                unit,
                amount,
            } => {
                self.require_initialized(run_id)?;
                validate_id("reservation_id", &reservation_id)?;
                validate_id("task_id", &task_id)?;
                validate_id("budget_unit", &unit)?;
                let task = self.require_task(&task_id)?;
                if !matches!(task.phase, TaskPhase::Pending | TaskPhase::Failed) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: format!(
                            "cannot reserve budget when task phase is {:?}",
                            task.phase
                        ),
                    });
                }
                if task.unknown_pending_reservations > 0 {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "task has unknown-cost reservation pending reconciliation".into(),
                    });
                }
                if task.active_reservation_id.is_some() {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "task already has an active reservation".into(),
                    });
                }
                if self
                    .attempts
                    .values()
                    .any(|a| a.task_id == task_id && a.execution_status == ExecutionStatus::Running)
                {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "cannot reserve budget while an attempt is still running".into(),
                    });
                }
                if self.reservations.values().any(|r| {
                    r.task_id == task_id
                        && matches!(
                            r.status,
                            ReservationStatus::Active { .. }
                                | ReservationStatus::UnknownPending { .. }
                        )
                }) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "task already has an active or unknown-pending reservation".into(),
                    });
                }
                if self.reservations.contains_key(&reservation_id) {
                    return Err(CoreError::ReservationAlreadyExists { reservation_id });
                }
                let account = self
                    .budgets
                    .get(&unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                if amount == 0 {
                    return Err(CoreError::InvalidAmount {
                        field: "reserve_amount",
                        reason: "must be greater than zero".into(),
                    });
                }
                if account.available < amount {
                    return Err(CoreError::InsufficientBudget {
                        unit,
                        requested: amount,
                        available: account.available,
                    });
                }
                Ok((
                    vec![EventPayload::BudgetReserved {
                        reservation_id,
                        task_id,
                        unit,
                        amount,
                    }],
                    vec![],
                ))
            }
            Command::DispatchAttempt {
                task_id,
                attempt_id,
                reservation_id,
                baseline_commit,
            } => {
                self.require_initialized(run_id)?;
                validate_id("task_id", &task_id)?;
                validate_id("attempt_id", &attempt_id)?;
                validate_id("reservation_id", &reservation_id)?;
                validate_id("baseline_commit", &baseline_commit)?;
                let task = self.require_task(&task_id)?;
                if self.attempts.contains_key(&attempt_id) {
                    return Err(CoreError::AttemptAlreadyExists { attempt_id });
                }
                if task.unknown_pending_reservations > 0 {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "cannot dispatch while unknown cost awaits reconciliation".into(),
                    });
                }
                if !matches!(task.phase, TaskPhase::Reserved) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: format!(
                            "task must be in reserved phase before dispatch (got {:?})",
                            task.phase
                        ),
                    });
                }
                if task.active_reservation_id.as_deref() != Some(reservation_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "reservation does not match task's active reservation".into(),
                    });
                }
                if self
                    .attempts
                    .values()
                    .any(|a| a.task_id == task_id && a.execution_status == ExecutionStatus::Running)
                {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "cannot dispatch while another attempt is still running".into(),
                    });
                }
                let res = self.require_reservation(&reservation_id)?;
                if res.task_id != task_id {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "reservation belongs to a different task".into(),
                    });
                }
                if !matches!(res.status, ReservationStatus::Active { .. })
                    || res.attempt_id.is_some()
                {
                    return Err(CoreError::ReservationNotActive {
                        reservation_id,
                        status: res.status.label().to_string(),
                    });
                }
                let attempt_number = task.attempt_count.checked_add(1).ok_or_else(|| {
                    CoreError::ArithmeticOverflow {
                        context: format!("attempt_count for task {task_id}"),
                    }
                })?;
                Ok((
                    vec![EventPayload::AttemptDispatched {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                        reservation_id,
                        attempt_number,
                        baseline_commit: baseline_commit.clone(),
                    }],
                    vec![Effect::ExecuteCandidate {
                        task_id,
                        attempt_id,
                        baseline_commit,
                    }],
                ))
            }
            Command::FinishExecution {
                task_id,
                attempt_id,
                status,
                summary,
            } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "attempt is not currently running".into(),
                    });
                }
                check_execution_finish_preconditions(task.phase, attempt.execution_status, status)
                    .map_err(|reason| CoreError::InvalidTransition {
                        task_id: task_id.clone(),
                        reason: reason.into(),
                    })?;
                let effects = if status == ExecutionStatus::Succeeded {
                    vec![Effect::RunVerification {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                    }]
                } else {
                    vec![]
                };
                Ok((
                    vec![EventPayload::ExecutionFinished {
                        task_id,
                        attempt_id,
                        status,
                        summary,
                    }],
                    effects,
                ))
            }
            Command::RecordVerification {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason:
                            "verification requires a succeeded active attempt in verifying phase"
                                .into(),
                    });
                }
                check_verification_preconditions(
                    task.phase,
                    attempt.execution_status,
                    status,
                    exit_code,
                    tests_run,
                    tests_failed,
                )
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: reason.into(),
                })?;
                let effects = if status == VerificationStatus::Passed {
                    vec![Effect::CheckBaseline {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                        expected_commit: attempt.baseline_commit.clone(),
                    }]
                } else {
                    vec![]
                };
                Ok((
                    vec![EventPayload::VerificationRecorded {
                        task_id,
                        attempt_id,
                        status,
                        exit_code,
                        tests_run,
                        tests_failed,
                        summary,
                    }],
                    effects,
                ))
            }
            Command::RecordBaselineCheck {
                task_id,
                attempt_id,
                observed_commit,
                clean,
                reason,
            } => {
                self.require_initialized(run_id)?;
                validate_id("observed_commit", &observed_commit)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "baseline check requires passed verification in merging phase"
                            .into(),
                    });
                }
                check_baseline_check_preconditions(
                    task.phase,
                    attempt.verification_status,
                    clean,
                    observed_commit == attempt.baseline_commit,
                )
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: reason.into(),
                })?;
                let effects = if clean {
                    vec![Effect::MergeCandidate {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                    }]
                } else {
                    vec![Effect::PreservePatch {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                        patch_path: None,
                        reason: reason.clone().unwrap_or_else(|| "baseline drifted".into()),
                    }]
                };
                Ok((
                    vec![EventPayload::BaselineChecked {
                        task_id,
                        attempt_id,
                        observed_commit,
                        clean,
                        reason,
                    }],
                    effects,
                ))
            }
            Command::RecordMerge {
                task_id,
                attempt_id,
                status,
                merged_commit,
                patch_path,
                diagnostic,
            } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "merge requires passed verification for the active attempt".into(),
                    });
                }
                check_merge_preconditions(
                    task.phase,
                    attempt.verification_status,
                    attempt.baseline_clean,
                    attempt.merge_status,
                    task.unknown_pending_reservations,
                    status,
                    merged_commit.is_some(),
                )
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: reason.into(),
                })?;
                match status {
                    MergeStatus::Applied => {
                        let commit =
                            merged_commit
                                .clone()
                                .ok_or_else(|| CoreError::InvalidTransition {
                                    task_id: task_id.clone(),
                                    reason: "applied merge requires merged_commit".into(),
                                })?;
                        validate_id("merged_commit", &commit)?;
                        Ok((
                            vec![EventPayload::MergeRecorded {
                                task_id: task_id.clone(),
                                attempt_id: attempt_id.clone(),
                                status,
                                merged_commit: Some(commit.clone()),
                                patch_path,
                                diagnostic,
                            }],
                            vec![Effect::RunPostMergeVerification {
                                task_id,
                                attempt_id,
                                merged_commit: commit,
                            }],
                        ))
                    }
                    MergeStatus::Conflict | MergeStatus::Drifted | MergeStatus::Failed => {
                        let reason = diagnostic
                            .clone()
                            .unwrap_or_else(|| format!("merge {status:?}"));
                        Ok((
                            vec![EventPayload::MergeRecorded {
                                task_id: task_id.clone(),
                                attempt_id: attempt_id.clone(),
                                status,
                                merged_commit,
                                patch_path: patch_path.clone(),
                                diagnostic,
                            }],
                            vec![Effect::PreservePatch {
                                task_id,
                                attempt_id,
                                patch_path,
                                reason,
                            }],
                        ))
                    }
                    MergeStatus::RolledBack => Ok((
                        vec![EventPayload::MergeRecorded {
                            task_id,
                            attempt_id,
                            status,
                            merged_commit,
                            patch_path,
                            diagnostic,
                        }],
                        vec![],
                    )),
                    MergeStatus::Pending | MergeStatus::NotApplicable => {
                        Err(CoreError::InvalidTransition {
                            task_id,
                            reason: format!("invalid recorded merge status: {status:?}"),
                        })
                    }
                }
            }
            Command::RecordPostMergeVerification {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason:
                            "post-merge verification requires an applied merge in reverifying phase"
                                .into(),
                    });
                }
                check_post_merge_preconditions(
                    task.phase,
                    attempt.merge_status,
                    status,
                    exit_code,
                    tests_run,
                    tests_failed,
                )
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: reason.into(),
                })?;
                let effects = if status == VerificationStatus::Failed {
                    vec![Effect::RollbackMerge {
                        task_id: task_id.clone(),
                        attempt_id: attempt_id.clone(),
                        merged_commit: attempt.merged_commit.clone(),
                    }]
                } else {
                    vec![]
                };
                Ok((
                    vec![EventPayload::PostMergeVerificationRecorded {
                        task_id,
                        attempt_id,
                        status,
                        exit_code,
                        tests_run,
                        tests_failed,
                        summary,
                    }],
                    effects,
                ))
            }
            Command::RecordDelivery {
                task_id,
                attempt_id,
            } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                let attempt = self.require_attempt(&task_id, &attempt_id)?;
                if task.active_attempt_id.as_deref() != Some(attempt_id.as_str()) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "delivery must reference the active attempt".into(),
                    });
                }
                check_delivery_preconditions(
                    attempt.execution_status,
                    attempt.verification_status,
                    attempt.baseline_clean,
                    attempt.merge_status,
                    attempt.post_merge_verification_status,
                    task.unknown_pending_reservations,
                )
                .map_err(|reason| CoreError::InvalidTransition {
                    task_id: task_id.clone(),
                    reason: reason.into(),
                })?;
                Ok((
                    vec![EventPayload::DeliveryRecorded {
                        task_id,
                        attempt_id,
                    }],
                    vec![],
                ))
            }
            Command::SettleBudget {
                reservation_id,
                actual_amount,
                note,
            } => {
                self.require_initialized(run_id)?;
                let res = self.require_reservation(&reservation_id)?;
                let held = match &res.status {
                    ReservationStatus::Active { amount } => *amount,
                    other => {
                        return Err(CoreError::ReservationNotActive {
                            reservation_id,
                            status: other.label().to_string(),
                        });
                    }
                };
                if let Some(aid) = &res.attempt_id
                    && self
                        .attempts
                        .get(aid)
                        .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
                {
                    return Err(CoreError::InvalidTransition {
                        task_id: res.task_id.clone(),
                        reason: "cannot settle budget while dispatched attempt is still running; finish execution or mark budget unknown first".into(),
                    });
                }
                let account =
                    self.budgets
                        .get(&res.unit)
                        .ok_or_else(|| CoreError::BudgetUnitNotFound {
                            unit: res.unit.clone(),
                        })?;
                if actual_amount > held {
                    let extra = actual_amount - held;
                    if account.available < extra {
                        return Err(CoreError::BudgetOverrun {
                            unit: res.unit.clone(),
                            reserved: held,
                            actual: actual_amount,
                            available: account.available,
                        });
                    }
                }
                Ok((
                    vec![EventPayload::BudgetSettled {
                        reservation_id,
                        task_id: res.task_id.clone(),
                        unit: res.unit.clone(),
                        reserved_amount: held,
                        actual_amount,
                        note,
                    }],
                    vec![],
                ))
            }
            Command::MarkBudgetUnknown {
                reservation_id,
                reason,
            } => {
                self.require_initialized(run_id)?;
                let res = self.require_reservation(&reservation_id)?;
                let held = match &res.status {
                    ReservationStatus::Active { amount } => *amount,
                    other => {
                        return Err(CoreError::ReservationNotActive {
                            reservation_id,
                            status: other.label().to_string(),
                        });
                    }
                };
                let task = self.require_task(&res.task_id)?;
                let attempt_delivery = res
                    .attempt_id
                    .as_deref()
                    .and_then(|aid| self.attempts.get(aid))
                    .map(|a| a.delivery_status);
                check_mark_unknown_preconditions(task.four_state.delivery_status, attempt_delivery)
                    .map_err(|reason| CoreError::InvalidTransition {
                        task_id: res.task_id.clone(),
                        reason: reason.into(),
                    })?;
                let mut payloads = Vec::new();
                if let Some(aid) = &res.attempt_id
                    && self
                        .attempts
                        .get(aid)
                        .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
                {
                    payloads.push(EventPayload::ExecutionFinished {
                        task_id: res.task_id.clone(),
                        attempt_id: aid.clone(),
                        status: ExecutionStatus::Failed,
                        summary: format!("execution stopped with unknown cost: {reason}"),
                    });
                }
                payloads.push(EventPayload::BudgetMarkedUnknown {
                    reservation_id: reservation_id.clone(),
                    task_id: res.task_id.clone(),
                    unit: res.unit.clone(),
                    held_amount: held,
                    reason: reason.clone(),
                });
                Ok((
                    payloads,
                    vec![Effect::AwaitReconciliation {
                        task_id: res.task_id.clone(),
                        reservation_id,
                        unit: res.unit.clone(),
                        held_amount: held,
                        reason,
                    }],
                ))
            }
            Command::ReconcileBudgetUnknown {
                reservation_id,
                actual_amount,
                note,
            } => {
                self.require_initialized(run_id)?;
                let res = self.require_reservation(&reservation_id)?;
                let held = match &res.status {
                    ReservationStatus::UnknownPending { held, .. } => *held,
                    other => {
                        return Err(CoreError::ReservationNotUnknownPending {
                            reservation_id,
                            status: other.label().to_string(),
                        });
                    }
                };
                let account =
                    self.budgets
                        .get(&res.unit)
                        .ok_or_else(|| CoreError::BudgetUnitNotFound {
                            unit: res.unit.clone(),
                        })?;
                if actual_amount > held {
                    let extra = actual_amount - held;
                    if account.available < extra {
                        return Err(CoreError::BudgetOverrun {
                            unit: res.unit.clone(),
                            reserved: held,
                            actual: actual_amount,
                            available: account.available,
                        });
                    }
                }
                Ok((
                    vec![EventPayload::BudgetUnknownReconciled {
                        reservation_id,
                        task_id: res.task_id.clone(),
                        unit: res.unit.clone(),
                        held_amount: held,
                        actual_amount,
                        note,
                    }],
                    vec![],
                ))
            }
            Command::ReleaseBudget {
                reservation_id,
                reason,
            } => {
                self.require_initialized(run_id)?;
                let res = self.require_reservation(&reservation_id)?;
                let held = match &res.status {
                    ReservationStatus::Active { amount } => *amount,
                    other => {
                        return Err(CoreError::ReservationNotActive {
                            reservation_id,
                            status: other.label().to_string(),
                        });
                    }
                };
                if res.attempt_id.is_some() {
                    return Err(CoreError::InvalidTransition {
                        task_id: res.task_id.clone(),
                        reason: "cannot release budget reservation after attempt was dispatched; settle confirmed cost or mark budget unknown instead".into(),
                    });
                }
                let task = self.require_task(&res.task_id)?;
                if task.phase != TaskPhase::Reserved
                    || self.attempts.values().any(|a| {
                        a.task_id == res.task_id && a.execution_status == ExecutionStatus::Running
                    })
                {
                    return Err(CoreError::InvalidTransition {
                        task_id: res.task_id.clone(),
                        reason: format!(
                            "cannot release budget when task phase is {:?} or an attempt is running",
                            task.phase
                        ),
                    });
                }
                Ok((
                    vec![EventPayload::BudgetReleased {
                        reservation_id,
                        task_id: res.task_id.clone(),
                        unit: res.unit.clone(),
                        released_amount: held,
                        reason,
                    }],
                    vec![],
                ))
            }
            Command::CancelTask { task_id, reason } => {
                self.require_initialized(run_id)?;
                let task = self.require_task(&task_id)?;
                if matches!(
                    task.phase,
                    TaskPhase::Completed | TaskPhase::Cancelled | TaskPhase::ReconciliationPending
                ) {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: format!("cannot cancel task in phase {:?}", task.phase),
                    });
                }
                if task.unknown_pending_reservations > 0 {
                    return Err(CoreError::InvalidTransition {
                        task_id,
                        reason: "cannot cancel task while unknown-cost reservation awaits reconciliation".into(),
                    });
                }
                let active_res = task
                    .active_reservation_id
                    .as_deref()
                    .and_then(|res_id| self.reservations.get(res_id))
                    .and_then(|res| match res.status {
                        ReservationStatus::Active { amount } => Some((res, amount)),
                        _ => None,
                    });
                if let Some((res, amount)) = active_res
                    && res.attempt_id.is_some()
                {
                    let mut payloads = Vec::new();
                    if let Some(aid) = &task.active_attempt_id
                        && self
                            .attempts
                            .get(aid)
                            .is_some_and(|a| a.execution_status == ExecutionStatus::Running)
                    {
                        payloads.push(EventPayload::ExecutionFinished {
                            task_id: task_id.clone(),
                            attempt_id: aid.clone(),
                            status: ExecutionStatus::Cancelled,
                            summary: format!("task cancelled while running: {reason}"),
                        });
                    }
                    payloads.push(EventPayload::TaskCancelled {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    });
                    payloads.push(EventPayload::BudgetMarkedUnknown {
                        reservation_id: res.reservation_id.clone(),
                        task_id: task_id.clone(),
                        unit: res.unit.clone(),
                        held_amount: amount,
                        reason: format!(
                            "task cancelled after dispatch before cost confirmation: {reason}"
                        ),
                    });
                    return Ok((
                        payloads,
                        vec![Effect::AwaitReconciliation {
                            task_id,
                            reservation_id: res.reservation_id.clone(),
                            unit: res.unit.clone(),
                            held_amount: amount,
                            reason,
                        }],
                    ));
                }
                let mut payloads = Vec::new();
                if let Some((res, amount)) = active_res {
                    payloads.push(EventPayload::BudgetReleased {
                        reservation_id: res.reservation_id.clone(),
                        task_id: task_id.clone(),
                        unit: res.unit.clone(),
                        released_amount: amount,
                        reason: format!("task cancelled before dispatch: {reason}"),
                    });
                }
                payloads.push(EventPayload::TaskCancelled { task_id, reason });
                Ok((payloads, vec![]))
            }
        }
    }

    fn apply_payload(
        &mut self,
        run_id: &str,
        timestamp_ms: u64,
        payload: &EventPayload,
    ) -> Result<(), CoreError> {
        match payload {
            EventPayload::RunInitialized { budgets } => {
                if self.initialized {
                    return Err(CoreError::RunAlreadyInitialized {
                        run_id: self.run_id.clone(),
                    });
                }
                self.initialized = true;
                self.run_id = run_id.to_string();
                for spec in budgets {
                    if self.budgets.contains_key(&spec.unit) {
                        return Err(CoreError::BudgetUnitAlreadyExists {
                            unit: spec.unit.clone(),
                        });
                    }
                    let account = BudgetAccount::new(spec.clone())?;
                    self.budgets.insert(spec.unit.clone(), account);
                }
            }
            EventPayload::TaskCreated { task_id, title } => {
                if self.tasks.contains_key(task_id) {
                    return Err(CoreError::TaskAlreadyExists {
                        task_id: task_id.clone(),
                    });
                }
                self.tasks.insert(
                    task_id.clone(),
                    TaskRecord {
                        task_id: task_id.clone(),
                        title: title.clone(),
                        phase: TaskPhase::Pending,
                        four_state: FourState::default(),
                        attempt_count: 0,
                        active_attempt_id: None,
                        active_reservation_id: None,
                        baseline_commit: None,
                        baseline_clean: None,
                        merged_commit: None,
                        post_merge_verified: None,
                        patch_path: None,
                        last_diagnostic: None,
                        unknown_pending_reservations: 0,
                        cancel_requested: false,
                        created_at_ms: timestamp_ms,
                        updated_at_ms: timestamp_ms,
                    },
                );
            }
            EventPayload::BudgetReserved {
                reservation_id,
                task_id,
                unit,
                amount,
            } => {
                let account = self
                    .budgets
                    .get_mut(unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                account.apply_reserve(*amount)?;
                self.reservations.insert(
                    reservation_id.clone(),
                    Reservation {
                        reservation_id: reservation_id.clone(),
                        task_id: task_id.clone(),
                        attempt_id: None,
                        unit: unit.clone(),
                        reserved_amount: *amount,
                        status: ReservationStatus::Active { amount: *amount },
                        created_at_ms: timestamp_ms,
                        updated_at_ms: timestamp_ms,
                    },
                );
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.active_reservation_id = Some(reservation_id.clone());
                task.phase = TaskPhase::Reserved;
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::AttemptDispatched {
                task_id,
                attempt_id,
                reservation_id,
                attempt_number,
                baseline_commit,
            } => {
                let res = self.reservations.get_mut(reservation_id).ok_or_else(|| {
                    CoreError::ReservationNotFound {
                        reservation_id: reservation_id.clone(),
                    }
                })?;
                res.attempt_id = Some(attempt_id.clone());
                res.updated_at_ms = timestamp_ms;

                self.attempts.insert(
                    attempt_id.clone(),
                    AttemptRecord {
                        attempt_id: attempt_id.clone(),
                        task_id: task_id.clone(),
                        attempt_number: *attempt_number,
                        reservation_id: reservation_id.clone(),
                        baseline_commit: baseline_commit.clone(),
                        observed_baseline_commit: None,
                        baseline_clean: None,
                        merged_commit: None,
                        patch_path: None,
                        execution_status: ExecutionStatus::Running,
                        verification_status: VerificationStatus::NotRun,
                        verification_exit_code: None,
                        verification_tests_run: 0,
                        verification_tests_failed: 0,
                        merge_status: MergeStatus::Pending,
                        post_merge_verification_status: VerificationStatus::NotRun,
                        post_merge_exit_code: None,
                        post_merge_tests_run: 0,
                        post_merge_tests_failed: 0,
                        delivery_status: DeliveryStatus::Pending,
                        diagnostic: None,
                        started_at_ms: timestamp_ms,
                        updated_at_ms: timestamp_ms,
                    },
                );
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.attempt_count = *attempt_number;
                task.active_attempt_id = Some(attempt_id.clone());
                task.baseline_commit = Some(baseline_commit.clone());
                task.baseline_clean = None;
                task.merged_commit = None;
                task.post_merge_verified = None;
                task.patch_path = None;
                task.last_diagnostic = None;
                task.phase = TaskPhase::Running;
                task.four_state = FourState {
                    execution_status: ExecutionStatus::Running,
                    verification_status: VerificationStatus::NotRun,
                    merge_status: MergeStatus::Pending,
                    delivery_status: DeliveryStatus::Pending,
                };
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::ExecutionFinished {
                task_id,
                attempt_id,
                status,
                summary,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.execution_status = *status;
                attempt.diagnostic = Some(summary.clone());
                if *status != ExecutionStatus::Succeeded {
                    attempt.merge_status = MergeStatus::NotApplicable;
                    attempt.delivery_status = DeliveryStatus::Failed;
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.four_state.execution_status = *status;
                task.four_state.verification_status = VerificationStatus::NotRun;
                task.last_diagnostic = Some(summary.clone());
                if *status == ExecutionStatus::Succeeded {
                    task.phase = TaskPhase::Verifying;
                } else {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                    task.four_state.delivery_status = DeliveryStatus::Failed;
                    task.phase = if *status == ExecutionStatus::Cancelled {
                        TaskPhase::Cancelled
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::VerificationRecorded {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.verification_status = *status;
                attempt.verification_exit_code = *exit_code;
                attempt.verification_tests_run = *tests_run;
                attempt.verification_tests_failed = *tests_failed;
                attempt.diagnostic = Some(summary.clone());
                if *status == VerificationStatus::Failed {
                    attempt.merge_status = MergeStatus::NotApplicable;
                    attempt.delivery_status = DeliveryStatus::Pending;
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.four_state.verification_status = *status;
                task.last_diagnostic = Some(summary.clone());
                if *status == VerificationStatus::Passed {
                    task.phase = TaskPhase::Merging;
                } else {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                    task.four_state.delivery_status = DeliveryStatus::Pending;
                    task.phase = TaskPhase::Failed;
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BaselineChecked {
                task_id,
                attempt_id,
                observed_commit,
                clean,
                reason,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.observed_baseline_commit = Some(observed_commit.clone());
                attempt.baseline_clean = Some(*clean);
                if !clean {
                    attempt.merge_status = MergeStatus::Drifted;
                    attempt.delivery_status = DeliveryStatus::Blocked;
                    attempt.diagnostic = reason.clone();
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.baseline_clean = Some(*clean);
                if !clean {
                    task.four_state.merge_status = MergeStatus::Drifted;
                    task.four_state.delivery_status = DeliveryStatus::Blocked;
                    task.last_diagnostic = reason.clone();
                    task.phase = TaskPhase::Failed;
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::MergeRecorded {
                task_id,
                attempt_id,
                status,
                merged_commit,
                patch_path,
                diagnostic,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.merge_status = *status;
                if let Some(c) = merged_commit {
                    attempt.merged_commit = Some(c.clone());
                }
                if let Some(p) = patch_path {
                    attempt.patch_path = Some(p.clone());
                }
                if let Some(d) = diagnostic {
                    attempt.diagnostic = Some(d.clone());
                }
                match status {
                    MergeStatus::Conflict | MergeStatus::Drifted => {
                        attempt.delivery_status = DeliveryStatus::Blocked;
                    }
                    MergeStatus::Failed => {
                        attempt.delivery_status = DeliveryStatus::Failed;
                    }
                    MergeStatus::RolledBack => {
                        attempt.delivery_status = DeliveryStatus::RolledBack;
                    }
                    _ => {}
                }
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.four_state.merge_status = *status;
                if let Some(c) = merged_commit {
                    task.merged_commit = Some(c.clone());
                }
                if let Some(p) = patch_path {
                    task.patch_path = Some(p.clone());
                }
                if let Some(d) = diagnostic {
                    task.last_diagnostic = Some(d.clone());
                }
                match status {
                    MergeStatus::Applied => {
                        task.phase = TaskPhase::Reverifying;
                    }
                    MergeStatus::Conflict | MergeStatus::Drifted => {
                        task.four_state.delivery_status = DeliveryStatus::Blocked;
                        task.phase = TaskPhase::Failed;
                    }
                    MergeStatus::Failed => {
                        task.four_state.delivery_status = DeliveryStatus::Failed;
                        task.phase = TaskPhase::Failed;
                    }
                    MergeStatus::RolledBack => {
                        task.four_state.delivery_status = DeliveryStatus::RolledBack;
                        task.phase = if task.unknown_pending_reservations > 0 {
                            TaskPhase::ReconciliationPending
                        } else {
                            TaskPhase::Failed
                        };
                    }
                    MergeStatus::Pending | MergeStatus::NotApplicable => {}
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::PostMergeVerificationRecorded {
                task_id,
                attempt_id,
                status,
                exit_code,
                tests_run,
                tests_failed,
                summary,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.post_merge_verification_status = *status;
                attempt.post_merge_exit_code = *exit_code;
                attempt.post_merge_tests_run = *tests_run;
                attempt.post_merge_tests_failed = *tests_failed;
                attempt.diagnostic = Some(summary.clone());
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.post_merge_verified = Some(*status == VerificationStatus::Passed);
                task.last_diagnostic = Some(summary.clone());
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::DeliveryRecorded {
                task_id,
                attempt_id,
            } => {
                let attempt = self.attempts.get_mut(attempt_id).ok_or_else(|| {
                    CoreError::AttemptNotFound {
                        attempt_id: attempt_id.clone(),
                    }
                })?;
                attempt.delivery_status = DeliveryStatus::Delivered;
                attempt.updated_at_ms = timestamp_ms;

                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.four_state.delivery_status = DeliveryStatus::Delivered;
                task.phase = TaskPhase::Completed;
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BudgetSettled {
                reservation_id,
                task_id,
                unit,
                reserved_amount,
                actual_amount,
                note: _,
            } => {
                let account = self
                    .budgets
                    .get_mut(unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                account.apply_settle(*reserved_amount, *actual_amount)?;
                let res = self.reservations.get_mut(reservation_id).ok_or_else(|| {
                    CoreError::ReservationNotFound {
                        reservation_id: reservation_id.clone(),
                    }
                })?;
                res.status = ReservationStatus::Settled {
                    reserved: *reserved_amount,
                    actual: *actual_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BudgetMarkedUnknown {
                reservation_id,
                task_id,
                unit,
                held_amount,
                reason,
            } => {
                let account = self
                    .budgets
                    .get_mut(unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                account.apply_mark_unknown(*held_amount)?;
                let res = self.reservations.get_mut(reservation_id).ok_or_else(|| {
                    CoreError::ReservationNotFound {
                        reservation_id: reservation_id.clone(),
                    }
                })?;
                res.status = ReservationStatus::UnknownPending {
                    held: *held_amount,
                    reason: reason.clone(),
                };
                res.updated_at_ms = timestamp_ms;
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                task.unknown_pending_reservations = task
                    .unknown_pending_reservations
                    .checked_add(1)
                    .ok_or_else(|| CoreError::ArithmeticOverflow {
                        context: format!("unknown_pending_reservations for task {task_id}"),
                    })?;
                task.phase = TaskPhase::ReconciliationPending;
                task.last_diagnostic = Some(format!("budget unknown: {reason}"));
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BudgetUnknownReconciled {
                reservation_id,
                task_id,
                unit,
                held_amount,
                actual_amount,
                note: _,
            } => {
                let account = self
                    .budgets
                    .get_mut(unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                account.apply_reconcile_unknown(*held_amount, *actual_amount)?;
                let res = self.reservations.get_mut(reservation_id).ok_or_else(|| {
                    CoreError::ReservationNotFound {
                        reservation_id: reservation_id.clone(),
                    }
                })?;
                res.status = ReservationStatus::Settled {
                    reserved: *held_amount,
                    actual: *actual_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.unknown_pending_reservations =
                    task.unknown_pending_reservations.saturating_sub(1);
                if task.phase == TaskPhase::ReconciliationPending
                    && task.unknown_pending_reservations == 0
                {
                    task.phase = if task.four_state.delivery_status == DeliveryStatus::Delivered {
                        TaskPhase::Completed
                    } else if task.cancel_requested
                        || task.four_state.execution_status == ExecutionStatus::Cancelled
                    {
                        TaskPhase::Cancelled
                    } else if task.four_state.merge_status == MergeStatus::Applied
                        && task.post_merge_verified.is_none()
                    {
                        TaskPhase::Reverifying
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::BudgetReleased {
                reservation_id,
                task_id,
                unit,
                released_amount,
                reason: _,
            } => {
                let account = self
                    .budgets
                    .get_mut(unit)
                    .ok_or_else(|| CoreError::BudgetUnitNotFound { unit: unit.clone() })?;
                account.apply_release(*released_amount)?;
                let res = self.reservations.get_mut(reservation_id).ok_or_else(|| {
                    CoreError::ReservationNotFound {
                        reservation_id: reservation_id.clone(),
                    }
                })?;
                res.status = ReservationStatus::Released {
                    amount: *released_amount,
                };
                res.updated_at_ms = timestamp_ms;
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                if task.active_reservation_id.as_deref() == Some(reservation_id.as_str()) {
                    task.active_reservation_id = None;
                }
                if task.phase == TaskPhase::Reserved {
                    task.phase = if task.attempt_count == 0 {
                        TaskPhase::Pending
                    } else {
                        TaskPhase::Failed
                    };
                }
                task.updated_at_ms = timestamp_ms;
            }
            EventPayload::TaskCancelled { task_id, reason } => {
                let task = self
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| CoreError::TaskNotFound {
                        task_id: task_id.clone(),
                    })?;
                task.cancel_requested = true;
                task.phase = TaskPhase::Cancelled;
                if matches!(
                    task.four_state.execution_status,
                    ExecutionStatus::NotStarted | ExecutionStatus::Running
                ) {
                    task.four_state.execution_status = ExecutionStatus::Cancelled;
                }
                if task.four_state.merge_status == MergeStatus::Pending {
                    task.four_state.merge_status = MergeStatus::NotApplicable;
                }
                if task.four_state.delivery_status == DeliveryStatus::Pending {
                    task.four_state.delivery_status = DeliveryStatus::Failed;
                }
                task.last_diagnostic = Some(format!("cancelled: {reason}"));
                task.updated_at_ms = timestamp_ms;
            }
        }
        Ok(())
    }
}

fn envelope_digest(env: &EventEnvelope) -> Result<String, CoreError> {
    let json = serde_json::to_string(env).map_err(|e| CoreError::Serialization(e.to_string()))?;
    Ok(sha256_hex(json.as_bytes()))
}

/// Replay an optional checkpoint plus a sequence of events into a verified [`KernelState`].
pub fn replay_events(
    checkpoint: Option<&CheckpointData>,
    events: &[EventEnvelope],
) -> Result<KernelState, CoreError> {
    let mut state = match checkpoint {
        Some(cp) => KernelState::restore_checkpoint(cp)?,
        None => KernelState::new_empty(),
    };
    for env in events {
        state.apply_envelope(env)?;
    }
    state.verify_invariants()?;
    Ok(state)
}
