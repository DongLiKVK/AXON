//! Deterministic kernel state machine, checkpointing, and replay.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::SCHEMA_VERSION;
use crate::budget::{BudgetAccount, Reservation, sha256_hex};
use crate::error::CoreError;
use crate::events::{Command, Effect, EventEnvelope};
use crate::types::{
    DeliveryStatus, ExecutionStatus, FourState, MergeStatus, TaskPhase, VerificationStatus,
    validate_id,
};

#[path = "state_apply.rs"]
mod state_apply;
#[path = "state_plan.rs"]
mod state_plan;
#[path = "state_plan_delivery.rs"]
mod state_plan_delivery;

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
        self.verify_budget_invariants()?;
        self.verify_reservation_invariants()?;
        self.verify_task_invariants()?;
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
