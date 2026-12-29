//! Synoe Phase 1 managed task control state machine, monotonic destination policy,
//! crash-recovery intents, six-stage milestones, and versioned `ArtifactOnly` terminal state
//! (V1.1.2 §5.3, §8.3, §9.5, §12.3–12.5).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::path::normalize_owned_path;
use crate::synoe_protocol::{ManagedScope, is_valid_sha256_hex};
use crate::types::{
    DeliveryStatus, ExecutionStatus, FourState, MergeStatus, VerificationStatus, validate_id,
};

pub const MAX_AUTO_REWORKS: u32 = 2;
pub const MAX_AUTO_ATTEMPTS: u32 = 3;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SynoeStateError {
    #[error("invalid identifier for {field}: {reason}")]
    InvalidIdentifier { field: &'static str, reason: String },
    #[error("stale generation: caller={caller}, current={current}")]
    StaleGeneration { caller: u64, current: u64 },
    #[error("generation rollback rejected: next={next}, current={current}")]
    GenerationRollback { next: u64, current: u64 },
    #[error("destination policy cannot be widened: `{destination}`")]
    DestinationWidened { destination: String },
    #[error("policy version rollback rejected: candidate={candidate}, current={current}")]
    PolicyVersionRollback { candidate: u64, current: u64 },
    #[error("task {task_id} is terminal: {reason}")]
    TerminalStateLocked { task_id: String, reason: String },
    #[error("task {task_id} blocked in control state {state}")]
    ControlStateBlocked {
        task_id: String,
        state: &'static str,
    },
    #[error("task {task_id} already has active executor `{active_attempt_id}`")]
    SingleExecutorViolation {
        task_id: String,
        active_attempt_id: String,
    },
    #[error("executor mismatch on {task_id}: expected `{expected}`, got `{actual}`")]
    ExecutorMismatch {
        task_id: String,
        expected: String,
        actual: String,
    },
    #[error(
        "auto-rework limit exceeded on {task_id}: {reworks}/{max_reworks}, attempts={attempts}/{max_attempts}"
    )]
    AutoReworkLimitExceeded {
        task_id: String,
        reworks: u32,
        max_reworks: u32,
        attempts: u32,
        max_attempts: u32,
    },
    #[error("unresolved intent on {task_id}: op_id={op_id}")]
    UnresolvedIntent { task_id: String, op_id: String },
    #[error("intent not found: {op_id}")]
    IntentNotFound { op_id: String },
    #[error("invalid milestone {stage}: {reason}")]
    InvalidMilestone { stage: &'static str, reason: String },
    #[error("MergeToBranch task {task_id} cannot close as ArtifactOnly")]
    MergeContractCannotExportAsArtifact { task_id: String },
    #[error("delivery contract on {task_id} disallows {action}")]
    ContractMismatch {
        task_id: String,
        action: &'static str,
    },
    #[error("invalid artifact specification: {reason}")]
    InvalidArtifact { reason: String },
    #[error("invariant violation on {task_id}: {reason}")]
    InvariantViolation { task_id: String, reason: String },
    #[error("arithmetic overflow while updating {0}")]
    ArithmeticOverflow(&'static str),
}

impl SynoeStateError {
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidIdentifier { .. } => "invalid_identifier",
            Self::StaleGeneration { .. } => "stale_generation",
            Self::GenerationRollback { .. } => "generation_rollback",
            Self::DestinationWidened { .. } => "destination_widened",
            Self::PolicyVersionRollback { .. } => "policy_version_rollback",
            Self::TerminalStateLocked { .. } => "terminal_state_locked",
            Self::ControlStateBlocked { .. } => "control_state_blocked",
            Self::SingleExecutorViolation { .. } => "single_executor_violation",
            Self::ExecutorMismatch { .. } => "executor_mismatch",
            Self::AutoReworkLimitExceeded { .. } => "auto_rework_limit_exceeded",
            Self::UnresolvedIntent { .. } => "unresolved_intent",
            Self::IntentNotFound { .. } => "intent_not_found",
            Self::InvalidMilestone { .. } => "invalid_milestone",
            Self::MergeContractCannotExportAsArtifact { .. } => {
                "merge_contract_cannot_export_as_artifact"
            }
            Self::ContractMismatch { .. } => "contract_mismatch",
            Self::InvalidArtifact { .. } => "invalid_artifact",
            Self::InvariantViolation { .. } => "invariant_violation",
            Self::ArithmeticOverflow(_) => "arithmetic_overflow",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockReason {
    Permission,
    Resource,
    Dependency,
    Decision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ControlState {
    Ready,
    Blocked { reasons: BTreeSet<BlockReason> },
    Pausing,
    Paused,
    Stopping,
    Interrupted,
    AwaitingResume,
}

impl ControlState {
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Blocked { .. } => "blocked",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
            Self::Stopping => "stopping",
            Self::Interrupted => "interrupted",
            Self::AwaitingResume => "awaiting_resume",
        }
    }
}

/// Explicit control-plane transition table across all seven [`ControlState`] variants.
#[must_use]
pub fn is_legal_control_transition(from: &ControlState, to: &ControlState) -> bool {
    use ControlState::{AwaitingResume, Blocked, Interrupted, Paused, Pausing, Ready, Stopping};
    matches!(
        (from, to),
        (Ready | Blocked { .. }, _)
            | (
                Pausing,
                Pausing | Paused | Stopping | Interrupted | AwaitingResume
            )
            | (
                Paused,
                Paused | Ready | Blocked { .. } | Stopping | Interrupted | AwaitingResume
            )
            | (Stopping, Stopping | Interrupted | AwaitingResume)
            | (Interrupted, Interrupted | AwaitingResume)
            | (
                AwaitingResume,
                AwaitingResume | Ready | Blocked { .. } | Paused | Stopping | Interrupted
            )
    )
}

/// Priority: CancelOrExit > UserPause > PendingVerification > OtherBlocked > Ready (§8.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlPriority {
    Ready = 0,
    OtherBlocked = 1,
    PendingVerification = 2,
    UserPause = 3,
    CancelOrExit = 4,
}

/// Monotonically narrowing per-task destination allowlist (U05 / §9.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct DestinationPolicy {
    pub policy_version: u64,
    pub allowed_destinations: BTreeSet<String>,
}

impl DestinationPolicy {
    #[must_use]
    pub fn new(allowed_destinations: BTreeSet<String>) -> Self {
        Self {
            policy_version: 1,
            allowed_destinations,
        }
    }

    pub fn tighten(&mut self, incoming: &BTreeSet<String>) -> Result<bool, SynoeStateError> {
        let narrowed: BTreeSet<String> = self
            .allowed_destinations
            .intersection(incoming)
            .cloned()
            .collect();
        if narrowed.len() < self.allowed_destinations.len() {
            self.policy_version = self
                .policy_version
                .checked_add(1)
                .ok_or(SynoeStateError::ArithmeticOverflow("policy_version"))?;
            self.allowed_destinations = narrowed;
            return Ok(true);
        }
        Ok(false)
    }

    pub fn tighten_unknown_source(&mut self) -> Result<bool, SynoeStateError> {
        self.tighten(&BTreeSet::new())
    }

    #[must_use]
    pub fn allows(&self, destination: &str) -> bool {
        self.allowed_destinations.contains(destination)
    }

    pub fn assert_not_widened(&self, candidate: &Self) -> Result<(), SynoeStateError> {
        if candidate.policy_version < self.policy_version {
            return Err(SynoeStateError::PolicyVersionRollback {
                candidate: candidate.policy_version,
                current: self.policy_version,
            });
        }
        if let Some(extra) = candidate
            .allowed_destinations
            .difference(&self.allowed_destinations)
            .next()
        {
            return Err(SynoeStateError::DestinationWidened {
                destination: extra.clone(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentKind {
    FileWrite,
    ArtifactExport,
    GitMerge,
    ExternalApiCall,
    ModelSend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentStatus {
    Pending,
    VerifiedNotWritten,
    VerifiedApplied,
    Conflict,
    Unknown,
}

impl IntentStatus {
    #[must_use]
    pub const fn is_unresolved(self) -> bool {
        matches!(self, Self::Pending | Self::Unknown)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum VerificationObservation {
    NotWritten,
    Applied {
        observed_digest: String,
    },
    Conflict {
        expected_digest: String,
        observed_digest: String,
    },
    Unknown {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct OperationIntent {
    pub op_id: String,
    pub task_id: String,
    pub attempt_id: String,
    pub generation: u64,
    pub kind: IntentKind,
    pub target_ref: String,
    pub digest_before: Option<String>,
    pub expected_digest_after: Option<String>,
    pub status: IntentStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeliveryContract {
    CandidateOnly,
    ArtifactOnly { contract_version: String },
    MergeToBranch { target_branch: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SynoeTerminalState {
    Active,
    CandidateAccepted {
        contract_version: String,
        candidate_tree_digest: String,
        verified_at_ms: u64,
    },
    ArtifactExported {
        contract_version: String,
        artifact_path: String,
        artifact_digest: String,
        candidate_tree_digest: String,
        expected_target_head: String,
        verified_at_ms: u64,
    },
    MergedAndDelivered {
        target_branch: String,
        merged_commit: String,
        post_merge_verified_at_ms: u64,
    },
    Failed {
        reason: String,
    },
    Cancelled {
        reason: String,
    },
}

impl SynoeTerminalState {
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        !matches!(self, Self::Active)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MilestoneStage {
    ExecutionCompleted,
    CandidateProduced,
    TestsPassed,
    ReviewPassed,
    AcceptancePassed,
    DeliveredOrExported,
}

impl MilestoneStage {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::ExecutionCompleted => "execution_completed",
            Self::CandidateProduced => "candidate_produced",
            Self::TestsPassed => "tests_passed",
            Self::ReviewPassed => "review_passed",
            Self::AcceptancePassed => "acceptance_passed",
            Self::DeliveredOrExported => "delivered_or_exported",
        }
    }

    #[must_use]
    pub const fn predecessor(self) -> Option<Self> {
        match self {
            Self::ExecutionCompleted => None,
            Self::CandidateProduced => Some(Self::ExecutionCompleted),
            Self::TestsPassed => Some(Self::CandidateProduced),
            Self::ReviewPassed => Some(Self::TestsPassed),
            Self::AcceptancePassed => Some(Self::ReviewPassed),
            Self::DeliveredOrExported => Some(Self::AcceptancePassed),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct MilestoneEvidence {
    pub stage: MilestoneStage,
    pub candidate_tree_digest: String,
    pub contract_version: String,
    pub generation: u64,
    pub evidence_ref: String,
    pub recorded_at_ms: u64,
    pub valid: bool,
    pub invalidated_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ManagedTaskRecord {
    pub task_id: String,
    pub root_task_id: String,
    #[serde(default)]
    pub scope: Option<ManagedScope>,
    pub generation: u64,
    pub delivery_contract: DeliveryContract,
    pub contract_version: String,
    pub control_state: ControlState,
    pub terminal_state: SynoeTerminalState,
    pub four_state: FourState,
    pub destination_policy: DestinationPolicy,
    pub active_executor_attempt_id: Option<String>,
    pub active_candidate_tree_digest: Option<String>,
    pub cancel_requested: bool,
    pub user_paused: bool,
    pub saved_block_reasons: BTreeSet<BlockReason>,
    pub auto_attempts_used: u32,
    pub auto_reworks_used: u32,
    pub manual_resume_count: u32,
    pub intents: BTreeMap<String, OperationIntent>,
    pub milestones: Vec<MilestoneEvidence>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ManagedTaskStateMachine;

fn check_id(field: &'static str, value: &str) -> Result<(), SynoeStateError> {
    validate_id(field, value).map_err(|e| SynoeStateError::InvalidIdentifier {
        field,
        reason: e.to_string(),
    })
}

fn first_unresolved_intent(rec: &ManagedTaskRecord) -> Option<&str> {
    rec.intents
        .iter()
        .find(|(_, i)| i.status.is_unresolved())
        .map(|(id, _)| id.as_str())
}

fn ensure_active_gen_resolved(
    rec: &ManagedTaskRecord,
    caller_gen: u64,
) -> Result<(), SynoeStateError> {
    if rec.terminal_state.is_terminal() {
        return Err(SynoeStateError::TerminalStateLocked {
            task_id: rec.task_id.clone(),
            reason: "already finalized".into(),
        });
    }
    if caller_gen != rec.generation {
        return Err(SynoeStateError::StaleGeneration {
            caller: caller_gen,
            current: rec.generation,
        });
    }
    if let Some(op_id) = first_unresolved_intent(rec) {
        return Err(SynoeStateError::UnresolvedIntent {
            task_id: rec.task_id.clone(),
            op_id: op_id.to_string(),
        });
    }
    Ok(())
}

impl ManagedTaskStateMachine {
    pub fn new_task(
        task_id: &str,
        root_task_id: &str,
        generation: u64,
        delivery_contract: DeliveryContract,
        contract_version: &str,
        initial_destinations: BTreeSet<String>,
    ) -> Result<ManagedTaskRecord, SynoeStateError> {
        check_id("task_id", task_id)?;
        check_id("root_task_id", root_task_id)?;
        check_id("contract_version", contract_version)?;
        if generation == 0 {
            return Err(SynoeStateError::StaleGeneration {
                caller: 0,
                current: 1,
            });
        }
        if let DeliveryContract::ArtifactOnly {
            contract_version: ref cv,
        } = delivery_contract
        {
            check_id("delivery_contract.contract_version", cv)?;
            if cv != contract_version {
                return Err(SynoeStateError::InvalidArtifact {
                    reason: "ArtifactOnly contract_version mismatch".into(),
                });
            }
        }
        Ok(ManagedTaskRecord {
            task_id: task_id.into(),
            root_task_id: root_task_id.into(),
            scope: None,
            generation,
            delivery_contract,
            contract_version: contract_version.into(),
            control_state: ControlState::Ready,
            terminal_state: SynoeTerminalState::Active,
            four_state: FourState::default(),
            destination_policy: DestinationPolicy::new(initial_destinations),
            active_executor_attempt_id: None,
            active_candidate_tree_digest: None,
            cancel_requested: false,
            user_paused: false,
            saved_block_reasons: BTreeSet::new(),
            auto_attempts_used: 0,
            auto_reworks_used: 0,
            manual_resume_count: 0,
            intents: BTreeMap::new(),
            milestones: Vec::new(),
        })
    }

    #[must_use]
    pub fn effective_priority(rec: &ManagedTaskRecord) -> ControlPriority {
        if rec.cancel_requested
            || matches!(
                rec.control_state,
                ControlState::Stopping | ControlState::Interrupted
            )
        {
            ControlPriority::CancelOrExit
        } else if rec.user_paused
            || matches!(
                rec.control_state,
                ControlState::Pausing | ControlState::Paused
            )
        {
            ControlPriority::UserPause
        } else if first_unresolved_intent(rec).is_some()
            || matches!(rec.control_state, ControlState::AwaitingResume)
        {
            ControlPriority::PendingVerification
        } else if !rec.saved_block_reasons.is_empty()
            || matches!(rec.control_state, ControlState::Blocked { .. })
        {
            ControlPriority::OtherBlocked
        } else {
            ControlPriority::Ready
        }
    }

    pub fn can_start_or_consume(
        rec: &ManagedTaskRecord,
        caller_gen: u64,
    ) -> Result<(), SynoeStateError> {
        ensure_active_gen_resolved(rec, caller_gen)?;
        if rec.cancel_requested || rec.user_paused || rec.control_state != ControlState::Ready {
            return Err(SynoeStateError::ControlStateBlocked {
                task_id: rec.task_id.clone(),
                state: rec.control_state.label(),
            });
        }
        Ok(())
    }

    pub fn claim_executor(
        rec: &mut ManagedTaskRecord,
        attempt_id: &str,
        caller_gen: u64,
        is_auto_rework: bool,
    ) -> Result<(), SynoeStateError> {
        check_id("attempt_id", attempt_id)?;
        Self::can_start_or_consume(rec, caller_gen)?;
        if let Some(ref existing) = rec.active_executor_attempt_id {
            return Err(SynoeStateError::SingleExecutorViolation {
                task_id: rec.task_id.clone(),
                active_attempt_id: existing.clone(),
            });
        }
        let reworks = rec
            .auto_reworks_used
            .saturating_add(u32::from(is_auto_rework));
        let attempts = rec.auto_attempts_used.saturating_add(1);
        if reworks > MAX_AUTO_REWORKS || attempts > MAX_AUTO_ATTEMPTS {
            return Err(SynoeStateError::AutoReworkLimitExceeded {
                task_id: rec.task_id.clone(),
                reworks,
                max_reworks: MAX_AUTO_REWORKS,
                attempts,
                max_attempts: MAX_AUTO_ATTEMPTS,
            });
        }
        rec.auto_reworks_used = reworks;
        rec.auto_attempts_used = attempts;
        rec.active_executor_attempt_id = Some(attempt_id.into());
        rec.four_state.execution_status = ExecutionStatus::Running;
        Ok(())
    }

    pub fn release_executor(
        rec: &mut ManagedTaskRecord,
        attempt_id: &str,
    ) -> Result<(), SynoeStateError> {
        match &rec.active_executor_attempt_id {
            Some(active) if active == attempt_id => {
                rec.active_executor_attempt_id = None;
                Ok(())
            }
            Some(active) => Err(SynoeStateError::ExecutorMismatch {
                task_id: rec.task_id.clone(),
                expected: active.clone(),
                actual: attempt_id.into(),
            }),
            None => Err(SynoeStateError::ExecutorMismatch {
                task_id: rec.task_id.clone(),
                expected: "<none>".into(),
                actual: attempt_id.into(),
            }),
        }
    }

    fn restored_control_state(rec: &ManagedTaskRecord) -> ControlState {
        if rec.cancel_requested {
            ControlState::Stopping
        } else if rec.user_paused {
            ControlState::Paused
        } else if first_unresolved_intent(rec).is_some() {
            ControlState::AwaitingResume
        } else if !rec.saved_block_reasons.is_empty() {
            ControlState::Blocked {
                reasons: rec.saved_block_reasons.clone(),
            }
        } else {
            ControlState::Ready
        }
    }

    pub fn add_block_reason(rec: &mut ManagedTaskRecord, reason: BlockReason) {
        rec.saved_block_reasons.insert(reason);
        if matches!(
            rec.control_state,
            ControlState::Ready | ControlState::Blocked { .. }
        ) {
            rec.control_state = ControlState::Blocked {
                reasons: rec.saved_block_reasons.clone(),
            };
        }
    }

    pub fn clear_block_reason(rec: &mut ManagedTaskRecord, reason: BlockReason) {
        rec.saved_block_reasons.remove(&reason);
        if matches!(rec.control_state, ControlState::Blocked { .. }) {
            rec.control_state = Self::restored_control_state(rec);
        }
    }

    pub fn request_pause(rec: &mut ManagedTaskRecord) {
        rec.user_paused = true;
        if !rec.cancel_requested
            && !matches!(
                rec.control_state,
                ControlState::Stopping | ControlState::Interrupted | ControlState::Paused
            )
        {
            rec.control_state = ControlState::Pausing;
        }
    }

    pub fn reach_pause_safe_point(rec: &mut ManagedTaskRecord) {
        rec.user_paused = true;
        if !rec.cancel_requested
            && !matches!(
                rec.control_state,
                ControlState::Stopping | ControlState::Interrupted
            )
        {
            rec.control_state = ControlState::Paused;
        }
    }

    pub fn bind_scope(rec: &mut ManagedTaskRecord, scope: ManagedScope) {
        rec.scope = Some(scope);
    }

    pub fn request_stop(rec: &mut ManagedTaskRecord) {
        rec.control_state = ControlState::Stopping;
    }

    /// Checked stop request: rejects terminal tasks and stale generations, advances generation
    /// monotonically, preserves pause/block reasons, and halts new dispatch in `Stopping`.
    pub fn request_stop_checked(
        rec: &mut ManagedTaskRecord,
        caller_gen: u64,
    ) -> Result<(), SynoeStateError> {
        if rec.terminal_state.is_terminal() {
            return Err(SynoeStateError::TerminalStateLocked {
                task_id: rec.task_id.clone(),
                reason: "already finalized".into(),
            });
        }
        if caller_gen < rec.generation {
            return Err(SynoeStateError::StaleGeneration {
                caller: caller_gen,
                current: rec.generation,
            });
        }
        rec.generation = caller_gen;
        rec.control_state = ControlState::Stopping;
        Ok(())
    }
    pub fn request_cancel(rec: &mut ManagedTaskRecord) {
        rec.cancel_requested = true;
        rec.control_state = ControlState::Stopping;
    }
    pub fn mark_interrupted(rec: &mut ManagedTaskRecord) {
        rec.active_executor_attempt_id = None;
        rec.control_state = ControlState::Interrupted;
    }

    pub fn enter_awaiting_resume(
        rec: &mut ManagedTaskRecord,
        new_gen: u64,
    ) -> Result<(), SynoeStateError> {
        if new_gen < rec.generation {
            return Err(SynoeStateError::GenerationRollback {
                next: new_gen,
                current: rec.generation,
            });
        }
        rec.generation = new_gen;
        rec.active_executor_attempt_id = None;
        if !rec.terminal_state.is_terminal() {
            rec.control_state = ControlState::AwaitingResume;
        }
        Ok(())
    }

    pub fn record_intent(
        rec: &mut ManagedTaskRecord,
        intent: OperationIntent,
    ) -> Result<(), SynoeStateError> {
        check_id("op_id", &intent.op_id)?;
        Self::can_start_or_consume(rec, intent.generation)?;
        rec.intents.insert(intent.op_id.clone(), intent);
        Ok(())
    }

    pub fn reconcile_intent(
        rec: &mut ManagedTaskRecord,
        op_id: &str,
        obs: VerificationObservation,
        now_ms: u64,
    ) -> Result<IntentStatus, SynoeStateError> {
        let intent = rec
            .intents
            .get_mut(op_id)
            .ok_or_else(|| SynoeStateError::IntentNotFound {
                op_id: op_id.into(),
            })?;
        intent.status = match obs {
            VerificationObservation::NotWritten => IntentStatus::VerifiedNotWritten,
            VerificationObservation::Applied { .. } => IntentStatus::VerifiedApplied,
            VerificationObservation::Conflict { .. } => IntentStatus::Conflict,
            VerificationObservation::Unknown { .. } => IntentStatus::Unknown,
        };
        intent.updated_at_ms = now_ms;
        Ok(intent.status)
    }

    pub fn explicit_resume(
        rec: &mut ManagedTaskRecord,
        caller_gen: u64,
        clear_user_pause: bool,
    ) -> Result<(), SynoeStateError> {
        ensure_active_gen_resolved(rec, caller_gen)?;
        if matches!(
            rec.control_state,
            ControlState::Stopping | ControlState::Interrupted
        ) {
            return Err(SynoeStateError::ControlStateBlocked {
                task_id: rec.task_id.clone(),
                state: rec.control_state.label(),
            });
        }
        rec.manual_resume_count = rec
            .manual_resume_count
            .checked_add(1)
            .ok_or(SynoeStateError::ArithmeticOverflow("manual_resume_count"))?;
        if clear_user_pause {
            rec.user_paused = false;
        }
        rec.control_state = Self::restored_control_state(rec);
        Ok(())
    }

    pub fn finalize_cancel(
        rec: &mut ManagedTaskRecord,
        reason: &str,
    ) -> Result<(), SynoeStateError> {
        if let Some(op_id) = first_unresolved_intent(rec) {
            return Err(SynoeStateError::UnresolvedIntent {
                task_id: rec.task_id.clone(),
                op_id: op_id.into(),
            });
        }
        rec.cancel_requested = true;
        rec.active_executor_attempt_id = None;
        rec.terminal_state = SynoeTerminalState::Cancelled {
            reason: reason.into(),
        };
        Ok(())
    }

    pub fn record_milestone(
        rec: &mut ManagedTaskRecord,
        mut ev: MilestoneEvidence,
    ) -> Result<(), SynoeStateError> {
        ensure_active_gen_resolved(rec, ev.generation)?;
        let stage = ev.stage;
        let bad = |reason: String| SynoeStateError::InvalidMilestone {
            stage: stage.label(),
            reason,
        };
        if stage == MilestoneStage::DeliveredOrExported {
            return Err(bad("use export_artifact or complete_merged_delivery".into()));
        }
        if !is_valid_sha256_hex(&ev.candidate_tree_digest) {
            return Err(bad(
                "candidate_tree_digest must be 64 lowercase hex chars".into()
            ));
        }
        if ev.contract_version != rec.contract_version {
            return Err(bad("contract_version mismatch".into()));
        }
        if let Some(prev) = stage.predecessor() {
            let ok = rec.milestones.iter().any(|m| {
                m.valid
                    && m.stage == prev
                    && m.candidate_tree_digest == ev.candidate_tree_digest
                    && m.contract_version == ev.contract_version
                    && m.generation == rec.generation
            });
            if !ok {
                return Err(bad(format!("missing valid predecessor `{}`", prev.label())));
            }
        }
        if stage == MilestoneStage::ExecutionCompleted {
            rec.four_state.execution_status = ExecutionStatus::Succeeded;
        } else if stage == MilestoneStage::TestsPassed {
            rec.four_state.verification_status = VerificationStatus::Passed;
        }
        rec.active_candidate_tree_digest = Some(ev.candidate_tree_digest.clone());
        ev.valid = true;
        ev.invalidated_reason = None;
        rec.milestones.push(ev);
        Self::check_invariants(rec)
    }

    pub fn update_candidate_or_contract(
        rec: &mut ManagedTaskRecord,
        new_tree: Option<&str>,
        new_cv: Option<&str>,
        reason: &str,
    ) -> Result<usize, SynoeStateError> {
        if let Some(d) = new_tree {
            if !is_valid_sha256_hex(d) {
                return Err(SynoeStateError::InvalidArtifact {
                    reason: "new_tree_digest must be 64 lowercase hex chars".into(),
                });
            }
            rec.active_candidate_tree_digest = Some(d.into());
        }
        if let Some(cv) = new_cv {
            check_id("contract_version", cv)?;
            rec.contract_version = cv.into();
        }
        let mut invalidated = 0usize;
        for m in rec.milestones.iter_mut().filter(|m| m.valid) {
            if new_tree.is_some_and(|d| m.candidate_tree_digest != d)
                || new_cv.is_some_and(|c| m.contract_version != c)
            {
                m.valid = false;
                m.invalidated_reason = Some(reason.into());
                invalidated += 1;
            }
        }
        if invalidated > 0 {
            rec.four_state.verification_status = VerificationStatus::NotRun;
            if rec.four_state.merge_status == MergeStatus::Applied {
                rec.four_state.merge_status = MergeStatus::Pending;
            }
        }
        Ok(invalidated)
    }

    #[must_use]
    pub fn highest_valid_milestone(rec: &ManagedTaskRecord) -> Option<MilestoneStage> {
        let tree = rec.active_candidate_tree_digest.as_deref()?;
        rec.milestones
            .iter()
            .filter(|m| {
                m.valid
                    && m.candidate_tree_digest == tree
                    && m.contract_version == rec.contract_version
                    && m.generation == rec.generation
            })
            .map(|m| m.stage)
            .max()
    }

    pub fn export_artifact(
        rec: &mut ManagedTaskRecord,
        caller_gen: u64,
        artifact_path: &str,
        artifact_digest: &str,
        expected_target_head: &str,
        verified_at_ms: u64,
    ) -> Result<(), SynoeStateError> {
        ensure_active_gen_resolved(rec, caller_gen)?;
        let cv = match &rec.delivery_contract {
            DeliveryContract::ArtifactOnly { contract_version } => contract_version.clone(),
            DeliveryContract::MergeToBranch { .. } => {
                return Err(SynoeStateError::MergeContractCannotExportAsArtifact {
                    task_id: rec.task_id.clone(),
                });
            }
            DeliveryContract::CandidateOnly => {
                return Err(SynoeStateError::ContractMismatch {
                    task_id: rec.task_id.clone(),
                    action: "export_artifact",
                });
            }
        };
        if Self::highest_valid_milestone(rec) != Some(MilestoneStage::AcceptancePassed) {
            return Err(SynoeStateError::InvalidMilestone {
                stage: MilestoneStage::DeliveredOrExported.label(),
                reason: "requires AcceptancePassed".into(),
            });
        }
        let normalized_path = normalize_owned_path(artifact_path)
            .map_err(|reason| SynoeStateError::InvalidArtifact { reason })?;
        if !is_valid_sha256_hex(artifact_digest) {
            return Err(SynoeStateError::InvalidArtifact {
                reason: "artifact_digest must be 64 lowercase hex chars".into(),
            });
        }
        check_id("expected_target_head", expected_target_head)?;
        let tree = rec.active_candidate_tree_digest.clone().ok_or_else(|| {
            SynoeStateError::InvalidArtifact {
                reason: "missing candidate tree".into(),
            }
        })?;
        rec.active_executor_attempt_id = None;
        rec.milestones.push(MilestoneEvidence {
            stage: MilestoneStage::DeliveredOrExported,
            candidate_tree_digest: tree.clone(),
            contract_version: cv.clone(),
            generation: rec.generation,
            evidence_ref: artifact_digest.into(),
            recorded_at_ms: verified_at_ms,
            valid: true,
            invalidated_reason: None,
        });
        rec.terminal_state = SynoeTerminalState::ArtifactExported {
            contract_version: cv,
            artifact_path: normalized_path,
            artifact_digest: artifact_digest.into(),
            candidate_tree_digest: tree,
            expected_target_head: expected_target_head.into(),
            verified_at_ms,
        };
        Self::check_invariants(rec)
    }

    pub fn complete_merged_delivery(
        rec: &mut ManagedTaskRecord,
        caller_gen: u64,
        merged_commit: &str,
        baseline_clean: bool,
        post_merge_verified: bool,
        verified_at_ms: u64,
    ) -> Result<(), SynoeStateError> {
        ensure_active_gen_resolved(rec, caller_gen)?;
        let target_branch = match &rec.delivery_contract {
            DeliveryContract::MergeToBranch { target_branch } => target_branch.clone(),
            _ => {
                return Err(SynoeStateError::ContractMismatch {
                    task_id: rec.task_id.clone(),
                    action: "complete_merged_delivery",
                });
            }
        };
        if !baseline_clean || !post_merge_verified {
            return Err(SynoeStateError::InvariantViolation {
                task_id: rec.task_id.clone(),
                reason: "requires baseline_clean and post_merge_verified".into(),
            });
        }
        check_id("merged_commit", merged_commit)?;
        if Self::highest_valid_milestone(rec) != Some(MilestoneStage::AcceptancePassed) {
            return Err(SynoeStateError::InvalidMilestone {
                stage: MilestoneStage::DeliveredOrExported.label(),
                reason: "requires AcceptancePassed".into(),
            });
        }
        rec.four_state = FourState {
            execution_status: ExecutionStatus::Succeeded,
            verification_status: VerificationStatus::Passed,
            merge_status: MergeStatus::Applied,
            delivery_status: DeliveryStatus::Delivered,
        };
        rec.four_state
            .check_invariants_static(Some(true), Some(true))
            .map_err(|r| SynoeStateError::InvariantViolation {
                task_id: rec.task_id.clone(),
                reason: r.into(),
            })?;
        rec.active_executor_attempt_id = None;
        rec.milestones.push(MilestoneEvidence {
            stage: MilestoneStage::DeliveredOrExported,
            candidate_tree_digest: rec.active_candidate_tree_digest.clone().unwrap_or_default(),
            contract_version: rec.contract_version.clone(),
            generation: rec.generation,
            evidence_ref: merged_commit.into(),
            recorded_at_ms: verified_at_ms,
            valid: true,
            invalidated_reason: None,
        });
        rec.terminal_state = SynoeTerminalState::MergedAndDelivered {
            target_branch,
            merged_commit: merged_commit.into(),
            post_merge_verified_at_ms: verified_at_ms,
        };
        Ok(())
    }

    pub fn check_invariants(rec: &ManagedTaskRecord) -> Result<(), SynoeStateError> {
        if matches!(rec.delivery_contract, DeliveryContract::ArtifactOnly { .. })
            && rec.four_state.delivery_status == DeliveryStatus::Delivered
        {
            return Err(SynoeStateError::InvariantViolation {
                task_id: rec.task_id.clone(),
                reason: "ArtifactOnly must never set DeliveryStatus::Delivered".into(),
            });
        }
        if matches!(
            rec.delivery_contract,
            DeliveryContract::MergeToBranch { .. }
        ) && matches!(
            rec.terminal_state,
            SynoeTerminalState::ArtifactExported { .. }
        ) {
            return Err(SynoeStateError::MergeContractCannotExportAsArtifact {
                task_id: rec.task_id.clone(),
            });
        }
        if rec.four_state.delivery_status != DeliveryStatus::Delivered {
            rec.four_state
                .check_invariants_static(None, None)
                .map_err(|r| SynoeStateError::InvariantViolation {
                    task_id: rec.task_id.clone(),
                    reason: r.into(),
                })?;
        }
        Ok(())
    }
}
