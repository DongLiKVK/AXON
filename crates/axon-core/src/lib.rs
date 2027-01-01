//! Deterministic, zero-IO kernel for AXON.
//!
//! All timestamps, identifiers, and external observations are passed in by the
//! caller. This crate performs no filesystem, network, clock, or process IO.

pub mod budget;
pub mod compute;
pub mod error;
pub mod events;
#[cfg(kani)]
mod kani_proofs;
pub mod path;
pub mod state;
pub mod synoe_budget;
pub mod synoe_protocol;

/// Native wire protocol support.
pub mod native_wire;
pub mod synoe_state;
pub mod types;

pub use budget::{BudgetAccount, BudgetUnitSpec, Reservation, ReservationStatus, sha256_hex};
pub use error::CoreError;
pub use events::{Command, Effect, EventEnvelope, EventPayload};
pub use path::{MAX_OWNED_FILES, normalize_owned_path, paths_overlap, validate_owned_files};
pub use state::{
    ApplyOutcome, AttemptRecord, CheckpointData, KernelState, TaskRecord, TransitionOutput,
    replay_events,
};
pub use synoe_budget::{
    FreeFaultBudgetLedger, FreeFaultSubLimit, LedgerRequestRecord, LedgerRequestState,
    ReconcileOutcome, SpendPermit, SynoeBudgetError, TokenCapBucket,
};
pub use synoe_protocol::{
    ALLOWED_ENVELOPE_KINDS, CommandAuthorization, ContentRef, EscalationTrigger, ExecutionPath,
    FORBIDDEN_PAYLOAD_FIELDS, InteractiveEditResult, LEGACY_STAGE_MAX_BYTES, ManagedCommandKind,
    ManagedScope, PUBLIC_COMMAND_KIND_ALIASES, PayloadSizeScope, RouteDecision, RouteInput,
    SYNOE_CONTRACT_VERSION, SYNOE_PROTOCOL_VERSION, SynoeEnvelope, SynoeProtocolError,
    authorize_envelope, check_legacy_stage_utf8_limit, classify_execution_path,
    is_valid_sha256_hex,
};
pub use synoe_state::{
    BlockReason, ControlPriority, ControlState, DeliveryContract, DestinationPolicy, IntentKind,
    IntentStatus, MAX_AUTO_ATTEMPTS, MAX_AUTO_REWORKS, ManagedTaskRecord, ManagedTaskStateMachine,
    MilestoneEvidence, MilestoneStage, OperationIntent, SynoeStateError, SynoeTerminalState,
    VerificationObservation, is_legal_control_transition,
};
pub use types::{
    AttemptId, BudgetUnit, DeliveryStatus, EventId, ExecutionStatus, FourState, MergeStatus,
    ReservationId, RunId, TaskId, TaskPhase, VerificationStatus,
};

/// Schema version for event envelopes and serialized checkpoints.
pub const SCHEMA_VERSION: u32 = 1;
