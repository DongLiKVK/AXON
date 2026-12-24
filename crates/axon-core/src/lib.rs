//! Deterministic, zero-IO kernel for AXON.
//!
//! All timestamps, identifiers, and external observations are passed in by the
//! caller. This crate performs no filesystem, network, clock, or process IO.

pub mod budget;
pub mod error;
pub mod events;
#[cfg(kani)]
mod kani_proofs;
pub mod path;
pub mod state;
pub mod types;

pub use budget::{BudgetAccount, BudgetUnitSpec, Reservation, ReservationStatus, sha256_hex};
pub use error::CoreError;
pub use events::{Command, Effect, EventEnvelope, EventPayload};
pub use path::{MAX_OWNED_FILES, normalize_owned_path, paths_overlap, validate_owned_files};
pub use state::{
    ApplyOutcome, AttemptRecord, CheckpointData, KernelState, TaskRecord, TransitionOutput,
    replay_events,
};
pub use types::{
    AttemptId, BudgetUnit, DeliveryStatus, EventId, ExecutionStatus, FourState, MergeStatus,
    ReservationId, RunId, TaskId, TaskPhase, VerificationStatus,
};

/// Schema version for event envelopes and serialized checkpoints.
pub const SCHEMA_VERSION: u32 = 1;
