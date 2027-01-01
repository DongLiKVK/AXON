//! Zero-IO pure domain model for the Axon Elastic Compute Pool (AECP V1.0).
//!
//! This module is intentionally decoupled from `axon-core`'s formally verified
//! kernel state machine (`state.rs`, `budget.rs`, `types.rs`, `events.rs`). It
//! defines canonical resource lifecycle states, workload taxonomy, priority and
//! preemption rules, inventory/lease contracts, scheduling preview payloads,
//! and standardized compute errors.

pub mod error;
pub mod identity;
pub mod receipt;
pub mod release_evidence;
pub mod request;
pub mod state;
pub mod types;
pub mod workload;

pub use error::{ComputeError, ErrorResponse};
pub use identity::{
    BATCH_DIGEST_ALGO_V1, MAX_IDENTITY_FIELD_LEN, chunk_in_range, compute_batch_digest_v1,
    is_valid_sha256_hex, validate_chunk_range_expr, validate_sms_identity_fields,
};
pub use receipt::{
    ComputeReceiptRecord, ComputeReceiptRequest, FORBIDDEN_RAW_BODY_FIELDS, ReceiptAuditRecord,
    ReceiptVerdict, check_raw_receipt_json,
};
pub use release_evidence::{
    DeviceReleaseStatus, DeviceVerificationRecord, GpuRecoveryRecord, TimelineEventRecord,
    WorkerStopEvidence,
};
pub use request::{
    CandidateExplanation, CapabilitySpec, ComputeJobRecord, ComputeJobState, ComputeRequest,
    DataScope, ExcludedCandidate, PreemptionPlan, ResourceSpec, SchedulePreviewResponse,
    SchedulingPolicy, SchedulingSpec, WaitReason,
};
pub use state::{
    LeaseState, ModelState, ResourceState, StateTransitionRecord, can_transition,
    validate_transition, validate_transition_for,
};
pub use types::{
    CallerSystem, ComputeLease, ComputePriority, CpuPoolView, GpuRecord, ModelRecord, NodeRecord,
    PerfObservation, PerfSummary, PowerAction, PowerAdvisory, SchedulingMode, ScoringWeights,
    StorageNetworkView,
};
pub use workload::{WorkloadCategory, WorkloadKind, WorkloadProfile};
