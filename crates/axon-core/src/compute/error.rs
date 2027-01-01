//! Error types for the deterministic AECP V1.0 compute domain model.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Standardized error envelope returned by AECP APIs and domain validators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub ok: bool,
    pub code: String,
    pub error: String,
    pub http_status: u16,
}

/// Domain errors for AECP V1.0 resource states, leases, scheduling, and validation.
#[derive(Debug, Error, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ComputeError {
    #[error("invalid state transition for {entity_kind} {entity_id}: {from} -> {to} ({reason})")]
    InvalidStateTransition {
        entity_kind: String,
        entity_id: String,
        from: String,
        to: String,
        reason: String,
    },

    #[error("recovery of {entity_kind} {entity_id} from {from} to {to} requires explicit verification")]
    QuarantineRequiresVerification {
        entity_kind: String,
        entity_id: String,
        from: String,
        to: String,
    },

    #[error(
        "fencing token stale for lease {lease_id}: expected gen={expected_generation}/token={expected_fencing_token}, got gen={actual_generation}/token={actual_fencing_token}"
    )]
    FencingTokenStale {
        lease_id: String,
        expected_generation: u64,
        actual_generation: u64,
        expected_fencing_token: u64,
        actual_fencing_token: u64,
    },

    #[error("idempotency conflict for key {idempotency_key}: {reason}")]
    IdempotencyConflict {
        idempotency_key: String,
        reason: String,
    },

    #[error("receipt {receipt_id} binding mismatch for job {job_id} field {field}: {reason}")]
    ReceiptBindingMismatch {
        receipt_id: String,
        job_id: String,
        field: String,
        reason: String,
    },

    #[error("insufficient single-GPU VRAM: required {required_mib} MiB, available {available_mib} MiB")]
    InsufficientVram {
        required_mib: u64,
        available_mib: u64,
    },

    #[error("no compatible GPU available: {reason}")]
    NoCompatibleGpu { reason: String },

    #[error("permission denied for caller {caller} on action {action}: {reason}")]
    PermissionDenied {
        caller: String,
        action: String,
        reason: String,
    },

    #[error("priority escalation denied for caller {caller}: requested {requested}, max allowed {max_allowed}")]
    PriorityEscalationDenied {
        caller: String,
        requested: String,
        max_allowed: String,
    },

    #[error("budget exceeded for project {project_id}: {reason}")]
    BudgetExceeded { project_id: String, reason: String },

    #[error("insufficient storage: required {required_mib} MiB, available {available_mib} MiB")]
    StorageInsufficient {
        required_mib: u64,
        available_mib: u64,
    },

    #[error("resource {resource_id} is busy: {reason}")]
    ResourceBusy { resource_id: String, reason: String },

    #[error("lease not found: {lease_id}")]
    LeaseNotFound { lease_id: String },

    #[error("job not found: {job_id}")]
    JobNotFound { job_id: String },

    #[error("lease {lease_id} expired at {expires_at_ms} (now {now_ms})")]
    LeaseExpired {
        lease_id: String,
        expires_at_ms: u64,
        now_ms: u64,
    },

    #[error("node not found: {node_id}")]
    NodeNotFound { node_id: String },

    #[error("GPU not found: {gpu_uuid}")]
    GpuNotFound { gpu_uuid: String },

    #[error("invalid compute request field {field}: {reason}")]
    InvalidRequest { field: String, reason: String },

    #[error("lease {lease_id} is not preemptible: {reason}")]
    NotPreemptible { lease_id: String, reason: String },

    #[error("compute service unavailable: {reason}")]
    ServiceUnavailable { reason: String },

    #[error("internal compute error: {message}")]
    Internal { message: String },
}

impl ComputeError {
    /// Returns the stable machine-readable snake_case error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidStateTransition { .. } => "invalid_state_transition",
            Self::QuarantineRequiresVerification { .. } => "quarantine_requires_verification",
            Self::FencingTokenStale { .. } => "fencing_token_stale",
            Self::IdempotencyConflict { .. } => "idempotency_conflict",
            Self::ReceiptBindingMismatch { .. } => "receipt_binding_mismatch",
            Self::InsufficientVram { .. } => "insufficient_vram",
            Self::NoCompatibleGpu { .. } => "no_compatible_gpu",
            Self::PermissionDenied { .. } => "permission_denied",
            Self::PriorityEscalationDenied { .. } => "priority_escalation_denied",
            Self::BudgetExceeded { .. } => "budget_exceeded",
            Self::StorageInsufficient { .. } => "storage_insufficient",
            Self::ResourceBusy { .. } => "resource_busy",
            Self::LeaseNotFound { .. } => "lease_not_found",
            Self::JobNotFound { .. } => "job_not_found",
            Self::LeaseExpired { .. } => "lease_expired",
            Self::NodeNotFound { .. } => "node_not_found",
            Self::GpuNotFound { .. } => "gpu_not_found",
            Self::InvalidRequest { .. } => "invalid_request",
            Self::NotPreemptible { .. } => "not_preemptible",
            Self::ServiceUnavailable { .. } => "service_unavailable",
            Self::Internal { .. } => "internal_error",
        }
    }

    /// Returns the canonical HTTP status code for this error.
    #[must_use]
    pub const fn http_status(&self) -> u16 {
        match self {
            Self::InvalidStateTransition { .. }
            | Self::QuarantineRequiresVerification { .. }
            | Self::FencingTokenStale { .. }
            | Self::IdempotencyConflict { .. }
            | Self::ReceiptBindingMismatch { .. }
            | Self::InsufficientVram { .. }
            | Self::ResourceBusy { .. }
            | Self::NotPreemptible { .. } => 409,
            Self::NoCompatibleGpu { .. } => 422,
            Self::PermissionDenied { .. } | Self::PriorityEscalationDenied { .. } => 403,
            Self::BudgetExceeded { .. } => 402,
            Self::StorageInsufficient { .. } => 507,
            Self::LeaseNotFound { .. }
            | Self::JobNotFound { .. }
            | Self::NodeNotFound { .. }
            | Self::GpuNotFound { .. } => 404,
            Self::LeaseExpired { .. } => 410,
            Self::InvalidRequest { .. } => 400,
            Self::ServiceUnavailable { .. } => 503,
            Self::Internal { .. } => 500,
        }
    }

    /// Returns whether callers may retry this error with bounded backoff.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::ResourceBusy { .. }
                | Self::InsufficientVram { .. }
                | Self::ServiceUnavailable { .. }
        )
    }

    /// Converts this domain error into a wire-friendly [`ErrorResponse`].
    #[must_use]
    pub fn to_error_response(&self) -> ErrorResponse {
        ErrorResponse {
            ok: false,
            code: self.code().to_string(),
            error: self.to_string(),
            http_status: self.http_status(),
        }
    }
}
