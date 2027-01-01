//! AECP V1.0.1-R2 worker-stop evidence, device verification, GPU recovery, and timeline types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::state::ResourceState;

/// Worker-supplied evidence attesting that batch dispatch stopped before release.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStopEvidence {
    #[serde(default)]
    pub worker_stopped: bool,
    #[serde(default)]
    pub stopped_at_ms: Option<u64>,
    #[serde(default)]
    pub last_valid_exec_at_ms: Option<u64>,
    #[serde(default)]
    pub worker_ack_at_ms: Option<u64>,
    #[serde(default)]
    pub evidence_id: Option<String>,
    #[serde(default)]
    pub evidence_timestamp_ms: Option<u64>,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
}

/// Authoritative device-release verification verdict status.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeviceReleaseStatus {
    VerifiedReleased,
    #[default]
    MissingEvidence,
    StaleEvidence,
    ConflictEvidence,
    UnverifiedRealGpuProbePending,
}

impl DeviceReleaseStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VerifiedReleased => "VERIFIED_RELEASED",
            Self::MissingEvidence => "MISSING_EVIDENCE",
            Self::StaleEvidence => "STALE_EVIDENCE",
            Self::ConflictEvidence => "CONFLICT_EVIDENCE",
            Self::UnverifiedRealGpuProbePending => "UNVERIFIED_REAL_GPU_PROBE_PENDING",
        }
    }
}

/// Persisted server-side device-release or recovery verification audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceVerificationRecord {
    pub verification_id: String,
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub job_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default)]
    pub gpu_uuids: Vec<String>,
    pub verifier_mode: String,
    pub status: DeviceReleaseStatus,
    pub verified: bool,
    pub worker_stop_confirmed: bool,
    pub device_free_confirmed: bool,
    #[serde(default)]
    pub client_claimed_verified: Option<bool>,
    #[serde(default)]
    pub evidence_id: Option<String>,
    #[serde(default)]
    pub failure_reason: Option<String>,
    #[serde(default)]
    pub conflict_detail: Option<String>,
    pub verified_at_ms: u64,
}

/// Persisted audit record for single-GPU quarantine recovery attempts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuRecoveryRecord {
    pub recovery_id: String,
    pub gpu_uuid: String,
    pub node_id: String,
    pub from_state: ResourceState,
    pub to_state: ResourceState,
    pub verified: bool,
    pub idempotent_noop: bool,
    #[serde(default)]
    pub operator: Option<String>,
    pub reason: String,
    pub verification_id: String,
    #[serde(default)]
    pub stale_leases_revoked: Vec<String>,
    pub verified_at_ms: u64,
}

/// Persisted monotonic lifecycle timeline event for C09/C22 audit evidence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimelineEventRecord {
    pub event_id: i64,
    pub event_type: String,
    pub timestamp_ms: u64,
    #[serde(default)]
    pub job_id: Option<String>,
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub gpu_uuid: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round_id: Option<String>,
    #[serde(default)]
    pub case_id: Option<String>,
    #[serde(default)]
    pub detail: Value,
}
