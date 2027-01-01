//! Unified compute request, read-only preview response, job queue, and wait-reason types.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

use super::error::ComputeError;
use super::identity::validate_sms_identity_fields;
use super::types::{
    CallerSystem, ComputePriority, PowerAdvisory, SchedulingMode, ScoringWeights,
};
use super::workload::WorkloadKind;

/// Hardware resource requirements for a compute request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceSpec {
    pub min_vram_mib: u64,
    pub preferred_vram_mib: Option<u64>,
    pub gpu_count: u32,
    pub cpu_cores: u32,
    pub memory_mib: u64,
    pub storage_mib: u64,
    pub exclusive_gpu: bool,
    pub allow_cpu_fallback: bool,
}

impl Default for ResourceSpec {
    fn default() -> Self {
        Self {
            min_vram_mib: 0,
            preferred_vram_mib: None,
            gpu_count: 1,
            cpu_cores: 1,
            memory_mib: 1024,
            storage_mib: 0,
            exclusive_gpu: false,
            allow_cpu_fallback: false,
        }
    }
}

/// Hardware/software capability constraints for candidate filtering.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitySpec {
    pub required_precision: Vec<String>,
    pub required_backends: Vec<String>,
    pub required_tags: Vec<String>,
    pub required_capabilities: Vec<String>,
    pub min_compute_capability: Option<String>,
    pub require_checkpoint_support: bool,
}

/// Scheduling preferences, preemption permissions, and lease timing parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulingSpec {
    pub mode_override: Option<SchedulingMode>,
    pub preferred_node_id: Option<String>,
    pub allowed_node_ids: Vec<String>,
    pub excluded_node_ids: Vec<String>,
    pub allow_preemption: bool,
    pub preemptible: bool,
    pub allow_wake_advisory: bool,
    pub max_wait_ms: Option<u64>,
    pub ttl_ms: u64,
    pub grace_period_ms: u64,
}

impl Default for SchedulingSpec {
    fn default() -> Self {
        Self {
            mode_override: None,
            preferred_node_id: None,
            allowed_node_ids: Vec::new(),
            excluded_node_ids: Vec::new(),
            allow_preemption: false,
            preemptible: false,
            allow_wake_advisory: false,
            max_wait_ms: None,
            ttl_ms: 60_000,
            grace_period_ms: 15_000,
        }
    }
}

/// Data locality and sensitivity boundary for a compute request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataScope {
    pub classification: String,
    pub allow_remote_node: bool,
    pub allowed_zones: Vec<String>,
    pub content_ref_ids: Vec<String>,
}

impl Default for DataScope {
    fn default() -> Self {
        Self {
            classification: "internal".to_string(),
            allow_remote_node: true,
            allowed_zones: Vec::new(),
            content_ref_ids: Vec::new(),
        }
    }
}

/// Unified compute submission request accepted by AECP V1.0 (task spec section 8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeRequest {
    pub request_id: String,
    pub project_id: String,
    pub caller: CallerSystem,
    pub workload_type: WorkloadKind,
    pub priority: ComputePriority,
    pub resources: ResourceSpec,
    pub capabilities: CapabilitySpec,
    pub scheduling: SchedulingSpec,
    pub data_scope: DataScope,
    pub idempotency_key: Option<String>,
    pub model_id: Option<String>,
    pub checkpoint_interval_secs: Option<u64>,
    pub kernel_run_id: Option<String>,
    #[serde(default)]
    pub work_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub input_version: Option<String>,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub chunk_range: Option<String>,
    #[serde(default)]
    pub input_digest: Option<String>,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub chunk_digests: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub batch_digest_algo: Option<String>,
    #[serde(default)]
    pub target_store: Option<String>,
}

impl ComputeRequest {
    /// Performs deterministic zero-IO validation before admission or preview.
    pub fn validate(&self) -> Result<(), ComputeError> {
        if self.request_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "request_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if self.project_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "project_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if self.scheduling.ttl_ms == 0 {
            return Err(ComputeError::InvalidRequest {
                field: "scheduling.ttl_ms".to_string(),
                reason: "must be greater than zero".to_string(),
            });
        }
        if self.resources.gpu_count == 0
            && self.resources.cpu_cores == 0
            && self.resources.memory_mib == 0
        {
            return Err(ComputeError::InvalidRequest {
                field: "resources".to_string(),
                reason: "at least one GPU, CPU core, or memory requirement must be non-zero"
                    .to_string(),
            });
        }
        if self
            .resources
            .preferred_vram_mib
            .is_some_and(|p| p < self.resources.min_vram_mib)
        {
            return Err(ComputeError::InvalidRequest {
                field: "resources.preferred_vram_mib".to_string(),
                reason: "must be >= min_vram_mib when specified".to_string(),
            });
        }
        Ok(())
    }

    /// Validates mandatory R3 SMS business identity fields and multi-chunk batch digest.
    ///
    /// No-op for non-SMS callers.
    pub fn validate_sms_business_identity(&self) -> Result<(), ComputeError> {
        validate_sms_identity_fields(self)
    }
}

/// Canonical 8 wait reasons explaining why a job or candidate was not immediately scheduled
/// (task spec section 23.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    InsufficientVram,
    NoCompatibleGpu,
    ModelNotLoaded,
    NodeUnavailable,
    ResourceReserved,
    LowerPriority,
    PermissionDenied,
    InsufficientStorage,
}

impl WaitReason {
    pub const ALL: [Self; 8] = [
        Self::InsufficientVram,
        Self::NoCompatibleGpu,
        Self::ModelNotLoaded,
        Self::NodeUnavailable,
        Self::ResourceReserved,
        Self::LowerPriority,
        Self::PermissionDenied,
        Self::InsufficientStorage,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InsufficientVram => "insufficient_vram",
            Self::NoCompatibleGpu => "no_compatible_gpu",
            Self::ModelNotLoaded => "model_not_loaded",
            Self::NodeUnavailable => "node_unavailable",
            Self::ResourceReserved => "resource_reserved",
            Self::LowerPriority => "lower_priority",
            Self::PermissionDenied => "permission_denied",
            Self::InsufficientStorage => "insufficient_storage",
        }
    }

    #[must_use]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::InsufficientVram => "显存不足",
            Self::NoCompatibleGpu => "无兼容GPU",
            Self::ModelNotLoaded => "模型未加载",
            Self::NodeUnavailable => "节点不可用",
            Self::ResourceReserved => "资源已预约",
            Self::LowerPriority => "优先级较低",
            Self::PermissionDenied => "权限不足",
            Self::InsufficientStorage => "存储不足",
        }
    }
}

impl fmt::Display for WaitReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Explanation entry for a candidate node/GPU that passed hard filters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidateExplanation {
    pub node_id: String,
    pub gpu_uuids: Vec<String>,
    pub total_score: u32,
    pub completion_time_score: u32,
    pub model_residency_score: u32,
    pub vram_headroom_score: u32,
    pub historical_perf_score: u32,
    pub node_health_score: u32,
    pub energy_cost_score: u32,
    pub network_cost_score: u32,
    pub reasons: Vec<String>,
}

/// Explanation entry for a node/GPU filtered out during preview or scheduling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedCandidate {
    pub node_id: String,
    pub gpu_uuid: Option<String>,
    pub reason: WaitReason,
    pub detail: String,
}

/// Proposed preemption action returned in a preview or executed by the orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreemptionPlan {
    pub victim_lease_ids: Vec<String>,
    pub target_node_id: String,
    pub freed_vram_mib: u64,
    pub grace_period_ms: u64,
    pub requires_checkpoint: bool,
}

/// Strictly read-only scheduling preview result; `side_effects` is always `false`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulePreviewResponse {
    pub admitted: bool,
    pub mode: SchedulingMode,
    pub side_effects: bool,
    pub selected_node_id: Option<String>,
    pub selected_gpu_uuids: Vec<String>,
    pub candidates: Vec<CandidateExplanation>,
    pub excluded: Vec<ExcludedCandidate>,
    pub estimated_wait_ms: u64,
    pub estimated_runtime_ms: u64,
    pub requires_model_load: bool,
    pub requires_preemption: bool,
    pub preemption_plan: Option<PreemptionPlan>,
    pub power_advisory: Option<PowerAdvisory>,
    pub decision_sha256: String,
    pub rejection_reason: Option<String>,
}

/// Lifecycle state of a queued or executing compute job.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ComputeJobState {
    #[default]
    Queued,
    Reserving,
    Loading,
    Running,
    Paused,
    AwaitingRecovery,
    Completed,
    Failed,
    Cancelled,
    UnknownOutcome,
}

impl ComputeJobState {
    pub const ALL: [Self; 10] = [
        Self::Queued,
        Self::Reserving,
        Self::Loading,
        Self::Running,
        Self::Paused,
        Self::AwaitingRecovery,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
        Self::UnknownOutcome,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Reserving => "RESERVING",
            Self::Loading => "LOADING",
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::AwaitingRecovery => "AWAITING_RECOVERY",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::UnknownOutcome => "UNKNOWN_OUTCOME",
        }
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::UnknownOutcome
        )
    }
}

impl fmt::Display for ComputeJobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Persistent queue/runtime record for a compute job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ComputeJobRecord {
    pub job_id: String,
    pub request_id: String,
    pub project_id: String,
    pub caller: CallerSystem,
    pub workload_type: WorkloadKind,
    pub priority: ComputePriority,
    pub state: ComputeJobState,
    pub wait_reason: Option<WaitReason>,
    pub lease_id: Option<String>,
    pub node_id: Option<String>,
    pub gpu_uuids: Vec<String>,
    pub model_id: Option<String>,
    pub progress_pct: Option<u8>,
    pub estimated_remaining_ms: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub completed_at_ms: Option<u64>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub kernel_run_id: Option<String>,
    #[serde(default)]
    pub work_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub requested_priority: ComputePriority,
    #[serde(default)]
    pub effective_priority: ComputePriority,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub latest_receipt_id: Option<String>,
    #[serde(default)]
    pub preempt_round: u64,
    #[serde(default)]
    pub input_version: Option<String>,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub chunk_range: Option<String>,
    #[serde(default)]
    pub input_digest: Option<String>,
    #[serde(default)]
    pub chunk_digests: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub batch_digest_algo: Option<String>,
    #[serde(default)]
    pub target_store: Option<String>,
}

impl<'de> Deserialize<'de> for ComputeJobRecord {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawJobRecord {
            job_id: String,
            request_id: String,
            project_id: String,
            caller: CallerSystem,
            workload_type: WorkloadKind,
            priority: ComputePriority,
            state: ComputeJobState,
            #[serde(default)]
            wait_reason: Option<WaitReason>,
            #[serde(default)]
            lease_id: Option<String>,
            #[serde(default)]
            node_id: Option<String>,
            #[serde(default)]
            gpu_uuids: Vec<String>,
            #[serde(default)]
            model_id: Option<String>,
            #[serde(default)]
            progress_pct: Option<u8>,
            #[serde(default)]
            estimated_remaining_ms: Option<u64>,
            created_at_ms: u64,
            updated_at_ms: u64,
            #[serde(default)]
            started_at_ms: Option<u64>,
            #[serde(default)]
            completed_at_ms: Option<u64>,
            #[serde(default)]
            error_code: Option<String>,
            #[serde(default)]
            error_message: Option<String>,
            #[serde(default)]
            kernel_run_id: Option<String>,
            #[serde(default)]
            work_id: Option<String>,
            #[serde(default)]
            attempt_id: Option<String>,
            #[serde(default)]
            requested_priority: Option<ComputePriority>,
            #[serde(default)]
            effective_priority: Option<ComputePriority>,
            #[serde(default)]
            checkpoint_ref: Option<String>,
            #[serde(default)]
            parent_job_id: Option<String>,
            #[serde(default)]
            latest_receipt_id: Option<String>,
            #[serde(default)]
            preempt_round: u64,
            #[serde(default)]
            input_version: Option<String>,
            #[serde(default)]
            model_version: Option<String>,
            #[serde(default)]
            chunk_range: Option<String>,
            #[serde(default)]
            input_digest: Option<String>,
            #[serde(default)]
            chunk_digests: Option<BTreeMap<String, String>>,
            #[serde(default)]
            batch_digest_algo: Option<String>,
            #[serde(default)]
            target_store: Option<String>,
        }

        let raw = RawJobRecord::deserialize(deserializer)?;
        let requested_priority = raw.requested_priority.unwrap_or(raw.priority);
        let effective_priority = raw.effective_priority.unwrap_or(raw.priority);
        Ok(Self {
            job_id: raw.job_id,
            request_id: raw.request_id,
            project_id: raw.project_id,
            caller: raw.caller,
            workload_type: raw.workload_type,
            priority: raw.priority,
            state: raw.state,
            wait_reason: raw.wait_reason,
            lease_id: raw.lease_id,
            node_id: raw.node_id,
            gpu_uuids: raw.gpu_uuids,
            model_id: raw.model_id,
            progress_pct: raw.progress_pct,
            estimated_remaining_ms: raw.estimated_remaining_ms,
            created_at_ms: raw.created_at_ms,
            updated_at_ms: raw.updated_at_ms,
            started_at_ms: raw.started_at_ms,
            completed_at_ms: raw.completed_at_ms,
            error_code: raw.error_code,
            error_message: raw.error_message,
            kernel_run_id: raw.kernel_run_id,
            work_id: raw.work_id,
            attempt_id: raw.attempt_id,
            requested_priority,
            effective_priority,
            checkpoint_ref: raw.checkpoint_ref,
            parent_job_id: raw.parent_job_id,
            latest_receipt_id: raw.latest_receipt_id,
            preempt_round: raw.preempt_round,
            input_version: raw.input_version,
            model_version: raw.model_version,
            chunk_range: raw.chunk_range,
            input_digest: raw.input_digest,
            chunk_digests: raw.chunk_digests,
            batch_digest_algo: raw.batch_digest_algo,
            target_store: raw.target_store,
        })
    }
}

/// Runtime scheduler policy configuration exposed via `/v1/compute/policy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchedulingPolicy {
    pub mode: SchedulingMode,
    pub weights: ScoringWeights,
    pub background_enabled: bool,
    pub scheduler_paused: bool,
    pub idle_sleep_after_secs: u64,
    pub preemption_enabled: bool,
    pub default_grace_period_ms: u64,
}

impl Default for SchedulingPolicy {
    fn default() -> Self {
        let mode = SchedulingMode::AutoBalanced;
        Self {
            mode,
            weights: ScoringWeights::for_mode(mode),
            background_enabled: true,
            scheduler_paused: false,
            idle_sleep_after_secs: 900,
            preemption_enabled: true,
            default_grace_period_ms: 15_000,
        }
    }
}
