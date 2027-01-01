//! Core AECP V1.0 resource, model, lease, priority, scheduling-mode, power, and perf types.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::release_evidence::DeviceReleaseStatus;
use super::state::{LeaseState, ModelState, ResourceState};
use super::workload::WorkloadKind;

/// System calling into the Axon Elastic Compute Pool.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallerSystem {
    /// Synoe: AI autonomous engineering development, inference, and verification.
    Synoe,
    /// SMS (Synoe Memory System): 3-tier memory, embedding, reranking, and knowledge base.
    Sms,
    /// SCM (Synoe Code Model): local code model compression, distillation, QLoRA, fine-tuning, and eval.
    Scm,
    /// Axon scheduler internal control plane.
    #[default]
    AxonInternal,
}

impl CallerSystem {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Synoe => "synoe",
            Self::Sms => "sms",
            Self::Scm => "scm",
            Self::AxonInternal => "axon_internal",
        }
    }

    /// Default ceiling priority allowed without an explicit privilege override.
    #[must_use]
    pub const fn default_max_priority(self) -> ComputePriority {
        match self {
            Self::AxonInternal => ComputePriority::P0,
            Self::Synoe => ComputePriority::P1,
            Self::Sms | Self::Scm => ComputePriority::P2,
        }
    }
}

impl fmt::Display for CallerSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Global compute priority level where lower numeric rank means higher urgency.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ComputePriority {
    /// Control-plane critical; never preemptible.
    P0 = 0,
    /// Interactive / urgent engineering inference.
    P1 = 1,
    /// Standard foreground tasks (SMS online, SCM eval, Synoe builds).
    P2 = 2,
    /// Default normal workload priority.
    #[default]
    P3 = 3,
    /// Background batch processing / training.
    P4 = 4,
    /// Opportunistic warmup / archival / speculative tasks.
    P5 = 5,
}

impl ComputePriority {
    pub const ALL: [Self; 6] = [Self::P0, Self::P1, Self::P2, Self::P3, Self::P4, Self::P5];

    /// Numeric rank (0 = highest priority, 5 = lowest priority).
    #[must_use]
    pub const fn rank(self) -> u8 {
        self as u8
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::P0 => "P0",
            Self::P1 => "P1",
            Self::P2 => "P2",
            Self::P3 => "P3",
            Self::P4 => "P4",
            Self::P5 => "P5",
        }
    }

    #[must_use]
    pub const fn is_higher_than(self, other: Self) -> bool {
        self.rank() < other.rank()
    }

    /// Determines whether a request at `self` priority may preempt a victim lease.
    ///
    /// Rules:
    /// - `P0` victims are never preemptible.
    /// - Same or lower priority requests cannot preempt.
    /// - Victim must explicitly allow preemption and have a checkpoint ready (pass `true`
    ///   when the victim workload requires no checkpoint).
    #[must_use]
    pub const fn can_preempt(
        self,
        victim_priority: Self,
        victim_preemptible: bool,
        victim_checkpoint_ready: bool,
    ) -> bool {
        if matches!(victim_priority, Self::P0) {
            return false;
        }
        self.rank() < victim_priority.rank() && victim_preemptible && victim_checkpoint_ready
    }
}

impl fmt::Display for ComputePriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Six global scheduling modes defined in task spec section 24.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchedulingMode {
    /// Mode A (default): balanced latency, residency, VRAM headroom, health, and energy.
    #[default]
    AutoBalanced,
    /// Mode B: prioritize interactive Synoe development and inference.
    DevFirst,
    /// Mode C: prioritize SCM training / distillation / quantization throughput.
    TrainingFirst,
    /// Mode D: prioritize SMS knowledge-base building, embedding, and reranking.
    KnowledgeBuild,
    /// Mode E: minimize active power draw and encourage idle consolidation.
    EnergySaving,
    /// Mode F: respect manual reservations and pin requests to explicit nodes.
    ManualReservation,
}

impl SchedulingMode {
    pub const ALL: [Self; 6] = [
        Self::AutoBalanced,
        Self::DevFirst,
        Self::TrainingFirst,
        Self::KnowledgeBuild,
        Self::EnergySaving,
        Self::ManualReservation,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AutoBalanced => "auto_balanced",
            Self::DevFirst => "dev_first",
            Self::TrainingFirst => "training_first",
            Self::KnowledgeBuild => "knowledge_build",
            Self::EnergySaving => "energy_saving",
            Self::ManualReservation => "manual_reservation",
        }
    }

    #[must_use]
    pub const fn label_zh(self) -> &'static str {
        match self {
            Self::AutoBalanced => "自动均衡",
            Self::DevFirst => "开发优先",
            Self::TrainingFirst => "训练优先",
            Self::KnowledgeBuild => "知识库建设",
            Self::EnergySaving => "节能模式",
            Self::ManualReservation => "手动预约",
        }
    }
}

impl fmt::Display for SchedulingMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Seven-dimensional scoring weight profile; valid profiles sum to exactly 100.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScoringWeights {
    pub completion_time: u8,
    pub model_residency: u8,
    pub vram_headroom: u8,
    pub historical_perf: u8,
    pub node_health: u8,
    pub energy_cost: u8,
    pub network_cost: u8,
}

impl Default for ScoringWeights {
    fn default() -> Self {
        Self {
            completion_time: 30,
            model_residency: 20,
            vram_headroom: 15,
            historical_perf: 10,
            node_health: 10,
            energy_cost: 10,
            network_cost: 5,
        }
    }
}

impl ScoringWeights {
    #[must_use]
    pub const fn sum(&self) -> u16 {
        self.completion_time as u16
            + self.model_residency as u16
            + self.vram_headroom as u16
            + self.historical_perf as u16
            + self.node_health as u16
            + self.energy_cost as u16
            + self.network_cost as u16
    }

    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.sum() == 100
    }

    /// Returns the default valid weight tuple (sum == 100) for a given scheduling mode.
    #[must_use]
    pub const fn for_mode(mode: SchedulingMode) -> Self {
        match mode {
            SchedulingMode::AutoBalanced => Self {
                completion_time: 30,
                model_residency: 20,
                vram_headroom: 15,
                historical_perf: 10,
                node_health: 10,
                energy_cost: 10,
                network_cost: 5,
            },
            SchedulingMode::DevFirst => Self {
                completion_time: 35,
                model_residency: 25,
                vram_headroom: 15,
                historical_perf: 10,
                node_health: 10,
                energy_cost: 0,
                network_cost: 5,
            },
            SchedulingMode::TrainingFirst => Self {
                completion_time: 20,
                model_residency: 10,
                vram_headroom: 30,
                historical_perf: 15,
                node_health: 15,
                energy_cost: 5,
                network_cost: 5,
            },
            SchedulingMode::KnowledgeBuild => Self {
                completion_time: 25,
                model_residency: 20,
                vram_headroom: 15,
                historical_perf: 15,
                node_health: 10,
                energy_cost: 5,
                network_cost: 10,
            },
            SchedulingMode::EnergySaving => Self {
                completion_time: 15,
                model_residency: 15,
                vram_headroom: 10,
                historical_perf: 5,
                node_health: 15,
                energy_cost: 35,
                network_cost: 5,
            },
            SchedulingMode::ManualReservation => Self {
                completion_time: 20,
                model_residency: 15,
                vram_headroom: 20,
                historical_perf: 10,
                node_health: 20,
                energy_cost: 5,
                network_cost: 10,
            },
        }
    }
}

/// Canonical compute node inventory record (task spec section 5).
///
/// Missing telemetry values remain `None`; callers must never fabricate zeroes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeRecord {
    pub node_id: String,
    pub hostname: String,
    pub node_type: String,
    pub operating_system: String,
    pub state: ResourceState,
    pub cpu_model: String,
    pub cpu_cores: u32,
    pub cpu_threads: u32,
    pub cpu_usage_pct: Option<f64>,
    pub memory_total_mib: u64,
    pub memory_available_mib: u64,
    pub network_status: String,
    pub capabilities: Vec<String>,
    pub worker_version: Option<String>,
    pub last_heartbeat_ms: u64,
    pub resource_owner: Option<String>,
    pub enabled: bool,
    pub maintenance_mode: bool,
    pub power_controllable: bool,
    pub idle_power_watts: Option<u32>,
    pub max_power_watts: Option<u32>,
    pub endpoint_id_ref: Option<String>,
    pub generation: u64,
    pub tags: Vec<String>,
}

fn canonical_f64_bits(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0.0_f64.to_bits()
    } else {
        v.to_bits()
    }
}

fn opt_f64_eq(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => canonical_f64_bits(x) == canonical_f64_bits(y),
        _ => false,
    }
}

impl PartialEq for NodeRecord {
    fn eq(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.hostname == other.hostname
            && self.node_type == other.node_type
            && self.operating_system == other.operating_system
            && self.state == other.state
            && self.cpu_model == other.cpu_model
            && self.cpu_cores == other.cpu_cores
            && self.cpu_threads == other.cpu_threads
            && opt_f64_eq(self.cpu_usage_pct, other.cpu_usage_pct)
            && self.memory_total_mib == other.memory_total_mib
            && self.memory_available_mib == other.memory_available_mib
            && self.network_status == other.network_status
            && self.capabilities == other.capabilities
            && self.worker_version == other.worker_version
            && self.last_heartbeat_ms == other.last_heartbeat_ms
            && self.resource_owner == other.resource_owner
            && self.enabled == other.enabled
            && self.maintenance_mode == other.maintenance_mode
            && self.power_controllable == other.power_controllable
            && self.idle_power_watts == other.idle_power_watts
            && self.max_power_watts == other.max_power_watts
            && self.endpoint_id_ref == other.endpoint_id_ref
            && self.generation == other.generation
            && self.tags == other.tags
    }
}

impl Eq for NodeRecord {}

/// Canonical GPU inventory record keyed by `gpu_uuid` (task spec section 5).
///
/// IMPORTANT: `vram_total_mib` is the VRAM of **one physical GPU**. Aggregations across
/// multiple GPUs must never treat summed VRAM as contiguous single-card memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuRecord {
    pub gpu_id: String,
    pub gpu_uuid: String,
    pub node_id: String,
    pub gpu_model: String,
    pub architecture: String,
    pub compute_capability: String,
    pub driver_version: String,
    pub cuda_version: String,
    pub vram_total_mib: u64,
    pub vram_used_mib: u64,
    pub vram_available_mib: u64,
    pub reserved_vram_mib: u64,
    pub gpu_utilization_pct: Option<u8>,
    pub memory_utilization_pct: Option<u8>,
    pub temperature_celsius: Option<u32>,
    pub power_draw_watts: Option<u32>,
    pub power_limit_watts: Option<u32>,
    pub supported_precision: Vec<String>,
    pub supported_backends: Vec<String>,
    pub loaded_models: Vec<String>,
    pub active_workloads: Vec<String>,
    pub active_leases: Vec<String>,
    pub state: ResourceState,
    pub generation: u64,
    pub last_heartbeat_ms: u64,
    pub health_score: u8,
}

impl GpuRecord {
    /// Returns VRAM available after subtracting active reservations on this single card.
    #[must_use]
    pub const fn vram_unreserved_mib(&self) -> u64 {
        self.vram_available_mib.saturating_sub(self.reserved_vram_mib)
    }

    #[must_use]
    pub fn has_model_loaded(&self, model_id: &str) -> bool {
        self.loaded_models.iter().any(|m| m == model_id)
    }
}

/// Model registry entry tracking weights, quantization, compatibility, and residency metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRecord {
    pub model_id: String,
    pub version: String,
    pub weights_sha256: Option<String>,
    pub quant_format: Option<String>,
    pub precision: Option<String>,
    pub context_len: Option<u32>,
    pub state: ModelState,
    pub vram_mib: u64,
    pub cold_start_ms: Option<u64>,
    pub tokens_per_sec: Option<u32>,
    pub unload_ms: Option<u64>,
    pub lora_adapters: Vec<String>,
    pub compatible_gpus: Vec<String>,
}

/// Fenced compute resource lease record (task spec section 11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeLease {
    pub lease_id: String,
    pub request_id: String,
    pub task_id: String,
    pub project_id: String,
    pub owner_id: String,
    pub caller: CallerSystem,
    pub node_id: String,
    pub gpu_uuids: Vec<String>,
    pub resource_type: String,
    pub cpu_cores: u32,
    pub memory_mib: u64,
    pub reserved_vram_mib: u64,
    pub priority: ComputePriority,
    pub model_id: Option<String>,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub last_heartbeat_ms: u64,
    pub grace_deadline_ms: u64,
    pub preemptible: bool,
    pub checkpoint_supported: bool,
    pub generation: u64,
    pub fencing_token: u64,
    pub state: LeaseState,
    pub worker_release_acked: bool,
    pub worker_release_ack_at_ms: Option<u64>,
    pub release_reason: Option<String>,
    pub idempotency_key: Option<String>,
    pub kernel_run_id: Option<String>,
    #[serde(default)]
    pub preempt_round: u64,
    #[serde(default)]
    pub drain_requested_at_ms: Option<u64>,
    #[serde(default)]
    pub drain_deadline_ms: Option<u64>,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub drain_advisory: Option<String>,
    #[serde(default)]
    pub worker_stop_confirmed: bool,
    #[serde(default)]
    pub worker_stopped_new_batch_at_ms: Option<u64>,
    #[serde(default)]
    pub last_valid_exec_at_ms: Option<u64>,
    #[serde(default)]
    pub device_release_verified: bool,
    #[serde(default)]
    pub device_verified_at_ms: Option<u64>,
    #[serde(default)]
    pub device_verification_status: Option<DeviceReleaseStatus>,
    #[serde(default)]
    pub device_verification_id: Option<String>,
    #[serde(default)]
    pub device_verification_reason: Option<String>,
}

impl ComputeLease {
    #[must_use]
    pub const fn matches_fencing(&self, generation: u64, fencing_token: u64) -> bool {
        self.generation == generation && self.fencing_token == fencing_token
    }

    #[must_use]
    pub const fn is_expired(&self, now_ms: u64) -> bool {
        now_ms > self.expires_at_ms
    }

    /// True when the lease is past expiry (or preempt-requested) but within the worker release
    /// grace window and has not yet been acknowledged as released.
    #[must_use]
    pub const fn blocks_reallocation(&self, now_ms: u64) -> bool {
        if self.worker_release_acked || matches!(self.state, LeaseState::Released) {
            return false;
        }
        self.state.holds_resources() || now_ms < self.grace_deadline_ms
    }
}

/// Read-only aggregated CPU/RAM view across registered nodes.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuPoolView {
    pub total_nodes: u32,
    pub online_nodes: u32,
    pub total_cores: u32,
    pub total_threads: u32,
    pub total_memory_mib: u64,
    pub available_memory_mib: u64,
    pub reserved_cores: u32,
    pub reserved_memory_mib: u64,
}

/// Storage and network readiness summary for a compute node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageNetworkView {
    pub node_id: String,
    pub storage_total_mib: Option<u64>,
    pub storage_available_mib: Option<u64>,
    pub cache_available_mib: Option<u64>,
    pub network_status: String,
    pub link_speed_mbps: Option<u32>,
    pub latency_ms: Option<u32>,
}

/// Advisory-only power action proposed by the scheduler (never auto-executes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PowerAction {
    WakeNode,
    DrainForSleep,
    IdlePowerOff,
    KeepWarm,
}

impl PowerAction {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WakeNode => "wake_node",
            Self::DrainForSleep => "drain_for_sleep",
            Self::IdlePowerOff => "idle_power_off",
            Self::KeepWarm => "keep_warm",
        }
    }
}

impl fmt::Display for PowerAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const fn default_true() -> bool {
    true
}

/// Power management recommendation; `recommended_only` is always `true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PowerAdvisory {
    pub action: PowerAction,
    pub node_id: String,
    pub reason: String,
    pub power_controllable: bool,
    pub active_leases: u32,
    pub estimated_savings_watts: u32,
    #[serde(default = "default_true")]
    pub recommended_only: bool,
}

impl PowerAdvisory {
    #[must_use]
    pub fn new(
        action: PowerAction,
        node_id: impl Into<String>,
        reason: impl Into<String>,
        power_controllable: bool,
        active_leases: u32,
        estimated_savings_watts: u32,
    ) -> Self {
        Self {
            action,
            node_id: node_id.into(),
            reason: reason.into(),
            power_controllable,
            active_leases,
            estimated_savings_watts,
            recommended_only: true,
        }
    }
}

/// Single historical execution telemetry observation for adaptive scoring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PerfObservation {
    pub observation_id: String,
    pub node_id: String,
    pub gpu_model: String,
    pub workload: WorkloadKind,
    pub model_id: Option<String>,
    pub duration_ms: u64,
    pub peak_vram_mib: u64,
    pub avg_power_watts: Option<u32>,
    pub succeeded: bool,
    pub oom: bool,
    pub recorded_at_ms: u64,
}

/// Aggregated historical performance metrics used by the scheduler scorer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PerfSummary {
    pub node_id: String,
    pub gpu_model: String,
    pub workload: WorkloadKind,
    pub model_id: Option<String>,
    pub sample_count: u64,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    pub ewma_ms: u64,
    pub peak_vram_mib: u64,
    pub avg_power_watts: Option<u32>,
    pub oom_rate_bps: u32,
    pub failure_rate_bps: u32,
}
