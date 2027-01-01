//! Admission control, preemption victim planning, and advisory-only power recommendations
//! for AECP V1.0.
//!
//! Enforces caller identity matching, project authorization, data-scope boundaries,
//! anti-privilege-escalation rules (forbidding self-promotion to `P0`), budget and
//! concurrency quotas, non-contiguous single-GPU VRAM checks, host RAM/storage
//! sufficiency, and model compatibility verification.

use std::collections::HashMap;

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeLease, ComputePriority, ComputeRequest,
    GpuRecord, LeaseState, ModelRecord, NodeRecord, PowerAction, PowerAdvisory, PreemptionPlan,
    ResourceState, SchedulingPolicy, StorageNetworkView,
};
use serde::{Deserialize, Serialize};

/// Authenticated caller metadata supplied by the API or internal dispatcher.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallerAuthContext {
    pub caller: CallerSystem,
    pub project_id: String,
    pub allowed_projects: Vec<String>,
    /// Explicit administrator override allowing `P0` submissions from non-internal callers.
    pub allow_p0_override: bool,
    pub allowed_classifications: Vec<String>,
    pub allowed_zones: Vec<String>,
    pub budget_limit_units: Option<u64>,
    pub budget_used_units: u64,
    pub max_concurrent_jobs: Option<u32>,
    pub active_jobs: u32,
}

impl CallerAuthContext {
    #[must_use]
    pub fn default_for(caller: CallerSystem, project_id: impl Into<String>) -> Self {
        let project = project_id.into();
        Self {
            caller,
            allowed_projects: vec![project.clone()],
            project_id: project,
            allow_p0_override: false,
            allowed_classifications: Vec::new(),
            allowed_zones: Vec::new(),
            budget_limit_units: None,
            budget_used_units: 0,
            max_concurrent_jobs: None,
            active_jobs: 0,
        }
    }

    #[must_use]
    pub fn internal_admin(project_id: impl Into<String>) -> Self {
        let mut ctx = Self::default_for(CallerSystem::AxonInternal, project_id);
        ctx.allow_p0_override = true;
        ctx
    }

    #[must_use]
    pub fn allows_project(&self, project_id: &str) -> bool {
        if self.allowed_projects.is_empty() {
            return self.project_id == project_id;
        }
        self.project_id == project_id || self.allowed_projects.iter().any(|p| p == project_id)
    }
}

/// Configurable policy limits applied by [`AdmissionController`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionConfig {
    pub enforce_priority_ceiling: bool,
    pub max_concurrent_jobs_per_project: u32,
    pub default_budget_limit_per_project: Option<u64>,
    pub require_registered_model: bool,
    pub expected_model_versions: Vec<(String, String)>,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            enforce_priority_ceiling: true,
            max_concurrent_jobs_per_project: 16,
            default_budget_limit_per_project: None,
            require_registered_model: false,
            expected_model_versions: Vec::new(),
        }
    }
}

/// Result returned when a request passes all admission gates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionDecision {
    pub admitted: bool,
    pub effective_priority: ComputePriority,
    pub estimated_budget_units: u64,
    pub warnings: Vec<String>,
}

/// Deterministic admission controller for AECP V1.0 requests.
#[derive(Debug, Clone, Default)]
pub struct AdmissionController {
    config: AdmissionConfig,
}

impl AdmissionController {
    #[must_use]
    pub fn new(config: AdmissionConfig) -> Self {
        Self { config }
    }

    #[must_use]
    pub const fn config(&self) -> &AdmissionConfig {
        &self.config
    }

    #[allow(clippy::too_many_arguments)]
    pub fn check(
        &self,
        req: &ComputeRequest,
        auth: &CallerAuthContext,
        policy: &SchedulingPolicy,
        nodes: &[NodeRecord],
        gpus: &[GpuRecord],
        models: &[ModelRecord],
        storage: &[StorageNetworkView],
        active_project_jobs: u32,
    ) -> Result<AdmissionDecision, ComputeError> {
        req.validate()?;
        check_caller_and_project(req, auth)?;
        check_data_scope(req, auth)?;
        self.check_priority_ceiling(req, auth)?;
        check_policy_gates(req, policy)?;
        let estimated_budget_units = self.check_quota_and_budget(req, auth, active_project_jobs)?;

        let mut warnings = Vec::new();
        check_non_contiguous_vram(req, gpus, &mut warnings)?;
        check_host_memory(req, nodes)?;
        check_storage_capacity(req, storage)?;
        self.check_model_compatibility(req, gpus, models)?;

        Ok(AdmissionDecision {
            admitted: true,
            effective_priority: req.priority,
            estimated_budget_units,
            warnings,
        })
    }

    fn check_priority_ceiling(
        &self,
        req: &ComputeRequest,
        auth: &CallerAuthContext,
    ) -> Result<(), ComputeError> {
        let max_allowed = req.caller.default_max_priority();
        let forbidden_p0 = req.priority == ComputePriority::P0
            && req.caller != CallerSystem::AxonInternal
            && !auth.allow_p0_override;
        let exceeds_ceiling = self.config.enforce_priority_ceiling
            && !auth.allow_p0_override
            && req.priority.rank() < max_allowed.rank();
        if forbidden_p0 || exceeds_ceiling {
            return Err(ComputeError::PriorityEscalationDenied {
                caller: req.caller.to_string(),
                requested: req.priority.to_string(),
                max_allowed: max_allowed.to_string(),
            });
        }
        Ok(())
    }

    fn check_quota_and_budget(
        &self,
        req: &ComputeRequest,
        auth: &CallerAuthContext,
        active_project_jobs: u32,
    ) -> Result<u64, ComputeError> {
        let max_jobs = auth
            .max_concurrent_jobs
            .unwrap_or(self.config.max_concurrent_jobs_per_project);
        let observed = active_project_jobs.max(auth.active_jobs);
        if observed >= max_jobs {
            return Err(ComputeError::BudgetExceeded {
                project_id: req.project_id.clone(),
                reason: format!("concurrent job limit reached ({observed}/{max_jobs})"),
            });
        }
        let estimated = estimate_budget_units(req);
        if let Some(limit) = auth
            .budget_limit_units
            .or(self.config.default_budget_limit_per_project)
        {
            let projected = auth.budget_used_units.saturating_add(estimated);
            if projected > limit {
                return Err(ComputeError::BudgetExceeded {
                    project_id: req.project_id.clone(),
                    reason: format!("projected budget {projected} exceeds limit {limit}"),
                });
            }
        }
        Ok(estimated)
    }

    fn check_model_compatibility(
        &self,
        req: &ComputeRequest,
        gpus: &[GpuRecord],
        models: &[ModelRecord],
    ) -> Result<(), ComputeError> {
        let Some(ref model_id) = req.model_id else {
            return Ok(());
        };
        let Some(model) = models.iter().find(|m| &m.model_id == model_id) else {
            return if self.config.require_registered_model {
                Err(ComputeError::NoCompatibleGpu {
                    reason: format!("model {model_id} is not registered"),
                })
            } else {
                Ok(())
            };
        };
        if let Some((_, expected_ver)) = self
            .config
            .expected_model_versions
            .iter()
            .find(|(id, _)| id == model_id)
            && model.version != *expected_ver
        {
            return Err(ComputeError::InvalidRequest {
                field: "model_id".to_string(),
                reason: format!(
                    "model version mismatch for {model_id}: expected {expected_ver}, got {}",
                    model.version
                ),
            });
        }
        if !gpus.is_empty() && req.resources.gpu_count > 0 && !req.resources.allow_cpu_fallback {
            let max_single = gpus.iter().map(|g| g.vram_total_mib).max().unwrap_or(0);
            if model.vram_mib > max_single {
                return Err(ComputeError::InsufficientVram {
                    required_mib: model.vram_mib,
                    available_mib: max_single,
                });
            }
            if !model.compatible_gpus.is_empty()
                && !gpus.iter().any(|gpu| {
                    model
                        .compatible_gpus
                        .iter()
                        .any(|p| gpu.gpu_model.eq_ignore_ascii_case(p) || gpu.gpu_uuid == *p)
                })
            {
                return Err(ComputeError::NoCompatibleGpu {
                    reason: format!("no GPU matches model {model_id} compatibility list"),
                });
            }
        }
        Ok(())
    }
}

/// Checks whether a model's recorded version and optional SHA-256 digest match expectations.
pub fn verify_model_version_digest(
    model_id: &str,
    expected_version: &str,
    expected_sha256: Option<&str>,
    model: &ModelRecord,
) -> Result<(), ComputeError> {
    if model.version != expected_version {
        return Err(ComputeError::InvalidRequest {
            field: "model_version".to_string(),
            reason: format!(
                "version mismatch for {model_id}: expected {expected_version}, got {}",
                model.version
            ),
        });
    }
    if let Some(exp_sha) = expected_sha256
        && model.weights_sha256.as_deref() != Some(exp_sha)
    {
        return Err(ComputeError::InvalidRequest {
            field: "weights_sha256".to_string(),
            reason: format!(
                "digest mismatch for {model_id}: expected {exp_sha}, got {:?}",
                model.weights_sha256
            ),
        });
    }
    Ok(())
}

/// Computes a deterministic integer budget estimate (compute units) for quota checking.
#[must_use]
pub fn estimate_budget_units(req: &ComputeRequest) -> u64 {
    let duration_secs = (req.scheduling.ttl_ms / 1_000).max(1);
    let gpu_weight = u64::from(req.resources.gpu_count) * (req.resources.min_vram_mib / 1024).max(1);
    let cpu_weight = u64::from(req.resources.cpu_cores.max(1));
    duration_secs
        .saturating_mul(gpu_weight.saturating_mul(10).saturating_add(cpu_weight))
        .max(1)
}

/// Returns `true` when `lease` belongs to a training workload lacking checkpoint support.
#[must_use]
pub fn is_uncheckpointed_training(lease: &ComputeLease, jobs: &[ComputeJobRecord]) -> bool {
    let is_training = lease.resource_type.contains("training")
        || jobs.iter().any(|j| {
            (j.job_id == lease.task_id || j.request_id == lease.request_id)
                && j.workload_type.is_training()
        });
    is_training && !lease.checkpoint_supported
}

/// Pure preemption victim selector enforcing P0 immunity, cooldown, min residency,
/// and strict protection for uncheckpointed formal training workloads.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn plan_preemption(
    req: &ComputeRequest,
    nodes: &[NodeRecord],
    gpus: &[GpuRecord],
    leases: &[ComputeLease],
    jobs: &[ComputeJobRecord],
    policy: &SchedulingPolicy,
    node_last_preempt_ms: &HashMap<String, u64>,
    cooldown_ms: u64,
    min_residency_ms: u64,
    now_ms: u64,
) -> Option<PreemptionPlan> {
    if !policy.preemption_enabled || !req.scheduling.allow_preemption {
        return None;
    }
    let mut node_ids: Vec<&str> = nodes
        .iter()
        .filter(|n| n.enabled && !n.maintenance_mode)
        .map(|n| n.node_id.as_str())
        .collect();
    node_ids.sort_unstable();

    for node_id in node_ids {
        if node_last_preempt_ms
            .get(node_id)
            .is_some_and(|&last| now_ms.saturating_sub(last) < cooldown_ms)
        {
            continue;
        }
        let max_vram = gpus
            .iter()
            .filter(|g| g.node_id == node_id)
            .map(|g| g.vram_total_mib)
            .max()
            .unwrap_or(0);
        if req.resources.gpu_count > 0 && max_vram < req.resources.min_vram_mib {
            continue;
        }
        let mut victims: Vec<&ComputeLease> = leases
            .iter()
            .filter(|l| {
                l.node_id == node_id
                    && l.state == LeaseState::Active
                    && !l.worker_release_acked
                    && l.priority != ComputePriority::P0
                    && req.priority.is_higher_than(l.priority)
                    && l.preemptible
                    && now_ms.saturating_sub(l.created_at_ms) >= min_residency_ms
                    && !is_uncheckpointed_training(l, jobs)
            })
            .collect();
        if victims.is_empty() {
            continue;
        }
        victims.sort_by(|a, b| {
            b.priority
                .rank()
                .cmp(&a.priority.rank())
                .then_with(|| a.created_at_ms.cmp(&b.created_at_ms))
                .then_with(|| a.lease_id.cmp(&b.lease_id))
        });
        let (mut chosen, mut freed, mut req_ckpt) = (Vec::new(), 0_u64, false);
        for v in victims {
            freed = freed.saturating_add(v.reserved_vram_mib);
            req_ckpt |= v.checkpoint_supported;
            chosen.push(v.lease_id.clone());
            if req.resources.min_vram_mib == 0 || freed >= req.resources.min_vram_mib {
                return Some(PreemptionPlan {
                    victim_lease_ids: chosen,
                    target_node_id: node_id.to_string(),
                    freed_vram_mib: freed,
                    grace_period_ms: policy.default_grace_period_ms,
                    requires_checkpoint: req_ckpt,
                });
            }
        }
    }
    None
}

/// Computes advisory-only power recommendations (`recommended_only` is always `true`).
///
/// Any node holding an active or unacknowledged blocking lease is **never** recommended
/// for [`PowerAction::IdlePowerOff`].
#[must_use]
pub fn build_power_advisories(
    nodes: &[NodeRecord],
    gpus: &[GpuRecord],
    leases: &[ComputeLease],
    queued_count: usize,
    node_idle_since_ms: &HashMap<String, u64>,
    idle_sleep_after_ms: u64,
    now_ms: u64,
) -> Vec<PowerAdvisory> {
    nodes
        .iter()
        .map(|node| {
            let active = leases
                .iter()
                .filter(|l| l.node_id == node.node_id && l.blocks_reallocation(now_ms))
                .count() as u32;
            let all_idle = gpus
                .iter()
                .filter(|g| g.node_id == node.node_id)
                .all(|g| g.state == ResourceState::Idle);
            let watts = node.idle_power_watts.unwrap_or(45);
            if node.state == ResourceState::Offline {
                let (action, reason) = if queued_count > 0 && node.enabled && !node.maintenance_mode
                {
                    (PowerAction::WakeNode, format!("{queued_count} queued job(s) waiting"))
                } else {
                    (PowerAction::KeepWarm, "node offline with no queued demand".to_string())
                };
                return PowerAdvisory::new(action, &node.node_id, reason, node.power_controllable, 0, 0);
            }
            if active > 0 {
                return PowerAdvisory::new(
                    PowerAction::KeepWarm,
                    &node.node_id,
                    format!("{active} active/unacked lease(s) protect node from power-off"),
                    node.power_controllable,
                    active,
                    0,
                );
            }
            let idle_ms = now_ms.saturating_sub(
                node_idle_since_ms
                    .get(&node.node_id)
                    .copied()
                    .unwrap_or(node.last_heartbeat_ms),
            );
            if all_idle && idle_ms >= idle_sleep_after_ms && node.power_controllable {
                PowerAdvisory::new(
                    PowerAction::IdlePowerOff,
                    &node.node_id,
                    format!("idle for {idle_ms} ms with zero active leases"),
                    true,
                    0,
                    watts,
                )
            } else if all_idle && idle_ms >= idle_sleep_after_ms / 2 {
                PowerAdvisory::new(
                    PowerAction::DrainForSleep,
                    &node.node_id,
                    format!("idle for {idle_ms} ms; candidate for pre-sleep drain"),
                    node.power_controllable,
                    0,
                    watts,
                )
            } else {
                PowerAdvisory::new(PowerAction::KeepWarm, &node.node_id, "node warm", node.power_controllable, 0, 0)
            }
        })
        .collect()
}

fn check_caller_and_project(req: &ComputeRequest, auth: &CallerAuthContext) -> Result<(), ComputeError> {
    if req.caller != auth.caller {
        return Err(ComputeError::PermissionDenied {
            caller: auth.caller.to_string(),
            action: "submit_compute_request".to_string(),
            reason: format!("request caller {} does not match auth caller {}", req.caller, auth.caller),
        });
    }
    if !auth.allows_project(&req.project_id) {
        return Err(ComputeError::PermissionDenied {
            caller: auth.caller.to_string(),
            action: "submit_compute_request".to_string(),
            reason: format!("caller is not authorized for project {}", req.project_id),
        });
    }
    Ok(())
}

fn check_data_scope(req: &ComputeRequest, auth: &CallerAuthContext) -> Result<(), ComputeError> {
    if !auth.allowed_classifications.is_empty()
        && !auth
            .allowed_classifications
            .iter()
            .any(|c| c.eq_ignore_ascii_case(&req.data_scope.classification))
    {
        return Err(ComputeError::PermissionDenied {
            caller: auth.caller.to_string(),
            action: "data_scope".to_string(),
            reason: format!("classification '{}' is not permitted", req.data_scope.classification),
        });
    }
    if !auth.allowed_zones.is_empty() {
        for zone in &req.data_scope.allowed_zones {
            if !auth.allowed_zones.iter().any(|z| z.eq_ignore_ascii_case(zone)) {
                return Err(ComputeError::PermissionDenied {
                    caller: auth.caller.to_string(),
                    action: "data_scope".to_string(),
                    reason: format!("zone '{zone}' is outside caller boundary"),
                });
            }
        }
    }
    Ok(())
}

fn check_policy_gates(req: &ComputeRequest, policy: &SchedulingPolicy) -> Result<(), ComputeError> {
    if policy.scheduler_paused && req.priority != ComputePriority::P0 {
        return Err(ComputeError::ResourceBusy {
            resource_id: "scheduler".to_string(),
            reason: "scheduler is paused by policy".to_string(),
        });
    }
    if !policy.background_enabled && req.workload_type.is_background() {
        return Err(ComputeError::PermissionDenied {
            caller: req.caller.to_string(),
            action: "submit_background".to_string(),
            reason: "background workloads are disabled by policy".to_string(),
        });
    }
    Ok(())
}

/// Honestly enforces single-GPU physical VRAM boundaries (never pools 7x8 GiB into 56 GiB).
fn check_non_contiguous_vram(
    req: &ComputeRequest,
    gpus: &[GpuRecord],
    warnings: &mut Vec<String>,
) -> Result<(), ComputeError> {
    if req.resources.gpu_count == 0 || req.resources.min_vram_mib == 0 {
        return Ok(());
    }
    if gpus.is_empty() {
        if !req.resources.allow_cpu_fallback {
            return Err(ComputeError::NoCompatibleGpu {
                reason: "no GPUs registered in compute pool".to_string(),
            });
        }
        warnings.push("no GPUs registered; falling back to CPU execution".to_string());
        return Ok(());
    }
    let max_single = gpus.iter().map(|g| g.vram_total_mib).max().unwrap_or(0);
    if req.resources.min_vram_mib > max_single {
        if req.resources.allow_cpu_fallback {
            warnings.push(format!(
                "requested {} MiB exceeds largest single GPU ({max_single} MiB); CPU fallback allowed",
                req.resources.min_vram_mib
            ));
            return Ok(());
        }
        return Err(ComputeError::InsufficientVram {
            required_mib: req.resources.min_vram_mib,
            available_mib: max_single,
        });
    }
    Ok(())
}

fn check_host_memory(req: &ComputeRequest, nodes: &[NodeRecord]) -> Result<(), ComputeError> {
    if req.resources.memory_mib == 0 || nodes.is_empty() {
        return Ok(());
    }
    let max_mem = nodes
        .iter()
        .filter(|n| n.enabled && !n.maintenance_mode)
        .map(|n| n.memory_available_mib)
        .max()
        .unwrap_or(0);
    if max_mem < req.resources.memory_mib {
        return Err(ComputeError::NoCompatibleGpu {
            reason: format!(
                "insufficient host memory: required {} MiB, max node available {max_mem} MiB",
                req.resources.memory_mib
            ),
        });
    }
    Ok(())
}

fn check_storage_capacity(
    req: &ComputeRequest,
    storage: &[StorageNetworkView],
) -> Result<(), ComputeError> {
    if req.resources.storage_mib == 0 || storage.is_empty() {
        return Ok(());
    }
    let cands: Vec<&StorageNetworkView> = storage
        .iter()
        .filter(|s| {
            req.scheduling.allowed_node_ids.is_empty()
                || req.scheduling.allowed_node_ids.iter().any(|id| id == &s.node_id)
        })
        .collect();
    if cands.is_empty() {
        return Ok(());
    }
    let max_free = cands.iter().filter_map(|s| s.storage_available_mib).max().unwrap_or(0);
    if max_free < req.resources.storage_mib {
        return Err(ComputeError::StorageInsufficient {
            required_mib: req.resources.storage_mib,
            available_mib: max_free,
        });
    }
    Ok(())
}
