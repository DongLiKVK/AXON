//! Unified thread-safe AECP V1.0 compute orchestrator.

use std::collections::HashMap;
use std::sync::Mutex;

use axon_core::compute::{
    ComputeError, ComputeJobRecord, ComputeJobState, ComputeLease, ComputePriority,
    ComputeRequest, CpuPoolView, GpuRecord, LeaseState, ModelRecord, NodeRecord, PerfObservation,
    PowerAction, PowerAdvisory, PreemptionPlan, ResourceState, SchedulePreviewResponse,
    SchedulingPolicy, StateTransitionRecord, StorageNetworkView,
};
use axon_store::compute::{
    ComputeStore, ControlFlags, GpuHeartbeat, JobFilter, LeaseRecoveryReport, NodeHeartbeat,
    ReapReport, VramReconciliationReport, idempotency_scope,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::compute::admission::{
    AdmissionConfig, AdmissionController, CallerAuthContext, build_power_advisories,
    plan_preemption,
};
use crate::compute::device_verifier::{SimulatedDeviceEntry, VerifierMode};
use crate::compute::scorer::{ScoringContext, primary_wait_reason, score_candidates};

#[path = "orchestrator_v101.rs"]
pub mod v101;
pub use v101::{ComputeLedgerSnapshot, IDEM_OP_SUBMIT_JOB, SubmitJobV101Outcome};

/// Runtime configuration for [`ComputeOrchestrator`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestratorConfig {
    /// Max nodes concurrently pulling large models from the central server (diskless guard).
    pub max_concurrent_model_downloads: usize,
    pub preemption_cooldown_ms: u64,
    pub min_victim_residency_ms: u64,
    pub aging_step_ms: u64,
    pub aging_max_boost: u8,
    pub idle_sleep_after_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub admission: AdmissionConfig,
}

impl Default for OrchestratorConfig {
    fn default() -> Self {
        Self {
            max_concurrent_model_downloads: 2,
            preemption_cooldown_ms: 30_000,
            min_victim_residency_ms: 15_000,
            aging_step_ms: 60_000,
            aging_max_boost: 2,
            idle_sleep_after_ms: 900_000,
            heartbeat_timeout_ms: 30_000,
            admission: AdmissionConfig::default(),
        }
    }
}

/// Outcome returned by [`ComputeOrchestrator::submit_job`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum SubmitJobOutcome {
    Dispatched { job: ComputeJobRecord, lease: Box<ComputeLease>, preview: SchedulePreviewResponse },
    Queued { job: ComputeJobRecord, preview: SchedulePreviewResponse },
}

/// Queue entry enriched with aging-adjusted effective priority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedJobView {
    pub job: ComputeJobRecord,
    pub base_priority: ComputePriority,
    pub effective_priority: ComputePriority,
    pub waited_ms: u64,
    pub aging_boost: u8,
}

/// Global cluster overview snapshot exposed by control-plane APIs and dashboards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterOverview {
    pub total_nodes: u32,
    pub online_nodes: u32,
    pub total_gpus: u32,
    pub idle_gpus: u32,
    pub busy_gpus: u32,
    pub quarantined_gpus: u32,
    pub max_single_gpu_vram_mib: u64,
    pub total_non_contiguous_vram_mib: u64,
    pub non_contiguous_vram_note: String,
    pub cpu_pool: CpuPoolView,
    pub active_leases: u32,
    pub queued_jobs: u32,
    pub running_jobs: u32,
    pub active_model_downloads: usize,
    pub max_concurrent_model_downloads: usize,
    pub policy: SchedulingPolicy,
    pub power_advisories: Vec<PowerAdvisory>,
}

/// Time-windowed cluster history snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterHistory {
    pub window_ms: u64,
    pub since_ms: u64,
    pub transitions: Vec<StateTransitionRecord>,
    pub recent_jobs: Vec<ComputeJobRecord>,
    pub recent_leases: Vec<ComputeLease>,
}

/// Cluster health and consistency diagnostics snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterHealth {
    pub ok: bool,
    pub stale_node_ids: Vec<String>,
    pub quarantined_gpu_uuids: Vec<String>,
    pub unacked_expired_lease_ids: Vec<String>,
    pub vram_mismatches: Vec<VramReconciliationReport>,
    pub active_model_downloads: usize,
}

#[derive(Debug)]
pub(super) struct InnerState {
    pub(super) store: ComputeStore,
    pub(super) admission: AdmissionController,
    pub(super) config: OrchestratorConfig,
    pub(super) active_model_downloads: HashMap<String, String>,
    pub(super) node_last_preempt_ms: HashMap<String, u64>,
    pub(super) storage_views: HashMap<String, StorageNetworkView>,
    pub(super) queued_requests: HashMap<String, ComputeRequest>,
    pub(super) last_dispatched_project: Option<String>,
    pub(super) node_idle_since_ms: HashMap<String, u64>,
    pub(super) lease_seq: u64,
    pub(super) verifier_mode: VerifierMode,
    pub(super) simulated_devices: HashMap<String, SimulatedDeviceEntry>,
}

impl InnerState {
    pub(super) fn lock_err<T>(_: std::sync::PoisonError<T>) -> ComputeError {
        ComputeError::Internal { message: "compute orchestrator mutex poisoned".to_string() }
    }

    pub(super) fn next_lease_id(&mut self) -> String {
        self.lease_seq = self.lease_seq.saturating_add(1);
        format!("lease-{}-{}", self.lease_seq, &Uuid::new_v4().simple().to_string()[..8])
    }

    fn collect_perf(
        &self,
        req: &ComputeRequest,
        nodes: &[NodeRecord],
        gpus: &[GpuRecord],
    ) -> HashMap<(String, String), axon_core::compute::PerfSummary> {
        let mut out = HashMap::new();
        for gpu in gpus {
            let key = (gpu.node_id.clone(), gpu.gpu_model.clone());
            if out.contains_key(&key) || !nodes.iter().any(|n| n.node_id == gpu.node_id) {
                continue;
            }
            if let Ok(Some(s)) = self.store.summarize_perf(&gpu.node_id, &gpu.gpu_model, req.workload_type, req.model_id.as_deref(), 0) {
                out.insert(key, s);
            }
        }
        out
    }

    fn active_project_jobs(&self, project_id: &str) -> Result<u32, ComputeError> {
        let jobs = self.store.list_jobs(&JobFilter { project_id: Some(project_id.to_string()), ..JobFilter::default() })?;
        Ok(jobs.iter().filter(|j| !j.state.is_terminal()).count() as u32)
    }

    fn storage_vec(&self) -> Vec<StorageNetworkView> {
        let mut v: Vec<_> = self.storage_views.values().cloned().collect();
        v.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        v
    }

    pub(super) fn preview_locked(&self, req: &ComputeRequest, auth: &CallerAuthContext, now_ms: u64) -> Result<SchedulePreviewResponse, ComputeError> {
        let policy = self.store.get_policy()?;
        let nodes = self.store.list_nodes()?;
        let gpus = self.store.list_gpus()?;
        let models = self.store.list_models()?;
        let active_proj = self.active_project_jobs(&req.project_id)?;
        self.admission.check(req, auth, &policy, &nodes, &gpus, &models, &self.storage_vec(), active_proj)?;

        let leases = self.store.list_leases(None, None)?;
        let perf = self.collect_perf(req, &nodes, &gpus);
        let model = req.model_id.as_deref().and_then(|mid| models.iter().find(|m| m.model_id == mid));
        let ctx = ScoringContext {
            nodes: &nodes,
            gpus: &gpus,
            leases: &leases,
            storage: &self.storage_views,
            perf_summaries: &perf,
            model,
            policy: &policy,
            active_model_downloads: self.active_model_downloads.len(),
            max_concurrent_model_downloads: self.config.max_concurrent_model_downloads.max(1),
            now_ms,
        };
        let scored = score_candidates(req, &ctx)?;
        let preemption_plan = if scored.selected.is_none() && req.scheduling.allow_preemption && policy.preemption_enabled {
            let jobs = self.store.list_jobs(&JobFilter::default())?;
            plan_preemption(req, &nodes, &gpus, &leases, &jobs, &policy, &self.node_last_preempt_ms, self.config.preemption_cooldown_ms, self.config.min_victim_residency_ms, now_ms)
        } else {
            None
        };
        let power_advisory = if scored.selected.is_none() && req.scheduling.allow_wake_advisory {
            nodes.iter().find(|n| n.state == ResourceState::Offline && n.power_controllable).map(|n| {
                PowerAdvisory::new(PowerAction::WakeNode, &n.node_id, format!("offline node could satisfy {}", req.request_id), true, 0, 0)
            })
        } else {
            None
        };
        let admitted = scored.selected.is_some();
        Ok(SchedulePreviewResponse {
            admitted,
            mode: scored.mode,
            side_effects: false,
            selected_node_id: scored.selected.as_ref().map(|c| c.node_id.clone()),
            selected_gpu_uuids: scored.selected.as_ref().map_or_else(Vec::new, |c| c.gpu_uuids.clone()),
            rejection_reason: (!admitted).then(|| format!("no immediately available resource: {}", primary_wait_reason(&scored.excluded).label_zh())),
            candidates: scored.candidates,
            excluded: scored.excluded,
            estimated_wait_ms: scored.estimated_wait_ms,
            estimated_runtime_ms: scored.estimated_runtime_ms,
            requires_model_load: scored.requires_model_load,
            requires_preemption: preemption_plan.is_some(),
            preemption_plan,
            power_advisory,
            decision_sha256: scored.decision_sha256,
        })
    }

    fn effective_priority_of(&self, job: &ComputeJobRecord, now_ms: u64) -> (ComputePriority, u8) {
        if self.config.aging_step_ms == 0 || job.priority == ComputePriority::P0 {
            return (job.priority, 0);
        }
        let raw = (now_ms.saturating_sub(job.created_at_ms) / self.config.aging_step_ms).min(u64::from(self.config.aging_max_boost)) as u8;
        let rank = job.priority.rank().saturating_sub(raw).max(1);
        let eff = ComputePriority::ALL.iter().copied().find(|p| p.rank() == rank).unwrap_or(job.priority);
        (eff, job.priority.rank().saturating_sub(eff.rank()))
    }

    fn power_advisories_locked(&self, now_ms: u64) -> Result<Vec<PowerAdvisory>, ComputeError> {
        let nodes = self.store.list_nodes()?;
        let gpus = self.store.list_gpus()?;
        let leases = self.store.list_leases(None, None)?;
        let queued = self.store.list_jobs(&JobFilter { state: Some(ComputeJobState::Queued), ..JobFilter::default() })?;
        Ok(build_power_advisories(&nodes, &gpus, &leases, queued.len(), &self.node_idle_since_ms, self.config.idle_sleep_after_ms, now_ms))
    }

    pub(super) fn commit_dispatch(
        &mut self,
        req: &ComputeRequest,
        preview: SchedulePreviewResponse,
        job_id: String,
        existing_queued_job_id: Option<&str>,
        idem_fp: Option<String>,
        now_ms: u64,
    ) -> Result<(ComputeJobRecord, ComputeLease, SchedulePreviewResponse), ComputeError> {
        let node_id = preview.selected_node_id.clone().ok_or_else(|| ComputeError::ResourceBusy {
            resource_id: req.request_id.clone(),
            reason: "no selected node".to_string(),
        })?;
        let lease_req = v101::build_lease_acquire_req(
            self.next_lease_id(),
            job_id.clone(),
            req,
            &node_id,
            preview.selected_gpu_uuids.clone(),
        );
        let state = if preview.requires_model_load {
            ComputeJobState::Loading
        } else {
            ComputeJobState::Running
        };
        let created_at_ms = existing_queued_job_id
            .and_then(|qid| self.store.get_job(qid).ok().flatten())
            .map_or(now_ms, |j| j.created_at_ms);
        let draft_job = v101::build_job_record(
            job_id.clone(),
            req,
            req.priority,
            state,
            None,
            None,
            preview.estimated_runtime_ms,
            now_ms,
            created_at_ms,
        );
        let scope = idempotency_scope(req.caller, &req.project_id, IDEM_OP_SUBMIT_JOB);
        let fp = match idem_fp {
            Some(f) => f,
            None => v101::request_fingerprint_stable(req)?,
        };
        let prior_gpus: Vec<String> = preview
            .selected_gpu_uuids
            .iter()
            .filter(|uuid| {
                self.store
                    .list_leases(None, Some(&node_id))
                    .map(|ls| ls.iter().any(|l| l.gpu_uuids.iter().any(|u| u == *uuid)))
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        let (job, lease) = self.store.commit_dispatched_job_and_lease(
            &lease_req,
            &draft_job,
            &scope,
            req.idempotency_key.as_deref(),
            &fp,
            existing_queued_job_id,
            now_ms,
        )?;
        for uuid in prior_gpus {
            let _ = self.store.record_timeline_event(
                "SUCCESSOR_LEASE_ISSUED",
                now_ms,
                Some(&job.job_id),
                Some(&lease.lease_id),
                Some(&uuid),
                Some(&lease.node_id),
                &serde_json::json!({ "generation": lease.generation, "fencing_token": lease.fencing_token }),
            );
        }
        if preview.requires_model_load
            && let Some(ref mid) = req.model_id
            && !self.active_model_downloads.contains_key(&node_id)
            && self.active_model_downloads.len() < self.config.max_concurrent_model_downloads.max(1)
        {
            self.active_model_downloads.insert(node_id.clone(), mid.clone());
        }
        self.node_idle_since_ms.remove(&node_id);
        self.last_dispatched_project = Some(req.project_id.clone());
        self.queued_requests.remove(&job_id);
        Ok((job, lease, preview))
    }

    pub(super) fn release_model_download_if_idle(&mut self, node_id: &str, model_id: Option<&str>) {
        let matches = match (self.active_model_downloads.get(node_id), model_id) {
            (Some(active_mid), Some(mid)) => active_mid == mid,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if !matches {
            return;
        }
        let still_loading = self
            .store
            .list_leases(None, Some(node_id))
            .map(|leases| {
                leases.iter().any(|l| {
                    l.state.holds_resources()
                        && (model_id.is_none() || l.model_id.as_deref() == model_id)
                })
            })
            .unwrap_or(false);
        if !still_loading {
            self.active_model_downloads.remove(node_id);
        }
    }
}

/// Thread-safe unified compute orchestrator wrapping [`ComputeStore`].
#[derive(Debug)]
pub struct ComputeOrchestrator {
    pub(super) inner: Mutex<InnerState>,
}

impl ComputeOrchestrator {
    #[must_use]
    pub fn new(store: ComputeStore, config: OrchestratorConfig) -> Self {
        let admission = AdmissionController::new(config.admission.clone());
        let orch = Self {
            inner: Mutex::new(InnerState {
                store,
                admission,
                config,
                active_model_downloads: HashMap::new(),
                node_last_preempt_ms: HashMap::new(),
                storage_views: HashMap::new(),
                queued_requests: HashMap::new(),
                last_dispatched_project: None,
                node_idle_since_ms: HashMap::new(),
                lease_seq: 0,
                verifier_mode: VerifierMode::Simulated,
                simulated_devices: HashMap::new(),
            }),
        };
        orch.reload_queued_without_reap();
        orch
    }

    pub fn from_in_memory(config: OrchestratorConfig) -> Result<Self, ComputeError> {
        Ok(Self::new(ComputeStore::open_in_memory()?, config))
    }

    pub fn register_node(&self, node: NodeRecord) -> Result<NodeRecord, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let (id, state, hb) = (node.node_id.clone(), node.state, node.last_heartbeat_ms);
        let saved = g.store.register_node(node)?;
        if state == ResourceState::Idle { g.node_idle_since_ms.entry(id).or_insert(hb); }
        Ok(saved)
    }

    pub fn upsert_gpu(&self, gpu: GpuRecord) -> Result<GpuRecord, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.upsert_gpu(gpu)
    }

    pub fn upsert_model(&self, model: &ModelRecord) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.upsert_model(model)
    }

    pub fn update_storage_view(&self, view: StorageNetworkView) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.storage_views.insert(view.node_id.clone(), view);
        Ok(())
    }

    pub fn record_heartbeat(&self, node: &NodeHeartbeat, gpus: &[GpuHeartbeat]) -> Result<(), ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        g.store.record_heartbeat(node, gpus)?;
        if let Some(active_mid) = g.active_model_downloads.get(&node.node_id).cloned()
            && gpus.iter().any(|gh| {
                gh.loaded_models
                    .as_deref()
                    .is_some_and(|ms| ms.iter().any(|m| m == &active_mid))
            })
        {
            g.active_model_downloads.remove(&node.node_id);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn transition_node_state(&self, node_id: &str, to: ResourceState, ts: u64, reason: &str, source: &str, verified: bool) -> Result<NodeRecord, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let node = g.store.transition_node_state(node_id, to, ts, reason, source, verified, None, None)?;
        if to == ResourceState::Idle { g.node_idle_since_ms.insert(node_id.to_string(), ts); } else { g.node_idle_since_ms.remove(node_id); }
        Ok(node)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn transition_gpu_state(&self, gpu_uuid: &str, to: ResourceState, ts: u64, reason: &str, source: &str, verified: bool) -> Result<GpuRecord, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.transition_gpu_state(gpu_uuid, to, ts, reason, source, verified, None, None)
    }

    pub fn get_policy(&self) -> Result<SchedulingPolicy, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.get_policy()
    }

    pub fn set_policy(&self, policy: &SchedulingPolicy, now_ms: u64) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.set_policy(policy, now_ms)
    }

    pub fn set_control_flags(&self, flags: ControlFlags, now_ms: u64) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.set_control_flags(flags, now_ms)
    }

    pub fn record_perf(&self, obs: &PerfObservation) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.record_perf(obs)
    }

    /// Acquires a model-download slot for a diskless node. Returns `false` if throttled.
    pub fn begin_model_download(&self, node_id: &str, model_id: &str) -> Result<bool, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        if g.active_model_downloads.contains_key(node_id) { return Ok(true); }
        if g.active_model_downloads.len() >= g.config.max_concurrent_model_downloads.max(1) { return Ok(false); }
        g.active_model_downloads.insert(node_id.to_string(), model_id.to_string());
        Ok(true)
    }

    pub fn finish_model_download(&self, node_id: &str) -> Result<(), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.active_model_downloads.remove(node_id);
        Ok(())
    }

    pub fn active_model_downloads(&self) -> Result<usize, ComputeError> {
        Ok(self.inner.lock().map_err(InnerState::lock_err)?.active_model_downloads.len())
    }

    /// Strictly read-only scheduling preview. Never mutates any database table.
    pub fn preview(&self, req: &ComputeRequest, auth: &CallerAuthContext, now_ms: u64) -> Result<SchedulePreviewResponse, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.preview_locked(req, auth, now_ms)
    }

    pub fn submit_job(&self, req: &ComputeRequest, auth: &CallerAuthContext, now_ms: u64) -> Result<SubmitJobOutcome, ComputeError> {
        match self.submit_job_v101(req, auth, now_ms)? {
            SubmitJobV101Outcome::Dispatched { job, lease, preview, .. } => {
                Ok(SubmitJobOutcome::Dispatched { job, lease, preview })
            }
            SubmitJobV101Outcome::Queued { job, preview, .. } => {
                Ok(SubmitJobOutcome::Queued { job, preview })
            }
            SubmitJobV101Outcome::TerminalReplay { job, .. } => {
                Err(ComputeError::InvalidStateTransition {
                    entity_kind: "job".to_string(),
                    entity_id: job.job_id,
                    from: job.state.to_string(),
                    to: "DISPATCHED".to_string(),
                    reason: "idempotency key belongs to a terminal job; use submit_job_v101 for terminal replay".to_string(),
                })
            }
        }
    }

    pub fn acquire_lease_for_request(&self, req: &ComputeRequest, auth: &CallerAuthContext, now_ms: u64) -> Result<ComputeLease, ComputeError> {
        self.acquire_lease_and_job_for_request(req, auth, now_ms).map(|(_, lease)| lease)
    }

    pub fn request_preemption_plan(&self, req: &ComputeRequest, now_ms: u64) -> Result<Option<PreemptionPlan>, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let (policy, nodes, gpus, leases, jobs) = (
            g.store.get_policy()?, g.store.list_nodes()?, g.store.list_gpus()?,
            g.store.list_leases(None, None)?, g.store.list_jobs(&JobFilter::default())?,
        );
        Ok(plan_preemption(req, &nodes, &gpus, &leases, &jobs, &policy, &g.node_last_preempt_ms, g.config.preemption_cooldown_ms, g.config.min_victim_residency_ms, now_ms))
    }

    pub fn execute_preemption_plan(&self, plan: &PreemptionPlan, reason: &str, now_ms: u64) -> Result<Vec<ComputeLease>, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let mut updated = Vec::with_capacity(plan.victim_lease_ids.len());
        for lid in &plan.victim_lease_ids { updated.push(g.store.request_preempt(lid, reason, now_ms)?); }
        if !updated.is_empty() { g.node_last_preempt_ms.insert(plan.target_node_id.clone(), now_ms); }
        Ok(updated)
    }

    pub fn renew_lease(&self, lease_id: &str, generation: u64, fencing_token: u64, extend_ttl_ms: u64, now_ms: u64) -> Result<ComputeLease, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.renew_lease(lease_id, generation, fencing_token, extend_ttl_ms, now_ms)
    }

    pub fn submit_result_check(&self, lease_id: &str, generation: u64, fencing_token: u64, now_ms: u64) -> Result<ComputeLease, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.submit_result_check(lease_id, generation, fencing_token, now_ms)
    }

    pub fn ack_release(&self, lease_id: &str, generation: u64, fencing_token: u64, reason: &str, now_ms: u64) -> Result<ComputeLease, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let lease = g.store.ack_release(lease_id, generation, fencing_token, reason, now_ms)?;
        g.release_model_download_if_idle(&lease.node_id, lease.model_id.as_deref());
        if g.store.list_leases(None, Some(&lease.node_id))?.iter().all(|l| !l.blocks_reallocation(now_ms)) {
            g.node_idle_since_ms.insert(lease.node_id.clone(), now_ms);
        }
        Ok(lease)
    }

    pub fn reap_expired_leases(&self, now_ms: u64) -> Result<ReapReport, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let report = g.store.reap_expired_leases(now_ms)?;
        let affected = report
            .released_lease_ids
            .iter()
            .chain(report.revoked_lease_ids.iter())
            .chain(report.expired_lease_ids.iter())
            .cloned()
            .collect::<Vec<_>>();
        for lid in affected {
            if let Ok(Some(lease)) = g.store.get_lease(&lid) {
                g.release_model_download_if_idle(&lease.node_id, lease.model_id.as_deref());
            }
        }
        Ok(report)
    }

    pub fn recover_on_restart(&self, now_ms: u64) -> Result<LeaseRecoveryReport, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.recover_on_restart(now_ms)
    }

    pub fn queue(&self, now_ms: u64) -> Result<Vec<QueuedJobView>, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let jobs = g.store.list_jobs(&JobFilter { state: Some(ComputeJobState::Queued), ..JobFilter::default() })?;
        let last_proj = g.last_dispatched_project.as_deref();
        let mut views: Vec<QueuedJobView> = jobs.into_iter().map(|job| {
            let (effective_priority, aging_boost) = g.effective_priority_of(&job, now_ms);
            QueuedJobView { base_priority: job.priority, effective_priority, waited_ms: now_ms.saturating_sub(job.created_at_ms), aging_boost, job }
        }).collect();
        views.sort_by(|a, b| {
            a.effective_priority.rank().cmp(&b.effective_priority.rank())
                .then_with(|| (last_proj == Some(a.job.project_id.as_str())).cmp(&(last_proj == Some(b.job.project_id.as_str()))))
                .then_with(|| a.job.created_at_ms.cmp(&b.job.created_at_ms))
                .then_with(|| a.job.job_id.cmp(&b.job.job_id))
        });
        Ok(views)
    }

    pub fn dispatch_next_queued(&self, now_ms: u64) -> Result<Vec<SubmitJobOutcome>, ComputeError> {
        let order: Vec<String> = self.queue(now_ms)?.into_iter().map(|v| v.job.job_id).collect();
        let mut out = Vec::new();
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        for job_id in order {
            let Some(req) = g.queued_requests.get(&job_id).cloned() else { continue };
            if !matches!(g.store.get_job(&job_id)?, Some(j) if j.state == ComputeJobState::Queued) {
                g.queued_requests.remove(&job_id);
                continue;
            }
            let auth = CallerAuthContext::default_for(req.caller, &req.project_id);
            if let Ok(p) = g.preview_locked(&req, &auth, now_ms) && p.admitted {
                let idem_fp = v101::request_fingerprint_stable(&req)?;
                match g.commit_dispatch(&req, p, job_id.clone(), Some(&job_id), Some(idem_fp), now_ms) {
                    Ok((job, lease, preview)) => out.push(SubmitJobOutcome::Dispatched { job, lease: Box::new(lease), preview }),
                    Err(ComputeError::InvalidStateTransition { .. }) | Err(ComputeError::ResourceBusy { .. }) => {
                        g.queued_requests.remove(&job_id);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(out)
    }

    pub fn power_advisories(&self, now_ms: u64) -> Result<Vec<PowerAdvisory>, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.power_advisories_locked(now_ms)
    }

    pub fn overview(&self, now_ms: u64) -> Result<ClusterOverview, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let (nodes, gpus, leases, jobs) = (g.store.list_nodes()?, g.store.list_gpus()?, g.store.list_leases(None, None)?, g.store.list_jobs(&JobFilter::default())?);
        let online_nodes = nodes.iter().filter(|n| n.state.is_healthy_operational()).count() as u32;
        let cpu_pool = CpuPoolView {
            total_nodes: nodes.len() as u32,
            online_nodes,
            total_cores: nodes.iter().map(|n| n.cpu_cores).sum(),
            total_threads: nodes.iter().map(|n| n.cpu_threads).sum(),
            total_memory_mib: nodes.iter().map(|n| n.memory_total_mib).sum(),
            available_memory_mib: nodes.iter().map(|n| n.memory_available_mib).sum(),
            reserved_cores: leases.iter().filter(|l| l.state.holds_resources()).map(|l| l.cpu_cores).sum(),
            reserved_memory_mib: leases.iter().filter(|l| l.state.holds_resources()).map(|l| l.memory_mib).sum(),
        };
        Ok(ClusterOverview {
            total_nodes: nodes.len() as u32,
            online_nodes,
            total_gpus: gpus.len() as u32,
            idle_gpus: gpus.iter().filter(|x| x.state == ResourceState::Idle).count() as u32,
            busy_gpus: gpus.iter().filter(|x| matches!(x.state, ResourceState::Reserved | ResourceState::Loading | ResourceState::Running)).count() as u32,
            quarantined_gpus: gpus.iter().filter(|x| x.state == ResourceState::Quarantined).count() as u32,
            max_single_gpu_vram_mib: gpus.iter().map(|x| x.vram_total_mib).max().unwrap_or(0),
            total_non_contiguous_vram_mib: gpus.iter().fold(0_u64, |acc, x| acc.saturating_add(x.vram_total_mib)),
            non_contiguous_vram_note: "Sum of independent per-GPU VRAM; not contiguous single-card memory.".to_string(),
            cpu_pool,
            active_leases: leases.iter().filter(|l| l.state.holds_resources()).count() as u32,
            queued_jobs: jobs.iter().filter(|j| j.state == ComputeJobState::Queued).count() as u32,
            running_jobs: jobs.iter().filter(|j| matches!(j.state, ComputeJobState::Running | ComputeJobState::Loading)).count() as u32,
            active_model_downloads: g.active_model_downloads.len(),
            max_concurrent_model_downloads: g.config.max_concurrent_model_downloads.max(1),
            policy: g.store.get_policy()?,
            power_advisories: g.power_advisories_locked(now_ms)?,
        })
    }

    pub fn history(&self, window_ms: u64, now_ms: u64) -> Result<ClusterHistory, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let since_ms = now_ms.saturating_sub(window_ms);
        Ok(ClusterHistory {
            window_ms,
            since_ms,
            transitions: g.store.list_transitions(None, None, 200)?.into_iter().filter(|t| t.timestamp_ms >= since_ms).collect(),
            recent_jobs: g.store.list_jobs(&JobFilter::default())?.into_iter().filter(|j| j.updated_at_ms >= since_ms).collect(),
            recent_leases: g.store.list_leases(None, None)?.into_iter().filter(|l| l.created_at_ms >= since_ms || l.last_heartbeat_ms >= since_ms).collect(),
        })
    }

    pub fn health(&self, now_ms: u64) -> Result<ClusterHealth, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let (nodes, gpus, leases) = (g.store.list_nodes()?, g.store.list_gpus()?, g.store.list_leases(None, None)?);
        let stale_node_ids: Vec<String> = nodes.iter().filter(|n| n.enabled && n.state != ResourceState::Offline && now_ms.saturating_sub(n.last_heartbeat_ms) > g.config.heartbeat_timeout_ms).map(|n| n.node_id.clone()).collect();
        let quarantined_gpu_uuids: Vec<String> = gpus.iter().filter(|x| x.state == ResourceState::Quarantined).map(|x| x.gpu_uuid.clone()).collect();
        let unacked_expired_lease_ids: Vec<String> = leases.iter().filter(|l| !l.worker_release_acked && matches!(l.state, LeaseState::Expired | LeaseState::Revoked)).map(|l| l.lease_id.clone()).collect();
        let vram_mismatches: Vec<VramReconciliationReport> = g.store.reconcile_gpu_vram()?.into_iter().filter(|r| !r.consistent).collect();
        let ok = stale_node_ids.is_empty() && quarantined_gpu_uuids.is_empty() && unacked_expired_lease_ids.is_empty() && vram_mismatches.is_empty();
        Ok(ClusterHealth { ok, stale_node_ids, quarantined_gpu_uuids, unacked_expired_lease_ids, vram_mismatches, active_model_downloads: g.active_model_downloads.len() })
    }

    pub fn reconcile_gpu_vram(&self) -> Result<Vec<VramReconciliationReport>, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.reconcile_gpu_vram()
    }
}
