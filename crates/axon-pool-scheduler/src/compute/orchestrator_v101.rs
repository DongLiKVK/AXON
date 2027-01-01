//! AECP V1.0.1 extensions for [`ComputeOrchestrator`].
//!
//! Provides persistent scoped idempotency, atomic single-transaction dispatch/queue commits,
//! cancellation, execution receipt acceptance, unified release/preempt-ack, restart recovery,
//! and redacted ledger snapshots for offline joint reconciliation.

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeJobState, ComputeLease,
    ComputeReceiptRecord, ComputeReceiptRequest, ComputeRequest, DeviceVerificationRecord,
    GpuRecord, GpuRecoveryRecord, LeaseState, NodeRecord, ReceiptAuditRecord,
    SchedulePreviewResponse, StateTransitionRecord, TimelineEventRecord,
};
use axon_core::sha256_hex;
use axon_store::compute::{
    COUNTER_IDEMPOTENCY_HIT, COUNTER_RECEIPT_ACCEPTED, COUNTER_RECEIPT_REJECTED,
    CancelJobOutcome, JobFilter, LeaseAcquireRequest, LeaseRecoveryReport, PersistedQueuedRequest,
    ReleaseAckOutcome, ReleaseAckRequest, VramReconciliationReport, idempotency_scope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::compute::admission::CallerAuthContext;
use crate::compute::device_verifier::{
    DeviceReleaseVerifier, DeviceVerificationContext, GpuRecoveryVerifyContext, LedgerInvariants,
    RealGpuProbeStubVerifier, ReleaseAckParams, SimulatedDeviceEntry,
    SimulatedOfflineDeviceVerifier, VerifierMode, evaluate_ledger_invariants,
};
use crate::compute::scorer::primary_wait_reason;
use super::{ComputeOrchestrator, InnerState, OrchestratorConfig};

/// Canonical idempotency operation family shared by `POST /jobs` and `POST /leases`.
pub const IDEM_OP_SUBMIT_JOB: &str = "submit_job";

/// Outcome returned by [`ComputeOrchestrator::submit_job_v101`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum SubmitJobV101Outcome {
    Dispatched {
        job: ComputeJobRecord,
        lease: Box<ComputeLease>,
        preview: SchedulePreviewResponse,
        replayed: bool,
    },
    Queued {
        job: ComputeJobRecord,
        preview: SchedulePreviewResponse,
        replayed: bool,
    },
    TerminalReplay {
        job: ComputeJobRecord,
        already_terminal: bool,
        replayed: bool,
    },
}

/// Complete redacted ledger snapshot exported by `GET /v1/compute/_test/ledger`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputeLedgerSnapshot {
    pub jobs: Vec<ComputeJobRecord>,
    pub leases: Vec<ComputeLease>,
    pub receipts: Vec<ComputeReceiptRecord>,
    pub nodes: Vec<NodeRecord>,
    pub gpus: Vec<GpuRecord>,
    pub queued_requests: Vec<PersistedQueuedRequest>,
    pub vram_reconciliation: Vec<VramReconciliationReport>,
    pub idempotency_count: i64,
    pub transitions: Vec<StateTransitionRecord>,
    pub resource_claims_count: usize,
    pub device_verifications: Vec<DeviceVerificationRecord>,
    pub gpu_recoveries: Vec<GpuRecoveryRecord>,
    pub idempotency_hit_count: i64,
    pub receipt_accepted_count: i64,
    pub receipt_rejected_count: i64,
    pub timeline_events: Vec<TimelineEventRecord>,
    pub event_seq: i64,
    pub timeline_events_total: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events_after: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events_limit: Option<usize>,
    pub events_returned: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_first_event_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_last_event_id: Option<i64>,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_after_id: Option<i64>,
    pub events_truncated: bool,
    pub receipt_audits: Vec<ReceiptAuditRecord>,
    pub invariants: LedgerInvariants,
}

/// Stable request fingerprint excluding transient correlation/idempotency metadata.
pub(super) fn request_fingerprint_stable(req: &ComputeRequest) -> Result<String, ComputeError> {
    let mut val = serde_json::to_value(req).map_err(|e| ComputeError::Internal {
        message: format!("serialize idempotency payload failed: {e}"),
    })?;
    if let Some(obj) = val.as_object_mut() {
        obj.remove("idempotency_key");
        obj.remove("kernel_run_id");
    }
    let bytes = serde_json::to_vec(&val).map_err(|e| ComputeError::Internal {
        message: format!("serialize canonical idempotency payload failed: {e}"),
    })?;
    Ok(sha256_hex(&bytes))
}

fn synthetic_replay_preview(
    mode: axon_core::compute::SchedulingMode,
    job: &ComputeJobRecord,
    lease: Option<&ComputeLease>,
    fp: String,
) -> SchedulePreviewResponse {
    SchedulePreviewResponse {
        admitted: lease.is_some(),
        mode,
        side_effects: false,
        selected_node_id: lease.map(|l| l.node_id.clone()),
        selected_gpu_uuids: lease.map_or_else(Vec::new, |l| l.gpu_uuids.clone()),
        candidates: Vec::new(),
        excluded: Vec::new(),
        estimated_wait_ms: 0,
        estimated_runtime_ms: job.estimated_remaining_ms.unwrap_or(0),
        requires_model_load: false,
        requires_preemption: false,
        preemption_plan: None,
        power_advisory: None,
        decision_sha256: fp,
        rejection_reason: None,
    }
}

pub(super) fn build_job_record(
    job_id: String,
    req: &ComputeRequest,
    effective_priority: axon_core::compute::ComputePriority,
    state: ComputeJobState,
    wait_reason: Option<axon_core::compute::WaitReason>,
    lease: Option<&ComputeLease>,
    estimated_runtime_ms: u64,
    now_ms: u64,
    created_at_ms: u64,
) -> ComputeJobRecord {
    ComputeJobRecord {
        job_id,
        request_id: req.request_id.clone(),
        project_id: req.project_id.clone(),
        caller: req.caller,
        workload_type: req.workload_type,
        priority: req.priority,
        state,
        wait_reason,
        lease_id: lease.map(|l| l.lease_id.clone()),
        node_id: lease.map(|l| l.node_id.clone()),
        gpu_uuids: lease.map_or_else(Vec::new, |l| l.gpu_uuids.clone()),
        model_id: req.model_id.clone(),
        progress_pct: Some(0),
        estimated_remaining_ms: Some(estimated_runtime_ms),
        created_at_ms,
        updated_at_ms: now_ms,
        started_at_ms: lease.map(|_| now_ms),
        completed_at_ms: None,
        error_code: None,
        error_message: None,
        kernel_run_id: req.kernel_run_id.clone(),
        work_id: req.work_id.clone(),
        attempt_id: req.attempt_id.clone(),
        requested_priority: req.priority,
        effective_priority,
        checkpoint_ref: req.checkpoint_ref.clone(),
        parent_job_id: req.parent_job_id.clone(),
        latest_receipt_id: None,
        preempt_round: lease.map_or(0, |l| l.preempt_round),
        input_version: req.input_version.clone(),
        model_version: req.model_version.clone(),
        chunk_range: req.chunk_range.clone(),
        input_digest: req.input_digest.clone(),
        chunk_digests: req.chunk_digests.clone(),
        batch_digest_algo: req.batch_digest_algo.clone(),
        target_store: req.target_store.clone(),
    }
}

pub(super) fn build_lease_acquire_req(
    lease_id: String,
    job_id: String,
    req: &ComputeRequest,
    node_id: &str,
    gpu_uuids: Vec<String>,
) -> LeaseAcquireRequest {
    let has_gpu = !gpu_uuids.is_empty();
    let rtype = if !has_gpu {
        "cpu"
    } else if req.workload_type.is_training() {
        "gpu_training"
    } else {
        "gpu"
    };
    let reserved_vram_mib = if has_gpu { req.resources.min_vram_mib } else { 0 };
    let exclusive = has_gpu && req.resources.exclusive_gpu;
    LeaseAcquireRequest {
        lease_id,
        request_id: req.request_id.clone(),
        task_id: job_id,
        project_id: req.project_id.clone(),
        owner_id: format!("{}:{}", req.caller, req.project_id),
        caller: req.caller,
        node_id: node_id.to_string(),
        gpu_uuids,
        resource_type: rtype.to_string(),
        cpu_cores: req.resources.cpu_cores,
        memory_mib: req.resources.memory_mib,
        reserved_vram_mib,
        exclusive,
        priority: req.priority,
        model_id: req.model_id.clone(),
        ttl_ms: req.scheduling.ttl_ms,
        grace_period_ms: req.scheduling.grace_period_ms,
        preemptible: req.scheduling.preemptible,
        checkpoint_supported: req.capabilities.require_checkpoint_support
            || req.checkpoint_interval_secs.is_some(),
        idempotency_key: req.idempotency_key.clone(),
        kernel_run_id: req.kernel_run_id.clone(),
    }
}

fn lookup_replay_outcome(
    g: &InnerState,
    req: &ComputeRequest,
) -> Result<Option<(SubmitJobV101Outcome, String)>, ComputeError> {
    let Some(ref key) = req.idempotency_key else {
        return Ok(None);
    };
    let fp = request_fingerprint_stable(req)?;
    let scope = idempotency_scope(req.caller, &req.project_id, IDEM_OP_SUBMIT_JOB);
    let Some(entry) = g.store.lookup_idempotency(&scope, key)? else {
        return Ok(None);
    };
    if entry.request_sha256 != fp {
        return Err(ComputeError::IdempotencyConflict {
            idempotency_key: key.clone(),
            reason: "request payload differs from prior submission with same key".to_string(),
        });
    }
    let parsed: Value = serde_json::from_str(&entry.response_json).map_err(|e| {
        ComputeError::Internal {
            message: format!("decode idempotency entry failed: {e}"),
        }
    })?;
    let job_id = parsed
        .get("job_id")
        .or_else(|| parsed.pointer("/job/job_id"))
        .and_then(Value::as_str)
        .ok_or_else(|| ComputeError::Internal {
            message: "idempotency entry missing job_id".to_string(),
        })?;
    let job = g
        .store
        .get_job(job_id)?
        .ok_or_else(|| ComputeError::JobNotFound {
            job_id: job_id.to_string(),
        })?;
    if job.state.is_terminal() {
        return Ok(Some((
            SubmitJobV101Outcome::TerminalReplay {
                job,
                already_terminal: true,
                replayed: true,
            },
            fp,
        )));
    }
    let mode = g.store.get_policy()?.mode;
    if let Some(ref lid) = job.lease_id {
        let lease = g
            .store
            .get_lease(lid)?
            .ok_or_else(|| ComputeError::LeaseNotFound {
                lease_id: lid.clone(),
            })?;
        let preview = synthetic_replay_preview(mode, &job, Some(&lease), fp.clone());
        return Ok(Some((
            SubmitJobV101Outcome::Dispatched {
                job,
                lease: Box::new(lease),
                preview,
                replayed: true,
            },
            fp,
        )));
    }
    let preview = synthetic_replay_preview(mode, &job, None, fp.clone());
    Ok(Some((
        SubmitJobV101Outcome::Queued {
            job,
            preview,
            replayed: true,
        },
        fp,
    )))
}

fn reload_persisted_queued_into_memory(g: &mut InnerState, items: Vec<PersistedQueuedRequest>) {
    g.queued_requests.clear();
    for item in items {
        if let Ok(req) = serde_json::from_str::<ComputeRequest>(&item.request_json) {
            g.queued_requests.insert(item.job_id, req);
        }
    }
}

pub(super) fn commit_queue_entry(
    g: &mut InnerState,
    req: &ComputeRequest,
    preview: SchedulePreviewResponse,
    job_id: String,
    idem_fp: Option<String>,
    now_ms: u64,
) -> Result<(ComputeJobRecord, SchedulePreviewResponse), ComputeError> {
    let scope = idempotency_scope(req.caller, &req.project_id, IDEM_OP_SUBMIT_JOB);
    let fp = match idem_fp {
        Some(f) => f,
        None => request_fingerprint_stable(req)?,
    };
    let req_json = serde_json::to_string(req).map_err(|e| ComputeError::Internal {
        message: format!("serialize queued request failed: {e}"),
    })?;
    let job = build_job_record(
        job_id.clone(),
        req,
        req.priority,
        ComputeJobState::Queued,
        Some(primary_wait_reason(&preview.excluded)),
        None,
        preview.estimated_runtime_ms,
        now_ms,
        now_ms,
    );
    let saved = g.store.commit_queued_job(
        &job,
        &req_json,
        &scope,
        req.idempotency_key.as_deref(),
        &fp,
        now_ms,
    )?;
    g.queued_requests.insert(job_id, req.clone());
    Ok((saved, preview))
}

fn check_caller_and_priority_early(req: &ComputeRequest, auth: &CallerAuthContext) -> Result<(), ComputeError> {
    if req.caller != auth.caller || !auth.allows_project(&req.project_id) {
        return Err(ComputeError::PermissionDenied {
            caller: auth.caller.to_string(),
            action: "submit_compute_request".to_string(),
            reason: format!("caller {} is not authorized for {}/{}", auth.caller, req.caller, req.project_id),
        });
    }
    let max_allowed = req.caller.default_max_priority();
    let forbidden_p0 = req.priority == axon_core::compute::ComputePriority::P0
        && req.caller != CallerSystem::AxonInternal
        && !auth.allow_p0_override;
    let exceeds = !auth.allow_p0_override && req.priority.rank() < max_allowed.rank();
    if forbidden_p0 || exceeds {
        return Err(ComputeError::PriorityEscalationDenied {
            caller: req.caller.to_string(),
            requested: req.priority.to_string(),
            max_allowed: max_allowed.to_string(),
        });
    }
    Ok(())
}

impl ComputeOrchestrator {
    /// Creates an orchestrator and runs full restart recovery at `now_ms`, reloading persisted
    /// queued requests and ensuring overdue leases are never resurrected.
    pub fn new_at(store: ComputeStore, config: OrchestratorConfig, now_ms: u64) -> Self {
        let orch = Self::new(store, config);
        if let Ok(mut g) = orch.inner.lock()
            && let Ok(report) = g.store.recover_on_restart(now_ms)
        {
            reload_persisted_queued_into_memory(&mut g, report.queued_requests);
        }
        orch
    }

    pub(super) fn reload_queued_without_reap(&self) {
        if let Ok(mut g) = self.inner.lock()
            && let Ok(items) = g.store.list_queued_requests()
        {
            reload_persisted_queued_into_memory(&mut g, items);
        }
    }

    /// Runs restart recovery explicitly at `now_ms` and refreshes in-memory queued requests.
    pub fn recover_at(&self, now_ms: u64) -> Result<LeaseRecoveryReport, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let report = g.store.recover_on_restart(now_ms)?;
        reload_persisted_queued_into_memory(&mut g, report.queued_requests.clone());
        Ok(report)
    }

    /// Authoritative AECP V1.0.1 submission backed by persistent scoped idempotency.
    ///
    /// Terminal replays return [`SubmitJobV101Outcome::TerminalReplay`] and never re-dispatch.
    pub fn submit_job_v101(
        &self,
        req: &ComputeRequest,
        auth: &CallerAuthContext,
        now_ms: u64,
    ) -> Result<SubmitJobV101Outcome, ComputeError> {
        check_caller_and_priority_early(req, auth)?;
        req.validate_sms_business_identity()?;
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let idem_fp = if req.idempotency_key.is_some() {
            let fp = request_fingerprint_stable(req)?;
            if let Some((replayed, _)) = lookup_replay_outcome(&g, req)? {
                let _ = g.store.increment_counter(COUNTER_IDEMPOTENCY_HIT, 1);
                return Ok(replayed);
            }
            Some(fp)
        } else {
            None
        };
        let preview = g.preview_locked(req, auth, now_ms)?;
        let job_id = format!("job-{}", req.request_id);
        if preview.admitted && preview.selected_node_id.is_some() {
            let (job, lease, preview) =
                g.commit_dispatch(req, preview, job_id, None, idem_fp, now_ms)?;
            return Ok(SubmitJobV101Outcome::Dispatched {
                job,
                lease: Box::new(lease),
                preview,
                replayed: false,
            });
        }
        let (job, preview) = commit_queue_entry(&mut g, req, preview, job_id, idem_fp, now_ms)?;
        Ok(SubmitJobV101Outcome::Queued {
            job,
            preview,
            replayed: false,
        })
    }

    /// Compatible immediate-acquire that returns BOTH `(job, lease)` and NEVER queues on busy.
    pub fn acquire_lease_and_job_for_request(
        &self,
        req: &ComputeRequest,
        auth: &CallerAuthContext,
        now_ms: u64,
    ) -> Result<(ComputeJobRecord, ComputeLease), ComputeError> {
        check_caller_and_priority_early(req, auth)?;
        req.validate_sms_business_identity()?;
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let idem_fp = if req.idempotency_key.is_some() {
            let fp = request_fingerprint_stable(req)?;
            if let Some((replayed, _)) = lookup_replay_outcome(&g, req)? {
                let _ = g.store.increment_counter(COUNTER_IDEMPOTENCY_HIT, 1);
                return match replayed {
                    SubmitJobV101Outcome::Dispatched { job, lease, .. } => Ok((job, *lease)),
                    SubmitJobV101Outcome::Queued { job, preview, .. } => {
                        Err(ComputeError::ResourceBusy {
                            resource_id: job.job_id,
                            reason: preview
                                .rejection_reason
                                .unwrap_or_else(|| "job is currently queued".to_string()),
                        })
                    }
                    SubmitJobV101Outcome::TerminalReplay { job, .. } => {
                        Err(ComputeError::InvalidStateTransition {
                            entity_kind: "job".to_string(),
                            entity_id: job.job_id,
                            from: job.state.to_string(),
                            to: "DISPATCHED".to_string(),
                            reason: "idempotency key already belongs to a terminal job".to_string(),
                        })
                    }
                };
            }
            Some(fp)
        } else {
            None
        };
        let preview = g.preview_locked(req, auth, now_ms)?;
        if !preview.admitted || preview.selected_node_id.is_none() {
            return Err(ComputeError::ResourceBusy {
                resource_id: req.request_id.clone(),
                reason: preview
                    .rejection_reason
                    .unwrap_or_else(|| "no free resource".to_string()),
            });
        }
        let job_id = format!("job-{}", req.request_id);
        let (job, lease, _) = g.commit_dispatch(req, preview, job_id, None, idem_fp, now_ms)?;
        Ok((job, lease))
    }

    pub fn get_job(&self, job_id: &str) -> Result<Option<ComputeJobRecord>, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.get_job(job_id)
    }

    pub fn get_lease(&self, lease_id: &str) -> Result<Option<ComputeLease>, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.get_lease(lease_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn cancel_job(
        &self,
        job_id: &str,
        caller: CallerSystem,
        project_id: &str,
        is_admin: bool,
        binding_fencing: Option<(&str, u64, u64)>,
        reason: &str,
        now_ms: u64,
    ) -> Result<CancelJobOutcome, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let outcome = g.store.cancel_job_atomic(
            job_id,
            caller,
            project_id,
            is_admin,
            binding_fencing,
            reason,
            now_ms,
        )?;
        g.queued_requests.remove(job_id);
        Ok(outcome)
    }

    pub fn transition_job_state(
        &self,
        job_id: &str,
        to: ComputeJobState,
        ts: u64,
        reason: &str,
        source: &str,
    ) -> Result<ComputeJobRecord, ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .transition_job_state(job_id, to, ts, reason, source)
    }

    pub fn accept_receipt(
        &self,
        caller: CallerSystem,
        project_id: &str,
        req: &ComputeReceiptRequest,
        now_ms: u64,
    ) -> Result<(ComputeReceiptRecord, bool), ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let (record, replayed) = g.store.accept_receipt(caller, project_id, req, now_ms)?;
        // An accepted receipt proves the model loaded on the node.
        if let Ok(Some(lease)) = g.store.get_lease(&req.lease_id)
            && let Some(ref mid) = lease.model_id
            && g.active_model_downloads.get(&lease.node_id).is_some_and(|m| m == mid)
        {
            g.active_model_downloads.remove(&lease.node_id);
        }
        Ok((record, replayed))
    }

    pub fn list_job_receipts(
        &self,
        job_id: &str,
    ) -> Result<Vec<ComputeReceiptRecord>, ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .list_receipts_for_job(job_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn renew_lease_v101(
        &self,
        lease_id: &str,
        caller: Option<CallerSystem>,
        project_id: Option<&str>,
        job_id: Option<&str>,
        generation: u64,
        fencing_token: u64,
        extend_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .renew_lease_v101(
                lease_id,
                caller,
                project_id,
                job_id,
                generation,
                fencing_token,
                extend_ttl_ms,
                now_ms,
            )
    }

    pub fn set_simulated_device_state(&self, gpu_uuid: &str, entry: SimulatedDeviceEntry) {
        if let Ok(mut g) = self.inner.lock() {
            g.simulated_devices.insert(gpu_uuid.to_string(), entry);
        }
    }

    pub fn clear_simulated_device_state(&self, gpu_uuid: Option<&str>) {
        if let Ok(mut g) = self.inner.lock() {
            match gpu_uuid {
                Some(u) => { g.simulated_devices.remove(u); }
                None => g.simulated_devices.clear(),
            }
        }
    }

    pub fn set_verifier_mode(&self, mode: VerifierMode) {
        if let Ok(mut g) = self.inner.lock() {
            g.verifier_mode = mode;
        }
    }

    pub fn verifier_mode(&self) -> VerifierMode {
        self.inner.lock().map_or(VerifierMode::Simulated, |g| g.verifier_mode)
    }

    pub fn record_heartbeat_with_skew_audit(
        &self,
        node: &axon_store::compute::NodeHeartbeat,
        gpus: &[axon_store::compute::GpuHeartbeat],
        authoritative_now_ms: u64,
    ) -> Result<(), ComputeError> {
        let skew_ms = if node.timestamp_ms > 0 {
            Some(node.timestamp_ms.abs_diff(authoritative_now_ms))
        } else {
            None
        };
        let mut auth_node = node.clone();
        auth_node.timestamp_ms = authoritative_now_ms;
        let mut auth_gpus = gpus.to_vec();
        for gh in &mut auth_gpus {
            gh.timestamp_ms = authoritative_now_ms;
        }
        self.record_heartbeat(&auth_node, &auth_gpus)?;
        if let Some(delta) = skew_ms
            && delta >= 60_000
            && let Ok(mut g) = self.inner.lock()
        {
            let _ = g.store.record_timeline_event(
                "NODE_HEARTBEAT_CLOCK_SKEW",
                authoritative_now_ms,
                None,
                None,
                None,
                Some(&node.node_id),
                &serde_json::json!({
                    "reported_timestamp_ms": node.timestamp_ms,
                    "authoritative_now_ms": authoritative_now_ms,
                    "skew_ms": delta,
                    "direction": if node.timestamp_ms > authoritative_now_ms { "ahead" } else { "behind" }
                }),
            );
        }
        Ok(())
    }

    /// Authoritative R2 default-deny release/preempt-ack handler backed by [`DeviceReleaseVerifier`].
    pub fn ack_release_r2(
        &self,
        params: ReleaseAckParams,
        force_conflict: bool,
        now_ms: u64,
    ) -> Result<ReleaseAckOutcome, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let lease = g.store.get_lease(&params.lease_id)?.ok_or_else(|| {
            ComputeError::LeaseNotFound { lease_id: params.lease_id.clone() }
        })?;
        let is_exact_replay = lease.state == LeaseState::Released
            && lease.worker_release_acked
            && lease.device_release_verified
            && lease.matches_fencing(params.generation, params.fencing_token)
            && (!params.is_preempt_ack
                || (lease.preempt_round > 0 && params.preempt_round == Some(lease.preempt_round)));
        let verification = if is_exact_replay {
            DeviceVerificationRecord {
                verification_id: lease.device_verification_id.clone().unwrap_or_else(|| "dv-replay".into()),
                lease_id: Some(lease.lease_id.clone()),
                job_id: Some(lease.task_id.clone()),
                node_id: Some(lease.node_id.clone()),
                gpu_uuids: lease.gpu_uuids.clone(),
                verifier_mode: g.verifier_mode.as_str().to_string(),
                status: lease.device_verification_status.unwrap_or(axon_core::compute::DeviceReleaseStatus::VerifiedReleased),
                verified: true,
                worker_stop_confirmed: lease.worker_stop_confirmed,
                device_free_confirmed: true,
                client_claimed_verified: params.client_claimed_verified,
                evidence_id: None,
                failure_reason: None,
                conflict_detail: None,
                verified_at_ms: lease.device_verified_at_ms.unwrap_or(now_ms),
            }
        } else {
            let ctx = DeviceVerificationContext {
                lease: &lease,
                worker_stop_evidence: params.worker_stop_evidence.as_ref(),
                client_claimed_verified: params.client_claimed_verified,
                simulated_devices: &g.simulated_devices,
                force_conflict,
                now_ms,
            };
            match g.verifier_mode {
                VerifierMode::Simulated => SimulatedOfflineDeviceVerifier::default().verify_lease_release(&ctx),
                VerifierMode::RealGpuProbeStub => RealGpuProbeStubVerifier.verify_lease_release(&ctx),
            }
        };
        let ack_req = ReleaseAckRequest {
            lease_id: params.lease_id,
            caller: params.caller,
            project_id: params.project_id,
            job_id: params.job_id,
            generation: params.generation,
            fencing_token: params.fencing_token,
            is_preempt_ack: params.is_preempt_ack,
            preempt_round: params.preempt_round,
            checkpoint_ref: params.checkpoint_ref,
            worker_stop_evidence: params.worker_stop_evidence,
            verification,
            reason: params.reason,
        };
        let outcome = g.store.ack_release_v101(&ack_req, now_ms)?;
        if !outcome.replayed {
            g.release_model_download_if_idle(&outcome.lease.node_id, outcome.lease.model_id.as_deref());
            if outcome.lease.state == LeaseState::Released
                && g.store
                    .list_leases(None, Some(&outcome.lease.node_id))?
                    .iter()
                    .all(|l| !l.blocks_reallocation(now_ms))
            {
                g.node_idle_since_ms.insert(outcome.lease.node_id.clone(), now_ms);
            }
        }
        Ok(outcome)
    }

    pub fn ack_release_v101(
        &self,
        req: &ReleaseAckRequest,
        now_ms: u64,
    ) -> Result<ReleaseAckOutcome, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let outcome = g.store.ack_release_v101(req, now_ms)?;
        if !outcome.replayed {
            g.release_model_download_if_idle(&outcome.lease.node_id, outcome.lease.model_id.as_deref());
            if outcome.lease.state == LeaseState::Released
                && g.store
                    .list_leases(None, Some(&outcome.lease.node_id))?
                    .iter()
                    .all(|l| !l.blocks_reallocation(now_ms))
            {
                g.node_idle_since_ms.insert(outcome.lease.node_id.clone(), now_ms);
            }
        }
        Ok(outcome)
    }

    /// Independent single-GPU verification and recovery from quarantine.
    pub fn verify_and_recover_gpu(
        &self,
        gpu_uuid: &str,
        operator_verified: bool,
        mode_override: Option<VerifierMode>,
        operator: Option<&str>,
        reason: &str,
        now_ms: u64,
    ) -> Result<(GpuRecord, GpuRecoveryRecord, DeviceVerificationRecord), ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let gpu = g
            .store
            .get_gpu(gpu_uuid)?
            .ok_or_else(|| ComputeError::GpuNotFound { gpu_uuid: gpu_uuid.to_string() })?;
        let mode = mode_override.unwrap_or(g.verifier_mode);
        let ctx = GpuRecoveryVerifyContext {
            gpu: &gpu,
            operator_verified,
            simulated_device: g.simulated_devices.get(gpu_uuid),
            reason,
            now_ms,
        };
        let verification = match mode {
            VerifierMode::Simulated => SimulatedOfflineDeviceVerifier::default().verify_gpu_recovery(&ctx),
            VerifierMode::RealGpuProbeStub => RealGpuProbeStubVerifier.verify_gpu_recovery(&ctx),
        };
        let (recovered_gpu, rec) = g.store.recover_gpu_from_quarantine(
            gpu_uuid,
            &verification,
            operator,
            reason,
            now_ms,
        )?;
        Ok((recovered_gpu, rec, verification))
    }

    pub fn list_timeline_events(&self, limit: usize) -> Result<Vec<TimelineEventRecord>, ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.list_timeline_events(limit)
    }

    pub fn timeline_event_stats(&self) -> Result<(i64, usize), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.timeline_event_stats()
    }

    pub fn list_timeline_events_page(
        &self,
        after_id: i64,
        limit: Option<usize>,
    ) -> Result<(Vec<TimelineEventRecord>, bool), ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .list_timeline_events_page(after_id, limit)
    }

    pub fn get_active_context(
        &self,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        self.inner.lock().map_err(InnerState::lock_err)?.store.get_active_context()
    }

    pub fn set_active_context(
        &self,
        run_id: Option<&str>,
        round_id: Option<&str>,
        case_id: Option<&str>,
        now_ms: u64,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .set_active_context(run_id, round_id, case_id, now_ms)
    }

    pub fn merge_active_context(
        &self,
        run_id: Option<&str>,
        round_id: Option<&str>,
        case_id: Option<&str>,
        now_ms: u64,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .merge_active_context(run_id, round_id, case_id, now_ms)
    }

    pub fn request_preempt_for_lease(
        &self,
        lease_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        let mut g = self.inner.lock().map_err(InnerState::lock_err)?;
        let lease = g.store.request_preempt(lease_id, reason, now_ms)?;
        g.node_last_preempt_ms.insert(lease.node_id.clone(), now_ms);
        Ok(lease)
    }

    pub fn set_fencing_token_floor(&self, floor: u64, now_ms: u64) -> Result<u64, ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .set_fencing_token_floor(floor, now_ms)
    }

    pub fn prune_expired_idempotency(&self, now_ms: u64) -> Result<usize, ComputeError> {
        self.inner
            .lock()
            .map_err(InnerState::lock_err)?
            .store
            .prune_expired_idempotency(now_ms)
    }

    pub fn export_ledger_snapshot(&self) -> Result<ComputeLedgerSnapshot, ComputeError> {
        self.export_ledger_snapshot_paginated(None, None)
    }

    /// Exports a redacted ledger snapshot with optional cursor pagination on timeline events.
    ///
    /// When `events_limit` is `None`, all remaining events are returned without a hardcoded cap.
    /// `event_seq` and `timeline_events_total` always reflect the true SQL high-water mark and
    /// row count independent of page size.
    pub fn export_ledger_snapshot_paginated(
        &self,
        events_after: Option<i64>,
        events_limit: Option<usize>,
    ) -> Result<ComputeLedgerSnapshot, ComputeError> {
        let g = self.inner.lock().map_err(InnerState::lock_err)?;
        let idempotency_count: i64 = g
            .store
            .connection()
            .query_row("SELECT COUNT(*) FROM aecp_idempotency", [], |r| r.get(0))
            .map_err(|e| ComputeError::Internal {
                message: format!("count aecp_idempotency failed: {e}"),
            })?;
        let jobs = g.store.list_jobs(&JobFilter::default())?;
        let leases = g.store.list_leases(None, None)?;
        let receipts = g.store.list_all_receipts()?;
        let nodes = g.store.list_nodes()?;
        let gpus = g.store.list_gpus()?;
        let queued_requests = g.store.list_queued_requests()?;
        let vram_reconciliation = g.store.reconcile_gpu_vram()?;
        let transitions = g.store.list_transitions_unbounded(None, None)?;
        let resource_claims_count = g.store.count_resource_claims()?;
        let device_verifications = g.store.list_device_verifications(None)?;
        let gpu_recoveries = g.store.list_gpu_recoveries(None)?;
        let idempotency_hit_count = g.store.get_counter(COUNTER_IDEMPOTENCY_HIT)?;
        let receipt_accepted_count = g.store.get_counter(COUNTER_RECEIPT_ACCEPTED)?;
        let receipt_rejected_count = g.store.get_counter(COUNTER_RECEIPT_REJECTED)?;
        let (event_seq, timeline_events_total) = g.store.timeline_event_stats()?;
        let cursor = events_after.unwrap_or(0).max(0);
        let (timeline_events, has_more) = g.store.list_timeline_events_page(cursor, events_limit)?;
        let events_returned = timeline_events.len();
        let page_first_event_id = timeline_events.first().map(|e| e.event_id);
        let page_last_event_id = timeline_events.last().map(|e| e.event_id);
        let next_after_id = has_more.then_some(page_last_event_id).flatten();
        let events_truncated = has_more;
        let receipt_audits = g.store.list_receipt_audits(None)?;
        let invariants = evaluate_ledger_invariants(&jobs, &leases, &receipts, &gpus, &vram_reconciliation);
        Ok(ComputeLedgerSnapshot {
            jobs,
            leases,
            receipts,
            nodes,
            gpus,
            queued_requests,
            vram_reconciliation,
            idempotency_count,
            transitions,
            resource_claims_count,
            device_verifications,
            gpu_recoveries,
            idempotency_hit_count,
            receipt_accepted_count,
            receipt_rejected_count,
            timeline_events,
            event_seq,
            timeline_events_total,
            events_after: Some(cursor),
            events_limit,
            events_returned,
            page_first_event_id,
            page_last_event_id,
            has_more,
            next_after_id,
            events_truncated,
            receipt_audits,
            invariants,
        })
    }
}

// Re-export ComputeStore for `new_at`.
use axon_store::compute::ComputeStore;
