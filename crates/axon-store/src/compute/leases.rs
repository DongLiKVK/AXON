//! Atomic lease ownership, monotonic fencing tokens, preemption, expiry reaper, and recovery.

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobState, ComputeLease, ComputePriority, GpuRecord,
    LeaseState, ResourceState, StateTransitionRecord,
};
use axon_core::sha256_hex;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::ComputeStore;
use super::atomic_ops::list_queued_requests_conn;
use super::idempotency::{idempotency_scope, lookup_idempotency_conn, record_idempotency_conn};
use super::jobs::{load_job, save_job};
use super::registry::{
    VramReconciliationReport, blocking_gpu_claims, load_gpu, load_node, reconcile_gpu_vram_conn,
    save_gpu,
};
use super::schema::{
    audit_lease, check_fencing_cas, de_json, from_i64, insert_transition, load_lease,
    next_fencing_token, quarantine_gpus_for_lease, release_gpu_claims, save_lease, ser_json,
    sqlite_err, to_i64,
};
use super::telemetry::record_timeline_event_conn;

const IDEM_OP_ACQUIRE: &str = "acquire_lease";

/// Request payload for atomically acquiring a fenced compute lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseAcquireRequest {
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
    pub exclusive: bool,
    pub priority: ComputePriority,
    pub model_id: Option<String>,
    pub ttl_ms: u64,
    pub grace_period_ms: u64,
    pub preemptible: bool,
    pub checkpoint_supported: bool,
    pub idempotency_key: Option<String>,
    pub kernel_run_id: Option<String>,
}

impl LeaseAcquireRequest {
    pub(crate) fn sorted_unique_gpus(&self) -> Vec<String> {
        let mut gpus = self.gpu_uuids.clone();
        gpus.sort();
        gpus.dedup();
        gpus
    }

    /// Computes a deterministic SHA-256 fingerprint over the canonicalized request payload.
    pub fn request_fingerprint(&self) -> Result<String, ComputeError> {
        let mut canonical = self.clone();
        canonical.gpu_uuids = self.sorted_unique_gpus();
        let json = ser_json(&canonical)?;
        Ok(sha256_hex(json.as_bytes()))
    }

    pub(crate) fn validate(&self) -> Result<(), ComputeError> {
        for (field, val) in [
            ("lease_id", self.lease_id.as_str()),
            ("request_id", self.request_id.as_str()),
            ("node_id", self.node_id.as_str()),
        ] {
            if val.trim().is_empty() {
                return Err(ComputeError::InvalidRequest {
                    field: field.to_string(),
                    reason: "must not be empty".to_string(),
                });
            }
        }
        if self.ttl_ms == 0 {
            return Err(ComputeError::InvalidRequest {
                field: "ttl_ms".to_string(),
                reason: "must be greater than zero".to_string(),
            });
        }
        Ok(())
    }
}

/// Summary returned by [`ComputeStore::reap_expired_leases`].
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapReport {
    pub expired_lease_ids: Vec<String>,
    pub revoked_lease_ids: Vec<String>,
    pub quarantined_gpu_uuids: Vec<String>,
    pub released_lease_ids: Vec<String>,
}

/// Persisted queued submission payload returned during restart recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedQueuedRequest {
    pub job_id: String,
    pub request_json: String,
    pub created_at_ms: u64,
}

/// Diagnostic summary returned by [`ComputeStore::recover_on_restart`].
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseRecoveryReport {
    pub active_lease_ids: Vec<String>,
    pub reserved_lease_ids: Vec<String>,
    pub preempt_requested_lease_ids: Vec<String>,
    pub releasing_lease_ids: Vec<String>,
    pub expired_unacked_lease_ids: Vec<String>,
    pub revoked_unacked_lease_ids: Vec<String>,
    pub quarantined_gpu_uuids: Vec<String>,
    pub retained_gpu_claims: usize,
    pub vram_mismatches: Vec<VramReconciliationReport>,
    #[serde(default)]
    pub queued_requests: Vec<PersistedQueuedRequest>,
}

fn check_idempotency(
    conn: &Connection,
    scope: &str,
    idem_key: Option<&str>,
    req_sha256: &str,
) -> Result<Option<ComputeLease>, ComputeError> {
    let Some(key) = idem_key else {
        return Ok(None);
    };
    match lookup_idempotency_conn(conn, scope, key)? {
        Some(entry) if entry.request_sha256 == req_sha256 => Ok(Some(de_json(&entry.response_json)?)),
        Some(_) => Err(ComputeError::IdempotencyConflict {
            idempotency_key: key.to_string(),
            reason: "request payload differs from prior lease with same key".to_string(),
        }),
        None => Ok(None),
    }
}

pub(crate) fn validate_acquire_targets(
    conn: &Connection,
    req: &LeaseAcquireRequest,
    sorted_gpus: &[String],
) -> Result<Vec<(GpuRecord, u64)>, ComputeError> {
    let node = load_node(conn, &req.node_id)?.ok_or_else(|| ComputeError::NodeNotFound {
        node_id: req.node_id.clone(),
    })?;
    if !node.enabled
        || node.maintenance_mode
        || !matches!(
            node.state,
            ResourceState::Idle
                | ResourceState::Reserved
                | ResourceState::Loading
                | ResourceState::Running
        )
    {
        return Err(ComputeError::ResourceBusy {
            resource_id: req.node_id.clone(),
            reason: format!(
                "node unavailable (state={}, enabled={}, maintenance={})",
                node.state, node.enabled, node.maintenance_mode
            ),
        });
    }

    // Lock/check target GPUs in deterministic lexicographic order to avoid deadlocks.
    let mut gpu_records = Vec::with_capacity(sorted_gpus.len());
    for gpu_uuid in sorted_gpus {
        let gpu = load_gpu(conn, gpu_uuid)?.ok_or_else(|| ComputeError::GpuNotFound {
            gpu_uuid: gpu_uuid.clone(),
        })?;
        if gpu.node_id != req.node_id {
            return Err(ComputeError::InvalidRequest {
                field: "gpu_uuids".to_string(),
                reason: format!(
                    "GPU {gpu_uuid} belongs to node {}, not {}",
                    gpu.node_id, req.node_id
                ),
            });
        }
        let gpu_allowed = if req.exclusive {
            gpu.state == ResourceState::Idle
        } else {
            matches!(
                gpu.state,
                ResourceState::Idle
                    | ResourceState::Reserved
                    | ResourceState::Loading
                    | ResourceState::Running
            )
        };
        if !gpu_allowed {
            return Err(ComputeError::ResourceBusy {
                resource_id: gpu_uuid.clone(),
                reason: format!("GPU state {} cannot accept lease", gpu.state),
            });
        }
        let (blocking_ids, claimed_vram, any_exclusive) = blocking_gpu_claims(conn, gpu_uuid)?;
        if any_exclusive || (req.exclusive && !blocking_ids.is_empty()) {
            return Err(ComputeError::ResourceBusy {
                resource_id: gpu_uuid.clone(),
                reason: format!(
                    "GPU blocked by unacked/active lease(s): {}",
                    blocking_ids.join(",")
                ),
            });
        }
        let effective_reserved = gpu.reserved_vram_mib.max(claimed_vram);
        let free_vram = gpu.vram_available_mib.saturating_sub(effective_reserved);
        if free_vram < req.reserved_vram_mib {
            return Err(ComputeError::InsufficientVram {
                required_mib: req.reserved_vram_mib,
                available_mib: free_vram,
            });
        }
        gpu_records.push((gpu, effective_reserved));
    }
    Ok(gpu_records)
}

pub(crate) fn persist_acquired_lease_no_idem(
    conn: &Connection,
    req: &LeaseAcquireRequest,
    sorted_gpus: Vec<String>,
    gpu_records: Vec<(GpuRecord, u64)>,
    now_ms: u64,
) -> Result<ComputeLease, ComputeError> {
    let fencing_token = next_fencing_token(conn, now_ms)?;
    let expires_at_ms = now_ms.saturating_add(req.ttl_ms);
    let grace_deadline_ms = expires_at_ms.saturating_add(req.grace_period_ms);
    let lease = ComputeLease {
        lease_id: req.lease_id.clone(),
        request_id: req.request_id.clone(),
        task_id: req.task_id.clone(),
        project_id: req.project_id.clone(),
        owner_id: req.owner_id.clone(),
        caller: req.caller,
        node_id: req.node_id.clone(),
        gpu_uuids: sorted_gpus,
        resource_type: req.resource_type.clone(),
        cpu_cores: req.cpu_cores,
        memory_mib: req.memory_mib,
        reserved_vram_mib: req.reserved_vram_mib,
        priority: req.priority,
        model_id: req.model_id.clone(),
        created_at_ms: now_ms,
        expires_at_ms,
        last_heartbeat_ms: now_ms,
        grace_deadline_ms,
        preemptible: req.preemptible,
        checkpoint_supported: req.checkpoint_supported,
        generation: 1,
        fencing_token,
        state: LeaseState::Active,
        worker_release_acked: false,
        worker_release_ack_at_ms: None,
        release_reason: None,
        idempotency_key: req.idempotency_key.clone(),
        kernel_run_id: req.kernel_run_id.clone(),
        preempt_round: 0,
        drain_requested_at_ms: None,
        drain_deadline_ms: None,
        checkpoint_ref: None,
        drain_advisory: None,
        worker_stop_confirmed: false,
        worker_stopped_new_batch_at_ms: None,
        last_valid_exec_at_ms: None,
        device_release_verified: false,
        device_verified_at_ms: None,
        device_verification_status: None,
        device_verification_id: None,
        device_verification_reason: None,
    };
    save_lease(conn, &lease)?;
    for (mut gpu, effective_reserved) in gpu_records {
        conn.execute(
            "INSERT INTO aecp_lease_gpus (lease_id, gpu_uuid, exclusive, reserved_vram_mib) \
             VALUES (?1, ?2, ?3, ?4)",
            params![
                lease.lease_id,
                gpu.gpu_uuid,
                i64::from(req.exclusive),
                to_i64(req.reserved_vram_mib, "reserved_vram_mib")?,
            ],
        )
        .map_err(sqlite_err)?;
        gpu.reserved_vram_mib = effective_reserved.saturating_add(req.reserved_vram_mib);
        if !gpu.active_leases.iter().any(|id| id == &lease.lease_id) {
            gpu.active_leases.push(lease.lease_id.clone());
        }
        if gpu.state == ResourceState::Idle {
            gpu.state = ResourceState::Reserved;
            gpu.generation = gpu.generation.saturating_add(1);
            insert_transition(
                conn,
                &StateTransitionRecord::for_resource(
                    "gpu",
                    &gpu.gpu_uuid,
                    ResourceState::Idle,
                    ResourceState::Reserved,
                    now_ms,
                    "lease acquired",
                    Some(lease.task_id.clone()),
                    Some(lease.lease_id.clone()),
                    "lease_engine",
                    false,
                ),
            )?;
        }
        save_gpu(conn, &gpu)?;
    }
    audit_lease(
        conn,
        &lease.lease_id,
        "NONE",
        LeaseState::Active,
        now_ms,
        "lease acquired",
        Some(&lease.task_id),
        "lease_engine",
    )?;
    Ok(lease)
}

fn revoke_lease_on_grace_timeout(
    conn: &Connection,
    lease: &mut ComputeLease,
    now_ms: u64,
    report: &mut ReapReport,
) -> Result<(), ComputeError> {
    let from = lease.state;
    lease.state = LeaseState::Revoked;
    lease.release_reason = Some("grace_deadline_exceeded_without_worker_ack".to_string());
    save_lease(conn, lease)?;
    audit_lease(
        conn,
        &lease.lease_id,
        from.as_str(),
        LeaseState::Revoked,
        now_ms,
        "grace_deadline_exceeded_without_worker_ack",
        Some(&lease.task_id),
        "lease_reaper",
    )?;
    let quarantined = quarantine_gpus_for_lease(
        conn,
        lease,
        now_ms,
        "lease revoked without worker release ack",
        "lease_reaper",
    )?;
    let _ = record_timeline_event_conn(
        conn,
        "LEASE_REVOKED",
        now_ms,
        Some(&lease.task_id),
        Some(&lease.lease_id),
        None,
        Some(&lease.node_id),
        &serde_json::json!({ "reason": "grace_deadline_exceeded_without_worker_ack" }),
    )?;
    for gpu_uuid in &quarantined {
        let _ = record_timeline_event_conn(
            conn,
            "GPU_QUARANTINED",
            now_ms,
            Some(&lease.task_id),
            Some(&lease.lease_id),
            Some(gpu_uuid),
            Some(&lease.node_id),
            &serde_json::json!({ "reason": "grace_deadline_exceeded_without_worker_ack" }),
        )?;
    }
    if let Some(mut job) = load_job(conn, &lease.task_id)?
        && !job.state.is_terminal()
        && job.lease_id.as_deref() == Some(lease.lease_id.as_str())
    {
        let job_from = job.state;
        job.state = ComputeJobState::UnknownOutcome;
        job.updated_at_ms = job.updated_at_ms.max(now_ms);
        job.completed_at_ms = Some(now_ms);
        job.error_code = Some("lease_revoked".to_string());
        job.error_message = Some("grace_deadline_exceeded_without_worker_ack".to_string());
        save_job(conn, &job)?;
        insert_transition(
            conn,
            &StateTransitionRecord {
                entity_kind: "job".to_string(),
                entity_id: job.job_id.clone(),
                from_state: job_from.as_str().to_string(),
                to_state: ComputeJobState::UnknownOutcome.as_str().to_string(),
                timestamp_ms: now_ms,
                reason: "grace_deadline_exceeded_without_worker_ack".to_string(),
                task_id: Some(job.request_id.clone()),
                lease_id: Some(lease.lease_id.clone()),
                source: "lease_reaper".to_string(),
                verified: false,
            },
        )?;
    }
    report.quarantined_gpu_uuids.extend(quarantined);
    report.revoked_lease_ids.push(lease.lease_id.clone());
    Ok(())
}

fn reap_expired_leases_conn(conn: &Connection, now_ms: u64) -> Result<ReapReport, ComputeError> {
    let mut stmt = conn
        .prepare(
            "SELECT record_json FROM aecp_leases \
             WHERE state IN ('RESERVED', 'ACTIVE', 'PREEMPT_REQUESTED', 'RELEASING', 'EXPIRED') \
             ORDER BY lease_id ASC",
        )
        .map_err(sqlite_err)?;
    let leases: Vec<ComputeLease> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sqlite_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_err)?
        .into_iter()
        .map(|raw| de_json(&raw))
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);

    let mut report = ReapReport::default();
    for mut lease in leases {
        if lease.worker_release_acked
            && (lease.is_expired(now_ms) || lease.state == LeaseState::Expired)
        {
            let from = lease.state;
            lease.state = LeaseState::Released;
            save_lease(conn, &lease)?;
            release_gpu_claims(conn, &lease, now_ms, "expired_and_acked")?;
            audit_lease(
                conn,
                &lease.lease_id,
                from.as_str(),
                LeaseState::Released,
                now_ms,
                "expired_and_acked",
                Some(&lease.task_id),
                "lease_reaper",
            )?;
            report.released_lease_ids.push(lease.lease_id);
        } else if !lease.worker_release_acked && now_ms >= lease.grace_deadline_ms {
            revoke_lease_on_grace_timeout(conn, &mut lease, now_ms, &mut report)?;
        } else if !lease.worker_release_acked
            && lease.is_expired(now_ms)
            && !matches!(
                lease.state,
                LeaseState::Expired | LeaseState::PreemptRequested | LeaseState::Releasing
            )
        {
            let from = lease.state;
            lease.state = LeaseState::Expired;
            lease.release_reason = Some("lease_expired_awaiting_worker_ack".to_string());
            save_lease(conn, &lease)?;
            audit_lease(
                conn,
                &lease.lease_id,
                from.as_str(),
                LeaseState::Expired,
                now_ms,
                "lease_expired_awaiting_worker_ack",
                Some(&lease.task_id),
                "lease_reaper",
            )?;
            let _ = record_timeline_event_conn(
                conn,
                "LEASE_EXPIRED",
                now_ms,
                Some(&lease.task_id),
                Some(&lease.lease_id),
                None,
                Some(&lease.node_id),
                &serde_json::json!({ "expires_at_ms": lease.expires_at_ms }),
            )?;
            report.expired_lease_ids.push(lease.lease_id);
        }
    }
    Ok(report)
}

impl ComputeStore {
    /// Atomically acquires a fenced lease inside `BEGIN IMMEDIATE`, locking GPUs in lexicographic order.
    pub fn acquire_lease(
        &mut self,
        req: &LeaseAcquireRequest,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        req.validate()?;
        let sorted_gpus = req.sorted_unique_gpus();
        let req_sha256 = req.request_fingerprint()?;
        let scope = idempotency_scope(req.caller, &req.project_id, IDEM_OP_ACQUIRE);
        let tx = self.begin_immediate()?;
        if let Some(replayed) =
            check_idempotency(&tx, &scope, req.idempotency_key.as_deref(), &req_sha256)?
        {
            tx.commit().map_err(sqlite_err)?;
            return Ok(replayed);
        }
        let gpu_records = validate_acquire_targets(&tx, req, &sorted_gpus)?;
        let lease = persist_acquired_lease_no_idem(&tx, req, sorted_gpus, gpu_records, now_ms)?;
        if let Some(ref idem_key) = req.idempotency_key {
            let response_json = ser_json(&lease)?;
            record_idempotency_conn(&tx, &scope, idem_key, &req_sha256, &response_json, now_ms)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(lease)
    }

    /// Renews an active lease using strict `(lease_id, generation, fencing_token)` CAS.
    pub fn renew_lease(
        &mut self,
        lease_id: &str,
        generation: u64,
        fencing_token: u64,
        extend_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        self.renew_lease_v101(
            lease_id,
            None,
            None,
            None,
            generation,
            fencing_token,
            extend_ttl_ms,
            now_ms,
        )
    }

    /// AECP V1.0.1 heartbeat/renew enforcing §6 ordering and non-extending drain notifications.
    #[allow(clippy::too_many_arguments)]
    pub fn renew_lease_v101(
        &mut self,
        lease_id: &str,
        caller: Option<CallerSystem>,
        project_id: Option<&str>,
        job_id: Option<&str>,
        generation: u64,
        fencing_token: u64,
        extend_ttl_ms: u64,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut lease = load_lease(&tx, lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
            lease_id: lease_id.to_string(),
        })?;
        if let Some(c) = caller
            && lease.caller != c
        {
            return Err(ComputeError::PermissionDenied {
                caller: c.to_string(),
                action: "renew_lease".to_string(),
                reason: format!("lease {} belongs to caller {}", lease.lease_id, lease.caller),
            });
        }
        if let Some(p) = project_id
            && lease.project_id != p
        {
            return Err(ComputeError::PermissionDenied {
                caller: caller
                    .map(|c| c.as_str().to_string())
                    .unwrap_or_else(|| "unknown".to_string()),
                action: "renew_lease".to_string(),
                reason: format!(
                    "lease {} belongs to project {}, not {p}",
                    lease.lease_id, lease.project_id
                ),
            });
        }
        if let Some(j) = job_id
            && lease.task_id != j
        {
            return Err(ComputeError::PermissionDenied {
                caller: caller
                    .map(|c| c.as_str().to_string())
                    .unwrap_or_else(|| "unknown".to_string()),
                action: "renew_lease".to_string(),
                reason: format!(
                    "lease {} is bound to task {}, not job {j}",
                    lease.lease_id, lease.task_id
                ),
            });
        }

        // §6 order: expired/revoked/released => 410 (never resurrect!).
        // Allow drain-window heartbeats on PreemptRequested/Releasing until grace_deadline_ms.
        let in_drain_grace = matches!(
            lease.state,
            LeaseState::PreemptRequested | LeaseState::Releasing
        ) && now_ms < lease.grace_deadline_ms;
        if matches!(
            lease.state,
            LeaseState::Released | LeaseState::Revoked | LeaseState::Expired
        ) || (!in_drain_grace && lease.is_expired(now_ms))
        {
            return Err(ComputeError::LeaseExpired {
                lease_id: lease.lease_id,
                expires_at_ms: lease.expires_at_ms,
                now_ms,
            });
        }

        // PreemptRequested: accept current generation or immediate pre-preempt generation with
        // matching fencing_token, return authoritative drain info WITHOUT extending TTL.
        if lease.state == LeaseState::PreemptRequested {
            let gen_ok = generation >= 1
                && (generation == lease.generation
                    || generation == lease.generation.saturating_sub(1));
            if fencing_token == lease.fencing_token && gen_ok {
                tx.commit().map_err(sqlite_err)?;
                return Ok(lease);
            }
            return Err(ComputeError::FencingTokenStale {
                lease_id: lease.lease_id,
                expected_generation: lease.generation,
                actual_generation: generation,
                expected_fencing_token: lease.fencing_token,
                actual_fencing_token: fencing_token,
            });
        }

        check_fencing_cas(&lease, generation, fencing_token)?;
        if lease.state == LeaseState::Releasing {
            tx.commit().map_err(sqlite_err)?;
            return Ok(lease);
        }

        let grace_window = lease.grace_deadline_ms.saturating_sub(lease.expires_at_ms);
        let new_expires = lease.expires_at_ms.max(now_ms).saturating_add(extend_ttl_ms);
        lease.expires_at_ms = new_expires;
        lease.grace_deadline_ms = new_expires.saturating_add(grace_window);
        lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
        save_lease(&tx, &lease)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(lease)
    }

    /// Marks a preemptible non-P0 lease as `PREEMPT_REQUESTED` with a new round and generation.
    pub fn request_preempt(
        &mut self,
        lease_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut lease = load_lease(&tx, lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
            lease_id: lease_id.to_string(),
        })?;
        if lease.priority == ComputePriority::P0 || !lease.preemptible {
            return Err(ComputeError::NotPreemptible {
                lease_id: lease.lease_id,
                reason: format!("priority={} preemptible={}", lease.priority, lease.preemptible),
            });
        }
        if !lease.state.can_transition_to(LeaseState::PreemptRequested) {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "lease".to_string(),
                entity_id: lease.lease_id,
                from: lease.state.to_string(),
                to: LeaseState::PreemptRequested.to_string(),
                reason: "lease cannot be preempted in its current state".to_string(),
            });
        }
        let from = lease.state;
        let grace_window = lease.grace_deadline_ms.saturating_sub(lease.expires_at_ms).max(1);
        let deadline = now_ms.saturating_add(grace_window);
        lease.state = LeaseState::PreemptRequested;
        lease.preempt_round = lease.preempt_round.saturating_add(1);
        lease.generation = lease.generation.saturating_add(1);
        lease.drain_requested_at_ms = Some(now_ms);
        lease.drain_deadline_ms = Some(deadline);
        lease.grace_deadline_ms = deadline;
        lease.drain_advisory = Some(reason.to_string());
        lease.release_reason = Some(reason.to_string());
        lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
        save_lease(&tx, &lease)?;
        if let Some(mut job) = load_job(&tx, &lease.task_id)? {
            job.preempt_round = lease.preempt_round;
            job.updated_at_ms = job.updated_at_ms.max(now_ms);
            save_job(&tx, &job)?;
        }
        audit_lease(
            &tx,
            &lease.lease_id,
            from.as_str(),
            LeaseState::PreemptRequested,
            now_ms,
            reason,
            Some(&lease.task_id),
            "preemption",
        )?;
        let _ = record_timeline_event_conn(
            &tx,
            "PREEMPT_REQUESTED",
            now_ms,
            Some(&lease.task_id),
            Some(&lease.lease_id),
            None,
            Some(&lease.node_id),
            &serde_json::json!({
                "preempt_round": lease.preempt_round,
                "generation": lease.generation,
                "fencing_token": lease.fencing_token,
                "drain_deadline_ms": lease.drain_deadline_ms,
                "reason": reason,
            }),
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok(lease)
    }

    /// Rejects late or stale-fencing worker result submissions before committing side effects.
    pub fn submit_result_check(
        &self,
        lease_id: &str,
        generation: u64,
        fencing_token: u64,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        let lease =
            load_lease(&self.conn, lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
                lease_id: lease_id.to_string(),
            })?;
        check_fencing_cas(&lease, generation, fencing_token)?;
        if matches!(
            lease.state,
            LeaseState::Released | LeaseState::Revoked | LeaseState::Expired
        ) || lease.is_expired(now_ms)
        {
            return Err(ComputeError::LeaseExpired {
                lease_id: lease.lease_id,
                expires_at_ms: lease.expires_at_ms,
                now_ms,
            });
        }
        Ok(lease)
    }

    /// Records explicit worker release acknowledgement and releases GPU reservations safely.
    pub fn ack_release(
        &mut self,
        lease_id: &str,
        generation: u64,
        fencing_token: u64,
        reason: &str,
        now_ms: u64,
    ) -> Result<ComputeLease, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut lease = load_lease(&tx, lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
            lease_id: lease_id.to_string(),
        })?;
        check_fencing_cas(&lease, generation, fencing_token)?;
        if lease.worker_release_acked && lease.state == LeaseState::Released {
            tx.commit().map_err(sqlite_err)?;
            return Ok(lease);
        }
        let from = lease.state;
        lease.worker_release_acked = true;
        lease.worker_release_ack_at_ms = Some(now_ms);
        lease.release_reason = Some(reason.to_string());
        lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
        if lease.state != LeaseState::Revoked {
            lease.state = LeaseState::Released;
        }
        save_lease(&tx, &lease)?;
        release_gpu_claims(&tx, &lease, now_ms, reason)?;
        if from != lease.state {
            audit_lease(
                &tx,
                &lease.lease_id,
                from.as_str(),
                lease.state,
                now_ms,
                reason,
                Some(&lease.task_id),
                "worker_ack",
            )?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(lease)
    }

    /// Sweeps expired leases, retaining unacked claims and quarantining GPUs past grace deadline.
    pub fn reap_expired_leases(&mut self, now_ms: u64) -> Result<ReapReport, ComputeError> {
        let tx = self.begin_immediate()?;
        let report = reap_expired_leases_conn(&tx, now_ms)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(report)
    }

    /// Reconciles leases against `now_ms`, quarantines overdue GPUs, and loads queued requests.
    pub fn recover_on_restart(&mut self, now_ms: u64) -> Result<LeaseRecoveryReport, ComputeError> {
        let tx = self.begin_immediate()?;
        // Never resurrect expired leases; sweep overdue unacked leases before reporting state.
        let _reap = reap_expired_leases_conn(&tx, now_ms)?;

        let mut stmt = tx
            .prepare(
                "SELECT record_json FROM aecp_leases \
                 WHERE state != 'RELEASED' OR worker_release_acked = 0 \
                 ORDER BY lease_id ASC",
            )
            .map_err(sqlite_err)?;
        let leases: Vec<ComputeLease> = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sqlite_err)?
            .into_iter()
            .map(|raw| de_json(&raw))
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);

        let mut report = LeaseRecoveryReport::default();
        for lease in leases {
            match lease.state {
                LeaseState::Active => report.active_lease_ids.push(lease.lease_id),
                LeaseState::Reserved => report.reserved_lease_ids.push(lease.lease_id),
                LeaseState::PreemptRequested => {
                    report.preempt_requested_lease_ids.push(lease.lease_id);
                }
                LeaseState::Releasing => report.releasing_lease_ids.push(lease.lease_id),
                LeaseState::Expired if !lease.worker_release_acked => {
                    report.expired_unacked_lease_ids.push(lease.lease_id);
                }
                LeaseState::Revoked if !lease.worker_release_acked => {
                    report.revoked_unacked_lease_ids.push(lease.lease_id);
                }
                _ => {}
            }
        }
        let retained: i64 = tx
            .query_row("SELECT COUNT(*) FROM aecp_lease_gpus", [], |row| row.get(0))
            .map_err(sqlite_err)?;
        report.retained_gpu_claims = usize::try_from(from_i64(retained)).unwrap_or(usize::MAX);

        let mut q_stmt = tx
            .prepare(
                "SELECT gpu_uuid FROM aecp_gpus WHERE state = 'QUARANTINED' ORDER BY gpu_uuid ASC",
            )
            .map_err(sqlite_err)?;
        report.quarantined_gpu_uuids = q_stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sqlite_err)?;
        drop(q_stmt);

        report.vram_mismatches = reconcile_gpu_vram_conn(&tx)?
            .into_iter()
            .filter(|r| !r.consistent)
            .collect();
        report.queued_requests = list_queued_requests_conn(&tx)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(report)
    }

    pub fn get_lease(&self, lease_id: &str) -> Result<Option<ComputeLease>, ComputeError> {
        load_lease(&self.conn, lease_id)
    }

    pub fn list_leases(
        &self,
        state_filter: Option<LeaseState>,
        node_id: Option<&str>,
    ) -> Result<Vec<ComputeLease>, ComputeError> {
        let mut sql = String::from("SELECT record_json FROM aecp_leases WHERE 1=1");
        let mut bound: Vec<String> = Vec::new();
        if let Some(state) = state_filter {
            sql.push_str(" AND state = ?");
            bound.push(state.as_str().to_string());
        }
        if let Some(node) = node_id {
            sql.push_str(" AND node_id = ?");
            bound.push(node.to_string());
        }
        sql.push_str(" ORDER BY fencing_token ASC, lease_id ASC");
        let mut stmt = self.conn.prepare(&sql).map_err(sqlite_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(bound.iter()), |row| {
                row.get::<_, String>(0)
            })
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }
}
