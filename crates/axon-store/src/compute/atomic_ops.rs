//! AECP V1.0.1 atomic job/lease commit, cancellation, unified release/preempt-ack, and queue recovery.

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeJobState, ComputeLease,
    DeviceVerificationRecord, LeaseState, StateTransitionRecord, WorkerStopEvidence,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::ComputeStore;
use super::idempotency::record_idempotency_conn;
use super::jobs::{load_job, save_job};
use super::leases::{
    LeaseAcquireRequest, PersistedQueuedRequest, persist_acquired_lease_no_idem,
    validate_acquire_targets,
};
use super::schema::{
    audit_lease, check_fencing_cas, from_i64, insert_transition, load_lease,
    quarantine_gpus_for_lease, release_gpu_claims, save_lease, ser_json, sqlite_err, to_i64,
};
use super::telemetry::{
    COUNTER_IDEMPOTENCY_HIT, increment_counter_conn, record_timeline_event_conn,
    save_device_verification_conn,
};

/// Unified release / preempt-ack request handled by [`ComputeStore::ack_release_v101`].
///
/// Raw client `device_release_verified` flags are forbidden; verification outcome comes strictly
/// from server-produced [`DeviceVerificationRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseAckRequest {
    pub lease_id: String,
    pub caller: Option<CallerSystem>,
    pub project_id: Option<String>,
    pub job_id: Option<String>,
    pub generation: u64,
    pub fencing_token: u64,
    pub is_preempt_ack: bool,
    pub preempt_round: Option<u64>,
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub worker_stop_evidence: Option<WorkerStopEvidence>,
    pub verification: DeviceVerificationRecord,
    pub reason: String,
}

/// Structured outcome returned by [`ComputeStore::ack_release_v101`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseAckOutcome {
    pub lease: ComputeLease,
    pub replayed: bool,
    pub quarantined: bool,
    pub quarantined_gpu_uuids: Vec<String>,
    pub device_verification: Option<DeviceVerificationRecord>,
}

/// Result returned by [`ComputeStore::cancel_job_atomic`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelJobOutcome {
    pub job: ComputeJobRecord,
    pub lease: Option<ComputeLease>,
    pub already_terminal: bool,
    pub gpu_released: bool,
    pub release_required: bool,
}

pub(crate) fn list_queued_requests_conn(
    conn: &Connection,
) -> Result<Vec<PersistedQueuedRequest>, ComputeError> {
    let mut stmt = conn
        .prepare(
            "SELECT job_id, request_json, created_at_ms FROM aecp_queued_requests \
             ORDER BY created_at_ms ASC, job_id ASC",
        )
        .map_err(sqlite_err)?;
    let rows = stmt
        .query_map([], |row| {
            Ok(PersistedQueuedRequest {
                job_id: row.get(0)?,
                request_json: row.get(1)?,
                created_at_ms: from_i64(row.get(2)?),
            })
        })
        .map_err(sqlite_err)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row.map_err(sqlite_err)?);
    }
    Ok(out)
}

fn verify_lease_ownership(
    lease: &ComputeLease,
    caller: Option<CallerSystem>,
    project_id: Option<&str>,
    job_id: Option<&str>,
    action: &str,
) -> Result<(), ComputeError> {
    if let Some(c) = caller
        && lease.caller != c
    {
        return Err(ComputeError::PermissionDenied {
            caller: c.to_string(),
            action: action.to_string(),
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
            action: action.to_string(),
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
            action: action.to_string(),
            reason: format!(
                "lease {} is bound to task {}, not job {j}",
                lease.lease_id, lease.task_id
            ),
        });
    }
    Ok(())
}

fn validate_release_ack_state(
    lease: &ComputeLease,
    req: &ReleaseAckRequest,
    now_ms: u64,
) -> Result<(), ComputeError> {
    let in_drain_grace = matches!(
        lease.state,
        LeaseState::PreemptRequested | LeaseState::Releasing
    ) && now_ms < lease.grace_deadline_ms;
    if matches!(
        lease.state,
        LeaseState::Expired | LeaseState::Revoked | LeaseState::Released
    ) || (!in_drain_grace && lease.is_expired(now_ms))
    {
        return Err(ComputeError::LeaseExpired {
            lease_id: lease.lease_id.clone(),
            expires_at_ms: lease.expires_at_ms,
            now_ms,
        });
    }
    if req.is_preempt_ack {
        if lease.state != LeaseState::PreemptRequested {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "lease".to_string(),
                entity_id: lease.lease_id.clone(),
                from: lease.state.to_string(),
                to: LeaseState::Released.to_string(),
                reason: "preempt-ack requires lease to be in PREEMPT_REQUESTED state".to_string(),
            });
        }
        let Some(round) = req.preempt_round else {
            return Err(ComputeError::InvalidRequest {
                field: "preempt_round".to_string(),
                reason: "preempt-ack requires preempt_round".to_string(),
            });
        };
        if round != lease.preempt_round {
            return Err(ComputeError::FencingTokenStale {
                lease_id: lease.lease_id.clone(),
                expected_generation: lease.generation,
                actual_generation: req.generation,
                expected_fencing_token: lease.fencing_token,
                actual_fencing_token: req.fencing_token,
            });
        }
    }
    check_fencing_cas(lease, req.generation, req.fencing_token)
}

fn apply_unverified_release(
    conn: &Connection,
    lease: &mut ComputeLease,
    req: &ReleaseAckRequest,
    from: LeaseState,
    now_ms: u64,
) -> Result<Vec<String>, ComputeError> {
    // Keep lease unacked & GPU claims retained; quarantine GPUs so they cannot return IDLE.
    lease.state = LeaseState::Releasing;
    lease.worker_release_acked = false;
    save_lease(conn, lease)?;
    let quarantined = quarantine_gpus_for_lease(
        conn,
        lease,
        now_ms,
        req.verification
            .failure_reason
            .as_deref()
            .unwrap_or("device release unverified; GPU quarantined pending verification"),
        "worker_ack_v101",
    )?;
    if from != lease.state {
        audit_lease(
            conn,
            &lease.lease_id,
            from.as_str(),
            lease.state,
            now_ms,
            &req.reason,
            Some(&lease.task_id),
            "worker_ack_v101",
        )?;
    }
    let _ = record_timeline_event_conn(
        conn,
        "DEVICE_RELEASE_UNVERIFIED",
        now_ms,
        Some(&lease.task_id),
        Some(&lease.lease_id),
        None,
        Some(&lease.node_id),
        &serde_json::json!({
            "verification_id": req.verification.verification_id,
            "status": req.verification.status.as_str(),
            "failure_reason": req.verification.failure_reason,
            "conflict_detail": req.verification.conflict_detail,
            "quarantined_gpu_uuids": quarantined,
        }),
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
            &serde_json::json!({
                "verification_id": req.verification.verification_id,
                "status": req.verification.status.as_str(),
                "reason": req.reason,
            }),
        )?;
    }
    if let Some(mut job) = load_job(conn, &lease.task_id)? {
        if req.checkpoint_ref.is_some() {
            job.checkpoint_ref = req.checkpoint_ref.clone();
        }
        job.updated_at_ms = job.updated_at_ms.max(now_ms);
        save_job(conn, &job)?;
    }
    Ok(quarantined)
}

fn stamp_lease_verification(lease: &mut ComputeLease, req: &ReleaseAckRequest) {
    lease.worker_stop_confirmed = req.verification.worker_stop_confirmed;
    if let Some(ref ev) = req.worker_stop_evidence {
        if ev.stopped_at_ms.is_some() {
            lease.worker_stopped_new_batch_at_ms = ev.stopped_at_ms;
        }
        if ev.last_valid_exec_at_ms.is_some() {
            lease.last_valid_exec_at_ms = ev.last_valid_exec_at_ms;
        }
    }
    lease.device_release_verified = req.verification.verified;
    lease.device_verified_at_ms = Some(req.verification.verified_at_ms);
    lease.device_verification_status = Some(req.verification.status);
    lease.device_verification_id = Some(req.verification.verification_id.clone());
    lease.device_verification_reason = req
        .verification
        .failure_reason
        .clone()
        .or_else(|| req.verification.conflict_detail.clone());
}

fn record_verified_release_timeline(
    conn: &Connection,
    lease: &ComputeLease,
    req: &ReleaseAckRequest,
    now_ms: u64,
) -> Result<(), ComputeError> {
    if let Some(stopped_at) = lease.worker_stopped_new_batch_at_ms {
        let _ = record_timeline_event_conn(
            conn,
            "WORKER_STOPPED_NEW_BATCH",
            stopped_at,
            Some(&lease.task_id),
            Some(&lease.lease_id),
            None,
            Some(&lease.node_id),
            &serde_json::json!({
                "preempt_round": lease.preempt_round,
                "generation": lease.generation,
                "fencing_token": lease.fencing_token,
            }),
        )?;
    }
    let _ = record_timeline_event_conn(
        conn,
        "WORKER_STOP_ACK",
        now_ms,
        Some(&lease.task_id),
        Some(&lease.lease_id),
        None,
        Some(&lease.node_id),
        &serde_json::json!({
            "is_preempt_ack": req.is_preempt_ack,
            "preempt_round": lease.preempt_round,
            "checkpoint_ref": lease.checkpoint_ref,
            "evidence_id": req.verification.evidence_id,
        }),
    )?;
    let single_gpu = (lease.gpu_uuids.len() == 1).then(|| lease.gpu_uuids[0].as_str());
    let _ = record_timeline_event_conn(
        conn,
        "DEVICE_RELEASE_VERIFIED",
        now_ms,
        Some(&lease.task_id),
        Some(&lease.lease_id),
        single_gpu,
        Some(&lease.node_id),
        &serde_json::json!({
            "verification_id": req.verification.verification_id,
            "status": req.verification.status.as_str(),
            "verifier_mode": req.verification.verifier_mode,
            "gpu_uuids": lease.gpu_uuids,
        }),
    )?;
    Ok(())
}

fn sync_job_after_verified_release(
    conn: &Connection,
    lease: &ComputeLease,
    req: &ReleaseAckRequest,
    now_ms: u64,
) -> Result<(), ComputeError> {
    let Some(mut job) = load_job(conn, &lease.task_id)? else {
        return Ok(());
    };
    if req.checkpoint_ref.is_some() {
        job.checkpoint_ref = req.checkpoint_ref.clone();
    }
    job.updated_at_ms = job.updated_at_ms.max(now_ms);
    if !job.state.is_terminal() {
        let job_from = job.state;
        let source = if req.is_preempt_ack {
            job.state = ComputeJobState::Paused;
            job.lease_id = None;
            job.node_id = None;
            job.gpu_uuids.clear();
            job.error_message = Some(req.reason.clone());
            "preempt_ack"
        } else {
            job.state = ComputeJobState::Completed;
            job.completed_at_ms = Some(now_ms);
            "lease_release"
        };
        insert_transition(
            conn,
            &StateTransitionRecord {
                entity_kind: "job".to_string(),
                entity_id: job.job_id.clone(),
                from_state: job_from.as_str().to_string(),
                to_state: job.state.as_str().to_string(),
                timestamp_ms: now_ms,
                reason: req.reason.clone(),
                task_id: Some(job.request_id.clone()),
                lease_id: Some(lease.lease_id.clone()),
                source: source.to_string(),
                verified: true,
            },
        )?;
    }
    save_job(conn, &job)
}

fn cancel_unbound_job(
    conn: &Connection,
    job: &mut ComputeJobRecord,
    reason: &str,
    now_ms: u64,
) -> Result<CancelJobOutcome, ComputeError> {
    let from = job.state;
    job.state = ComputeJobState::Cancelled;
    job.updated_at_ms = job.updated_at_ms.max(now_ms);
    job.completed_at_ms = Some(now_ms);
    job.error_code = Some("cancelled".to_string());
    job.error_message = Some(reason.to_string());
    save_job(conn, job)?;
    conn.execute(
        "DELETE FROM aecp_queued_requests WHERE job_id = ?1",
        params![job.job_id],
    )
    .map_err(sqlite_err)?;
    insert_transition(
        conn,
        &StateTransitionRecord {
            entity_kind: "job".to_string(),
            entity_id: job.job_id.clone(),
            from_state: from.as_str().to_string(),
            to_state: ComputeJobState::Cancelled.as_str().to_string(),
            timestamp_ms: now_ms,
            reason: reason.to_string(),
            task_id: Some(job.request_id.clone()),
            lease_id: None,
            source: "cancel_job".to_string(),
            verified: false,
        },
    )?;
    Ok(CancelJobOutcome {
        job: job.clone(),
        lease: None,
        already_terminal: false,
        gpu_released: false,
        release_required: false,
    })
}

fn cancel_bound_job(
    conn: &Connection,
    job: &mut ComputeJobRecord,
    binding_fencing: Option<(&str, u64, u64)>,
    reason: &str,
    now_ms: u64,
) -> Result<CancelJobOutcome, ComputeError> {
    let Some((req_lease_id, req_gen, req_token)) = binding_fencing else {
        return Err(ComputeError::InvalidRequest {
            field: "lease_id/generation/fencing_token".to_string(),
            reason: "bound job cancellation requires lease_id, generation, and fencing_token"
                .to_string(),
        });
    };
    if req_lease_id.trim().is_empty() || req_gen == 0 || req_token == 0 {
        return Err(ComputeError::InvalidRequest {
            field: "lease_id/generation/fencing_token".to_string(),
            reason: "lease_id must be non-empty and dual fencing values must be >= 1".to_string(),
        });
    }
    let bound_lease_id = job.lease_id.clone().unwrap_or_default();
    if req_lease_id != bound_lease_id {
        let (expected_gen, expected_tok) = load_lease(conn, &bound_lease_id)?
            .map(|l| (l.generation, l.fencing_token))
            .unwrap_or((0, 0));
        return Err(ComputeError::FencingTokenStale {
            lease_id: req_lease_id.to_string(),
            expected_generation: expected_gen,
            actual_generation: req_gen,
            expected_fencing_token: expected_tok,
            actual_fencing_token: req_token,
        });
    }
    let mut lease =
        load_lease(conn, &bound_lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
            lease_id: bound_lease_id.clone(),
        })?;
    verify_lease_ownership(
        &lease,
        Some(job.caller),
        Some(&job.project_id),
        Some(&job.job_id),
        "cancel_job",
    )?;
    if matches!(
        lease.state,
        LeaseState::Expired | LeaseState::Revoked | LeaseState::Released
    ) || lease.is_expired(now_ms)
    {
        return Err(ComputeError::LeaseExpired {
            lease_id: lease.lease_id,
            expires_at_ms: lease.expires_at_ms,
            now_ms,
        });
    }
    check_fencing_cas(&lease, req_gen, req_token)?;

    let lease_from = lease.state;
    let grace_window = lease
        .grace_deadline_ms
        .saturating_sub(lease.expires_at_ms)
        .max(1);
    lease.state = LeaseState::Releasing;
    lease.drain_requested_at_ms.get_or_insert(now_ms);
    lease
        .drain_deadline_ms
        .get_or_insert(now_ms.saturating_add(grace_window));
    lease.grace_deadline_ms = lease
        .grace_deadline_ms
        .max(now_ms.saturating_add(grace_window));
    lease.drain_advisory = Some(reason.to_string());
    lease.release_reason = Some(reason.to_string());
    lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
    save_lease(conn, &lease)?;
    if lease_from != lease.state {
        audit_lease(
            conn,
            &lease.lease_id,
            lease_from.as_str(),
            lease.state,
            now_ms,
            reason,
            Some(&job.job_id),
            "cancel_job",
        )?;
    }

    let job_from = job.state;
    job.state = ComputeJobState::Cancelled;
    job.updated_at_ms = job.updated_at_ms.max(now_ms);
    job.completed_at_ms = Some(now_ms);
    job.error_code = Some("cancelled".to_string());
    job.error_message = Some(reason.to_string());
    save_job(conn, job)?;
    insert_transition(
        conn,
        &StateTransitionRecord {
            entity_kind: "job".to_string(),
            entity_id: job.job_id.clone(),
            from_state: job_from.as_str().to_string(),
            to_state: ComputeJobState::Cancelled.as_str().to_string(),
            timestamp_ms: now_ms,
            reason: reason.to_string(),
            task_id: Some(job.request_id.clone()),
            lease_id: Some(lease.lease_id.clone()),
            source: "cancel_job".to_string(),
            verified: false,
        },
    )?;
    Ok(CancelJobOutcome {
        job: job.clone(),
        lease: Some(lease),
        already_terminal: false,
        gpu_released: false,
        release_required: true,
    })
}

impl ComputeStore {
    /// Unified AECP V1.0.1-R2 release and preempt-ack state machine.
    ///
    /// Verification outcome is governed strictly by `req.verification.verified` (default-deny).
    pub fn ack_release_v101(
        &mut self,
        req: &ReleaseAckRequest,
        now_ms: u64,
    ) -> Result<ReleaseAckOutcome, ComputeError> {
        if req.generation == 0 || req.fencing_token == 0 {
            return Err(ComputeError::InvalidRequest {
                field: if req.generation == 0 {
                    "generation"
                } else {
                    "fencing_token"
                }
                .to_string(),
                reason: "dual fencing fields must be >= 1".to_string(),
            });
        }
        let action = if req.is_preempt_ack {
            "preempt_ack"
        } else {
            "release"
        };
        let tx = self.begin_immediate()?;
        let mut lease =
            load_lease(&tx, &req.lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
                lease_id: req.lease_id.clone(),
            })?;
        verify_lease_ownership(
            &lease,
            req.caller,
            req.project_id.as_deref(),
            req.job_id.as_deref(),
            action,
        )?;

        if lease.state == LeaseState::Released
            && lease.worker_release_acked
            && lease.device_release_verified
        {
            let fencing_ok = lease.matches_fencing(req.generation, req.fencing_token);
            let round_ok = !req.is_preempt_ack
                || (lease.preempt_round > 0 && req.preempt_round == Some(lease.preempt_round));
            if fencing_ok && round_ok {
                let _ = increment_counter_conn(&tx, COUNTER_IDEMPOTENCY_HIT, 1)?;
                tx.commit().map_err(sqlite_err)?;
                return Ok(ReleaseAckOutcome {
                    lease,
                    replayed: true,
                    quarantined: false,
                    quarantined_gpu_uuids: Vec::new(),
                    device_verification: None,
                });
            }
            return Err(ComputeError::LeaseExpired {
                lease_id: lease.lease_id,
                expires_at_ms: lease.expires_at_ms,
                now_ms,
            });
        }

        validate_release_ack_state(&lease, req, now_ms)?;
        save_device_verification_conn(&tx, &req.verification)?;

        let from = lease.state;
        if req.checkpoint_ref.is_some() {
            lease.checkpoint_ref = req.checkpoint_ref.clone();
        }
        lease.release_reason = Some(req.reason.clone());
        lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
        stamp_lease_verification(&mut lease, req);

        if !req.verification.verified {
            let quarantined_gpu_uuids =
                apply_unverified_release(&tx, &mut lease, req, from, now_ms)?;
            tx.commit().map_err(sqlite_err)?;
            return Ok(ReleaseAckOutcome {
                lease,
                replayed: false,
                quarantined: true,
                quarantined_gpu_uuids,
                device_verification: Some(req.verification.clone()),
            });
        }

        lease.worker_release_acked = true;
        lease.worker_release_ack_at_ms = Some(now_ms);
        lease.state = LeaseState::Released;
        save_lease(&tx, &lease)?;
        release_gpu_claims(&tx, &lease, now_ms, &req.reason)?;
        if from != lease.state {
            audit_lease(
                &tx,
                &lease.lease_id,
                from.as_str(),
                lease.state,
                now_ms,
                &req.reason,
                Some(&lease.task_id),
                "worker_ack_v101",
            )?;
        }
        sync_job_after_verified_release(&tx, &lease, req, now_ms)?;
        record_verified_release_timeline(&tx, &lease, req, now_ms)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(ReleaseAckOutcome {
            lease,
            replayed: false,
            quarantined: false,
            quarantined_gpu_uuids: Vec::new(),
            device_verification: Some(req.verification.clone()),
        })
    }

    /// Atomically binds a job and acquires its lease (optionally promoting a `QUEUED` job),
    /// locking GPUs, deleting `aecp_queued_requests`, and recording scoped idempotency in one tx.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_dispatched_job_and_lease(
        &mut self,
        lease_req: &LeaseAcquireRequest,
        job: &ComputeJobRecord,
        idem_scope: &str,
        idem_key: Option<&str>,
        idem_sha256: &str,
        existing_queued_job_id: Option<&str>,
        now_ms: u64,
    ) -> Result<(ComputeJobRecord, ComputeLease), ComputeError> {
        lease_req.validate()?;
        if job.job_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "job_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        let sorted_gpus = lease_req.sorted_unique_gpus();
        let tx = self.begin_immediate()?;

        let prior_job = if let Some(qid) = existing_queued_job_id {
            let existing = load_job(&tx, qid)?.ok_or_else(|| ComputeError::JobNotFound {
                job_id: qid.to_string(),
            })?;
            if existing.state != ComputeJobState::Queued {
                return Err(ComputeError::InvalidStateTransition {
                    entity_kind: "job".to_string(),
                    entity_id: qid.to_string(),
                    from: existing.state.to_string(),
                    to: ComputeJobState::Reserving.to_string(),
                    reason: "queued job is no longer QUEUED; cannot dispatch".to_string(),
                });
            }
            Some(existing)
        } else {
            None
        };

        let gpu_records = validate_acquire_targets(&tx, lease_req, &sorted_gpus)?;
        let lease =
            persist_acquired_lease_no_idem(&tx, lease_req, sorted_gpus, gpu_records, now_ms)?;

        let mut bound_job = job.clone();
        let from_state = prior_job.as_ref().map_or(bound_job.state, |p| p.state);
        // Preserve all registered business identity fields verbatim across queue promotion.
        if let Some(ref existing) = prior_job {
            bound_job.work_id = existing.work_id.clone().or(bound_job.work_id);
            bound_job.attempt_id = existing.attempt_id.clone().or(bound_job.attempt_id);
            bound_job.input_version = existing.input_version.clone().or(bound_job.input_version);
            bound_job.model_version = existing.model_version.clone().or(bound_job.model_version);
            bound_job.chunk_range = existing.chunk_range.clone().or(bound_job.chunk_range);
            bound_job.input_digest = existing.input_digest.clone().or(bound_job.input_digest);
            bound_job.chunk_digests = existing.chunk_digests.clone().or(bound_job.chunk_digests);
            bound_job.batch_digest_algo = existing
                .batch_digest_algo
                .clone()
                .or(bound_job.batch_digest_algo);
            bound_job.target_store = existing.target_store.clone().or(bound_job.target_store);
        }
        if bound_job.state == ComputeJobState::Queued {
            bound_job.state = ComputeJobState::Reserving;
        }
        bound_job.wait_reason = None;
        bound_job.lease_id = Some(lease.lease_id.clone());
        bound_job.node_id = Some(lease.node_id.clone());
        bound_job.gpu_uuids = lease.gpu_uuids.clone();
        bound_job.started_at_ms.get_or_insert(now_ms);
        bound_job.updated_at_ms = bound_job.updated_at_ms.max(now_ms);
        save_job(&tx, &bound_job)?;

        insert_transition(
            &tx,
            &StateTransitionRecord {
                entity_kind: "job".to_string(),
                entity_id: bound_job.job_id.clone(),
                from_state: if prior_job.is_some() {
                    from_state.as_str().to_string()
                } else {
                    "NONE".to_string()
                },
                to_state: bound_job.state.as_str().to_string(),
                timestamp_ms: now_ms,
                reason: "dispatched with atomic lease binding".to_string(),
                task_id: Some(bound_job.request_id.clone()),
                lease_id: Some(lease.lease_id.clone()),
                source: "scheduler_dispatch".to_string(),
                verified: false,
            },
        )?;

        if let Some(qid) = existing_queued_job_id {
            tx.execute(
                "DELETE FROM aecp_queued_requests WHERE job_id = ?1",
                params![qid],
            )
            .map_err(sqlite_err)?;
        }

        if let Some(key) = idem_key {
            let response_json = ser_json(&serde_json::json!({
                "status": "dispatched",
                "job_id": bound_job.job_id,
                "lease_id": lease.lease_id,
                "job": bound_job,
                "lease": lease,
            }))?;
            record_idempotency_conn(&tx, idem_scope, key, idem_sha256, &response_json, now_ms)?;
        }

        tx.commit().map_err(sqlite_err)?;
        Ok((bound_job, lease))
    }

    /// Atomically persists a `QUEUED` job, its recovery request JSON, and optional idempotency row.
    pub fn commit_queued_job(
        &mut self,
        job: &ComputeJobRecord,
        req_json: &str,
        idem_scope: &str,
        idem_key: Option<&str>,
        idem_sha256: &str,
        now_ms: u64,
    ) -> Result<ComputeJobRecord, ComputeError> {
        if job.job_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "job_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if req_json.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "request_json".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        if job.state != ComputeJobState::Queued {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "job".to_string(),
                entity_id: job.job_id.clone(),
                from: job.state.to_string(),
                to: ComputeJobState::Queued.to_string(),
                reason: "commit_queued_job requires QUEUED state".to_string(),
            });
        }
        if job.lease_id.is_some() {
            return Err(ComputeError::InvalidRequest {
                field: "lease_id".to_string(),
                reason: "queued job must not hold a lease".to_string(),
            });
        }

        let tx = self.begin_immediate()?;
        save_job(&tx, job)?;
        tx.execute(
            "INSERT INTO aecp_queued_requests (job_id, request_json, created_at_ms) \
             VALUES (?1, ?2, ?3) \
             ON CONFLICT(job_id) DO UPDATE SET request_json = excluded.request_json",
            params![job.job_id, req_json, to_i64(now_ms, "now_ms")?],
        )
        .map_err(sqlite_err)?;
        insert_transition(
            &tx,
            &StateTransitionRecord {
                entity_kind: "job".to_string(),
                entity_id: job.job_id.clone(),
                from_state: "NONE".to_string(),
                to_state: ComputeJobState::Queued.as_str().to_string(),
                timestamp_ms: now_ms,
                reason: "job queued atomically".to_string(),
                task_id: Some(job.request_id.clone()),
                lease_id: None,
                source: "scheduler_queue".to_string(),
                verified: false,
            },
        )?;
        if let Some(key) = idem_key {
            let response_json = ser_json(&serde_json::json!({
                "status": "queued",
                "job_id": job.job_id,
                "job": job,
            }))?;
            record_idempotency_conn(&tx, idem_scope, key, idem_sha256, &response_json, now_ms)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(job.clone())
    }

    /// Atomically cancels a queued or bound job inside one `BEGIN IMMEDIATE` transaction.
    ///
    /// Bound jobs require matching `(lease_id, generation, fencing_token)` and move their lease
    /// into `RELEASING` while preserving GPU holds until verified release arrives.
    #[allow(clippy::too_many_arguments)]
    pub fn cancel_job_atomic(
        &mut self,
        job_id: &str,
        caller: CallerSystem,
        project_id: &str,
        is_admin: bool,
        binding_fencing: Option<(&str, u64, u64)>,
        reason: &str,
        now_ms: u64,
    ) -> Result<CancelJobOutcome, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut job = load_job(&tx, job_id)?.ok_or_else(|| ComputeError::JobNotFound {
            job_id: job_id.to_string(),
        })?;
        if !is_admin && (job.caller != caller || job.project_id != project_id) {
            return Err(ComputeError::PermissionDenied {
                caller: caller.to_string(),
                action: "cancel_job".to_string(),
                reason: format!(
                    "job {} belongs to {}/{}",
                    job.job_id, job.caller, job.project_id
                ),
            });
        }
        if job.state.is_terminal() {
            tx.commit().map_err(sqlite_err)?;
            return Ok(CancelJobOutcome {
                job,
                lease: None,
                already_terminal: true,
                gpu_released: false,
                release_required: false,
            });
        }

        let outcome = if job.lease_id.is_none() {
            cancel_unbound_job(&tx, &mut job, reason, now_ms)?
        } else {
            cancel_bound_job(&tx, &mut job, binding_fencing, reason, now_ms)?
        };
        tx.commit().map_err(sqlite_err)?;
        Ok(outcome)
    }

    /// Lists all persisted queued requests awaiting recovery or dispatch.
    pub fn list_queued_requests(&self) -> Result<Vec<PersistedQueuedRequest>, ComputeError> {
        list_queued_requests_conn(&self.conn)
    }

    /// Removes a persisted queued request entry by `job_id`.
    pub fn delete_queued_request(&mut self, job_id: &str) -> Result<bool, ComputeError> {
        let tx = self.begin_immediate()?;
        let affected = tx
            .execute(
                "DELETE FROM aecp_queued_requests WHERE job_id = ?1",
                params![job_id],
            )
            .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(affected > 0)
    }
}
