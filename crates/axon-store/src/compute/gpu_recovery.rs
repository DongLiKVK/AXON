//! Isolated single-GPU quarantine recovery with stale-claim revocation and full audit trail.

use axon_core::compute::{
    ComputeError, ComputeJobState, ComputeLease, DeviceVerificationRecord, GpuRecord,
    GpuRecoveryRecord, LeaseState, ResourceState, StateTransitionRecord,
};
use rusqlite::{Connection, params};

use super::ComputeStore;
use super::jobs::{load_job, save_job};
use super::registry::{blocking_gpu_claims, load_gpu, save_gpu};
use super::schema::{
    audit_lease, de_json, insert_transition, load_lease, save_lease, sqlite_err,
};
use super::telemetry::{
    record_timeline_event_conn, save_device_verification_conn, save_gpu_recovery_conn,
};

fn build_recovery_id(gpu_uuid: &str, verification_id: &str, now_ms: u64) -> String {
    format!("rec-{gpu_uuid}-{now_ms}-{verification_id}")
}

fn check_no_live_leases_on_gpu(
    conn: &Connection,
    gpu_uuid: &str,
    now_ms: u64,
) -> Result<Vec<String>, ComputeError> {
    let mut stmt = conn
        .prepare(
            "SELECT lg.lease_id, l.record_json \
             FROM aecp_lease_gpus lg \
             JOIN aecp_leases l ON l.lease_id = lg.lease_id \
             WHERE lg.gpu_uuid = ?1 \
             ORDER BY lg.lease_id ASC",
        )
        .map_err(sqlite_err)?;
    let rows = stmt
        .query_map(params![gpu_uuid], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sqlite_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_err)?;
    drop(stmt);

    let mut stale_ids = Vec::new();
    for (lease_id, raw) in rows {
        let lease: ComputeLease = de_json(&raw)?;
        let is_live = match lease.state {
            LeaseState::Reserved | LeaseState::Active => !lease.is_expired(now_ms),
            LeaseState::PreemptRequested => now_ms < lease.grace_deadline_ms,
            _ => false,
        };
        if is_live {
            return Err(ComputeError::ResourceBusy {
                resource_id: gpu_uuid.to_string(),
                reason: format!(
                    "GPU still held by live {} lease {}",
                    lease.state, lease.lease_id
                ),
            });
        }
        stale_ids.push(lease_id);
    }
    Ok(stale_ids)
}

fn revoke_orphaned_stale_leases(
    conn: &Connection,
    gpu_uuid: &str,
    stale_lease_ids: &[String],
    reason: &str,
    now_ms: u64,
) -> Result<Vec<String>, ComputeError> {
    let mut revoked = Vec::new();
    for lease_id in stale_lease_ids {
        let Some(mut lease) = load_lease(conn, lease_id)? else {
            continue;
        };
        if matches!(lease.state, LeaseState::Released | LeaseState::Revoked) {
            continue;
        }
        let remaining_claims: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM aecp_lease_gpus WHERE lease_id = ?1",
                params![lease_id],
                |row| row.get(0),
            )
            .map_err(sqlite_err)?;
        if remaining_claims > 0 {
            continue;
        }
        let from = lease.state;
        let revoke_reason = format!("revoked during verified recovery of {gpu_uuid}: {reason}");
        lease.state = LeaseState::Revoked;
        lease.release_reason = Some(revoke_reason.clone());
        lease.last_heartbeat_ms = lease.last_heartbeat_ms.max(now_ms);
        save_lease(conn, &lease)?;
        audit_lease(
            conn,
            &lease.lease_id,
            from.as_str(),
            LeaseState::Revoked,
            now_ms,
            &revoke_reason,
            Some(&lease.task_id),
            "gpu_recovery",
        )?;
        let _ = record_timeline_event_conn(
            conn,
            "LEASE_REVOKED",
            now_ms,
            Some(&lease.task_id),
            Some(&lease.lease_id),
            Some(gpu_uuid),
            Some(&lease.node_id),
            &serde_json::json!({ "reason": revoke_reason, "source": "gpu_recovery" }),
        )?;
        if let Some(mut job) = load_job(conn, &lease.task_id)?
            && !job.state.is_terminal()
            && job.lease_id.as_deref() == Some(lease.lease_id.as_str())
        {
            let job_from = job.state;
            job.state = ComputeJobState::UnknownOutcome;
            job.updated_at_ms = job.updated_at_ms.max(now_ms);
            job.completed_at_ms = Some(now_ms);
            job.error_code = Some("lease_revoked".to_string());
            job.error_message = Some(revoke_reason.clone());
            save_job(conn, &job)?;
            insert_transition(
                conn,
                &StateTransitionRecord {
                    entity_kind: "job".to_string(),
                    entity_id: job.job_id,
                    from_state: job_from.as_str().to_string(),
                    to_state: ComputeJobState::UnknownOutcome.as_str().to_string(),
                    timestamp_ms: now_ms,
                    reason: revoke_reason,
                    task_id: Some(job.request_id),
                    lease_id: Some(lease.lease_id.clone()),
                    source: "gpu_recovery".to_string(),
                    verified: true,
                },
            )?;
        }
        revoked.push(lease.lease_id);
    }
    Ok(revoked)
}

fn persist_failed_recovery(
    conn: &Connection,
    gpu: &GpuRecord,
    verification: &DeviceVerificationRecord,
    recovery_id: String,
    operator: Option<&str>,
    reason: &str,
    now_ms: u64,
) -> Result<(), ComputeError> {
    let failed_rec = GpuRecoveryRecord {
        recovery_id,
        gpu_uuid: gpu.gpu_uuid.clone(),
        node_id: gpu.node_id.clone(),
        from_state: gpu.state,
        to_state: gpu.state,
        verified: false,
        idempotent_noop: false,
        operator: operator.map(str::to_string),
        reason: reason.to_string(),
        verification_id: verification.verification_id.clone(),
        stale_leases_revoked: Vec::new(),
        verified_at_ms: now_ms,
    };
    save_gpu_recovery_conn(conn, &failed_rec)?;
    let _ = record_timeline_event_conn(
        conn,
        "GPU_RECOVERY_REJECTED",
        now_ms,
        None,
        None,
        Some(&gpu.gpu_uuid),
        Some(&gpu.node_id),
        &serde_json::json!({
            "recovery_id": failed_rec.recovery_id,
            "verification_id": verification.verification_id,
            "status": verification.status.as_str(),
            "reason": reason,
        }),
    )?;
    Ok(())
}

fn finalize_gpu_recovery(
    conn: &Connection,
    gpu: &mut GpuRecord,
    stale_lease_ids: &[String],
    verification: &DeviceVerificationRecord,
    recovery_id: String,
    operator: Option<&str>,
    reason: &str,
    now_ms: u64,
) -> Result<GpuRecoveryRecord, ComputeError> {
    conn.execute(
        "DELETE FROM aecp_lease_gpus WHERE gpu_uuid = ?1",
        params![gpu.gpu_uuid],
    )
    .map_err(sqlite_err)?;
    let stale_leases_revoked =
        revoke_orphaned_stale_leases(conn, &gpu.gpu_uuid, stale_lease_ids, reason, now_ms)?;
    let from_state = gpu.state;
    for (from, to) in [
        (from_state, ResourceState::Initializing),
        (ResourceState::Initializing, ResourceState::Idle),
    ] {
        insert_transition(
            conn,
            &StateTransitionRecord::for_resource(
                "gpu",
                &gpu.gpu_uuid,
                from,
                to,
                now_ms,
                reason,
                None,
                None,
                "gpu_recovery",
                true,
            ),
        )?;
    }
    gpu.state = ResourceState::Idle;
    gpu.reserved_vram_mib = 0;
    gpu.active_leases.clear();
    gpu.generation = gpu.generation.saturating_add(1);
    gpu.last_heartbeat_ms = gpu.last_heartbeat_ms.max(now_ms);
    save_gpu(conn, gpu)?;

    let rec = GpuRecoveryRecord {
        recovery_id,
        gpu_uuid: gpu.gpu_uuid.clone(),
        node_id: gpu.node_id.clone(),
        from_state,
        to_state: ResourceState::Idle,
        verified: true,
        idempotent_noop: false,
        operator: operator.map(str::to_string),
        reason: reason.to_string(),
        verification_id: verification.verification_id.clone(),
        stale_leases_revoked,
        verified_at_ms: now_ms,
    };
    save_gpu_recovery_conn(conn, &rec)?;
    let _ = record_timeline_event_conn(
        conn,
        "GPU_RECOVERED",
        now_ms,
        None,
        None,
        Some(&gpu.gpu_uuid),
        Some(&gpu.node_id),
        &serde_json::json!({
            "recovery_id": rec.recovery_id,
            "from_state": from_state.as_str(),
            "to_state": ResourceState::Idle.as_str(),
            "verification_id": verification.verification_id,
            "stale_leases_revoked": rec.stale_leases_revoked,
        }),
    )?;
    Ok(rec)
}

impl ComputeStore {
    /// Recovers a single `QUARANTINED` or `ERROR` GPU to `IDLE` after authoritative verification.
    ///
    /// Never mutates the parent node or sibling GPUs. Failed verifications still commit their
    /// audit record before returning `Err(QuarantineRequiresVerification)`.
    pub fn recover_gpu_from_quarantine(
        &mut self,
        gpu_uuid: &str,
        verification: &DeviceVerificationRecord,
        operator: Option<&str>,
        reason: &str,
        now_ms: u64,
    ) -> Result<(GpuRecord, GpuRecoveryRecord), ComputeError> {
        let tx = self.begin_immediate()?;
        let mut gpu = load_gpu(&tx, gpu_uuid)?.ok_or_else(|| ComputeError::GpuNotFound {
            gpu_uuid: gpu_uuid.to_string(),
        })?;
        let stale_lease_ids = check_no_live_leases_on_gpu(&tx, gpu_uuid, now_ms)?;
        save_device_verification_conn(&tx, verification)?;

        let recovery_id = build_recovery_id(gpu_uuid, &verification.verification_id, now_ms);
        if !verification.verified {
            persist_failed_recovery(&tx, &gpu, verification, recovery_id, operator, reason, now_ms)?;
            let from_state = gpu.state;
            tx.commit().map_err(sqlite_err)?;
            return Err(ComputeError::QuarantineRequiresVerification {
                entity_kind: "gpu".to_string(),
                entity_id: gpu_uuid.to_string(),
                from: from_state.to_string(),
                to: ResourceState::Idle.to_string(),
            });
        }
        if gpu.state == ResourceState::Idle && blocking_gpu_claims(&tx, gpu_uuid)?.0.is_empty() {
            let noop_rec = GpuRecoveryRecord {
                recovery_id,
                gpu_uuid: gpu.gpu_uuid.clone(),
                node_id: gpu.node_id.clone(),
                from_state: ResourceState::Idle,
                to_state: ResourceState::Idle,
                verified: true,
                idempotent_noop: true,
                operator: operator.map(str::to_string),
                reason: reason.to_string(),
                verification_id: verification.verification_id.clone(),
                stale_leases_revoked: Vec::new(),
                verified_at_ms: now_ms,
            };
            save_gpu_recovery_conn(&tx, &noop_rec)?;
            tx.commit().map_err(sqlite_err)?;
            return Ok((gpu, noop_rec));
        }
        if !matches!(gpu.state, ResourceState::Quarantined | ResourceState::Error) {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "gpu".to_string(),
                entity_id: gpu_uuid.to_string(),
                from: gpu.state.to_string(),
                to: ResourceState::Idle.to_string(),
                reason: "only QUARANTINED or ERROR GPUs can be recovered via verify-recover"
                    .to_string(),
            });
        }
        let rec = finalize_gpu_recovery(
            &tx,
            &mut gpu,
            &stale_lease_ids,
            verification,
            recovery_id,
            operator,
            reason,
            now_ms,
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok((gpu, rec))
    }
}
