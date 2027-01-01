//! Atomic execution receipt acceptance, strict R3 binding checks, and audit ledger (`aecp_receipts`).

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeReceiptRecord, ComputeReceiptRequest,
    LeaseState, ReceiptAuditRecord, ReceiptVerdict,
};
pub use axon_core::compute::chunk_in_range;
use rusqlite::{Connection, OptionalExtension, params};

use super::ComputeStore;
use super::jobs::{load_job, save_job};
use super::schema::{check_fencing_cas, de_json, load_lease, ser_json, sqlite_err, to_i64};
use super::telemetry::{
    COUNTER_IDEMPOTENCY_HIT, COUNTER_RECEIPT_ACCEPTED, COUNTER_RECEIPT_AUDIT_SEQ,
    COUNTER_RECEIPT_REJECTED, increment_counter_conn, record_timeline_event_conn,
    save_receipt_audit_conn,
};

fn load_receipt(
    conn: &Connection,
    receipt_id: &str,
) -> Result<Option<ComputeReceiptRecord>, ComputeError> {
    conn.query_row(
        "SELECT record_json FROM aecp_receipts WHERE receipt_id = ?1",
        params![receipt_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)?
    .map(|raw| de_json(&raw))
    .transpose()
}

fn find_receipt_for_job_chunk(
    conn: &Connection,
    job_id: &str,
    chunk_id: &str,
) -> Result<Option<String>, ComputeError> {
    conn.query_row(
        "SELECT receipt_id FROM aecp_receipts WHERE job_id = ?1 AND chunk_id = ?2 LIMIT 1",
        params![job_id, chunk_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)
}

fn verify_receipt_lease_binding(
    conn: &Connection,
    job: &ComputeJobRecord,
    caller: CallerSystem,
    req: &ComputeReceiptRequest,
    now_ms: u64,
) -> Result<(), ComputeError> {
    if job.lease_id.as_deref() != Some(req.lease_id.as_str()) {
        let (expected_gen, expected_tok) = match job.lease_id.as_deref() {
            Some(bound_id) => load_lease(conn, bound_id)?
                .map(|l| (l.generation, l.fencing_token))
                .unwrap_or((0, 0)),
            None => (0, 0),
        };
        return Err(ComputeError::FencingTokenStale {
            lease_id: req.lease_id.clone(),
            expected_generation: expected_gen,
            actual_generation: req.generation,
            expected_fencing_token: expected_tok,
            actual_fencing_token: req.fencing_token,
        });
    }
    let lease = load_lease(conn, &req.lease_id)?.ok_or_else(|| ComputeError::LeaseNotFound {
        lease_id: req.lease_id.clone(),
    })?;
    if lease.task_id != req.job_id
        || lease.project_id != job.project_id
        || lease.caller != job.caller
    {
        return Err(ComputeError::PermissionDenied {
            caller: caller.to_string(),
            action: "accept_receipt".to_string(),
            reason: format!(
                "lease {} bound to task={} {}/{}, not job={} {}/{}",
                lease.lease_id, lease.task_id, lease.caller, lease.project_id,
                job.job_id, job.caller, job.project_id
            ),
        });
    }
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
    if matches!(
        lease.state,
        LeaseState::PreemptRequested | LeaseState::Releasing
    ) {
        check_fencing_cas(&lease, req.generation, req.fencing_token)?;
        return Err(ComputeError::InvalidStateTransition {
            entity_kind: "lease".to_string(),
            entity_id: lease.lease_id,
            from: lease.state.to_string(),
            to: "RECEIPT_ACCEPTED".to_string(),
            reason: "no new execution receipts accepted while lease is draining or releasing"
                .to_string(),
        });
    }
    check_fencing_cas(&lease, req.generation, req.fencing_token)
}

fn binding_err(req: &ComputeReceiptRequest, field: &str, reason: String) -> ComputeError {
    ComputeError::ReceiptBindingMismatch {
        receipt_id: req.receipt_id.clone(),
        job_id: req.job_id.clone(),
        field: field.to_string(),
        reason,
    }
}

fn require_job_field<'a>(
    req: &ComputeReceiptRequest,
    field: &str,
    val: Option<&'a str>,
) -> Result<&'a str, ComputeError> {
    match val.map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => Ok(v),
        None => Err(binding_err(
            req,
            field,
            format!("registered SMS job is missing required {field}"),
        )),
    }
}

fn verify_digest_binding(
    job: &ComputeJobRecord,
    req: &ComputeReceiptRequest,
    single_expected: Option<&str>,
) -> Result<(), ComputeError> {
    if let Some(ref chunk_map) = job.chunk_digests {
        let Some(expected_chunk_digest) = chunk_map.get(&req.chunk_id) else {
            return Err(binding_err(
                req,
                "chunk_digests",
                format!("chunk_id {} not registered in job chunk_digests", req.chunk_id),
            ));
        };
        if req.input_digest != *expected_chunk_digest {
            return Err(binding_err(
                req,
                "input_digest",
                format!(
                    "chunk {} input_digest does not match registered chunk digest",
                    req.chunk_id
                ),
            ));
        }
        return Ok(());
    }
    if let Some(expected) = single_expected
        && req.input_digest != expected
    {
        return Err(binding_err(
            req,
            "input_digest",
            "receipt input_digest does not match registered job input_digest".to_string(),
        ));
    }
    Ok(())
}

fn verify_receipt_job_metadata(
    job: &ComputeJobRecord,
    req: &ComputeReceiptRequest,
) -> Result<(), ComputeError> {
    let is_sms = job.caller == CallerSystem::Sms;
    if is_sms {
        let exp_work = require_job_field(req, "work_id", job.work_id.as_deref())?;
        let exp_attempt = require_job_field(req, "attempt_id", job.attempt_id.as_deref())?;
        let exp_input_ver = require_job_field(req, "input_version", job.input_version.as_deref())?;
        let exp_model = require_job_field(req, "model_version", job.model_version.as_deref())?;
        let exp_range = require_job_field(req, "chunk_range", job.chunk_range.as_deref())?;
        let exp_digest = require_job_field(req, "input_digest", job.input_digest.as_deref())?;
        if req.work_id.as_deref() != Some(exp_work) {
            return Err(binding_err(req, "work_id", "does not match registered job work_id".to_string()));
        }
        if req.attempt_id != exp_attempt {
            return Err(binding_err(req, "attempt_id", "does not match registered job attempt_id".to_string()));
        }
        if let Some(ref rv) = req.input_version
            && rv != exp_input_ver
        {
            return Err(binding_err(req, "input_version", "does not match registered job input_version".to_string()));
        }
        if req.model_version.as_deref() != Some(exp_model) {
            return Err(binding_err(req, "model_version", "does not match registered job model_version".to_string()));
        }
        if !chunk_in_range(&req.chunk_id, exp_range) {
            return Err(binding_err(
                req,
                "chunk_range",
                format!("chunk_id {} is outside registered range {exp_range}", req.chunk_id),
            ));
        }
        verify_digest_binding(job, req, Some(exp_digest))?;
    } else {
        if let Some(ref expected) = job.attempt_id
            && req.attempt_id != *expected
        {
            return Err(binding_err(req, "attempt_id", "does not match registered job attempt_id".to_string()));
        }
        if let Some(ref expected) = job.work_id
            && req.work_id.as_deref() != Some(expected.as_str())
        {
            return Err(binding_err(req, "work_id", "does not match registered job work_id".to_string()));
        }
        if let Some(ref expected) = job.model_version
            && req.model_version.as_deref() != Some(expected.as_str())
        {
            return Err(binding_err(req, "model_version", "does not match registered job model_version".to_string()));
        }
        if let Some(ref range) = job.chunk_range
            && !chunk_in_range(&req.chunk_id, range)
        {
            return Err(binding_err(
                req,
                "chunk_range",
                format!("chunk_id {} is outside registered range {range}", req.chunk_id),
            ));
        }
        if let Some(ref rv) = req.input_version
            && job.input_version.as_deref() != Some(rv.as_str())
        {
            return Err(binding_err(req, "input_version", "does not match registered job input_version".to_string()));
        }
        verify_digest_binding(job, req, job.input_digest.as_deref())?;
    }
    if (req.target_store.is_some() || job.target_store.is_some())
        && req.target_store.as_deref() != job.target_store.as_deref()
    {
        return Err(binding_err(
            req,
            "target_store",
            "target_store does not match registered job target_store".to_string(),
        ));
    }
    Ok(())
}

fn persist_accepted_receipt(
    conn: &Connection,
    job: &mut ComputeJobRecord,
    caller: CallerSystem,
    project_id: &str,
    req: &ComputeReceiptRequest,
    payload_sha256: String,
    now_ms: u64,
) -> Result<ComputeReceiptRecord, ComputeError> {
    let record = ComputeReceiptRecord {
        receipt_id: req.receipt_id.clone(),
        job_id: req.job_id.clone(),
        lease_id: req.lease_id.clone(),
        generation: req.generation,
        fencing_token: req.fencing_token,
        attempt_id: req.attempt_id.clone(),
        chunk_id: req.chunk_id.clone(),
        input_digest: req.input_digest.clone(),
        result_digest: req.result_digest.clone(),
        model_version: req.model_version.clone(),
        manifest_digest: req.manifest_digest.clone(),
        result_ref: req.result_ref.clone(),
        checkpoint_ref: req.checkpoint_ref.clone(),
        idempotency_key: req.idempotency_key.clone(),
        work_id: req.work_id.clone(),
        input_version: req.input_version.clone(),
        target_store: req.target_store.clone(),
        caller,
        project_id: project_id.to_string(),
        verdict: ReceiptVerdict::Accepted,
        accepted_at_ms: now_ms,
        payload_sha256,
    };
    let record_json = ser_json(&record)?;
    conn.execute(
        "INSERT INTO aecp_receipts \
         (receipt_id, job_id, lease_id, project_id, caller, attempt_id, chunk_id, \
          input_digest, result_digest, payload_sha256, verdict, accepted_at_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            record.receipt_id, record.job_id, record.lease_id, record.project_id,
            record.caller.as_str(), record.attempt_id, record.chunk_id,
            record.input_digest, record.result_digest, record.payload_sha256,
            record.verdict.as_str(), to_i64(record.accepted_at_ms, "accepted_at_ms")?,
            record_json,
        ],
    )
    .map_err(sqlite_err)?;

    job.latest_receipt_id = Some(record.receipt_id.clone());
    if req.checkpoint_ref.is_some() {
        job.checkpoint_ref = req.checkpoint_ref.clone();
    }
    job.updated_at_ms = job.updated_at_ms.max(now_ms);
    save_job(conn, job)?;
    Ok(record)
}

fn build_audit(
    conn: &Connection,
    req: &ComputeReceiptRequest,
    verdict: &str,
    error_code: Option<&str>,
    reason: &str,
    now_ms: u64,
) -> Result<ReceiptAuditRecord, ComputeError> {
    let seq = increment_counter_conn(conn, COUNTER_RECEIPT_AUDIT_SEQ, 1)?;
    Ok(ReceiptAuditRecord {
        audit_id: format!("aud-{now_ms}-{seq}"),
        receipt_id: req.receipt_id.clone(),
        job_id: req.job_id.clone(),
        lease_id: req.lease_id.clone(),
        attempt_id: req.attempt_id.clone(),
        work_id: req.work_id.clone(),
        chunk_id: req.chunk_id.clone(),
        verdict: verdict.to_string(),
        error_code: error_code.map(str::to_string),
        reason: reason.to_string(),
        timestamp_ms: now_ms,
    })
}

impl ComputeStore {
    /// Atomically validates, deduplicates, audits, and persists an execution receipt verdict.
    ///
    /// Returns `(record, replayed)` where `replayed == true` indicates an exact read-only replay.
    /// Rejections commit a redacted `REJECTED` audit record and increment `receipt_rejected_count`.
    pub fn accept_receipt(
        &mut self,
        caller: CallerSystem,
        project_id: &str,
        req: &ComputeReceiptRequest,
        now_ms: u64,
    ) -> Result<(ComputeReceiptRecord, bool), ComputeError> {
        let result = self.accept_receipt_inner(caller, project_id, req, now_ms);
        if let Err(ref err) = result {
            if let Ok(tx) = self.begin_immediate() {
                let _ = increment_counter_conn(&tx, COUNTER_RECEIPT_REJECTED, 1);
                if let Ok(aud) = build_audit(&tx, req, "REJECTED", Some(err.code()), err.code(), now_ms) {
                    let _ = save_receipt_audit_conn(&tx, &aud);
                }
                let _ = tx.commit();
            }
        }
        result
    }

    fn accept_receipt_inner(
        &mut self,
        caller: CallerSystem,
        project_id: &str,
        req: &ComputeReceiptRequest,
        now_ms: u64,
    ) -> Result<(ComputeReceiptRecord, bool), ComputeError> {
        req.validate()?;
        let payload_sha256 = req.payload_sha256()?;
        let tx = self.begin_immediate()?;

        let mut job = load_job(&tx, &req.job_id)?.ok_or_else(|| ComputeError::JobNotFound {
            job_id: req.job_id.clone(),
        })?;
        if job.caller != caller || job.project_id != project_id {
            return Err(ComputeError::PermissionDenied {
                caller: caller.to_string(),
                action: "accept_receipt".to_string(),
                reason: format!("job {} belongs to {}/{}", job.job_id, job.caller, job.project_id),
            });
        }
        if let Some(existing) = load_receipt(&tx, &req.receipt_id)? {
            let exact_match = existing.job_id == req.job_id
                && existing.caller == caller
                && existing.project_id == project_id
                && existing.payload_sha256 == payload_sha256;
            if exact_match {
                let _ = increment_counter_conn(&tx, COUNTER_IDEMPOTENCY_HIT, 1)?;
                tx.commit().map_err(sqlite_err)?;
                return Ok((existing, true));
            }
            return Err(ComputeError::IdempotencyConflict {
                idempotency_key: req.receipt_id.clone(),
                reason: "receipt_id already accepted with different job, owner, or digest payload"
                    .to_string(),
            });
        }
        verify_receipt_lease_binding(&tx, &job, caller, req, now_ms)?;
        if let Some(existing_rid) = find_receipt_for_job_chunk(&tx, &req.job_id, &req.chunk_id)? {
            return Err(ComputeError::IdempotencyConflict {
                idempotency_key: req.receipt_id.clone(),
                reason: format!(
                    "chunk {} already accepted for job {} under receipt_id {existing_rid}",
                    req.chunk_id, req.job_id
                ),
            });
        }
        verify_receipt_job_metadata(&job, req)?;
        if job.state.is_terminal() {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "job".to_string(),
                entity_id: job.job_id,
                from: job.state.to_string(),
                to: "RECEIPT_ACCEPTED".to_string(),
                reason: "cannot accept new receipt for terminal job".to_string(),
            });
        }
        let record =
            persist_accepted_receipt(&tx, &mut job, caller, project_id, req, payload_sha256, now_ms)?;
        let audit = build_audit(&tx, req, "ACCEPTED", None, "accepted", now_ms)?;
        save_receipt_audit_conn(&tx, &audit)?;
        let _ = increment_counter_conn(&tx, COUNTER_RECEIPT_ACCEPTED, 1)?;
        let _ = record_timeline_event_conn(
            &tx,
            "LAST_VALID_EXEC",
            now_ms,
            Some(&record.job_id),
            Some(&record.lease_id),
            None,
            job.node_id.as_deref(),
            &serde_json::json!({
                "receipt_id": record.receipt_id,
                "attempt_id": record.attempt_id,
                "chunk_id": record.chunk_id,
                "generation": record.generation,
                "fencing_token": record.fencing_token,
            }),
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok((record, false))
    }

    /// Fetches a single persisted receipt by `receipt_id`.
    pub fn get_receipt(&self, receipt_id: &str) -> Result<Option<ComputeReceiptRecord>, ComputeError> {
        load_receipt(&self.conn, receipt_id)
    }

    /// Lists all accepted receipts for a given `job_id` in chronological order.
    pub fn list_receipts_for_job(&self, job_id: &str) -> Result<Vec<ComputeReceiptRecord>, ComputeError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT record_json FROM aecp_receipts \
                 WHERE job_id = ?1 ORDER BY accepted_at_ms ASC, receipt_id ASC",
            )
            .map_err(sqlite_err)?;
        let rows = stmt
            .query_map(params![job_id], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }

    /// Lists every persisted receipt in chronological order for ledger reconciliation.
    pub fn list_all_receipts(&self) -> Result<Vec<ComputeReceiptRecord>, ComputeError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT record_json FROM aecp_receipts \
                 ORDER BY accepted_at_ms ASC, receipt_id ASC",
            )
            .map_err(sqlite_err)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sqlite_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(de_json(&row.map_err(sqlite_err)?)?);
        }
        Ok(out)
    }
}
