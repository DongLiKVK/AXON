//! Persistent R2 telemetry counters, timeline events, device verifications, and GPU recoveries.

use axon_core::compute::{
    ComputeError, DeviceVerificationRecord, GpuRecoveryRecord, ReceiptAuditRecord,
    TimelineEventRecord,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use super::ComputeStore;
use super::schema::{de_json, from_i64, ser_json, sqlite_err, to_i64};

/// Canonical persistent counter key for idempotency replay hits.
pub const COUNTER_IDEMPOTENCY_HIT: &str = "idempotency_hit_count";
/// Canonical persistent counter key for newly accepted execution receipts.
pub const COUNTER_RECEIPT_ACCEPTED: &str = "receipt_accepted_count";
/// Canonical persistent counter key for rejected execution receipts.
pub const COUNTER_RECEIPT_REJECTED: &str = "receipt_rejected_count";

pub(crate) fn increment_counter_conn(
    conn: &Connection,
    name: &str,
    delta: i64,
) -> Result<i64, ComputeError> {
    conn.query_row(
        "INSERT INTO aecp_metrics_counters (name, value) VALUES (?1, ?2) \
         ON CONFLICT(name) DO UPDATE SET value = value + excluded.value \
         RETURNING value",
        params![name, delta],
        |row| row.get(0),
    )
    .map_err(sqlite_err)
}

/// Internal monotonic sequence counter for unique receipt audit IDs.
pub(crate) const COUNTER_RECEIPT_AUDIT_SEQ: &str = "receipt_audit_seq";

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_timeline_event_conn(
    conn: &Connection,
    event_type: &str,
    timestamp_ms: u64,
    job_id: Option<&str>,
    lease_id: Option<&str>,
    gpu_uuid: Option<&str>,
    node_id: Option<&str>,
    detail: &Value,
) -> Result<i64, ComputeError> {
    record_timeline_event_with_case_conn(
        conn,
        event_type,
        timestamp_ms,
        job_id,
        lease_id,
        gpu_uuid,
        node_id,
        None,
        detail,
    )
}

/// Reads the active `(run_id, round_id, case_id)` attribution tuple on the given connection.
pub(crate) fn get_active_context_conn(
    conn: &Connection,
) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
    let row = conn
        .query_row(
            "SELECT run_id, round_id, case_id FROM aecp_active_context WHERE id = 1",
            [],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()
        .map_err(sqlite_err)?;
    Ok(row.unwrap_or((None, None, None)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_timeline_event_with_case_conn(
    conn: &Connection,
    event_type: &str,
    timestamp_ms: u64,
    job_id: Option<&str>,
    lease_id: Option<&str>,
    gpu_uuid: Option<&str>,
    node_id: Option<&str>,
    case_id: Option<&str>,
    detail: &Value,
) -> Result<i64, ComputeError> {
    let (ctx_run_id, ctx_round_id, ctx_case_id) = get_active_context_conn(conn)?;
    let bound_case_id = case_id.or(ctx_case_id.as_deref());
    let detail_json = ser_json(detail)?;
    conn.execute(
        "INSERT INTO aecp_timeline_events \
         (event_type, timestamp_ms, job_id, lease_id, gpu_uuid, node_id, run_id, round_id, case_id, detail_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            event_type,
            to_i64(timestamp_ms, "timestamp_ms")?,
            job_id,
            lease_id,
            gpu_uuid,
            node_id,
            ctx_run_id.as_deref(),
            ctx_round_id.as_deref(),
            bound_case_id,
            detail_json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(conn.last_insert_rowid())
}

pub(crate) fn save_receipt_audit_conn(
    conn: &Connection,
    rec: &ReceiptAuditRecord,
) -> Result<(), ComputeError> {
    let json = ser_json(rec)?;
    conn.execute(
        "INSERT INTO aecp_receipt_audits \
         (audit_id, receipt_id, job_id, lease_id, attempt_id, chunk_id, verdict, error_code, timestamp_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) \
         ON CONFLICT(audit_id) DO UPDATE SET \
           verdict = excluded.verdict, \
           error_code = excluded.error_code, \
           record_json = excluded.record_json",
        params![
            rec.audit_id,
            rec.receipt_id,
            rec.job_id,
            rec.lease_id,
            rec.attempt_id,
            rec.chunk_id,
            rec.verdict,
            rec.error_code,
            to_i64(rec.timestamp_ms, "timestamp_ms")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

pub(crate) fn save_device_verification_conn(
    conn: &Connection,
    rec: &DeviceVerificationRecord,
) -> Result<(), ComputeError> {
    let json = ser_json(rec)?;
    conn.execute(
        "INSERT INTO aecp_device_verifications \
         (verification_id, lease_id, job_id, node_id, status, verified, verified_at_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(verification_id) DO UPDATE SET \
           status = excluded.status, \
           verified = excluded.verified, \
           verified_at_ms = excluded.verified_at_ms, \
           record_json = excluded.record_json",
        params![
            rec.verification_id,
            rec.lease_id,
            rec.job_id,
            rec.node_id,
            rec.status.as_str(),
            i64::from(rec.verified),
            to_i64(rec.verified_at_ms, "verified_at_ms")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

pub(crate) fn save_gpu_recovery_conn(
    conn: &Connection,
    rec: &GpuRecoveryRecord,
) -> Result<(), ComputeError> {
    let json = ser_json(rec)?;
    conn.execute(
        "INSERT INTO aecp_gpu_recoveries \
         (recovery_id, gpu_uuid, node_id, verified, verified_at_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
         ON CONFLICT(recovery_id) DO UPDATE SET \
           verified = excluded.verified, \
           verified_at_ms = excluded.verified_at_ms, \
           record_json = excluded.record_json",
        params![
            rec.recovery_id,
            rec.gpu_uuid,
            rec.node_id,
            i64::from(rec.verified),
            to_i64(rec.verified_at_ms, "verified_at_ms")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn read_timeline_event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TimelineEventRecord> {
    let raw_detail: String = row.get(10)?;
    let detail: Value = serde_json::from_str(&raw_detail).unwrap_or(Value::Null);
    Ok(TimelineEventRecord {
        event_id: row.get(0)?,
        event_type: row.get(1)?,
        timestamp_ms: from_i64(row.get(2)?),
        job_id: row.get(3)?,
        lease_id: row.get(4)?,
        gpu_uuid: row.get(5)?,
        node_id: row.get(6)?,
        run_id: row.get(7)?,
        round_id: row.get(8)?,
        case_id: row.get(9)?,
        detail,
    })
}

impl ComputeStore {
    /// Atomically adds `delta` to a persistent counter and returns its updated value.
    pub fn increment_counter(&mut self, name: &str, delta: i64) -> Result<i64, ComputeError> {
        let tx = self.begin_immediate()?;
        let val = increment_counter_conn(&tx, name, delta)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(val)
    }

    /// Reads the current value of a persistent counter (`0` when never incremented).
    pub fn get_counter(&self, name: &str) -> Result<i64, ComputeError> {
        let val: Option<i64> = self
            .conn
            .query_row(
                "SELECT value FROM aecp_metrics_counters WHERE name = ?1",
                params![name],
                |row| row.get(0),
            )
            .optional()
            .map_err(sqlite_err)?;
        Ok(val.unwrap_or(0))
    }

    /// Appends a monotonic lifecycle timeline event to `aecp_timeline_events`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_timeline_event(
        &mut self,
        event_type: &str,
        timestamp_ms: u64,
        job_id: Option<&str>,
        lease_id: Option<&str>,
        gpu_uuid: Option<&str>,
        node_id: Option<&str>,
        detail: &Value,
    ) -> Result<i64, ComputeError> {
        let tx = self.begin_immediate()?;
        let id = record_timeline_event_conn(
            &tx,
            event_type,
            timestamp_ms,
            job_id,
            lease_id,
            gpu_uuid,
            node_id,
            detail,
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok(id)
    }

    /// Appends a monotonic lifecycle timeline event tagged with an optional `case_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_timeline_event_with_case(
        &mut self,
        event_type: &str,
        timestamp_ms: u64,
        job_id: Option<&str>,
        lease_id: Option<&str>,
        gpu_uuid: Option<&str>,
        node_id: Option<&str>,
        case_id: Option<&str>,
        detail: &Value,
    ) -> Result<i64, ComputeError> {
        let tx = self.begin_immediate()?;
        let id = record_timeline_event_with_case_conn(
            &tx,
            event_type,
            timestamp_ms,
            job_id,
            lease_id,
            gpu_uuid,
            node_id,
            case_id,
            detail,
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok(id)
    }

    /// Persists a redacted [`ReceiptAuditRecord`] in `aecp_receipt_audits`.
    pub fn save_receipt_audit(&mut self, rec: &ReceiptAuditRecord) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        save_receipt_audit_conn(&tx, rec)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Lists persisted receipt audit entries, optionally filtered by `job_id`.
    pub fn list_receipt_audits(
        &self,
        job_id_filter: Option<&str>,
    ) -> Result<Vec<ReceiptAuditRecord>, ComputeError> {
        let (sql, bound) = match job_id_filter {
            Some(jid) => (
                "SELECT record_json FROM aecp_receipt_audits \
                 WHERE job_id = ?1 ORDER BY timestamp_ms ASC, audit_id ASC",
                vec![jid.to_string()],
            ),
            None => (
                "SELECT record_json FROM aecp_receipt_audits \
                 ORDER BY timestamp_ms ASC, audit_id ASC",
                Vec::new(),
            ),
        };
        let mut stmt = self.conn.prepare(sql).map_err(sqlite_err)?;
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

    /// Reads the persisted active `(run_id, round_id, case_id)` attribution tuple.
    pub fn get_active_context(
        &self,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        get_active_context_conn(&self.conn)
    }

    /// Replaces the persisted active `(run_id, round_id, case_id)` tuple for future events.
    ///
    /// Historical rows in `aecp_timeline_events` are never modified.
    pub fn set_active_context(
        &mut self,
        run_id: Option<&str>,
        round_id: Option<&str>,
        case_id: Option<&str>,
        updated_at_ms: u64,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        let tx = self.begin_immediate()?;
        tx.execute(
            "INSERT INTO aecp_active_context (id, run_id, round_id, case_id, updated_at_ms) \
             VALUES (1, ?1, ?2, ?3, ?4) \
             ON CONFLICT(id) DO UPDATE SET \
               run_id = excluded.run_id, \
               round_id = excluded.round_id, \
               case_id = excluded.case_id, \
               updated_at_ms = excluded.updated_at_ms",
            params![
                run_id,
                round_id,
                case_id,
                to_i64(updated_at_ms, "updated_at_ms")?
            ],
        )
        .map_err(sqlite_err)?;
        let out = get_active_context_conn(&tx)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(out)
    }

    /// Merges non-`None` fields into `aecp_active_context` without clobbering existing bindings.
    pub fn merge_active_context(
        &mut self,
        run_id: Option<&str>,
        round_id: Option<&str>,
        case_id: Option<&str>,
        updated_at_ms: u64,
    ) -> Result<(Option<String>, Option<String>, Option<String>), ComputeError> {
        let tx = self.begin_immediate()?;
        tx.execute(
            "INSERT INTO aecp_active_context (id, run_id, round_id, case_id, updated_at_ms) \
             VALUES (1, ?1, ?2, ?3, ?4) \
             ON CONFLICT(id) DO UPDATE SET \
               run_id = COALESCE(excluded.run_id, aecp_active_context.run_id), \
               round_id = COALESCE(excluded.round_id, aecp_active_context.round_id), \
               case_id = COALESCE(excluded.case_id, aecp_active_context.case_id), \
               updated_at_ms = excluded.updated_at_ms",
            params![
                run_id,
                round_id,
                case_id,
                to_i64(updated_at_ms, "updated_at_ms")?
            ],
        )
        .map_err(sqlite_err)?;
        let out = get_active_context_conn(&tx)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(out)
    }

    /// Returns `(max_event_id, total_count)` directly from SQL independent of any page size.
    pub fn timeline_event_stats(&self) -> Result<(i64, usize), ComputeError> {
        let (max_id, total): (i64, i64) = self
            .conn
            .query_row(
                "SELECT COALESCE(MAX(id), 0), COUNT(*) FROM aecp_timeline_events",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sqlite_err)?;
        let total_usize = usize::try_from(from_i64(total)).unwrap_or(usize::MAX);
        Ok((max_id.max(0), total_usize))
    }

    /// Lists timeline events strictly after `after_id` in ascending ID order.
    ///
    /// When `limit` is `None`, returns all remaining events without a cap.
    /// When `limit` is `Some(n)`, returns up to `n.max(1)` events and `has_more`.
    pub fn list_timeline_events_page(
        &self,
        after_id: i64,
        limit: Option<usize>,
    ) -> Result<(Vec<TimelineEventRecord>, bool), ComputeError> {
        let cursor = after_id.max(0);
        let mut out = Vec::new();
        let has_more = match limit {
            Some(raw_limit) => {
                let page_limit = raw_limit.max(1);
                let fetch_limit = i64::try_from(page_limit.saturating_add(1)).unwrap_or(i64::MAX);
                let mut stmt = self
                    .conn
                    .prepare(
                        "SELECT id, event_type, timestamp_ms, job_id, lease_id, gpu_uuid, node_id, run_id, round_id, case_id, detail_json \
                         FROM aecp_timeline_events \
                         WHERE id > ?1 \
                         ORDER BY id ASC LIMIT ?2",
                    )
                    .map_err(sqlite_err)?;
                let rows = stmt
                    .query_map(params![cursor, fetch_limit], read_timeline_event_row)
                    .map_err(sqlite_err)?;
                for row in rows {
                    out.push(row.map_err(sqlite_err)?);
                }
                if out.len() > page_limit {
                    out.truncate(page_limit);
                    true
                } else {
                    false
                }
            }
            None => {
                let mut stmt = self
                    .conn
                    .prepare(
                        "SELECT id, event_type, timestamp_ms, job_id, lease_id, gpu_uuid, node_id, run_id, round_id, case_id, detail_json \
                         FROM aecp_timeline_events \
                         WHERE id > ?1 \
                         ORDER BY id ASC",
                    )
                    .map_err(sqlite_err)?;
                let rows = stmt
                    .query_map(params![cursor], read_timeline_event_row)
                    .map_err(sqlite_err)?;
                for row in rows {
                    out.push(row.map_err(sqlite_err)?);
                }
                false
            }
        };
        Ok((out, has_more))
    }

    /// Lists timeline events in chronological insertion order (up to `limit`, minimum 1).
    pub fn list_timeline_events(
        &self,
        limit: usize,
    ) -> Result<Vec<TimelineEventRecord>, ComputeError> {
        self.list_timeline_events_page(0, Some(limit.max(1)))
            .map(|(events, _)| events)
    }

    /// Lists persisted device verification records, optionally filtered by `lease_id`.
    pub fn list_device_verifications(
        &self,
        lease_id_filter: Option<&str>,
    ) -> Result<Vec<DeviceVerificationRecord>, ComputeError> {
        let (sql, bound) = match lease_id_filter {
            Some(lid) => (
                "SELECT record_json FROM aecp_device_verifications \
                 WHERE lease_id = ?1 ORDER BY verified_at_ms ASC, verification_id ASC",
                vec![lid.to_string()],
            ),
            None => (
                "SELECT record_json FROM aecp_device_verifications \
                 ORDER BY verified_at_ms ASC, verification_id ASC",
                Vec::new(),
            ),
        };
        let mut stmt = self.conn.prepare(sql).map_err(sqlite_err)?;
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

    /// Lists persisted single-GPU recovery audit records, optionally filtered by `gpu_uuid`.
    pub fn list_gpu_recoveries(
        &self,
        gpu_uuid_filter: Option<&str>,
    ) -> Result<Vec<GpuRecoveryRecord>, ComputeError> {
        let (sql, bound) = match gpu_uuid_filter {
            Some(uuid) => (
                "SELECT record_json FROM aecp_gpu_recoveries \
                 WHERE gpu_uuid = ?1 ORDER BY verified_at_ms ASC, recovery_id ASC",
                vec![uuid.to_string()],
            ),
            None => (
                "SELECT record_json FROM aecp_gpu_recoveries \
                 ORDER BY verified_at_ms ASC, recovery_id ASC",
                Vec::new(),
            ),
        };
        let mut stmt = self.conn.prepare(sql).map_err(sqlite_err)?;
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

    /// Counts live GPU claim rows currently held in `aecp_lease_gpus`.
    pub fn count_resource_claims(&self) -> Result<usize, ComputeError> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM aecp_lease_gpus", [], |row| row.get(0))
            .map_err(sqlite_err)?;
        Ok(usize::try_from(from_i64(count)).unwrap_or(usize::MAX))
    }
}
