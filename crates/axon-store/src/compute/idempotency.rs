//! Scoped persistent idempotency ledger (`{caller}:{project_id}:{op_family}`).

use std::collections::HashSet;

use axon_core::compute::{CallerSystem, ComputeError};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::ComputeStore;
use super::schema::{from_i64, sqlite_err, to_i64};

/// Minimum retention window for persisted idempotency entries (24 hours).
pub const IDEMPOTENCY_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

/// Builds the canonical AECP V1.0.1 idempotency scope key.
#[must_use]
pub fn idempotency_scope(caller: CallerSystem, project_id: &str, op_family: &str) -> String {
    format!("{}:{project_id}:{op_family}", caller.as_str())
}

/// Persisted row from `aecp_idempotency`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyEntry {
    pub scope: String,
    pub idempotency_key: String,
    pub request_sha256: String,
    pub response_json: String,
    pub created_at_ms: u64,
}

pub(crate) fn lookup_idempotency_conn(
    conn: &Connection,
    scope: &str,
    idempotency_key: &str,
) -> Result<Option<IdempotencyEntry>, ComputeError> {
    conn.query_row(
        "SELECT scope, idempotency_key, request_sha256, response_json, created_at_ms \
         FROM aecp_idempotency WHERE scope = ?1 AND idempotency_key = ?2",
        params![scope, idempotency_key],
        |row| {
            Ok(IdempotencyEntry {
                scope: row.get(0)?,
                idempotency_key: row.get(1)?,
                request_sha256: row.get(2)?,
                response_json: row.get(3)?,
                created_at_ms: from_i64(row.get(4)?),
            })
        },
    )
    .optional()
    .map_err(sqlite_err)
}

pub(crate) fn record_idempotency_conn(
    conn: &Connection,
    scope: &str,
    idempotency_key: &str,
    request_sha256: &str,
    response_json: &str,
    now_ms: u64,
) -> Result<(), ComputeError> {
    if scope.trim().is_empty() {
        return Err(ComputeError::InvalidRequest {
            field: "scope".to_string(),
            reason: "idempotency scope must not be empty".to_string(),
        });
    }
    if idempotency_key.trim().is_empty() {
        return Err(ComputeError::InvalidRequest {
            field: "idempotency_key".to_string(),
            reason: "must not be empty".to_string(),
        });
    }
    if request_sha256.len() != 64 {
        return Err(ComputeError::InvalidRequest {
            field: "request_sha256".to_string(),
            reason: "must be a 64-character SHA-256 hex digest".to_string(),
        });
    }
    if let Some(existing) = lookup_idempotency_conn(conn, scope, idempotency_key)? {
        if existing.request_sha256 == request_sha256 {
            return Ok(());
        }
        return Err(ComputeError::IdempotencyConflict {
            idempotency_key: idempotency_key.to_string(),
            reason: "request payload differs from prior record in same scope".to_string(),
        });
    }
    conn.execute(
        "INSERT INTO aecp_idempotency \
         (scope, idempotency_key, request_sha256, response_json, created_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            scope,
            idempotency_key,
            request_sha256,
            response_json,
            to_i64(now_ms, "now_ms")?,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn references_active_entity(
    response_json: &str,
    active_jobs: &HashSet<String>,
    active_leases: &HashSet<String>,
) -> bool {
    let Ok(val) = serde_json::from_str::<Value>(response_json) else {
        return false;
    };
    let check_str = |v: Option<&Value>, set: &HashSet<String>| {
        v.and_then(Value::as_str).is_some_and(|s| set.contains(s))
    };
    check_str(val.get("job_id"), active_jobs)
        || check_str(val.pointer("/job/job_id"), active_jobs)
        || check_str(val.get("task_id"), active_jobs)
        || check_str(val.get("lease_id"), active_leases)
        || check_str(val.pointer("/lease/lease_id"), active_leases)
}

impl ComputeStore {
    /// Looks up a scoped idempotency record without mutating state.
    pub fn lookup_idempotency(
        &self,
        scope: &str,
        idempotency_key: &str,
    ) -> Result<Option<IdempotencyEntry>, ComputeError> {
        lookup_idempotency_conn(&self.conn, scope, idempotency_key)
    }

    /// Inserts a scoped idempotency record, rejecting payload mismatches with HTTP 409 conflict.
    pub fn record_idempotency(
        &mut self,
        scope: &str,
        idempotency_key: &str,
        request_sha256: &str,
        response_json: &str,
        now_ms: u64,
    ) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        record_idempotency_conn(
            &tx,
            scope,
            idempotency_key,
            request_sha256,
            response_json,
            now_ms,
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Deletes idempotency entries older than [`IDEMPOTENCY_RETENTION_MS`] unless they belong
    /// to a still-active (non-terminal) job or unacked lease.
    pub fn prune_expired_idempotency(&mut self, now_ms: u64) -> Result<usize, ComputeError> {
        let cutoff = now_ms.saturating_sub(IDEMPOTENCY_RETENTION_MS);
        let tx = self.begin_immediate()?;

        let mut active_jobs = HashSet::new();
        let mut job_stmt = tx
            .prepare(
                "SELECT job_id FROM aecp_jobs \
                 WHERE state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'UNKNOWN_OUTCOME')",
            )
            .map_err(sqlite_err)?;
        for row in job_stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(sqlite_err)?
        {
            active_jobs.insert(row.map_err(sqlite_err)?);
        }
        drop(job_stmt);

        let mut active_leases = HashSet::new();
        let mut lease_stmt = tx
            .prepare(
                "SELECT lease_id FROM aecp_leases \
                 WHERE state IN ('RESERVED', 'ACTIVE', 'PREEMPT_REQUESTED', 'RELEASING') \
                    OR worker_release_acked = 0",
            )
            .map_err(sqlite_err)?;
        for row in lease_stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(sqlite_err)?
        {
            active_leases.insert(row.map_err(sqlite_err)?);
        }
        drop(lease_stmt);

        let mut candidates = Vec::new();
        let mut stmt = tx
            .prepare(
                "SELECT scope, idempotency_key, response_json FROM aecp_idempotency \
                 WHERE created_at_ms < ?1",
            )
            .map_err(sqlite_err)?;
        for row in stmt
            .query_map(params![to_i64(cutoff, "cutoff_ms")?], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(sqlite_err)?
        {
            let (scope, key, response_json) = row.map_err(sqlite_err)?;
            if !references_active_entity(&response_json, &active_jobs, &active_leases) {
                candidates.push((scope, key));
            }
        }
        drop(stmt);

        let mut deleted = 0usize;
        for (scope, key) in candidates {
            deleted += tx
                .execute(
                    "DELETE FROM aecp_idempotency WHERE scope = ?1 AND idempotency_key = ?2",
                    params![scope, key],
                )
                .map_err(sqlite_err)?;
        }
        tx.commit().map_err(sqlite_err)?;
        Ok(deleted)
    }
}
