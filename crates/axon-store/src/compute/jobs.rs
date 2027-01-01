//! Persistent compute job queue records and transition auditing.

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobRecord, ComputeJobState, ComputePriority,
    StateTransitionRecord,
};
use rusqlite::{Connection, OptionalExtension, params};

use super::ComputeStore;
use super::schema::{de_json, insert_transition, ser_json, sqlite_err, to_i64};

/// Optional filter predicates for [`ComputeStore::list_jobs`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JobFilter {
    pub state: Option<ComputeJobState>,
    pub project_id: Option<String>,
    pub caller: Option<CallerSystem>,
    pub priority: Option<ComputePriority>,
    pub limit: Option<usize>,
}

pub(crate) fn load_job(
    conn: &Connection,
    job_id: &str,
) -> Result<Option<ComputeJobRecord>, ComputeError> {
    conn.query_row(
        "SELECT record_json FROM aecp_jobs WHERE job_id = ?1",
        params![job_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)?
    .map(|raw| de_json(&raw))
    .transpose()
}

pub(crate) fn save_job(conn: &Connection, job: &ComputeJobRecord) -> Result<(), ComputeError> {
    let json = ser_json(job)?;
    conn.execute(
        "INSERT INTO aecp_jobs \
         (job_id, state, project_id, caller, priority, created_at_ms, updated_at_ms, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT(job_id) DO UPDATE SET \
           state = excluded.state, \
           project_id = excluded.project_id, \
           caller = excluded.caller, \
           priority = excluded.priority, \
           updated_at_ms = excluded.updated_at_ms, \
           record_json = excluded.record_json",
        params![
            job.job_id,
            job.state.as_str(),
            job.project_id,
            job.caller.as_str(),
            i64::from(job.priority.rank()),
            to_i64(job.created_at_ms, "created_at_ms")?,
            to_i64(job.updated_at_ms, "updated_at_ms")?,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

impl ComputeStore {
    /// Inserts or updates a compute job record in `aecp_jobs`.
    pub fn upsert_job(&mut self, job: &ComputeJobRecord) -> Result<(), ComputeError> {
        if job.job_id.trim().is_empty() {
            return Err(ComputeError::InvalidRequest {
                field: "job_id".to_string(),
                reason: "must not be empty".to_string(),
            });
        }
        let tx = self.begin_immediate()?;
        save_job(&tx, job)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Fetches a single compute job record by `job_id`.
    pub fn get_job(&self, job_id: &str) -> Result<Option<ComputeJobRecord>, ComputeError> {
        load_job(&self.conn, job_id)
    }

    /// Lists compute jobs matching the provided optional filters ordered by priority then creation time.
    pub fn list_jobs(&self, filter: &JobFilter) -> Result<Vec<ComputeJobRecord>, ComputeError> {
        let mut sql = String::from("SELECT record_json FROM aecp_jobs WHERE 1=1");
        let mut bound: Vec<String> = Vec::new();
        if let Some(state) = filter.state {
            sql.push_str(" AND state = ?");
            bound.push(state.as_str().to_string());
        }
        if let Some(ref project_id) = filter.project_id {
            sql.push_str(" AND project_id = ?");
            bound.push(project_id.clone());
        }
        if let Some(caller) = filter.caller {
            sql.push_str(" AND caller = ?");
            bound.push(caller.as_str().to_string());
        }
        if let Some(priority) = filter.priority {
            sql.push_str(" AND priority = ?");
            bound.push(priority.rank().to_string());
        }
        sql.push_str(" ORDER BY priority ASC, created_at_ms ASC, job_id ASC");
        if let Some(limit) = filter.limit {
            let lim = i64::try_from(limit.max(1)).unwrap_or(i64::MAX);
            sql.push_str(" LIMIT ");
            sql.push_str(&lim.to_string());
        }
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

    /// Transitions a job to a new state and appends an audit record to `aecp_state_transitions`.
    pub fn transition_job_state(
        &mut self,
        job_id: &str,
        to: ComputeJobState,
        timestamp_ms: u64,
        reason: &str,
        source: &str,
    ) -> Result<ComputeJobRecord, ComputeError> {
        let tx = self.begin_immediate()?;
        let mut job = load_job(&tx, job_id)?.ok_or_else(|| ComputeError::JobNotFound {
            job_id: job_id.to_string(),
        })?;
        let from = job.state;
        if from == to || from.is_terminal() {
            return Err(ComputeError::InvalidStateTransition {
                entity_kind: "job".to_string(),
                entity_id: job_id.to_string(),
                from: from.to_string(),
                to: to.to_string(),
                reason: if from == to {
                    "self-transition is not permitted".to_string()
                } else {
                    "cannot transition out of terminal job state".to_string()
                },
            });
        }
        job.state = to;
        job.updated_at_ms = job.updated_at_ms.max(timestamp_ms);
        if to == ComputeJobState::Running && job.started_at_ms.is_none() {
            job.started_at_ms = Some(timestamp_ms);
        }
        if to.is_terminal() {
            job.completed_at_ms = Some(timestamp_ms);
        }
        save_job(&tx, &job)?;
        insert_transition(
            &tx,
            &StateTransitionRecord {
                entity_kind: "job".to_string(),
                entity_id: job_id.to_string(),
                from_state: from.as_str().to_string(),
                to_state: to.as_str().to_string(),
                timestamp_ms,
                reason: reason.to_string(),
                task_id: Some(job.request_id.clone()),
                lease_id: job.lease_id.clone(),
                source: source.to_string(),
                verified: false,
            },
        )?;
        tx.commit().map_err(sqlite_err)?;
        Ok(job)
    }
}
