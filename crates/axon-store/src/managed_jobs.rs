//! Persistent registry for managed long-running subprocess groups.
//!
//! Stores `(run_id, pid, process_create_time, job_object_name, workspace_id)` so an
//! independent `axon emergency-stop` process can verify process identity against PID reuse
//! and force-terminate process groups even when `axon daemon` is offline.

use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::scheduler::{table_exists, to_i64};
use crate::store::SqliteStore;

/// Persisted lifecycle state for a managed long-running process group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedJobStatus {
    Running,
    Stopped,
    StillAlive,
    Unknown,
    Exited,
}

impl ManagedJobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
            Self::StillAlive => "still_alive",
            Self::Unknown => "unknown",
            Self::Exited => "exited",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "running" => Self::Running,
            "stopped" => Self::Stopped,
            "still_alive" => Self::StillAlive,
            "exited" => Self::Exited,
            _ => Self::Unknown,
        }
    }
}

/// Persistent registration row for a managed process group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedJobRecord {
    pub run_id: String,
    pub pid: u32,
    pub process_create_time: u64,
    pub job_object_name: Option<String>,
    pub workspace_id: String,
    pub status: ManagedJobStatus,
    pub stop_reason: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

fn map_managed_job_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ManagedJobRecord> {
    let status_raw: String = row.get(5)?;
    Ok(ManagedJobRecord {
        run_id: row.get(0)?,
        pid: row.get::<_, i64>(1)?.max(0) as u32,
        process_create_time: row.get::<_, i64>(2)?.max(0) as u64,
        job_object_name: row.get(3)?,
        workspace_id: row.get(4)?,
        status: ManagedJobStatus::parse(&status_raw),
        stop_reason: row.get(6)?,
        created_at_ms: row.get::<_, i64>(7)?.max(0) as u64,
        updated_at_ms: row.get::<_, i64>(8)?.max(0) as u64,
    })
}

impl SqliteStore {
    /// Insert or update a managed long-running job registration.
    pub fn register_managed_job(&mut self, record: &ManagedJobRecord) -> Result<(), StoreError> {
        self.ensure_writable()?;
        if record.run_id.trim().is_empty() {
            return Err(StoreError::Serialization(
                "managed job run_id must not be empty".into(),
            ));
        }
        if record.pid == 0 {
            return Err(StoreError::Serialization(
                "managed job pid must be > 0".into(),
            ));
        }
        let create_time_i = to_i64(record.process_create_time, "managed_job.create_time")?;
        let created_i = to_i64(record.created_at_ms, "managed_job.created_at_ms")?;
        let updated_i = to_i64(record.updated_at_ms, "managed_job.updated_at_ms")?;
        self.conn.execute(
            "INSERT OR REPLACE INTO managed_jobs (
                run_id, pid, process_create_time, job_object_name, workspace_id,
                status, stop_reason, created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                record.run_id,
                i64::from(record.pid),
                create_time_i,
                record.job_object_name,
                record.workspace_id,
                record.status.as_str(),
                record.stop_reason,
                created_i,
                updated_i,
            ],
        )?;
        Ok(())
    }

    /// Fetch a single managed job registration by `run_id`.
    pub fn get_managed_job(&self, run_id: &str) -> Result<Option<ManagedJobRecord>, StoreError> {
        if !table_exists(&self.conn, "managed_jobs")? {
            return Ok(None);
        }
        let row = self
            .conn
            .query_row(
                "SELECT run_id, pid, process_create_time, job_object_name, workspace_id,
                        status, stop_reason, created_at_ms, updated_at_ms
                 FROM managed_jobs WHERE run_id = ?1",
                params![run_id],
                map_managed_job_row,
            )
            .optional()?;
        Ok(row)
    }

    /// List registered managed jobs; when `only_active` is true, returns only
    /// `running`, `still_alive`, and `unknown` rows.
    pub fn list_managed_jobs(
        &self,
        only_active: bool,
    ) -> Result<Vec<ManagedJobRecord>, StoreError> {
        if !table_exists(&self.conn, "managed_jobs")? {
            return Ok(Vec::new());
        }
        let sql = if only_active {
            "SELECT run_id, pid, process_create_time, job_object_name, workspace_id,
                    status, stop_reason, created_at_ms, updated_at_ms
             FROM managed_jobs
             WHERE status IN ('running', 'still_alive', 'unknown')
             ORDER BY created_at_ms ASC, run_id ASC"
        } else {
            "SELECT run_id, pid, process_create_time, job_object_name, workspace_id,
                    status, stop_reason, created_at_ms, updated_at_ms
             FROM managed_jobs
             ORDER BY created_at_ms ASC, run_id ASC"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt
            .query_map([], map_managed_job_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Update the persisted status and optional stop reason of a managed job.
    pub fn update_managed_job_status(
        &mut self,
        run_id: &str,
        status: ManagedJobStatus,
        stop_reason: Option<&str>,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.ensure_writable()?;
        if !table_exists(&self.conn, "managed_jobs")? {
            return Ok(false);
        }
        let now_i = to_i64(now_ms, "managed_job.updated_at_ms")?;
        let updated = self.conn.execute(
            "UPDATE managed_jobs
             SET status = ?1, stop_reason = ?2, updated_at_ms = ?3
             WHERE run_id = ?4",
            params![status.as_str(), stop_reason, now_i, run_id],
        )?;
        Ok(updated > 0)
    }

    /// Mark a single task as explicitly cancelled by the user so recovery/restart never requeues it.
    pub fn mark_task_user_cancelled(
        &mut self,
        run_id: &str,
        task_id: &str,
        reason: Option<&str>,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.ensure_writable()?;
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(false);
        }
        let now_i = to_i64(now_ms, "user_cancel.now_ms")?;
        let msg = reason.unwrap_or("user_cancelled");
        let updated = match self.conn.execute(
            "UPDATE task_queue
             SET status = 'user_cancelled', user_cancelled = 1, last_error = ?1, updated_at_ms = ?2
             WHERE run_id = ?3 AND task_id = ?4",
            params![msg, now_i, run_id, task_id],
        ) {
            Ok(n) => n,
            Err(_) => self.conn.execute(
                "UPDATE task_queue
                 SET status = 'cancelled', user_cancelled = 1, last_error = ?1, updated_at_ms = ?2
                 WHERE run_id = ?3 AND task_id = ?4",
                params![msg, now_i, run_id, task_id],
            )?,
        };
        if table_exists(&self.conn, "worker_leases")? {
            let _ = self.conn.execute(
                "UPDATE worker_leases
                 SET released_at_ms = ?1, outcome = 'user_cancelled'
                 WHERE run_id = ?2 AND task_id = ?3 AND released_at_ms IS NULL",
                params![now_i, run_id, task_id],
            );
        }
        Ok(updated > 0)
    }

    /// Mark all non-terminal queued/leased/dispatched/reconciliation_pending tasks in `run_id`
    /// as `user_cancelled` so daemon restart reconciliation will never re-enqueue them.
    pub fn mark_run_user_cancelled(
        &mut self,
        run_id: &str,
        reason: Option<&str>,
        now_ms: u64,
    ) -> Result<usize, StoreError> {
        self.ensure_writable()?;
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(0);
        }
        let now_i = to_i64(now_ms, "run_user_cancel.now_ms")?;
        let msg = reason.unwrap_or("user_cancelled");
        let updated = match self.conn.execute(
            "UPDATE task_queue
             SET status = 'user_cancelled', user_cancelled = 1, last_error = ?1, updated_at_ms = ?2
             WHERE run_id = ?3 AND status NOT IN ('completed', 'failed')",
            params![msg, now_i, run_id],
        ) {
            Ok(n) => n,
            Err(_) => self.conn.execute(
                "UPDATE task_queue
                 SET status = 'cancelled', user_cancelled = 1, last_error = ?1, updated_at_ms = ?2
                 WHERE run_id = ?3 AND status NOT IN ('completed', 'failed')",
                params![msg, now_i, run_id],
            )?,
        };
        if table_exists(&self.conn, "worker_leases")? {
            let _ = self.conn.execute(
                "UPDATE worker_leases
                 SET released_at_ms = ?1, outcome = 'user_cancelled'
                 WHERE run_id = ?2 AND released_at_ms IS NULL",
                params![now_i, run_id],
            );
        }
        Ok(updated)
    }

    /// Atomically fence off any stale writer lease generation by advancing `fencing_epoch`
    /// and releasing open `worker_leases` rows when an external write receipt is lost.
    pub fn invalidate_worker_lease_generation(
        &mut self,
        run_id: &str,
        task_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<Option<u64>, StoreError> {
        self.ensure_writable()?;
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(None);
        }
        let now_i = to_i64(now_ms, "invalidate_lease.now_ms")?;
        let row: Option<(i64, String, i64)> = self
            .conn
            .query_row(
                "SELECT fencing_epoch, status, COALESCE(user_cancelled, 0)
                 FROM task_queue WHERE run_id = ?1 AND task_id = ?2",
                params![run_id, task_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((old_epoch, status, user_cancelled)) = row else {
            return Ok(None);
        };
        let new_epoch = old_epoch.saturating_add(1);
        if table_exists(&self.conn, "worker_leases")? {
            self.conn.execute(
                "UPDATE worker_leases
                 SET released_at_ms = ?1, outcome = 'invalidated_receipt_lost'
                 WHERE run_id = ?2 AND task_id = ?3 AND released_at_ms IS NULL",
                params![now_i, run_id, task_id],
            )?;
        }
        if user_cancelled == 0
            && !matches!(
                status.as_str(),
                "completed" | "failed" | "cancelled" | "user_cancelled"
            )
        {
            self.conn.execute(
                "UPDATE task_queue
                 SET fencing_epoch = ?1, status = 'reconciliation_pending',
                     last_error = ?2, updated_at_ms = ?3
                 WHERE run_id = ?4 AND task_id = ?5",
                params![new_epoch, reason, now_i, run_id, task_id],
            )?;
        } else {
            self.conn.execute(
                "UPDATE task_queue
                 SET fencing_epoch = ?1, updated_at_ms = ?2
                 WHERE run_id = ?3 AND task_id = ?4",
                params![new_epoch, now_i, run_id, task_id],
            )?;
        }
        Ok(Some(new_epoch as u64))
    }

    /// Return distinct `run_id` values present in `task_queue`.
    pub fn list_queue_run_ids(&self) -> Result<Vec<String>, StoreError> {
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT DISTINCT run_id FROM task_queue ORDER BY run_id ASC")?;
        let rows = stmt
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(rows)
    }
}
