//! Persistent scheduler queue, fenced worker leases, reaper, and deterministic crash recovery.
//!
//! Uses atomic SQLite `IMMEDIATE` transactions and strictly monotonic `fencing_epoch` tokens so
//! stale workers cannot overwrite newer state and dispatched in-flight crashes move to
//! `reconciliation_pending` instead of blind re-dispatch.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axon_core::{Command, DeliveryStatus, MergeStatus, ReservationStatus, sha256_hex};
use rusqlite::{ErrorCode, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

static LEASE_NONCE: AtomicU64 = AtomicU64::new(1);

use crate::error::StoreError;
use crate::store::{ReplayVerification, SqliteStore};

const MAX_BUSY_RETRIES: u32 = 80;

/// Persistent queue state for a scheduled task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueStatus {
    Queued,
    Leased,
    Dispatched,
    ReconciliationPending,
    Completed,
    Failed,
    Cancelled,
}

impl QueueStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Leased => "leased",
            Self::Dispatched => "dispatched",
            Self::ReconciliationPending => "reconciliation_pending",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Fenced lease token returned by [`SqliteStore::claim_next_task`] and renewed by heartbeat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseHandle {
    pub run_id: String,
    pub task_id: String,
    pub worker_id: String,
    pub fencing_epoch: u64,
    pub lease_token: String,
    pub lease_until_ms: u64,
    pub dispatched: bool,
    pub reservation_id: Option<String>,
}

/// Materialized row from `task_queue`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueTaskRow {
    pub run_id: String,
    pub task_id: String,
    pub priority: i64,
    pub status: String,
    pub fencing_epoch: u64,
    pub attempt_count: u64,
    pub max_attempts: u64,
    pub reservation_id: Option<String>,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
}

/// Outcome returned by [`SqliteStore::reclaim_expired_leases`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReclaimReport {
    pub run_id: String,
    pub now_ms: u64,
    pub expired_leases: usize,
    pub requeued_tasks: Vec<String>,
    pub failed_exhausted_tasks: Vec<String>,
    pub reconciliation_pending_tasks: Vec<String>,
    pub reservations_marked_unknown: Vec<String>,
}

/// Actionable diagnostic report emitted by `axon recover --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryDiagnosis {
    pub ok: bool,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub has_scheduler_tables: bool,
    pub queued_tasks: Vec<QueueTaskRow>,
    pub active_leases: Vec<LeaseHandle>,
    pub expired_leases: Vec<LeaseHandle>,
    pub reconciliation_pending_tasks: Vec<QueueTaskRow>,
    pub unknown_reservations: Vec<UnknownReservationInfo>,
    #[serde(default)]
    pub orphaned_active_reservations: Vec<UnknownReservationInfo>,
    #[serde(default)]
    pub pending_post_merge_tasks: Vec<PendingMergeRecoveryInfo>,
    #[serde(default)]
    pub worktree_diagnostics: Vec<String>,
    pub recommended_commands: Vec<String>,
    pub replay: ReplayVerification,
}

/// Details of an applied merge whose post-merge verification, delivery, or rollback is unfinished.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMergeRecoveryInfo {
    pub task_id: String,
    pub attempt_id: Option<String>,
    pub baseline_commit: Option<String>,
    pub merged_commit: Option<String>,
    pub post_merge_verified: Option<bool>,
    pub delivery_status: String,
    pub repo_dir: Option<String>,
    pub merge_receipt_path: Option<String>,
    pub merge_receipt_present: bool,
    pub rollback_patch_path: Option<String>,
    pub rollback_diagnostic_path: Option<String>,
    pub reason: String,
}

/// Details of an `UnknownPending` reservation awaiting operator/caller reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnknownReservationInfo {
    pub reservation_id: String,
    pub task_id: String,
    pub unit: String,
    pub held_amount: u64,
    pub reason: String,
}

fn is_busy(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(f, _)
            if f.code == ErrorCode::DatabaseBusy || f.code == ErrorCode::DatabaseLocked
    )
}

fn to_i64(val: u64, ctx: &str) -> Result<i64, StoreError> {
    i64::try_from(val).map_err(|_| StoreError::AmountOutOfRange {
        context: ctx.to_string(),
        value: val,
    })
}

fn table_exists(conn: &rusqlite::Connection, table: &str) -> Result<bool, StoreError> {
    let found: Option<String> = conn
        .query_row(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |r| r.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

impl SqliteStore {
    fn ensure_writable(&self) -> Result<(), StoreError> {
        if self.read_only {
            return Err(StoreError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
                Some("store opened read-only".into()),
            )));
        }
        Ok(())
    }

    /// Enqueue a task idempotently inside `run_id`. Re-enqueueing an existing `(run_id, task_id)`
    /// is a no-op returning `Ok(false)`.
    pub fn enqueue_task(
        &mut self,
        run_id: &str,
        task_id: &str,
        priority: i64,
        max_attempts: u32,
        payload_json: Option<&str>,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.ensure_writable()?;
        if max_attempts == 0 {
            return Err(StoreError::Serialization(
                "max_attempts must be >= 1".into(),
            ));
        }
        let now_i = to_i64(now_ms, "enqueue.now_ms")?;
        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO task_queue (
                    run_id, task_id, priority, status, fencing_epoch, attempt_count, max_attempts,
                    reservation_id, payload_json, last_error, created_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, ?3, 'queued', 0, 0, ?4, NULL, ?5, NULL, ?6, ?6)",
                params![
                    run_id,
                    task_id,
                    priority,
                    i64::from(max_attempts),
                    payload_json,
                    now_i
                ],
            )?;
            tx.commit()?;
            return Ok(inserted > 0);
        }
    }

    /// Atomically claim the highest-priority queued task under a monotonic fencing epoch and
    /// live-lease concurrency cap.
    pub fn claim_next_task(
        &mut self,
        run_id: &str,
        worker_id: &str,
        now_ms: u64,
        lease_ttl_ms: u64,
        max_concurrent_leases: usize,
    ) -> Result<Option<LeaseHandle>, StoreError> {
        self.ensure_writable()?;
        let now_i = to_i64(now_ms, "claim.now_ms")?;
        let lease_until = now_ms.saturating_add(lease_ttl_ms.max(1));
        let until_i = to_i64(lease_until, "claim.lease_until_ms")?;

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };

            let active_live: i64 = tx.query_row(
                "SELECT COUNT(*) FROM worker_leases
                 WHERE run_id = ?1 AND released_at_ms IS NULL AND lease_until_ms >= ?2",
                params![run_id, now_i],
                |r| r.get(0),
            )?;
            let next_row: Option<(String, i64, i64)> = tx
                .query_row(
                    "SELECT task_id, fencing_epoch, attempt_count FROM task_queue
                     WHERE run_id = ?1 AND status = 'queued'
                     ORDER BY priority DESC, created_at_ms ASC, task_id ASC
                     LIMIT 1",
                    params![run_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;

            let Some((task_id, old_epoch, old_attempts)) = next_row else {
                tx.commit()?;
                return Ok(None);
            };

            if max_concurrent_leases == 0 || (active_live as usize) >= max_concurrent_leases {
                return Err(StoreError::ConcurrencyLimitReached {
                    active: active_live as usize,
                    limit: max_concurrent_leases,
                });
            }

            let new_epoch = old_epoch + 1;
            let new_attempts = old_attempts + 1;
            let nonce = LEASE_NONCE.fetch_add(1, Ordering::Relaxed);
            let wall_ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let seed = format!(
                "{run_id}:{task_id}:{worker_id}:{new_epoch}:{now_ms}:{}:{nonce}:{wall_ns}",
                std::process::id()
            );
            let lease_token = format!("lease_{}", &sha256_hex(seed.as_bytes())[..24]);

            let updated = tx.execute(
                "UPDATE task_queue
                 SET status = 'leased', fencing_epoch = ?1, attempt_count = ?2, updated_at_ms = ?3
                 WHERE run_id = ?4 AND task_id = ?5 AND status = 'queued' AND fencing_epoch = ?6",
                params![new_epoch, new_attempts, now_i, run_id, task_id, old_epoch],
            )?;
            if updated != 1 {
                return Err(StoreError::StaleLease { task_id });
            }

            tx.execute(
                "INSERT INTO worker_leases (
                    run_id, task_id, fencing_epoch, lease_token, worker_id, dispatched,
                    reservation_id, acquired_at_ms, heartbeat_at_ms, lease_until_ms,
                    released_at_ms, outcome
                 ) VALUES (?1, ?2, ?3, ?4, ?5, 0, NULL, ?6, ?6, ?7, NULL, NULL)",
                params![
                    run_id,
                    task_id,
                    new_epoch,
                    lease_token,
                    worker_id,
                    now_i,
                    until_i
                ],
            )?;
            tx.commit()?;

            return Ok(Some(LeaseHandle {
                run_id: run_id.to_string(),
                task_id,
                worker_id: worker_id.to_string(),
                fencing_epoch: new_epoch as u64,
                lease_token,
                lease_until_ms: lease_until,
                dispatched: false,
                reservation_id: None,
            }));
        }
    }

    /// Renew an active lease only if token, epoch, and expiry still hold.
    pub fn heartbeat_lease(
        &mut self,
        handle: &LeaseHandle,
        now_ms: u64,
        extend_ms: u64,
    ) -> Result<LeaseHandle, StoreError> {
        self.ensure_writable()?;
        let now_i = to_i64(now_ms, "heartbeat.now_ms")?;
        let new_until = now_ms.saturating_add(extend_ms.max(1));
        let until_i = to_i64(new_until, "heartbeat.lease_until_ms")?;
        let epoch_i = to_i64(handle.fencing_epoch, "heartbeat.fencing_epoch")?;

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            let updated = tx.execute(
                "UPDATE worker_leases
                 SET heartbeat_at_ms = ?1, lease_until_ms = ?2
                 WHERE run_id = ?3 AND task_id = ?4 AND fencing_epoch = ?5
                   AND lease_token = ?6 AND released_at_ms IS NULL AND lease_until_ms >= ?1",
                params![
                    now_i,
                    until_i,
                    handle.run_id,
                    handle.task_id,
                    epoch_i,
                    handle.lease_token
                ],
            )?;
            if updated != 1 {
                return Err(StoreError::StaleLease {
                    task_id: handle.task_id.clone(),
                });
            }
            tx.commit()?;
            let mut next = handle.clone();
            next.lease_until_ms = new_until;
            return Ok(next);
        }
    }

    /// Persist active attempt resource ownership (repo/worktree/branch/pid) in `task_queue.payload_json`.
    pub fn update_queue_payload(
        &mut self,
        run_id: &str,
        task_id: &str,
        payload_json: &str,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_i = to_i64(now_ms, "update_payload.now_ms")?;
        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            tx.execute(
                "UPDATE task_queue SET payload_json = ?1, updated_at_ms = ?2 WHERE run_id = ?3 AND task_id = ?4",
                params![payload_json, now_i, run_id, task_id],
            )?;
            tx.commit()?;
            return Ok(());
        }
    }

    /// Merge top-level fields from `patch` (must be a JSON object) into `task_queue.payload_json`
    /// atomically without clobbering unrelated persisted metadata.
    pub fn merge_queue_payload_json(
        &mut self,
        run_id: &str,
        task_id: &str,
        patch: &serde_json::Value,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let Some(patch_obj) = patch.as_object() else {
            return Err(StoreError::Serialization(
                "queue payload patch must be a JSON object".into(),
            ));
        };
        let now_i = to_i64(now_ms, "merge_payload.now_ms")?;
        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            let existing: Option<Option<String>> = tx
                .query_row(
                    "SELECT payload_json FROM task_queue WHERE run_id = ?1 AND task_id = ?2",
                    params![run_id, task_id],
                    |r| r.get(0),
                )
                .optional()?;
            let mut base = existing
                .flatten()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default();
            for (k, v) in patch_obj {
                base.insert(k.clone(), v.clone());
            }
            let merged = serde_json::Value::Object(base).to_string();
            tx.execute(
                "UPDATE task_queue SET payload_json = ?1, updated_at_ms = ?2 WHERE run_id = ?3 AND task_id = ?4",
                params![merged, now_i, run_id, task_id],
            )?;
            tx.commit()?;
            return Ok(());
        }
    }

    /// Update a task queue row's status and last_error without modifying unrelated payload metadata.
    pub fn set_queue_status(
        &mut self,
        run_id: &str,
        task_id: &str,
        status: QueueStatus,
        last_error: Option<&str>,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(());
        }
        let now_i = to_i64(now_ms, "set_queue_status.now_ms")?;
        self.conn.execute(
            "UPDATE task_queue SET status = ?1, last_error = ?2, updated_at_ms = ?3
             WHERE run_id = ?4 AND task_id = ?5",
            params![status.as_str(), last_error, now_i, run_id, task_id],
        )?;
        Ok(())
    }

    /// Return `(task_id, status, payload_json)` rows for `run_id`, or empty if scheduler tables are absent.
    pub fn list_queue_payloads(
        &self,
        run_id: &str,
    ) -> Result<Vec<(String, String, Option<String>)>, StoreError> {
        if !table_exists(&self.conn, "task_queue")? {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT task_id, status, payload_json FROM task_queue WHERE run_id = ?1 ORDER BY task_id ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Persist external dispatch intent BEFORE making an external call.
    /// Once marked dispatched, lease expiry transitions to `reconciliation_pending` instead of requeue.
    pub fn mark_lease_dispatched(
        &mut self,
        handle: &LeaseHandle,
        reservation_id: Option<&str>,
        now_ms: u64,
    ) -> Result<LeaseHandle, StoreError> {
        self.ensure_writable()?;
        let now_i = to_i64(now_ms, "dispatch.now_ms")?;
        let epoch_i = to_i64(handle.fencing_epoch, "dispatch.fencing_epoch")?;

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            let lease_updated = tx.execute(
                "UPDATE worker_leases
                 SET dispatched = 1, reservation_id = ?1, heartbeat_at_ms = ?2
                 WHERE run_id = ?3 AND task_id = ?4 AND fencing_epoch = ?5
                   AND lease_token = ?6 AND released_at_ms IS NULL AND lease_until_ms >= ?2",
                params![
                    reservation_id,
                    now_i,
                    handle.run_id,
                    handle.task_id,
                    epoch_i,
                    handle.lease_token
                ],
            )?;
            let queue_updated = if lease_updated == 1 {
                tx.execute(
                    "UPDATE task_queue
                     SET status = 'dispatched', reservation_id = ?1, updated_at_ms = ?2
                     WHERE run_id = ?3 AND task_id = ?4 AND fencing_epoch = ?5
                       AND status IN ('leased', 'dispatched')",
                    params![
                        reservation_id,
                        now_i,
                        handle.run_id,
                        handle.task_id,
                        epoch_i
                    ],
                )?
            } else {
                0
            };
            if lease_updated != 1 || queue_updated != 1 {
                return Err(StoreError::StaleLease {
                    task_id: handle.task_id.clone(),
                });
            }
            tx.commit()?;
            let mut next = handle.clone();
            next.dispatched = true;
            next.reservation_id = reservation_id.map(ToOwned::to_owned);
            return Ok(next);
        }
    }

    /// Conditionally complete a leased task only when the lease token and epoch are still current
    /// and the task is not in a terminal state.
    pub fn complete_leased_task(
        &mut self,
        handle: &LeaseHandle,
        final_status: QueueStatus,
        last_error: Option<&str>,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        if !matches!(
            final_status,
            QueueStatus::Completed
                | QueueStatus::Failed
                | QueueStatus::Cancelled
                | QueueStatus::Queued
                | QueueStatus::ReconciliationPending
        ) {
            return Err(StoreError::Serialization(format!(
                "invalid completion status {:?}",
                final_status
            )));
        }
        let now_i = to_i64(now_ms, "complete.now_ms")?;
        let epoch_i = to_i64(handle.fencing_epoch, "complete.fencing_epoch")?;

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };
            let lease_updated = tx.execute(
                "UPDATE worker_leases
                 SET released_at_ms = ?1, outcome = ?2
                 WHERE run_id = ?3 AND task_id = ?4 AND fencing_epoch = ?5
                   AND lease_token = ?6 AND released_at_ms IS NULL AND lease_until_ms >= ?1",
                params![
                    now_i,
                    final_status.as_str(),
                    handle.run_id,
                    handle.task_id,
                    epoch_i,
                    handle.lease_token
                ],
            )?;
            let queue_updated = if lease_updated == 1 {
                tx.execute(
                    "UPDATE task_queue
                     SET status = ?1, last_error = ?2, updated_at_ms = ?3
                     WHERE run_id = ?4 AND task_id = ?5 AND fencing_epoch = ?6
                       AND status IN ('leased', 'dispatched')",
                    params![
                        final_status.as_str(),
                        last_error,
                        now_i,
                        handle.run_id,
                        handle.task_id,
                        epoch_i
                    ],
                )?
            } else {
                0
            };
            if lease_updated != 1 || queue_updated != 1 {
                return Err(StoreError::StaleLease {
                    task_id: handle.task_id.clone(),
                });
            }
            tx.commit()?;
            return Ok(());
        }
    }

    /// Reap all leases with `lease_until_ms < now_ms`.
    /// - Undispatched leases are requeued (or failed if `attempt_count >= max_attempts`).
    /// - Dispatched/in-flight leases transition to `reconciliation_pending` and mark any active
    ///   budget reservation `UnknownPending` (never blindly re-dispatched).
    pub fn reclaim_expired_leases(
        &mut self,
        run_id: &str,
        now_ms: u64,
    ) -> Result<ReclaimReport, StoreError> {
        self.ensure_writable()?;
        let now_i = to_i64(now_ms, "reclaim.now_ms")?;
        let mut requeued_tasks = Vec::new();
        let mut failed_exhausted_tasks = Vec::new();
        let mut reconciliation_pending_tasks = Vec::new();
        let mut to_mark_unknown: Vec<(String, u64, String)> = Vec::new();
        let expired_count: usize;

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(e) if is_busy(&e) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(e) => return Err(StoreError::Sqlite(e)),
            };

            let expired: Vec<(String, i64, i64, Option<String>)> = {
                let mut stmt = tx.prepare(
                    "SELECT task_id, fencing_epoch, dispatched, reservation_id
                     FROM worker_leases
                     WHERE run_id = ?1 AND released_at_ms IS NULL AND lease_until_ms < ?2
                     ORDER BY fencing_epoch ASC, task_id ASC",
                )?;
                stmt.query_map(params![run_id, now_i], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?
                .collect::<Result<Vec<_>, _>>()?
            };
            expired_count = expired.len();

            for (task_id, epoch, dispatched, res_id) in expired {
                if dispatched == 1 {
                    tx.execute(
                        "UPDATE worker_leases
                         SET released_at_ms = ?1, outcome = 'expired_reconciliation_pending'
                         WHERE run_id = ?2 AND task_id = ?3 AND fencing_epoch = ?4 AND released_at_ms IS NULL",
                        params![now_i, run_id, task_id, epoch],
                    )?;
                    tx.execute(
                        "UPDATE task_queue
                         SET status = 'reconciliation_pending',
                             last_error = 'lease expired after external dispatch intent persisted',
                             updated_at_ms = ?1
                         WHERE run_id = ?2 AND task_id = ?3 AND fencing_epoch = ?4
                           AND status IN ('leased', 'dispatched')",
                        params![now_i, run_id, task_id, epoch],
                    )?;
                    reconciliation_pending_tasks.push(task_id.clone());
                    if let Some(rid) = res_id {
                        to_mark_unknown.push((task_id, epoch as u64, rid));
                    }
                } else {
                    let counts: Option<(i64, i64)> = tx
                        .query_row(
                            "SELECT attempt_count, max_attempts FROM task_queue WHERE run_id = ?1 AND task_id = ?2",
                            params![run_id, task_id],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()?;
                    let exhausted = counts.is_some_and(|(a, m)| a >= m);
                    let next_status = if exhausted { "failed" } else { "queued" };
                    let lease_outcome = if exhausted {
                        "expired_exhausted"
                    } else {
                        "expired_requeued"
                    };
                    tx.execute(
                        "UPDATE worker_leases
                         SET released_at_ms = ?1, outcome = ?2
                         WHERE run_id = ?3 AND task_id = ?4 AND fencing_epoch = ?5 AND released_at_ms IS NULL",
                        params![now_i, lease_outcome, run_id, task_id, epoch],
                    )?;
                    let q_err = if exhausted {
                        Some("lease expired and max_attempts exhausted")
                    } else {
                        Some("lease expired before dispatch; requeued for retry")
                    };
                    tx.execute(
                        "UPDATE task_queue
                         SET status = ?1, last_error = ?2, updated_at_ms = ?3
                         WHERE run_id = ?4 AND task_id = ?5 AND fencing_epoch = ?6
                           AND status = 'leased'",
                        params![next_status, q_err, now_i, run_id, task_id, epoch],
                    )?;
                    if exhausted {
                        failed_exhausted_tasks.push(task_id);
                    } else {
                        requeued_tasks.push(task_id);
                    }
                }
            }

            // Also recover any pre-existing reconciliation_pending rows whose reservation might
            // still be Active if a previous process crashed between lease reap and MarkBudgetUnknown.
            let pending_res: Vec<(String, i64, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT task_id, fencing_epoch, reservation_id
                     FROM task_queue
                     WHERE run_id = ?1 AND status = 'reconciliation_pending' AND reservation_id IS NOT NULL
                     ORDER BY task_id ASC",
                )?;
                stmt.query_map(params![run_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<Result<Vec<_>, _>>()?
            };
            for (tid, ep, rid) in pending_res {
                if !to_mark_unknown
                    .iter()
                    .any(|(_, _, existing)| existing == &rid)
                {
                    to_mark_unknown.push((tid, ep.max(0) as u64, rid));
                }
            }

            tx.commit()?;
            break;
        }

        // Mark any still-active reservations for reaped dispatched tasks as UnknownPending,
        // and also detect orphaned Active reservations that have no live lease covering them.
        let mut reservations_marked_unknown = Vec::new();
        let mut handled_res_ids = BTreeSet::new();
        let live_res_ids: BTreeSet<String>;
        let live_task_ids: BTreeSet<String>;
        {
            let mut lstmt = self.conn.prepare(
                "SELECT task_id, reservation_id FROM worker_leases
                 WHERE run_id = ?1 AND released_at_ms IS NULL AND lease_until_ms >= ?2",
            )?;
            let pairs: Vec<(String, Option<String>)> = lstmt
                .query_map(params![run_id, now_i], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?;
            live_task_ids = pairs.iter().map(|(t, _)| t.clone()).collect();
            live_res_ids = pairs.iter().filter_map(|(_, r)| r.clone()).collect();
        }

        let load_state = |s: &SqliteStore| {
            let cp = s.load_latest_checkpoint(run_id).ok().flatten();
            let after = cp.as_ref().map_or(0, |c| c.last_seq);
            let evs = s.load_events(run_id, after).ok()?;
            axon_core::replay_events(cp.as_ref(), &evs).ok()
        };

        if !to_mark_unknown.is_empty() {
            let state = self
                .replay_verify(run_id)
                .ok()
                .and_then(|_| load_state(self));
            for (task_id, epoch, rid) in to_mark_unknown {
                let is_active = state.as_ref().is_some_and(|st| {
                    st.reservations
                        .get(&rid)
                        .is_some_and(|r| matches!(r.status, ReservationStatus::Active { .. }))
                });
                if is_active {
                    let idem = format!("reclaim-unknown-{run_id}-{task_id}-{epoch}");
                    self.execute_command(
                        run_id,
                        Some(&idem),
                        now_ms,
                        Command::MarkBudgetUnknown {
                            reservation_id: rid.clone(),
                            reason: format!(
                                "worker lease expired in-flight for task {task_id} (epoch {epoch})"
                            ),
                        },
                    )?;
                    handled_res_ids.insert(rid.clone());
                    reservations_marked_unknown.push(rid);
                }
            }
        }

        if let Some(state) = load_state(self) {
            let orphan_res: Vec<(String, String, bool)> = state
                .reservations
                .values()
                .filter_map(|res| {
                    if !matches!(res.status, ReservationStatus::Active { .. }) {
                        return None;
                    }
                    if handled_res_ids.contains(&res.reservation_id)
                        || live_res_ids.contains(&res.reservation_id)
                        || live_task_ids.contains(&res.task_id)
                    {
                        return None;
                    }
                    Some((
                        res.reservation_id.clone(),
                        res.task_id.clone(),
                        res.attempt_id.is_some(),
                    ))
                })
                .collect();
            for (rid, tid, was_dispatched) in orphan_res {
                if was_dispatched {
                    let idem = format!("reclaim-orphan-unknown-{run_id}-{rid}");
                    self.execute_command(
                        run_id,
                        Some(&idem),
                        now_ms,
                        Command::MarkBudgetUnknown {
                            reservation_id: rid.clone(),
                            reason: format!(
                                "orphaned active reservation for dispatched task {tid} without live worker lease"
                            ),
                        },
                    )?;
                    let _ = self.conn.execute(
                        "UPDATE task_queue
                         SET status = 'reconciliation_pending',
                             last_error = 'orphaned active reservation recovered to reconciliation_pending',
                             updated_at_ms = ?1
                         WHERE run_id = ?2 AND task_id = ?3
                           AND status NOT IN ('reconciliation_pending', 'completed', 'failed', 'cancelled')",
                        params![now_i, run_id, tid],
                    );
                    reservations_marked_unknown.push(rid);
                } else {
                    let idem = format!("reclaim-orphan-release-{run_id}-{rid}");
                    self.execute_command(
                        run_id,
                        Some(&idem),
                        now_ms,
                        Command::ReleaseBudget {
                            reservation_id: rid,
                            reason: format!(
                                "orphaned undispatched reservation for task {tid} without live worker lease"
                            ),
                        },
                    )?;
                }
            }
        }

        Ok(ReclaimReport {
            run_id: run_id.to_string(),
            now_ms,
            expired_leases: expired_count,
            requeued_tasks,
            failed_exhausted_tasks,
            reconciliation_pending_tasks,
            reservations_marked_unknown,
        })
    }

    /// Inspect run state, scheduler queue, leases, and unknown-cost holds without mutating the DB.
    pub fn diagnose_recovery(
        &self,
        db_path: &Path,
        run_id: &str,
        now_ms: u64,
    ) -> Result<RecoveryDiagnosis, StoreError> {
        let replay = self.replay_verify(run_id)?;
        let has_scheduler_tables =
            table_exists(&self.conn, "task_queue")? && table_exists(&self.conn, "worker_leases")?;

        let mut queued_tasks = Vec::new();
        let mut reconciliation_pending_tasks = Vec::new();
        let mut active_leases = Vec::new();
        let mut expired_leases = Vec::new();

        if has_scheduler_tables {
            let mut stmt = self.conn.prepare(
                "SELECT run_id, task_id, priority, status, fencing_epoch, attempt_count, max_attempts,
                        reservation_id, last_error, updated_at_ms
                 FROM task_queue WHERE run_id = ?1 ORDER BY priority DESC, task_id ASC",
            )?;
            let rows = stmt
                .query_map(params![run_id], |r| {
                    Ok(QueueTaskRow {
                        run_id: r.get(0)?,
                        task_id: r.get(1)?,
                        priority: r.get(2)?,
                        status: r.get(3)?,
                        fencing_epoch: r.get::<_, i64>(4)? as u64,
                        attempt_count: r.get::<_, i64>(5)? as u64,
                        max_attempts: r.get::<_, i64>(6)? as u64,
                        reservation_id: r.get(7)?,
                        last_error: r.get(8)?,
                        updated_at_ms: r.get::<_, i64>(9)? as u64,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for row in rows {
                match row.status.as_str() {
                    "queued" => queued_tasks.push(row),
                    "reconciliation_pending" => reconciliation_pending_tasks.push(row),
                    _ => {}
                }
            }

            let mut lstmt = self.conn.prepare(
                "SELECT run_id, task_id, worker_id, fencing_epoch, lease_token, lease_until_ms,
                        dispatched, reservation_id
                 FROM worker_leases
                 WHERE run_id = ?1 AND released_at_ms IS NULL
                 ORDER BY fencing_epoch ASC, task_id ASC",
            )?;
            let leases = lstmt
                .query_map(params![run_id], |r| {
                    Ok(LeaseHandle {
                        run_id: r.get(0)?,
                        task_id: r.get(1)?,
                        worker_id: r.get(2)?,
                        fencing_epoch: r.get::<_, i64>(3)? as u64,
                        lease_token: r.get(4)?,
                        lease_until_ms: r.get::<_, i64>(5)? as u64,
                        dispatched: r.get::<_, i64>(6)? == 1,
                        reservation_id: r.get(7)?,
                    })
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for lease in leases {
                if lease.lease_until_ms < now_ms {
                    expired_leases.push(lease);
                } else {
                    active_leases.push(lease);
                }
            }
        }

        let cp = self.load_latest_checkpoint(run_id)?;
        let after = cp.as_ref().map_or(0, |c| c.last_seq);
        let evs = self.load_events(run_id, after)?;
        let state = axon_core::replay_events(cp.as_ref(), &evs)?;
        let live_res_ids: BTreeSet<String> = active_leases
            .iter()
            .filter_map(|l| l.reservation_id.clone())
            .collect();
        let live_task_ids: BTreeSet<String> =
            active_leases.iter().map(|l| l.task_id.clone()).collect();
        let mut unknown_reservations = Vec::new();
        let mut orphaned_active_reservations = Vec::new();
        for res in state.reservations.values() {
            match &res.status {
                ReservationStatus::UnknownPending { held, reason } => {
                    unknown_reservations.push(UnknownReservationInfo {
                        reservation_id: res.reservation_id.clone(),
                        task_id: res.task_id.clone(),
                        unit: res.unit.clone(),
                        held_amount: *held,
                        reason: reason.clone(),
                    });
                }
                ReservationStatus::Active { amount } => {
                    let covered_by_live_lease = live_res_ids.contains(&res.reservation_id)
                        || live_task_ids.contains(&res.task_id);
                    if !covered_by_live_lease {
                        orphaned_active_reservations.push(UnknownReservationInfo {
                            reservation_id: res.reservation_id.clone(),
                            task_id: res.task_id.clone(),
                            unit: res.unit.clone(),
                            held_amount: *amount,
                            reason: if res.attempt_id.is_some() {
                                "active dispatched reservation has no live worker lease".to_string()
                            } else {
                                "active undispatched reservation has no live worker lease"
                                    .to_string()
                            },
                        });
                    }
                }
                ReservationStatus::Settled { .. } | ReservationStatus::Released { .. } => {}
            }
        }

        let db_str = db_path.display().to_string();
        let mut worktree_diagnostics = Vec::new();
        let mut recommended_commands = Vec::new();
        if !expired_leases.is_empty() || !orphaned_active_reservations.is_empty() {
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reclaim-now-ms {now_ms} --json"
            ));
        }
        if has_scheduler_tables && let Ok(payloads) = self.list_queue_payloads(run_id) {
            for (tid, status, pj) in payloads {
                if !matches!(
                    status.as_str(),
                    "reconciliation_pending" | "leased" | "dispatched" | "queued" | "failed"
                ) {
                    continue;
                }
                if matches!(status.as_str(), "leased" | "dispatched")
                    && live_task_ids.contains(&tid)
                {
                    continue;
                }
                let Some(raw) = pj else {
                    continue;
                };
                let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
                    continue;
                };
                let cleanup_status = val
                    .get("worktreeCleanup")
                    .and_then(|c| c.get("status"))
                    .and_then(serde_json::Value::as_str);
                let cleanup_reason = val
                    .get("worktreeCleanup")
                    .and_then(|c| c.get("reason"))
                    .and_then(serde_json::Value::as_str);
                if matches!(
                    cleanup_status,
                    Some("cleaned" | "already_cleaned" | "already_absent")
                ) {
                    if let Some(wt) = val.get("worktreePath").and_then(serde_json::Value::as_str)
                        && Path::new(wt).exists()
                    {
                        worktree_diagnostics.push(format!(
                            "task `{tid}` worktree was previously cleaned; directory at `{wt}` is not owned by this task and was preserved"
                        ));
                    }
                    continue;
                }
                if cleanup_status == Some("preserved") {
                    worktree_diagnostics.push(format!(
                        "task `{tid}` worktree preserved: {}",
                        cleanup_reason.unwrap_or("ownership or clean-state check failed")
                    ));
                    continue;
                }
                if matches!(
                    status.as_str(),
                    "reconciliation_pending" | "leased" | "dispatched"
                ) && let Some(wt) = val.get("worktreePath").and_then(serde_json::Value::as_str)
                    && Path::new(wt).exists()
                {
                    let rec_cmd = format!(
                        "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reclaim-now-ms {now_ms} --json"
                    );
                    if !recommended_commands.contains(&rec_cmd) {
                        recommended_commands.push(rec_cmd);
                    }
                }
            }
        }
        let mut pending_post_merge_tasks = Vec::new();
        let payloads_by_task: std::collections::BTreeMap<String, serde_json::Value> =
            if has_scheduler_tables && let Ok(rows) = self.list_queue_payloads(run_id) {
                rows.into_iter()
                    .filter_map(|(tid, _, pj)| {
                        pj.and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                            .map(|v| (tid, v))
                    })
                    .collect()
            } else {
                std::collections::BTreeMap::new()
            };
        for task in state.tasks.values() {
            if task.four_state.merge_status == MergeStatus::Applied
                && task.four_state.delivery_status != DeliveryStatus::Delivered
            {
                let payload_val = payloads_by_task.get(&task.task_id);
                let applied = payload_val.and_then(|v| v.get("appliedMerge"));
                let refusal = payload_val.and_then(|v| v.get("rollbackRefusal"));
                let receipt_path = applied
                    .and_then(|a| a.get("mergeReceiptPath"))
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned);
                let merge_receipt_present = receipt_path
                    .as_deref()
                    .is_some_and(|p| Path::new(p).is_file());
                let repo_dir = applied
                    .and_then(|a| a.get("repoDir"))
                    .and_then(serde_json::Value::as_str)
                    .or_else(|| {
                        payload_val
                            .and_then(|v| v.get("repoDir"))
                            .and_then(serde_json::Value::as_str)
                    })
                    .map(ToOwned::to_owned);
                let reason = match task.post_merge_verified {
                    None => "merge applied but post-merge verification has not completed".to_string(),
                    Some(false) => {
                        "merge applied and post-merge verification failed; rollback refused or pending"
                            .to_string()
                    }
                    Some(true) => {
                        "merge applied and post-merge verification passed, but delivery was not finalized"
                            .to_string()
                    }
                };
                pending_post_merge_tasks.push(PendingMergeRecoveryInfo {
                    task_id: task.task_id.clone(),
                    attempt_id: task.active_attempt_id.clone().or_else(|| {
                        applied
                            .and_then(|a| a.get("attemptId"))
                            .and_then(serde_json::Value::as_str)
                            .map(ToOwned::to_owned)
                    }),
                    baseline_commit: task.baseline_commit.clone().or_else(|| {
                        applied
                            .and_then(|a| a.get("baselineCommit"))
                            .and_then(serde_json::Value::as_str)
                            .map(ToOwned::to_owned)
                    }),
                    merged_commit: task.merged_commit.clone().or_else(|| {
                        applied
                            .and_then(|a| a.get("mergedCommit"))
                            .and_then(serde_json::Value::as_str)
                            .map(ToOwned::to_owned)
                    }),
                    post_merge_verified: task.post_merge_verified,
                    delivery_status: serde_json::to_value(task.four_state.delivery_status)
                        .ok()
                        .and_then(|v| v.as_str().map(ToOwned::to_owned))
                        .unwrap_or_else(|| "pending".into()),
                    repo_dir,
                    merge_receipt_path: receipt_path,
                    merge_receipt_present,
                    rollback_patch_path: refusal
                        .and_then(|r| r.get("patchPath"))
                        .and_then(serde_json::Value::as_str)
                        .map(ToOwned::to_owned)
                        .or_else(|| task.patch_path.clone()),
                    rollback_diagnostic_path: refusal
                        .and_then(|r| r.get("diagnosticPath"))
                        .and_then(serde_json::Value::as_str)
                        .map(ToOwned::to_owned),
                    reason,
                });
            }
        }

        for u in &unknown_reservations {
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reconcile \"{}\" --actual <CONFIRMED_AMOUNT> --json",
                u.reservation_id
            ));
        }
        for pm in &pending_post_merge_tasks {
            if pm.post_merge_verified != Some(false) {
                recommended_commands.push(format!(
                    "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reverify-merge \"{}\" --json",
                    pm.task_id
                ));
            }
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --rollback-merge \"{}\" --json",
                pm.task_id
            ));
            recommended_commands.push(format!(
                "axon inspect --db \"{db_str}\" --run-id \"{run_id}\" --format text"
            ));
        }
        if recommended_commands.is_empty() && !replay.ok {
            recommended_commands.push(format!(
                "axon replay --db \"{db_str}\" --run-id \"{run_id}\" --json"
            ));
        }

        let ok = replay.ok
            && expired_leases.is_empty()
            && reconciliation_pending_tasks.is_empty()
            && unknown_reservations.is_empty()
            && orphaned_active_reservations.is_empty()
            && pending_post_merge_tasks.is_empty();

        Ok(RecoveryDiagnosis {
            ok,
            run_id: run_id.to_string(),
            has_scheduler_tables,
            queued_tasks,
            active_leases,
            expired_leases,
            reconciliation_pending_tasks,
            unknown_reservations,
            orphaned_active_reservations,
            pending_post_merge_tasks,
            worktree_diagnostics,
            recommended_commands,
            replay,
        })
    }

    /// Reconcile an `UnknownPending` reservation after manual/provider confirmation and clear
    /// its `reconciliation_pending` queue row ONLY when no applied merge awaits verification or rollback.
    pub fn reconcile_unknown_and_close_queue(
        &mut self,
        run_id: &str,
        reservation_id: &str,
        actual_amount: u64,
        note: Option<String>,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let idem = format!("recover-reconcile-{run_id}-{reservation_id}-{actual_amount}");
        let out = self.execute_command(
            run_id,
            Some(&idem),
            now_ms,
            Command::ReconcileBudgetUnknown {
                reservation_id: reservation_id.to_string(),
                actual_amount,
                note,
            },
        )?;
        if table_exists(&self.conn, "task_queue")? {
            let now_i = to_i64(now_ms, "reconcile.now_ms")?;
            let task_ids: Vec<String> = {
                let mut stmt = self.conn.prepare(
                    "SELECT task_id FROM task_queue WHERE run_id = ?1 AND reservation_id = ?2 AND status = 'reconciliation_pending'",
                )?;
                stmt.query_map(params![run_id, reservation_id], |r| r.get(0))?
                    .collect::<Result<Vec<_>, _>>()?
            };
            for tid in task_ids {
                let merge_still_pending = out.state.tasks.get(&tid).is_some_and(|t| {
                    t.four_state.merge_status == MergeStatus::Applied
                        && t.four_state.delivery_status != DeliveryStatus::Delivered
                });
                if merge_still_pending {
                    let _ = self.conn.execute(
                        "UPDATE task_queue SET status = 'reconciliation_pending',
                                last_error = 'reconciled unknown cost; post-merge verification or rollback still pending',
                                updated_at_ms = ?1
                         WHERE run_id = ?2 AND task_id = ?3",
                        params![now_i, run_id, tid],
                    )?;
                } else {
                    let _ = self.conn.execute(
                        "UPDATE task_queue SET status = 'failed',
                                last_error = 'reconciled unknown cost',
                                updated_at_ms = ?1
                         WHERE run_id = ?2 AND task_id = ?3 AND status = 'reconciliation_pending'",
                        params![now_i, run_id, tid],
                    )?;
                }
            }
        }
        Ok(())
    }
}
