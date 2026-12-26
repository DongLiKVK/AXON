//! Persistent scheduler queue, fenced worker leases, reaper, and deterministic crash recovery.
//!
//! Uses atomic SQLite `IMMEDIATE` transactions and strictly monotonic `fencing_epoch` tokens so
//! stale workers cannot overwrite newer state and dispatched in-flight crashes move to
//! `reconciliation_pending` instead of blind re-dispatch.

use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axon_core::sha256_hex;
use rusqlite::{ErrorCode, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

mod recovery;

static LEASE_NONCE: AtomicU64 = AtomicU64::new(1);

use crate::error::StoreError;
use crate::store::{ReplayVerification, SqliteStore};

pub(super) const MAX_BUSY_RETRIES: u32 = 80;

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
    UserCancelled,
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
            Self::UserCancelled => "user_cancelled",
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
    #[serde(default)]
    pub user_cancelled: bool,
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
    #[serde(default)]
    pub skipped_user_cancelled_tasks: Vec<String>,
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

pub(super) fn is_busy(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(f, _)
            if f.code == ErrorCode::DatabaseBusy || f.code == ErrorCode::DatabaseLocked
    )
}

pub(super) fn to_i64(val: u64, ctx: &str) -> Result<i64, StoreError> {
    i64::try_from(val).map_err(|_| StoreError::AmountOutOfRange {
        context: ctx.to_string(),
        value: val,
    })
}

pub(super) fn table_exists(conn: &rusqlite::Connection, table: &str) -> Result<bool, StoreError> {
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
    pub(super) fn ensure_writable(&self) -> Result<(), StoreError> {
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
                     WHERE run_id = ?1 AND status = 'queued' AND COALESCE(user_cancelled, 0) = 0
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
                 WHERE run_id = ?4 AND task_id = ?5 AND status = 'queued' AND COALESCE(user_cancelled, 0) = 0 AND fencing_epoch = ?6",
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
}
