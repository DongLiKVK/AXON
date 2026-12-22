//! Persistent scheduler queue, fenced worker leases, reaper, and deterministic crash recovery.
//!
//! Uses atomic SQLite `IMMEDIATE` transactions and strictly monotonic `fencing_epoch` tokens so
//! stale workers cannot overwrite newer state and dispatched in-flight crashes move to
//! `reconciliation_pending` instead of blind re-dispatch.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axon_core::{Command, ReservationStatus, sha256_hex};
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
    pub recommended_commands: Vec<String>,
    pub replay: ReplayVerification,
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

        // Mark any still-active reservations for reaped dispatched tasks as UnknownPending.
        let mut reservations_marked_unknown = Vec::new();
        if !to_mark_unknown.is_empty() {
            let state = self.replay_verify(run_id).ok().and_then(|_| {
                let cp = self.load_latest_checkpoint(run_id).ok().flatten();
                let after = cp.as_ref().map_or(0, |c| c.last_seq);
                let evs = self.load_events(run_id, after).ok()?;
                axon_core::replay_events(cp.as_ref(), &evs).ok()
            });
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
                    reservations_marked_unknown.push(rid);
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
        let mut unknown_reservations = Vec::new();
        for res in state.reservations.values() {
            if let ReservationStatus::UnknownPending { held, reason } = &res.status {
                unknown_reservations.push(UnknownReservationInfo {
                    reservation_id: res.reservation_id.clone(),
                    task_id: res.task_id.clone(),
                    unit: res.unit.clone(),
                    held_amount: *held,
                    reason: reason.clone(),
                });
            }
        }

        let db_str = db_path.display().to_string();
        let mut recommended_commands = Vec::new();
        if !expired_leases.is_empty() {
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reclaim-now-ms {now_ms} --json"
            ));
        }
        for u in &unknown_reservations {
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reconcile \"{}\" --actual <CONFIRMED_AMOUNT> --json",
                u.reservation_id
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
            && unknown_reservations.is_empty();

        Ok(RecoveryDiagnosis {
            ok,
            run_id: run_id.to_string(),
            has_scheduler_tables,
            queued_tasks,
            active_leases,
            expired_leases,
            reconciliation_pending_tasks,
            unknown_reservations,
            recommended_commands,
            replay,
        })
    }

    /// Reconcile an `UnknownPending` reservation after manual/provider confirmation and clear
    /// its `reconciliation_pending` queue row when scheduler tables exist.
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
        self.execute_command(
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
            let _ = self.conn.execute(
                "UPDATE task_queue SET status = 'failed', last_error = 'reconciled unknown cost', updated_at_ms = ?1
                 WHERE run_id = ?2 AND reservation_id = ?3 AND status = 'reconciliation_pending'",
                params![now_i, run_id, reservation_id],
            )?;
        }
        Ok(())
    }
}
