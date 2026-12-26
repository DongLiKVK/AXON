//! Lease reclamation, crash-recovery diagnostics, and unknown-cost reconciliation for `SqliteStore`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::thread;
use std::time::Duration;

use axon_core::{Command, DeliveryStatus, KernelState, MergeStatus, ReservationStatus};
use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use super::{
    LeaseHandle, MAX_BUSY_RETRIES, PendingMergeRecoveryInfo, QueueTaskRow, ReclaimReport,
    RecoveryDiagnosis, UnknownReservationInfo, is_busy, table_exists, to_i64,
};
use crate::error::StoreError;
use crate::store::SqliteStore;

struct ReapTxOutcome {
    expired_count: usize,
    requeued_tasks: Vec<String>,
    failed_exhausted_tasks: Vec<String>,
    reconciliation_pending_tasks: Vec<String>,
    to_mark_unknown: Vec<(String, u64, String)>,
    skipped_user_cancelled_tasks: Vec<String>,
}

#[derive(Default)]
struct SchedulerSnapshot {
    queued_tasks: Vec<QueueTaskRow>,
    reconciliation_pending_tasks: Vec<QueueTaskRow>,
    active_leases: Vec<LeaseHandle>,
    expired_leases: Vec<LeaseHandle>,
}

fn json_str<'a>(val: Option<&'a serde_json::Value>, key: &str) -> Option<&'a str> {
    val?.get(key)?.as_str()
}

fn json_owned(val: Option<&serde_json::Value>, key: &str) -> Option<String> {
    json_str(val, key).map(ToOwned::to_owned)
}

fn reap_single_expired_lease(
    tx: &Transaction<'_>,
    run_id: &str,
    now_i: i64,
    (task_id, epoch, dispatched, res_id): (String, i64, i64, Option<String>),
    outcome: &mut ReapTxOutcome,
) -> Result<(), StoreError> {
    let cancel_state: Option<(String, i64)> = tx
        .query_row(
            "SELECT status, COALESCE(user_cancelled, 0) FROM task_queue WHERE run_id = ?1 AND task_id = ?2",
            params![run_id, task_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if cancel_state
        .is_some_and(|(st, uc)| uc == 1 || matches!(st.as_str(), "user_cancelled" | "cancelled"))
    {
        tx.execute(
            "UPDATE worker_leases
             SET released_at_ms = ?1, outcome = 'expired_user_cancelled'
             WHERE run_id = ?2 AND task_id = ?3 AND fencing_epoch = ?4 AND released_at_ms IS NULL",
            params![now_i, run_id, task_id, epoch],
        )?;
        outcome.skipped_user_cancelled_tasks.push(task_id);
        return Ok(());
    }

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
        outcome.reconciliation_pending_tasks.push(task_id.clone());
        if let Some(rid) = res_id {
            outcome.to_mark_unknown.push((task_id, epoch as u64, rid));
        }
        return Ok(());
    }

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
        outcome.failed_exhausted_tasks.push(task_id);
    } else {
        outcome.requeued_tasks.push(task_id);
    }
    Ok(())
}

fn classify_recovery_reservations(
    state: &KernelState,
    active_leases: &[LeaseHandle],
    live_task_ids: &BTreeSet<String>,
) -> (Vec<UnknownReservationInfo>, Vec<UnknownReservationInfo>) {
    let live_res_ids: BTreeSet<String> = active_leases
        .iter()
        .filter_map(|l| l.reservation_id.clone())
        .collect();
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
                            "active undispatched reservation has no live worker lease".to_string()
                        },
                    });
                }
            }
            ReservationStatus::Settled { .. } | ReservationStatus::Released { .. } => {}
        }
    }
    (unknown_reservations, orphaned_active_reservations)
}

fn append_recovery_commands(
    db_str: &str,
    run_id: &str,
    replay_ok: bool,
    unknown_reservations: &[UnknownReservationInfo],
    pending_post_merge_tasks: &[PendingMergeRecoveryInfo],
    recommended_commands: &mut Vec<String>,
) {
    for u in unknown_reservations {
        recommended_commands.push(format!(
            "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reconcile \"{}\" --actual <CONFIRMED_AMOUNT> --json",
            u.reservation_id
        ));
    }
    for pm in pending_post_merge_tasks {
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
    if recommended_commands.is_empty() && !replay_ok {
        recommended_commands.push(format!(
            "axon replay --db \"{db_str}\" --run-id \"{run_id}\" --json"
        ));
    }
}

impl SqliteStore {
    fn load_replayed_state(&self, run_id: &str) -> Option<KernelState> {
        let cp = self.load_latest_checkpoint(run_id).ok().flatten();
        let after = cp.as_ref().map_or(0, |c| c.last_seq);
        let evs = self.load_events(run_id, after).ok()?;
        axon_core::replay_events(cp.as_ref(), &evs).ok()
    }

    fn reap_expired_leases_tx(
        &mut self,
        run_id: &str,
        now_i: i64,
    ) -> Result<ReapTxOutcome, StoreError> {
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
            let mut outcome = ReapTxOutcome {
                expired_count: expired.len(),
                requeued_tasks: Vec::new(),
                failed_exhausted_tasks: Vec::new(),
                reconciliation_pending_tasks: Vec::new(),
                to_mark_unknown: Vec::new(),
                skipped_user_cancelled_tasks: Vec::new(),
            };

            for row in expired {
                reap_single_expired_lease(&tx, run_id, now_i, row, &mut outcome)?;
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
                if !outcome
                    .to_mark_unknown
                    .iter()
                    .any(|(_, _, existing)| existing == &rid)
                {
                    outcome.to_mark_unknown.push((tid, ep.max(0) as u64, rid));
                }
            }

            tx.commit()?;
            return Ok(outcome);
        }
    }

    fn load_live_lease_sets(
        &self,
        run_id: &str,
        now_i: i64,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>), StoreError> {
        let mut lstmt = self.conn.prepare(
            "SELECT task_id, reservation_id FROM worker_leases
             WHERE run_id = ?1 AND released_at_ms IS NULL AND lease_until_ms >= ?2",
        )?;
        let pairs: Vec<(String, Option<String>)> = lstmt
            .query_map(params![run_id, now_i], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        let live_task_ids = pairs.iter().map(|(t, _)| t.clone()).collect();
        let live_res_ids = pairs.iter().filter_map(|(_, r)| r.clone()).collect();
        Ok((live_task_ids, live_res_ids))
    }

    fn mark_reaped_reservations_unknown(
        &mut self,
        run_id: &str,
        now_ms: u64,
        to_mark_unknown: Vec<(String, u64, String)>,
        handled_res_ids: &mut BTreeSet<String>,
        reservations_marked_unknown: &mut Vec<String>,
    ) -> Result<(), StoreError> {
        if to_mark_unknown.is_empty() {
            return Ok(());
        }
        let state = self
            .replay_verify(run_id)
            .ok()
            .and_then(|_| self.load_replayed_state(run_id));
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
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_orphaned_reservations(
        &mut self,
        run_id: &str,
        now_ms: u64,
        now_i: i64,
        handled_res_ids: &BTreeSet<String>,
        live_res_ids: &BTreeSet<String>,
        live_task_ids: &BTreeSet<String>,
        reservations_marked_unknown: &mut Vec<String>,
    ) -> Result<(), StoreError> {
        let Some(state) = self.load_replayed_state(run_id) else {
            return Ok(());
        };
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
                       AND COALESCE(user_cancelled, 0) = 0
                       AND status NOT IN ('reconciliation_pending', 'completed', 'failed', 'cancelled', 'user_cancelled')",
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
        Ok(())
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
        let tx_outcome = self.reap_expired_leases_tx(run_id, now_i)?;

        // Mark any still-active reservations for reaped dispatched tasks as UnknownPending,
        // and also detect orphaned Active reservations that have no live lease covering them.
        let mut reservations_marked_unknown = Vec::new();
        let mut handled_res_ids = BTreeSet::new();
        let (live_task_ids, live_res_ids) = self.load_live_lease_sets(run_id, now_i)?;

        self.mark_reaped_reservations_unknown(
            run_id,
            now_ms,
            tx_outcome.to_mark_unknown,
            &mut handled_res_ids,
            &mut reservations_marked_unknown,
        )?;
        self.reconcile_orphaned_reservations(
            run_id,
            now_ms,
            now_i,
            &handled_res_ids,
            &live_res_ids,
            &live_task_ids,
            &mut reservations_marked_unknown,
        )?;

        Ok(ReclaimReport {
            run_id: run_id.to_string(),
            now_ms,
            expired_leases: tx_outcome.expired_count,
            requeued_tasks: tx_outcome.requeued_tasks,
            failed_exhausted_tasks: tx_outcome.failed_exhausted_tasks,
            reconciliation_pending_tasks: tx_outcome.reconciliation_pending_tasks,
            reservations_marked_unknown,
            skipped_user_cancelled_tasks: tx_outcome.skipped_user_cancelled_tasks,
        })
    }

    fn load_scheduler_snapshot(
        &self,
        run_id: &str,
        now_ms: u64,
    ) -> Result<SchedulerSnapshot, StoreError> {
        let mut snapshot = SchedulerSnapshot::default();
        let mut stmt = self.conn.prepare(
            "SELECT run_id, task_id, priority, status, fencing_epoch, attempt_count, max_attempts,
                    reservation_id, last_error, updated_at_ms, COALESCE(user_cancelled, 0)
             FROM task_queue WHERE run_id = ?1 ORDER BY priority DESC, task_id ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
                Ok(QueueTaskRow {
                    run_id: r.get(0)?,
                    task_id: r.get(1)?,
                    priority: r.get(2)?,
                    status: r.get(3)?,
                    user_cancelled: r.get::<_, i64>(10)? == 1,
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
            if row.user_cancelled || row.status == "user_cancelled" {
                continue;
            }
            match row.status.as_str() {
                "queued" => snapshot.queued_tasks.push(row),
                "reconciliation_pending" => snapshot.reconciliation_pending_tasks.push(row),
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
                snapshot.expired_leases.push(lease);
            } else {
                snapshot.active_leases.push(lease);
            }
        }
        Ok(snapshot)
    }

    fn collect_worktree_diagnostics(
        &self,
        db_str: &str,
        run_id: &str,
        now_ms: u64,
        live_task_ids: &BTreeSet<String>,
        recommended_commands: &mut Vec<String>,
    ) -> Vec<String> {
        let mut worktree_diagnostics = Vec::new();
        let Ok(payloads) = self.list_queue_payloads(run_id) else {
            return worktree_diagnostics;
        };
        for (tid, status, pj) in payloads {
            if !matches!(
                status.as_str(),
                "reconciliation_pending" | "leased" | "dispatched" | "queued" | "failed"
            ) {
                continue;
            }
            if matches!(status.as_str(), "leased" | "dispatched") && live_task_ids.contains(&tid) {
                continue;
            }
            let Some(raw) = pj else {
                continue;
            };
            let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
                continue;
            };
            let cleanup = val.get("worktreeCleanup");
            let cleanup_status = json_str(cleanup, "status");
            let cleanup_reason = json_str(cleanup, "reason");
            let wt_path = json_str(Some(&val), "worktreePath");
            if matches!(
                cleanup_status,
                Some("cleaned" | "already_cleaned" | "already_absent")
            ) {
                if let Some(wt) = wt_path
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
            ) && let Some(wt) = wt_path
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
        worktree_diagnostics
    }

    fn collect_pending_post_merge_tasks(
        &self,
        has_scheduler_tables: bool,
        run_id: &str,
        state: &KernelState,
    ) -> Vec<PendingMergeRecoveryInfo> {
        let mut pending_post_merge_tasks = Vec::new();
        let payloads_by_task: BTreeMap<String, serde_json::Value> =
            if has_scheduler_tables && let Ok(rows) = self.list_queue_payloads(run_id) {
                rows.into_iter()
                    .filter_map(|(tid, _, pj)| {
                        pj.and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                            .map(|v| (tid, v))
                    })
                    .collect()
            } else {
                BTreeMap::new()
            };
        for task in state.tasks.values() {
            if task.four_state.merge_status != MergeStatus::Applied
                || task.four_state.delivery_status == DeliveryStatus::Delivered
            {
                continue;
            }
            let payload_val = payloads_by_task.get(&task.task_id);
            let applied = payload_val.and_then(|v| v.get("appliedMerge"));
            let refusal = payload_val.and_then(|v| v.get("rollbackRefusal"));
            let receipt_path = json_owned(applied, "mergeReceiptPath");
            let merge_receipt_present = receipt_path
                .as_deref()
                .is_some_and(|p| Path::new(p).is_file());
            let repo_dir = json_str(applied, "repoDir")
                .or_else(|| json_str(payload_val, "repoDir"))
                .map(ToOwned::to_owned);
            let reason = match task.post_merge_verified {
                None => "merge applied but post-merge verification has not completed",
                Some(false) => {
                    "merge applied and post-merge verification failed; rollback refused or pending"
                }
                Some(true) => {
                    "merge applied and post-merge verification passed, but delivery was not finalized"
                }
            }
            .to_string();
            pending_post_merge_tasks.push(PendingMergeRecoveryInfo {
                task_id: task.task_id.clone(),
                attempt_id: task
                    .active_attempt_id
                    .clone()
                    .or_else(|| json_owned(applied, "attemptId")),
                baseline_commit: task
                    .baseline_commit
                    .clone()
                    .or_else(|| json_owned(applied, "baselineCommit")),
                merged_commit: task
                    .merged_commit
                    .clone()
                    .or_else(|| json_owned(applied, "mergedCommit")),
                post_merge_verified: task.post_merge_verified,
                delivery_status: serde_json::to_value(task.four_state.delivery_status)
                    .ok()
                    .and_then(|v| v.as_str().map(ToOwned::to_owned))
                    .unwrap_or_else(|| "pending".into()),
                repo_dir,
                merge_receipt_path: receipt_path,
                merge_receipt_present,
                rollback_patch_path: json_owned(refusal, "patchPath")
                    .or_else(|| task.patch_path.clone()),
                rollback_diagnostic_path: json_owned(refusal, "diagnosticPath"),
                reason,
            });
        }
        pending_post_merge_tasks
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
        let snapshot = if has_scheduler_tables {
            self.load_scheduler_snapshot(run_id, now_ms)?
        } else {
            SchedulerSnapshot::default()
        };

        let cp = self.load_latest_checkpoint(run_id)?;
        let after = cp.as_ref().map_or(0, |c| c.last_seq);
        let evs = self.load_events(run_id, after)?;
        let state = axon_core::replay_events(cp.as_ref(), &evs)?;
        let live_task_ids: BTreeSet<String> = snapshot
            .active_leases
            .iter()
            .map(|l| l.task_id.clone())
            .collect();
        let (unknown_reservations, orphaned_active_reservations) =
            classify_recovery_reservations(&state, &snapshot.active_leases, &live_task_ids);

        let db_str = db_path.display().to_string();
        let mut recommended_commands = Vec::new();
        if !snapshot.expired_leases.is_empty() || !orphaned_active_reservations.is_empty() {
            recommended_commands.push(format!(
                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --reclaim-now-ms {now_ms} --json"
            ));
        }
        let worktree_diagnostics = if has_scheduler_tables {
            self.collect_worktree_diagnostics(
                &db_str,
                run_id,
                now_ms,
                &live_task_ids,
                &mut recommended_commands,
            )
        } else {
            Vec::new()
        };
        let pending_post_merge_tasks =
            self.collect_pending_post_merge_tasks(has_scheduler_tables, run_id, &state);
        append_recovery_commands(
            &db_str,
            run_id,
            replay.ok,
            &unknown_reservations,
            &pending_post_merge_tasks,
            &mut recommended_commands,
        );

        let ok = replay.ok
            && snapshot.expired_leases.is_empty()
            && snapshot.reconciliation_pending_tasks.is_empty()
            && unknown_reservations.is_empty()
            && orphaned_active_reservations.is_empty()
            && pending_post_merge_tasks.is_empty();

        Ok(RecoveryDiagnosis {
            ok,
            run_id: run_id.to_string(),
            has_scheduler_tables,
            queued_tasks: snapshot.queued_tasks,
            active_leases: snapshot.active_leases,
            expired_leases: snapshot.expired_leases,
            reconciliation_pending_tasks: snapshot.reconciliation_pending_tasks,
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
