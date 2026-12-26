//! Wave-level lexicographic file leases and atomic mission checkpoint persistence.

use std::path::Path;

use axon_core::path::{normalize_owned_path, paths_overlap};
use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::pool_ledger::read_only_err;
use crate::replay_projection::to_i64;
use crate::schema::table_exists;
use crate::store::SqliteStore;
use crate::worktree_git::normalize_fs_path;

/// One active wave-level file lease persisted in `wave_file_leases`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WaveLeaseRecord {
    pub repo_root: String,
    pub norm_path: String,
    pub mission_id: String,
    pub wave_idx: u32,
    pub daemon_epoch: String,
    pub acquired_at_ms: u64,
}

/// Outcome of an atomic lexicographic wave lease acquisition attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WaveLeaseAcquisition {
    Acquired(Vec<WaveLeaseRecord>),
    Contended {
        conflicting_path: String,
        held_by_mission: String,
        held_by_wave: u32,
    },
}

/// Persisted mission checkpoint row stored in `mission_checkpoints`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissionCheckpointRow {
    pub mission_id: String,
    pub session_id: String,
    pub repo_root: String,
    pub state_json: String,
    pub status: String,
    pub updated_at_ms: u64,
}

struct ExistingLease {
    norm_path: String,
    mission_id: String,
    wave_idx: u32,
}

fn map_wave_lease_row(row: &Row<'_>) -> rusqlite::Result<WaveLeaseRecord> {
    Ok(WaveLeaseRecord {
        repo_root: row.get(0)?,
        norm_path: row.get(1)?,
        mission_id: row.get(2)?,
        wave_idx: row.get::<_, i64>(3)?.max(0) as u32,
        daemon_epoch: row.get(4)?,
        acquired_at_ms: row.get::<_, i64>(5)?.max(0) as u64,
    })
}

fn map_checkpoint_row(row: &Row<'_>) -> rusqlite::Result<MissionCheckpointRow> {
    Ok(MissionCheckpointRow {
        mission_id: row.get(0)?,
        session_id: row.get(1)?,
        repo_root: row.get(2)?,
        state_json: row.get(3)?,
        status: row.get(4)?,
        updated_at_ms: row.get::<_, i64>(5)?.max(0) as u64,
    })
}

fn normalize_sorted_paths(paths: &[String]) -> Result<Vec<String>, StoreError> {
    let mut candidates = Vec::with_capacity(paths.len());
    for raw in paths {
        let norm = normalize_owned_path(raw).map_err(StoreError::Serialization)?;
        candidates.push(norm);
    }
    candidates.sort();
    candidates.dedup();
    Ok(candidates)
}

fn load_other_mission_leases(
    tx: &rusqlite::Transaction<'_>,
    norm_root: &str,
    mission_id: &str,
) -> Result<Vec<ExistingLease>, StoreError> {
    let mut stmt = tx.prepare(
        "SELECT norm_path, mission_id, wave_idx
         FROM wave_file_leases
         WHERE repo_root = ?1 AND mission_id != ?2
         ORDER BY norm_path ASC",
    )?;
    let rows = stmt.query_map(params![norm_root, mission_id], |r| {
        Ok(ExistingLease {
            norm_path: r.get(0)?,
            mission_id: r.get(1)?,
            wave_idx: r.get::<_, i64>(2)?.max(0) as u32,
        })
    })?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

impl SqliteStore {
    /// Atomically acquire wave-level file leases in lexicographic order within an `IMMEDIATE` transaction.
    pub fn acquire_wave_leases_atomic(
        &mut self,
        repo_root: &Path,
        paths: &[String],
        mission_id: &str,
        wave_idx: u32,
        daemon_epoch: &str,
        now_ms: u64,
    ) -> Result<WaveLeaseAcquisition, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let norm_root = normalize_fs_path(repo_root);
        let candidates = normalize_sorted_paths(paths)?;
        if candidates.is_empty() {
            return Ok(WaveLeaseAcquisition::Acquired(Vec::new()));
        }

        let acquired_i64 = to_i64("acquired_at_ms", now_ms)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = load_other_mission_leases(&tx, &norm_root, mission_id)?;

        for cand in &candidates {
            if let Some(holder) = existing
                .iter()
                .find(|lease| paths_overlap(&lease.norm_path, cand))
            {
                return Ok(WaveLeaseAcquisition::Contended {
                    conflicting_path: cand.clone(),
                    held_by_mission: holder.mission_id.clone(),
                    held_by_wave: holder.wave_idx,
                });
            }
        }

        let mut records = Vec::with_capacity(candidates.len());
        for norm_path in candidates {
            tx.execute(
                "INSERT OR REPLACE INTO wave_file_leases (
                    repo_root, norm_path, mission_id, wave_idx, daemon_epoch, acquired_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    &norm_root,
                    &norm_path,
                    mission_id,
                    i64::from(wave_idx),
                    daemon_epoch,
                    acquired_i64,
                ],
            )?;
            records.push(WaveLeaseRecord {
                repo_root: norm_root.clone(),
                norm_path,
                mission_id: mission_id.to_string(),
                wave_idx,
                daemon_epoch: daemon_epoch.to_string(),
                acquired_at_ms: now_ms,
            });
        }
        tx.commit()?;
        Ok(WaveLeaseAcquisition::Acquired(records))
    }

    /// Release all leases held by a specific mission wave matching `daemon_epoch`.
    pub fn release_wave_leases(
        &self,
        mission_id: &str,
        wave_idx: u32,
        daemon_epoch: &str,
    ) -> Result<usize, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let deleted = self.conn.execute(
            "DELETE FROM wave_file_leases WHERE mission_id = ?1 AND wave_idx = ?2 AND daemon_epoch = ?3",
            params![mission_id, i64::from(wave_idx), daemon_epoch],
        )?;
        Ok(deleted)
    }

    /// Release all leases held by `mission_id` across all waves matching `daemon_epoch`.
    pub fn release_mission_leases(
        &self,
        mission_id: &str,
        daemon_epoch: &str,
    ) -> Result<usize, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let deleted = self.conn.execute(
            "DELETE FROM wave_file_leases WHERE mission_id = ?1 AND daemon_epoch = ?2",
            params![mission_id, daemon_epoch],
        )?;
        Ok(deleted)
    }

    /// Delete all leases belonging to daemon epochs other than `current_daemon_epoch`.
    pub fn reap_stale_epoch_leases(&self, current_daemon_epoch: &str) -> Result<usize, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let deleted = self.conn.execute(
            "DELETE FROM wave_file_leases WHERE daemon_epoch != ?1",
            params![current_daemon_epoch],
        )?;
        Ok(deleted)
    }

    /// List active wave leases, optionally filtered by normalized `repo_root` (safe read-only).
    pub fn list_active_leases(
        &self,
        repo_root: Option<&Path>,
    ) -> Result<Vec<WaveLeaseRecord>, StoreError> {
        if !table_exists(&self.conn, "wave_file_leases")? {
            return Ok(Vec::new());
        }
        if let Some(root) = repo_root {
            let norm_root = normalize_fs_path(root);
            let mut stmt = self.conn.prepare(
                "SELECT repo_root, norm_path, mission_id, wave_idx, daemon_epoch, acquired_at_ms
                 FROM wave_file_leases
                 WHERE repo_root = ?1
                 ORDER BY repo_root ASC, norm_path ASC",
            )?;
            let rows = stmt.query_map(params![norm_root], map_wave_lease_row)?;
            return Ok(rows.collect::<Result<Vec<_>, _>>()?);
        }
        let mut stmt = self.conn.prepare(
            "SELECT repo_root, norm_path, mission_id, wave_idx, daemon_epoch, acquired_at_ms
             FROM wave_file_leases
             ORDER BY repo_root ASC, norm_path ASC",
        )?;
        let rows = stmt.query_map([], map_wave_lease_row)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Atomically upsert a mission checkpoint and release all wave leases for that mission matching `daemon_epoch`.
    pub fn save_mission_checkpoint_and_release_leases(
        &mut self,
        checkpoint: &MissionCheckpointRow,
        daemon_epoch: &str,
    ) -> Result<usize, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let updated_i64 = to_i64("updated_at_ms", checkpoint.updated_at_ms)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO mission_checkpoints (
                mission_id, session_id, repo_root, state_json, status, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(mission_id) DO UPDATE SET
                session_id = excluded.session_id,
                repo_root = excluded.repo_root,
                state_json = excluded.state_json,
                status = excluded.status,
                updated_at_ms = excluded.updated_at_ms",
            params![
                &checkpoint.mission_id,
                &checkpoint.session_id,
                &checkpoint.repo_root,
                &checkpoint.state_json,
                &checkpoint.status,
                updated_i64,
            ],
        )?;
        let deleted = tx.execute(
            "DELETE FROM wave_file_leases WHERE mission_id = ?1 AND daemon_epoch = ?2",
            params![&checkpoint.mission_id, daemon_epoch],
        )?;
        tx.commit()?;
        Ok(deleted)
    }

    /// Load a persisted mission checkpoint by `mission_id` (safe read-only).
    pub fn load_mission_checkpoint(
        &self,
        mission_id: &str,
    ) -> Result<Option<MissionCheckpointRow>, StoreError> {
        if !table_exists(&self.conn, "mission_checkpoints")? {
            return Ok(None);
        }
        let row = self
            .conn
            .query_row(
                "SELECT mission_id, session_id, repo_root, state_json, status, updated_at_ms
                 FROM mission_checkpoints
                 WHERE mission_id = ?1",
                params![mission_id],
                map_checkpoint_row,
            )
            .optional()?;
        Ok(row)
    }

    /// List persisted mission checkpoints, optionally filtered by `status` (safe read-only).
    pub fn list_mission_checkpoints(
        &self,
        status_filter: Option<&str>,
    ) -> Result<Vec<MissionCheckpointRow>, StoreError> {
        if !table_exists(&self.conn, "mission_checkpoints")? {
            return Ok(Vec::new());
        }
        if let Some(status) = status_filter {
            let mut stmt = self.conn.prepare(
                "SELECT mission_id, session_id, repo_root, state_json, status, updated_at_ms
                 FROM mission_checkpoints
                 WHERE status = ?1
                 ORDER BY updated_at_ms DESC, mission_id ASC",
            )?;
            let rows = stmt.query_map(params![status], map_checkpoint_row)?;
            return Ok(rows.collect::<Result<Vec<_>, _>>()?);
        }
        let mut stmt = self.conn.prepare(
            "SELECT mission_id, session_id, repo_root, state_json, status, updated_at_ms
             FROM mission_checkpoints
             ORDER BY updated_at_ms DESC, mission_id ASC",
        )?;
        let rows = stmt.query_map([], map_checkpoint_row)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// Delete a mission checkpoint row by `mission_id`, returning whether a row was removed.
    pub fn delete_mission_checkpoint(&self, mission_id: &str) -> Result<bool, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let deleted = self.conn.execute(
            "DELETE FROM mission_checkpoints WHERE mission_id = ?1",
            params![mission_id],
        )?;
        Ok(deleted > 0)
    }
}
