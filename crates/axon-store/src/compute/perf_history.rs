//! Historical performance telemetry aggregation and persistent scheduler policy/flags.

use axon_core::compute::{
    ComputeError, PerfObservation, PerfSummary, SchedulingPolicy, WorkloadKind,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};

use super::ComputeStore;
use super::schema::{de_json, from_i64, opt_u32_to_i64, ser_json, sqlite_err, to_i64};

/// Runtime scheduler pause / background execution switches stored in `aecp_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlFlags {
    pub scheduler_paused: bool,
    pub background_enabled: bool,
}

fn percentile_nearest_rank(sorted: &[u64], num: usize, den: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len() * num).div_ceil(den).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn compute_ewma_ms(chronological: &[u64]) -> u64 {
    let Some((&first, rest)) = chronological.split_first() else {
        return 0;
    };
    let mut ewma = first as f64;
    let alpha = 0.3_f64;
    for &sample in rest {
        ewma = alpha * (sample as f64) + (1.0 - alpha) * ewma;
    }
    ewma.round().max(0.0) as u64
}

impl ComputeStore {
    /// Persists a single workload execution performance observation.
    pub fn record_perf(&mut self, obs: &PerfObservation) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        tx.execute(
            "INSERT INTO aecp_perf_observations \
             (observation_id, node_id, gpu_model, workload_type, model_id, recorded_at_ms, duration_ms, peak_vram_mib, power_watts, ok, oom) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
             ON CONFLICT(observation_id) DO NOTHING",
            params![
                obs.observation_id,
                obs.node_id,
                obs.gpu_model,
                obs.workload.as_str(),
                obs.model_id,
                to_i64(obs.recorded_at_ms, "recorded_at_ms")?,
                to_i64(obs.duration_ms, "duration_ms")?,
                to_i64(obs.peak_vram_mib, "peak_vram_mib")?,
                opt_u32_to_i64(obs.avg_power_watts),
                i64::from(obs.succeeded),
                i64::from(obs.oom),
            ],
        )
        .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Computes real p50/p95/p99/EWMA, peak VRAM, average power, OOM rate, and failure rate.
    ///
    /// Returns `Ok(None)` when no observations exist in the requested window.
    pub fn summarize_perf(
        &self,
        node_id: &str,
        gpu_model: &str,
        workload: WorkloadKind,
        model_id: Option<&str>,
        since_ms: u64,
    ) -> Result<Option<PerfSummary>, ComputeError> {
        let since_i64 = to_i64(since_ms, "since_ms")?;
        let mut sql = String::from(
            "SELECT duration_ms, peak_vram_mib, power_watts, ok, oom \
             FROM aecp_perf_observations \
             WHERE node_id = ?1 AND gpu_model = ?2 AND workload_type = ?3 AND recorded_at_ms >= ?4",
        );
        if model_id.is_some() {
            sql.push_str(" AND model_id = ?5");
        } else {
            sql.push_str(" AND model_id IS NULL");
        }
        sql.push_str(" ORDER BY recorded_at_ms ASC, id ASC");

        let mut stmt = self.conn.prepare(&sql).map_err(sqlite_err)?;
        let mapper = |row: &rusqlite::Row<'_>| {
            Ok((
                from_i64(row.get::<_, i64>(0)?),
                from_i64(row.get::<_, i64>(1)?),
                row.get::<_, Option<i64>>(2)?
                    .and_then(|v| u32::try_from(v).ok()),
                row.get::<_, i64>(3)? != 0,
                row.get::<_, i64>(4)? != 0,
            ))
        };
        let rows = if let Some(mid) = model_id {
            stmt.query_map(
                params![node_id, gpu_model, workload.as_str(), since_i64, mid],
                mapper,
            )
            .map_err(sqlite_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sqlite_err)?
        } else {
            stmt.query_map(
                params![node_id, gpu_model, workload.as_str(), since_i64],
                mapper,
            )
            .map_err(sqlite_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sqlite_err)?
        };

        if rows.is_empty() {
            return Ok(None);
        }

        let mut durations = Vec::with_capacity(rows.len());
        let mut peak_vram: u64 = 0;
        let mut power_sum: u64 = 0;
        let mut power_count: u64 = 0;
        let mut fail_count: u64 = 0;
        let mut oom_count: u64 = 0;
        for (dur, vram, power, ok, oom) in rows {
            durations.push(dur);
            peak_vram = peak_vram.max(vram);
            if let Some(w) = power {
                power_sum = power_sum.saturating_add(u64::from(w));
                power_count += 1;
            }
            if !ok {
                fail_count += 1;
            }
            if oom {
                oom_count += 1;
            }
        }
        let sample_count = durations.len() as u64;
        let ewma_ms = compute_ewma_ms(&durations);
        durations.sort_unstable();
        let avg_power_watts = power_sum
            .checked_div(power_count)
            .and_then(|avg| u32::try_from(avg).ok());
        let oom_rate_bps = ((oom_count * 10_000) / sample_count) as u32;
        let failure_rate_bps = ((fail_count * 10_000) / sample_count) as u32;

        Ok(Some(PerfSummary {
            node_id: node_id.to_string(),
            gpu_model: gpu_model.to_string(),
            workload,
            model_id: model_id.map(str::to_string),
            sample_count,
            p50_ms: percentile_nearest_rank(&durations, 50, 100),
            p95_ms: percentile_nearest_rank(&durations, 95, 100),
            p99_ms: percentile_nearest_rank(&durations, 99, 100),
            ewma_ms,
            peak_vram_mib: peak_vram,
            avg_power_watts,
            oom_rate_bps,
            failure_rate_bps,
        }))
    }

    /// Reads the persisted [`SchedulingPolicy`] from `aecp_meta`.
    pub fn get_policy(&self) -> Result<SchedulingPolicy, ComputeError> {
        let raw: String = self
            .conn
            .query_row("SELECT policy_json FROM aecp_meta WHERE id = 1", [], |row| {
                row.get(0)
            })
            .map_err(sqlite_err)?;
        de_json(&raw)
    }

    /// Validates and persists the [`SchedulingPolicy`], keeping control columns in sync.
    pub fn set_policy(
        &mut self,
        policy: &SchedulingPolicy,
        now_ms: u64,
    ) -> Result<(), ComputeError> {
        if !policy.weights.is_valid() {
            return Err(ComputeError::InvalidRequest {
                field: "weights".to_string(),
                reason: format!("scoring weights must sum to 100, got {}", policy.weights.sum()),
            });
        }
        let json = ser_json(policy)?;
        let tx = self.begin_immediate()?;
        tx.execute(
            "UPDATE aecp_meta \
             SET policy_json = ?1, scheduler_paused = ?2, background_enabled = ?3, updated_at_ms = MAX(updated_at_ms, ?4) \
             WHERE id = 1",
            params![
                json,
                i64::from(policy.scheduler_paused),
                i64::from(policy.background_enabled),
                to_i64(now_ms, "now_ms")?,
            ],
        )
        .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }

    /// Reads runtime scheduler pause and background switches from `aecp_meta`.
    pub fn get_control_flags(&self) -> Result<ControlFlags, ComputeError> {
        self.conn
            .query_row(
                "SELECT scheduler_paused, background_enabled FROM aecp_meta WHERE id = 1",
                [],
                |row| {
                    Ok(ControlFlags {
                        scheduler_paused: row.get::<_, i64>(0)? != 0,
                        background_enabled: row.get::<_, i64>(1)? != 0,
                    })
                },
            )
            .map_err(sqlite_err)
    }

    /// Updates runtime scheduler pause and background switches in both columns and `policy_json`.
    pub fn set_control_flags(
        &mut self,
        flags: ControlFlags,
        now_ms: u64,
    ) -> Result<(), ComputeError> {
        let tx = self.begin_immediate()?;
        let raw: String = tx
            .query_row("SELECT policy_json FROM aecp_meta WHERE id = 1", [], |row| {
                row.get(0)
            })
            .map_err(sqlite_err)?;
        let mut policy: SchedulingPolicy = de_json(&raw)?;
        policy.scheduler_paused = flags.scheduler_paused;
        policy.background_enabled = flags.background_enabled;
        let json = ser_json(&policy)?;
        tx.execute(
            "UPDATE aecp_meta \
             SET policy_json = ?1, scheduler_paused = ?2, background_enabled = ?3, updated_at_ms = MAX(updated_at_ms, ?4) \
             WHERE id = 1",
            params![
                json,
                i64::from(flags.scheduler_paused),
                i64::from(flags.background_enabled),
                to_i64(now_ms, "now_ms")?,
            ],
        )
        .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(())
    }
}
