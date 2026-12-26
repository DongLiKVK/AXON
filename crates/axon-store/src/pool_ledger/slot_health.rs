use std::collections::BTreeMap;

use rusqlite::{OptionalExtension, params};

use crate::error::StoreError;
use crate::schema::{table_exists, table_has_column};
use crate::store::SqliteStore;

use super::{StoredSlotHealth, read_only_err};

impl SqliteStore {
    pub fn record_slot_ok(&self, slot_id: &str, now_ms: u64) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        self.conn.execute(
            "INSERT INTO slot_health (
                slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_ok_at_ms,
                cooldown_reason, hard_failure_streak
             )
             VALUES (?1, 0, 0, NULL, ?2, NULL, 0)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = 0,
                cooldown_until_ms = 0,
                last_error_code = NULL,
                last_ok_at_ms = excluded.last_ok_at_ms,
                cooldown_reason = NULL,
                hard_failure_streak = 0",
            params![slot_id, now_ms as i64],
        )?;
        Ok(())
    }

    pub fn record_slot_failure(
        &self,
        slot_id: &str,
        error_code: &str,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> Result<u32, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let prev: Option<u32> = self
            .conn
            .query_row(
                "SELECT consecutive_failures FROM slot_health WHERE slot_id = ?1",
                params![slot_id],
                |row| row.get(0),
            )
            .optional()?;
        let next = prev.unwrap_or(0).saturating_add(1);
        self.conn.execute(
            "INSERT INTO slot_health (slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_failed_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = excluded.consecutive_failures,
                cooldown_until_ms = excluded.cooldown_until_ms,
                last_error_code = excluded.last_error_code,
                last_failed_at_ms = excluded.last_failed_at_ms",
            params![slot_id, next, cooldown_until_ms as i64, error_code, now_ms as i64],
        )?;
        Ok(next)
    }

    /// Increment hard-failure streak (and consecutive failures); apply a 15-minute cooldown
    /// (`short_hard_failure`) only on the 2nd+ consecutive hard failure while preserving any
    /// existing longer cooldown.
    pub fn record_slot_hard_failure(
        &self,
        slot_id: &str,
        error_code: &str,
        now_ms: u64,
    ) -> Result<(u32, u64), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let existing: Option<(i64, i64, i64, Option<String>)> = self
            .conn
            .query_row(
                "SELECT consecutive_failures, hard_failure_streak, cooldown_until_ms, cooldown_reason
                 FROM slot_health WHERE slot_id = ?1",
                params![slot_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let (prev_consecutive, prev_hard_streak, prev_cooldown_ms, prev_reason) = existing
            .map(|(c, h, cd, r)| (c.max(0) as u32, h.max(0) as u32, cd.max(0) as u64, r))
            .unwrap_or((0, 0, 0, None));

        let next_consecutive = prev_consecutive.saturating_add(1);
        let next_hard_streak = prev_hard_streak.saturating_add(1);
        let (effective_cooldown_ms, effective_reason) = if next_hard_streak >= 2 {
            let short_cooldown = now_ms.saturating_add(900_000);
            if prev_cooldown_ms > short_cooldown {
                (prev_cooldown_ms, prev_reason)
            } else {
                (short_cooldown, Some("short_hard_failure".to_string()))
            }
        } else {
            (prev_cooldown_ms, prev_reason)
        };

        self.conn.execute(
            "INSERT INTO slot_health (
                slot_id, consecutive_failures, cooldown_until_ms, last_error_code,
                last_failed_at_ms, cooldown_reason, hard_failure_streak
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = excluded.consecutive_failures,
                cooldown_until_ms = MAX(slot_health.cooldown_until_ms, excluded.cooldown_until_ms),
                last_error_code = excluded.last_error_code,
                last_failed_at_ms = excluded.last_failed_at_ms,
                cooldown_reason = excluded.cooldown_reason,
                hard_failure_streak = excluded.hard_failure_streak",
            params![
                slot_id,
                i64::from(next_consecutive),
                effective_cooldown_ms as i64,
                error_code,
                now_ms as i64,
                effective_reason.as_deref(),
                i64::from(next_hard_streak),
            ],
        )?;
        Ok((next_hard_streak, effective_cooldown_ms))
    }

    /// Persist a long cooldown (e.g., 24h risk-control block) keeping the maximum existing
    /// cooldown deadline and incrementing `consecutive_failures`.
    pub fn record_slot_long_cooldown(
        &self,
        slot_id: &str,
        reason: &str,
        error_code: &str,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        self.conn.execute(
            "INSERT INTO slot_health (
                slot_id, consecutive_failures, cooldown_until_ms, last_error_code,
                last_failed_at_ms, cooldown_reason
             )
             VALUES (?1, 1, ?2, ?3, ?4, ?5)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = slot_health.consecutive_failures + 1,
                cooldown_until_ms = MAX(slot_health.cooldown_until_ms, excluded.cooldown_until_ms),
                last_error_code = excluded.last_error_code,
                last_failed_at_ms = excluded.last_failed_at_ms,
                cooldown_reason = excluded.cooldown_reason",
            params![
                slot_id,
                cooldown_until_ms as i64,
                error_code,
                now_ms as i64,
                reason,
            ],
        )?;
        Ok(())
    }

    /// Upsert passive CLI AIMD concurrency cap and optional quota/latency telemetry while
    /// preserving cooldown and failure-streak columns.
    pub fn record_slot_aimd_state(
        &self,
        slot_id: &str,
        aimd_cap: usize,
        remaining_pct: Option<u8>,
        latency_ewma_ms: Option<u64>,
        _now_ms: u64,
    ) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        self.conn.execute(
            "INSERT INTO slot_health (
                slot_id, aimd_concurrency_cap, last_remaining_pct, last_latency_ewma_ms
             )
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(slot_id) DO UPDATE SET
                aimd_concurrency_cap = excluded.aimd_concurrency_cap,
                last_remaining_pct = COALESCE(excluded.last_remaining_pct, slot_health.last_remaining_pct),
                last_latency_ewma_ms = COALESCE(excluded.last_latency_ewma_ms, slot_health.last_latency_ewma_ms)",
            params![
                slot_id,
                aimd_cap as i64,
                remaining_pct.map(i64::from),
                latency_ewma_ms.map(|v| v as i64),
            ],
        )?;
        Ok(())
    }

    pub fn load_slot_health(&self) -> Result<BTreeMap<String, StoredSlotHealth>, StoreError> {
        if !table_exists(&self.conn, "slot_health")? {
            return Ok(BTreeMap::new());
        }
        let cooldown_reason_expr =
            if table_has_column(&self.conn, "slot_health", "cooldown_reason")? {
                "cooldown_reason"
            } else {
                "NULL"
            };
        let hard_streak_expr =
            if table_has_column(&self.conn, "slot_health", "hard_failure_streak")? {
                "hard_failure_streak"
            } else {
                "0"
            };
        let aimd_cap_expr = if table_has_column(&self.conn, "slot_health", "aimd_concurrency_cap")?
        {
            "aimd_concurrency_cap"
        } else {
            "NULL"
        };
        let remaining_pct_expr =
            if table_has_column(&self.conn, "slot_health", "last_remaining_pct")? {
                "last_remaining_pct"
            } else {
                "NULL"
            };
        let latency_ewma_expr =
            if table_has_column(&self.conn, "slot_health", "last_latency_ewma_ms")? {
                "last_latency_ewma_ms"
            } else {
                "NULL"
            };
        let sql = format!(
            "SELECT slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_ok_at_ms, last_failed_at_ms,
                    {cooldown_reason_expr}, {hard_streak_expr}, {aimd_cap_expr}, {remaining_pct_expr}, {latency_ewma_expr}
             FROM slot_health"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| {
            Ok(StoredSlotHealth {
                slot_id: row.get(0)?,
                consecutive_failures: row.get::<_, i64>(1)?.max(0) as u32,
                cooldown_until_ms: row.get::<_, i64>(2)?.max(0) as u64,
                last_error_code: row.get(3)?,
                last_ok_at_ms: row.get::<_, Option<i64>>(4)?.map(|v| v.max(0) as u64),
                last_failed_at_ms: row.get::<_, Option<i64>>(5)?.map(|v| v.max(0) as u64),
                cooldown_reason: row.get(6)?,
                hard_failure_streak: row.get::<_, i64>(7)?.max(0) as u32,
                aimd_concurrency_cap: row
                    .get::<_, Option<i64>>(8)?
                    .and_then(|v| usize::try_from(v.max(0)).ok()),
                last_remaining_pct: row
                    .get::<_, Option<i64>>(9)?
                    .map(|v| v.clamp(0, i64::from(u8::MAX)) as u8),
                last_latency_ewma_ms: row.get::<_, Option<i64>>(10)?.map(|v| v.max(0) as u64),
            })
        })?;
        let mut map = BTreeMap::new();
        for row in rows {
            let item = row?;
            map.insert(item.slot_id.clone(), item);
        }
        Ok(map)
    }
}
