use std::collections::BTreeMap;

use rusqlite::{OptionalExtension, params};

use crate::error::StoreError;
use crate::schema::{table_exists, table_has_column};
use crate::store::SqliteStore;

use super::{StoredSlotHealth, read_only_err};

impl SqliteStore {
    /// Record a successful slot event. The conflict update is guarded in SQL so an out-of-order
    /// success that is strictly older than a stored `last_failed_at_ms` or `last_ok_at_ms` cannot
    /// clear newer state; a newer (or equal-timestamp) success still resets streak and cooldown.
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
                hard_failure_streak = 0
             WHERE (slot_health.last_failed_at_ms IS NULL
                    OR slot_health.last_failed_at_ms <= excluded.last_ok_at_ms)
               AND (slot_health.last_ok_at_ms IS NULL
                    OR slot_health.last_ok_at_ms <= excluded.last_ok_at_ms)",
            params![slot_id, now_ms as i64],
        )?;
        Ok(())
    }

    /// Record a regular slot failure. The conflict update is guarded in SQL so an out-of-order
    /// failure strictly older than a stored `last_ok_at_ms` or `last_failed_at_ms` leaves the row
    /// intact; the stored consecutive-failure count is returned in both cases. The increment
    /// saturates at `u32::MAX`, matching the previous `saturating_add(1)` semantics.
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
        self.conn.execute(
            "INSERT INTO slot_health (slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_failed_at_ms)
             VALUES (?1, 1, ?2, ?3, ?4)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = MIN(COALESCE(slot_health.consecutive_failures, 0) + 1, 4294967295),
                cooldown_until_ms = excluded.cooldown_until_ms,
                last_error_code = excluded.last_error_code,
                last_failed_at_ms = excluded.last_failed_at_ms
             WHERE (slot_health.last_ok_at_ms IS NULL
                    OR slot_health.last_ok_at_ms <= excluded.last_failed_at_ms)
               AND (slot_health.last_failed_at_ms IS NULL
                    OR slot_health.last_failed_at_ms <= excluded.last_failed_at_ms)",
            params![
                slot_id,
                cooldown_until_ms as i64,
                error_code,
                now_ms as i64,
            ],
        )?;
        // A stale failure is rejected by the guard above, so read back the stored count instead of
        // recomputing it: the read yields the incremented value when applied and the untouched
        // value when skipped. 4294967295 above is u32::MAX.
        let stored: i64 = self
            .conn
            .query_row(
                "SELECT consecutive_failures FROM slot_health WHERE slot_id = ?1",
                params![slot_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?
            .flatten()
            .unwrap_or(0);
        Ok(stored.clamp(0, i64::from(u32::MAX)) as u32)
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

    /// Delete `slot_health` rows whose `slot_id` is not present in `active_slot_ids`.
    ///
    /// Historical `dispatch_log` and `negative_results` tables are never modified.
    pub fn prune_orphan_slot_health(
        &self,
        active_slot_ids: &[String],
    ) -> Result<usize, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        if !table_exists(&self.conn, "slot_health")? {
            return Ok(0);
        }
        if active_slot_ids.is_empty() {
            let deleted = self.conn.execute("DELETE FROM slot_health", [])?;
            return Ok(deleted);
        }
        let placeholders = (1..=active_slot_ids.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("DELETE FROM slot_health WHERE slot_id NOT IN ({placeholders})");
        let params_refs: Vec<&dyn rusqlite::ToSql> = active_slot_ids
            .iter()
            .map(|s| s as &dyn rusqlite::ToSql)
            .collect();
        let deleted = self.conn.execute(&sql, params_refs.as_slice())?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_health_events_do_not_override_newer_state() -> Result<(), StoreError> {
        let store = SqliteStore::open(":memory:")?;
        store.record_slot_ok("slot-1", 1_000)?;
        assert_eq!(
            store.record_slot_failure("slot-1", "rate_limited", 5_000, 2_000)?,
            1
        );
        assert_eq!(
            store.record_slot_failure("slot-1", "rate_limited", 6_000, 3_000)?,
            2
        );

        // Stale success (1_500 < last_failed_at_ms 3_000) must not clear newer failure state.
        store.record_slot_ok("slot-1", 1_500)?;
        let health = store.load_slot_health()?;
        let slot = health.get("slot-1").expect("slot-1 row");
        assert_eq!(slot.consecutive_failures, 2);
        assert_eq!(slot.cooldown_until_ms, 6_000);
        assert_eq!(slot.last_error_code.as_deref(), Some("rate_limited"));
        assert_eq!(slot.last_ok_at_ms, Some(1_000));
        assert_eq!(slot.last_failed_at_ms, Some(3_000));

        // Stale failure (2_500 < last_failed_at_ms 3_000) leaves the row intact, returns stored count.
        assert_eq!(
            store.record_slot_failure("slot-1", "timeout", 9_000, 2_500)?,
            2
        );
        let health = store.load_slot_health()?;
        let slot = health.get("slot-1").expect("slot-1 row");
        assert_eq!(slot.consecutive_failures, 2);
        assert_eq!(slot.cooldown_until_ms, 6_000);
        assert_eq!(slot.last_error_code.as_deref(), Some("rate_limited"));
        assert_eq!(slot.last_failed_at_ms, Some(3_000));

        // A strictly newer success resets the streak and cooldown.
        store.record_slot_ok("slot-1", 4_000)?;
        let health = store.load_slot_health()?;
        let slot = health.get("slot-1").expect("slot-1 row");
        assert_eq!(slot.consecutive_failures, 0);
        assert_eq!(slot.cooldown_until_ms, 0);
        assert_eq!(slot.last_error_code, None);
        assert_eq!(slot.cooldown_reason, None);
        assert_eq!(slot.hard_failure_streak, 0);
        assert_eq!(slot.last_ok_at_ms, Some(4_000));
        Ok(())
    }

    #[test]
    fn equal_timestamp_health_events_keep_previous_behavior() -> Result<(), StoreError> {
        let store = SqliteStore::open(":memory:")?;
        store.record_slot_ok("slot-2", 1_000)?;
        // A failure at exactly last_ok_at_ms still applies.
        assert_eq!(
            store.record_slot_failure("slot-2", "timeout", 5_000, 1_000)?,
            1
        );
        // A success at exactly last_failed_at_ms still resets.
        store.record_slot_ok("slot-2", 1_000)?;
        let health = store.load_slot_health()?;
        let slot = health.get("slot-2").expect("slot-2 row");
        assert_eq!(slot.consecutive_failures, 0);
        assert_eq!(slot.cooldown_until_ms, 0);
        assert_eq!(slot.last_error_code, None);
        assert_eq!(slot.last_ok_at_ms, Some(1_000));
        Ok(())
    }
}
