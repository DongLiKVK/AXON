//! Per-slot token usage aggregation and paginated ledger queries over `dispatch_log`.
//!
//! Kept separate from `pool_ledger.rs` so `pool_ledger.rs` stays within its strict line budget.

use std::collections::BTreeMap;

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::pool_ledger::{StageTimings, StoredDispatchRow};
use crate::schema::{table_exists, table_has_column};
use crate::store::SqliteStore;

/// Aggregated invocation and token usage metrics for a single slot within a time window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSlotUsageSummary {
    pub calls: u64,
    pub completed: u64,
    pub failed: u64,
    pub prompt_tokens: u64,
    pub cached_prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    pub token_known_calls: u64,
    pub avg_latency_ms: Option<u64>,
    pub last_used_at_ms: Option<u64>,
}

/// Three rolling/calendar usage windows (`today`, `last7d`, `allTime`) for one slot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSlotUsageWindows {
    pub today: StoredSlotUsageSummary,
    pub last_7d: StoredSlotUsageSummary,
    pub all_time: StoredSlotUsageSummary,
}

/// Paginated ledger response for one slot including its window summary and recent rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSlotLedgerPage {
    pub slot_id: String,
    pub summary: StoredSlotUsageSummary,
    pub entries: Vec<StoredDispatchRow>,
}

fn slot_usage_select_exprs(has_cached: bool) -> String {
    let cached_expr = if has_cached {
        "COALESCE(SUM(COALESCE(cached_prompt_tokens, 0)), 0)"
    } else {
        "0"
    };
    format!(
        "COUNT(*),
         COALESCE(SUM(CASE WHEN status IN ('ok', 'completed') THEN 1 ELSE 0 END), 0),
         COALESCE(SUM(CASE WHEN status IN ('error', 'failed', 'timeout', 'cancelled', 'empty_output', 'truncated', 'blocked_l0') THEN 1 ELSE 0 END), 0),
         COALESCE(SUM(COALESCE(prompt_tokens, 0)), 0),
         {cached_expr},
         COALESCE(SUM(COALESCE(completion_tokens, 0)), 0),
         COALESCE(SUM(COALESCE(total_tokens, COALESCE(prompt_tokens, 0) + COALESCE(completion_tokens, 0))), 0),
         COALESCE(SUM(CASE WHEN prompt_tokens IS NOT NULL OR completion_tokens IS NOT NULL OR total_tokens IS NOT NULL THEN 1 ELSE 0 END), 0),
         CAST(ROUND(AVG(CASE WHEN latency_ms > 0 THEN latency_ms END)) AS INTEGER),
         MAX(COALESCE(finished_at_ms, created_at_ms))"
    )
}

fn map_summary_row(
    row: &rusqlite::Row<'_>,
    offset: usize,
) -> rusqlite::Result<StoredSlotUsageSummary> {
    Ok(StoredSlotUsageSummary {
        calls: row.get::<_, i64>(offset)?.max(0) as u64,
        completed: row.get::<_, i64>(offset + 1)?.max(0) as u64,
        failed: row.get::<_, i64>(offset + 2)?.max(0) as u64,
        prompt_tokens: row.get::<_, i64>(offset + 3)?.max(0) as u64,
        cached_prompt_tokens: row.get::<_, i64>(offset + 4)?.max(0) as u64,
        completion_tokens: row.get::<_, i64>(offset + 5)?.max(0) as u64,
        total_tokens: row.get::<_, i64>(offset + 6)?.max(0) as u64,
        token_known_calls: row.get::<_, i64>(offset + 7)?.max(0) as u64,
        avg_latency_ms: row
            .get::<_, Option<i64>>(offset + 8)?
            .map(|v| v.max(0) as u64),
        last_used_at_ms: row
            .get::<_, Option<i64>>(offset + 9)?
            .map(|v| v.max(0) as u64),
    })
}

fn query_grouped_window(
    conn: &Connection,
    has_cached: bool,
    since_ms: Option<u64>,
) -> Result<BTreeMap<String, StoredSlotUsageSummary>, StoreError> {
    let exprs = slot_usage_select_exprs(has_cached);
    let mut out = BTreeMap::new();
    if let Some(since) = since_ms {
        let sql = format!(
            "SELECT slot_id, {exprs}
             FROM dispatch_log
             WHERE slot_id IS NOT NULL AND slot_id != '' AND created_at_ms >= ?1
             GROUP BY slot_id"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params![since as i64], |r| {
            Ok((r.get::<_, String>(0)?, map_summary_row(r, 1)?))
        })?;
        for item in rows {
            let (slot_id, summary) = item?;
            out.insert(slot_id, summary);
        }
    } else {
        let sql = format!(
            "SELECT slot_id, {exprs}
             FROM dispatch_log
             WHERE slot_id IS NOT NULL AND slot_id != ''
             GROUP BY slot_id"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, map_summary_row(r, 1)?)))?;
        for item in rows {
            let (slot_id, summary) = item?;
            out.insert(slot_id, summary);
        }
    }
    Ok(out)
}

fn has_full_extended_cols(conn: &Connection) -> Result<bool, StoreError> {
    Ok(table_has_column(conn, "dispatch_log", "run_id")?
        && table_has_column(conn, "dispatch_log", "logical_task_id")?
        && table_has_column(conn, "dispatch_log", "failure_class")?
        && table_has_column(conn, "dispatch_log", "queue_wait_ms")?
        && table_has_column(conn, "dispatch_log", "routing_snapshot_sha256")?)
}

fn extended_select_sql(conn: &Connection) -> Result<String, StoreError> {
    fn opt<'a>(conn: &Connection, col: &'a str, fallback: &'a str) -> Result<&'a str, StoreError> {
        Ok(if table_has_column(conn, "dispatch_log", col)? {
            col
        } else {
            fallback
        })
    }
    let cached = opt(conn, "cached_prompt_tokens", "NULL")?;
    let finish = opt(conn, "finish_reason", "NULL")?;
    let outcome = opt(conn, "verification_outcome", "'unverified'")?;
    let sig = opt(conn, "failure_signature", "NULL")?;
    let tests = opt(conn, "tests_run", "NULL")?;
    let base_tests = opt(conn, "baseline_tests_run", "NULL")?;
    let profile = opt(conn, "task_profile_key", "NULL")?;
    Ok(format!(
        "request_id, backend_kind, slot_id, family, model, cost_tier, status,
         prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
         cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms,
         run_id, logical_task_id, task_id, attempt_id, reservation_id, empty_output,
         failure_class, failure_reason,
         queue_wait_ms, worktree_ms, llm_wait_ms, verify_ms, teardown_ms,
         prefix_hash, prefix_bytes, redaction_hits, redaction_categories,
         routing_reason, routing_snapshot_sha256,
         {cached}, {finish}, {outcome}, {sig}, {tests}, {base_tests}, {profile}"
    ))
}

fn default_unverified() -> String {
    "unverified".to_string()
}

fn map_extended_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredDispatchRow> {
    Ok(StoredDispatchRow {
        request_id: row.get(0)?,
        backend_kind: row.get(1)?,
        slot_id: row.get(2)?,
        family: row.get(3)?,
        model: row.get(4)?,
        cost_tier: row.get(5)?,
        status: row.get(6)?,
        prompt_tokens: row.get::<_, Option<i64>>(7)?.map(|v| v.max(0) as u64),
        completion_tokens: row.get::<_, Option<i64>>(8)?.map(|v| v.max(0) as u64),
        total_tokens: row.get::<_, Option<i64>>(9)?.map(|v| v.max(0) as u64),
        cost_known: row.get::<_, i64>(10)? != 0,
        cost_unit: row.get(11)?,
        cost_amount: row.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64),
        latency_ms: row.get::<_, i64>(13)?.max(0) as u64,
        error_code: row.get(14)?,
        created_at_ms: row.get::<_, i64>(15)?.max(0) as u64,
        finished_at_ms: row.get::<_, Option<i64>>(16)?.map(|v| v.max(0) as u64),
        run_id: row.get(17)?,
        logical_task_id: row.get(18)?,
        task_id: row.get(19)?,
        attempt_id: row.get(20)?,
        reservation_id: row.get(21)?,
        empty_output: row.get::<_, i64>(22)? != 0,
        failure_class: row.get(23)?,
        failure_reason: row.get(24)?,
        timings: StageTimings {
            queue_wait_ms: row.get::<_, i64>(25)?.max(0) as u64,
            worktree_ms: row.get::<_, i64>(26)?.max(0) as u64,
            llm_wait_ms: row.get::<_, i64>(27)?.max(0) as u64,
            verify_ms: row.get::<_, i64>(28)?.max(0) as u64,
            teardown_ms: row.get::<_, i64>(29)?.max(0) as u64,
        },
        prefix_hash: row.get(30)?,
        prefix_bytes: row.get::<_, i64>(31)?.max(0) as u64,
        redaction_hits: row.get::<_, i64>(32)?.max(0) as u32,
        redaction_categories: row.get(33)?,
        routing_reason: row.get(34)?,
        routing_snapshot_sha256: row.get(35)?,
        cached_prompt_tokens: row.get::<_, Option<i64>>(36)?.map(|v| v.max(0) as u64),
        finish_reason: row.get(37)?,
        verification_outcome: row
            .get::<_, Option<String>>(38)?
            .unwrap_or_else(default_unverified),
        failure_signature: row.get(39)?,
        tests_run: row.get::<_, Option<i64>>(40)?.map(|v| v.max(0) as u32),
        baseline_tests_run: row.get::<_, Option<i64>>(41)?.map(|v| v.max(0) as u32),
        task_profile_key: row.get(42)?,
    })
}

fn map_legacy_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredDispatchRow> {
    Ok(StoredDispatchRow {
        request_id: row.get(0)?,
        backend_kind: row.get(1)?,
        slot_id: row.get(2)?,
        family: row.get(3)?,
        model: row.get(4)?,
        cost_tier: row.get(5)?,
        status: row.get(6)?,
        prompt_tokens: row.get::<_, Option<i64>>(7)?.map(|v| v.max(0) as u64),
        completion_tokens: row.get::<_, Option<i64>>(8)?.map(|v| v.max(0) as u64),
        total_tokens: row.get::<_, Option<i64>>(9)?.map(|v| v.max(0) as u64),
        cost_known: row.get::<_, i64>(10)? != 0,
        cost_unit: row.get(11)?,
        cost_amount: row.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64),
        latency_ms: row.get::<_, i64>(13)?.max(0) as u64,
        error_code: row.get(14)?,
        created_at_ms: row.get::<_, i64>(15)?.max(0) as u64,
        finished_at_ms: row.get::<_, Option<i64>>(16)?.map(|v| v.max(0) as u64),
        run_id: None,
        logical_task_id: None,
        task_id: None,
        attempt_id: None,
        reservation_id: None,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        timings: StageTimings::default(),
        prefix_hash: None,
        prefix_bytes: 0,
        redaction_hits: 0,
        redaction_categories: None,
        routing_reason: None,
        routing_snapshot_sha256: None,
        cached_prompt_tokens: None,
        finish_reason: None,
        verification_outcome: default_unverified(),
        failure_signature: None,
        tests_run: None,
        baseline_tests_run: None,
        task_profile_key: None,
    })
}

impl SqliteStore {
    /// Summarize per-slot invocations and token usage across `today`, `last7d`, and `allTime`.
    pub fn summarize_slot_usage_windows(
        &self,
        since_today_ms: u64,
        since_7d_ms: u64,
    ) -> Result<BTreeMap<String, StoredSlotUsageWindows>, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(BTreeMap::new());
        }
        let has_cached = table_has_column(&self.conn, "dispatch_log", "cached_prompt_tokens")?;
        let mut all_map = query_grouped_window(&self.conn, has_cached, None)?;
        let mut week_map = query_grouped_window(&self.conn, has_cached, Some(since_7d_ms))?;
        let mut today_map = query_grouped_window(&self.conn, has_cached, Some(since_today_ms))?;

        let mut out = BTreeMap::new();
        for (slot_id, all_time) in std::mem::take(&mut all_map) {
            let last_7d = week_map.remove(&slot_id).unwrap_or_default();
            let today = today_map.remove(&slot_id).unwrap_or_default();
            out.insert(
                slot_id,
                StoredSlotUsageWindows {
                    today,
                    last_7d,
                    all_time,
                },
            );
        }
        Ok(out)
    }

    /// Return aggregated summary and newest-first dispatch rows for a single `slot_id`.
    pub fn query_slot_ledger(
        &self,
        slot_id: &str,
        since_ms: Option<u64>,
        limit: usize,
    ) -> Result<StoredSlotLedgerPage, StoreError> {
        let trimmed = slot_id.trim();
        let clamped_limit = limit.clamp(1, 200);
        if trimmed.is_empty() || !table_exists(&self.conn, "dispatch_log")? {
            return Ok(StoredSlotLedgerPage {
                slot_id: trimmed.to_string(),
                summary: StoredSlotUsageSummary::default(),
                entries: Vec::new(),
            });
        }
        let has_cached = table_has_column(&self.conn, "dispatch_log", "cached_prompt_tokens")?;
        let exprs = slot_usage_select_exprs(has_cached);
        let summary = if let Some(since) = since_ms {
            let sql = format!(
                "SELECT {exprs} FROM dispatch_log WHERE slot_id = ?1 AND created_at_ms >= ?2"
            );
            self.conn
                .query_row(&sql, params![trimmed, since as i64], |r| {
                    map_summary_row(r, 0)
                })?
        } else {
            let sql = format!("SELECT {exprs} FROM dispatch_log WHERE slot_id = ?1");
            self.conn
                .query_row(&sql, params![trimmed], |r| map_summary_row(r, 0))?
        };

        let entries = if has_full_extended_cols(&self.conn)? {
            let cols = extended_select_sql(&self.conn)?;
            if let Some(since) = since_ms {
                let sql = format!(
                    "SELECT {cols} FROM dispatch_log
                     WHERE slot_id = ?1 AND created_at_ms >= ?2
                     ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, id DESC
                     LIMIT ?3"
                );
                let mut stmt = self.conn.prepare(&sql)?;
                let rows = stmt.query_map(
                    params![trimmed, since as i64, clamped_limit as i64],
                    map_extended_row,
                )?;
                rows.collect::<Result<Vec<_>, _>>()?
            } else {
                let sql = format!(
                    "SELECT {cols} FROM dispatch_log
                     WHERE slot_id = ?1
                     ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, id DESC
                     LIMIT ?2"
                );
                let mut stmt = self.conn.prepare(&sql)?;
                let rows =
                    stmt.query_map(params![trimmed, clamped_limit as i64], map_extended_row)?;
                rows.collect::<Result<Vec<_>, _>>()?
            }
        } else if let Some(since) = since_ms {
            let mut stmt = self.conn.prepare(
                "SELECT request_id, backend_kind, slot_id, family, model, cost_tier, status,
                        prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                        cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms
                 FROM dispatch_log
                 WHERE slot_id = ?1 AND created_at_ms >= ?2
                 ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, id DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![trimmed, since as i64, clamped_limit as i64],
                map_legacy_row,
            )?;
            rows.collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT request_id, backend_kind, slot_id, family, model, cost_tier, status,
                        prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                        cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms
                 FROM dispatch_log
                 WHERE slot_id = ?1
                 ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, id DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![trimmed, clamped_limit as i64], map_legacy_row)?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        Ok(StoredSlotLedgerPage {
            slot_id: trimmed.to_string(),
            summary,
            entries,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool_ledger::{StoredDispatchFinish, StoredDispatchStart};

    #[allow(clippy::too_many_arguments)]
    fn seed_row(
        store: &SqliteStore,
        id: &str,
        slot_id: &str,
        status: &str,
        created_at_ms: u64,
        latency_ms: u64,
        prompt: Option<u64>,
        cached: Option<u64>,
        completion: Option<u64>,
        total: Option<u64>,
    ) {
        store
            .record_dispatch_start(&StoredDispatchStart {
                request_id: id,
                backend_kind: "openai_http",
                slot_id,
                family: "deepseek",
                model: "deepseek-chat",
                cost_tier: "free_pool",
                created_at_ms,
                run_id: None,
                logical_task_id: None,
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: Some("test"),
                routing_snapshot_sha256: None,
                task_profile_key: None,
            })
            .unwrap();
        store
            .record_dispatch_finish(&StoredDispatchFinish {
                request_id: id,
                status,
                prompt_tokens: prompt,
                completion_tokens: completion,
                total_tokens: total,
                cached_prompt_tokens: cached,
                finish_reason: Some("stop"),
                cost_known: total.is_some(),
                cost_unit: None,
                cost_amount: None,
                latency_ms,
                error_code: None,
                finished_at_ms: created_at_ms + latency_ms,
                empty_output: false,
                failure_class: None,
                failure_reason: None,
                timings: StageTimings::default(),
                redaction_hits: Some(0),
                redaction_categories: None,
                routing_reason: Some("test"),
                routing_snapshot_sha256: None,
            })
            .unwrap();
    }

    #[test]
    fn summarizes_slot_usage_across_windows_and_handles_cli_null_tokens() {
        let store = SqliteStore::open_in_memory().unwrap();
        let day = 86_400_000u64;
        let today = 100 * day;
        let since_7d = today - 6 * day;

        // HTTP slot: 1 today, 1 three days ago (total_tokens NULL fallback!), 1 twenty days ago (failed).
        seed_row(
            &store,
            "r1",
            "ep-ds",
            "completed",
            today + 1000,
            1000,
            Some(1000),
            Some(600),
            Some(250),
            Some(1250),
        );
        seed_row(
            &store,
            "r2",
            "ep-ds",
            "completed",
            today - 3 * day,
            2000,
            Some(2000),
            Some(1000),
            Some(400),
            None,
        );
        seed_row(
            &store,
            "r3",
            "ep-ds",
            "failed",
            today - 20 * day,
            3000,
            Some(5000),
            Some(0),
            Some(500),
            Some(5500),
        );

        // CLI slot: subscription calls with NULL tokens.
        seed_row(
            &store,
            "c1",
            "cli:slot-a",
            "completed",
            today + 2000,
            4000,
            None,
            None,
            None,
            None,
        );
        seed_row(
            &store,
            "c2",
            "cli:slot-a",
            "error",
            today + 3000,
            6000,
            None,
            None,
            None,
            None,
        );

        let windows = store.summarize_slot_usage_windows(today, since_7d).unwrap();
        let ds = &windows["ep-ds"];
        assert_eq!(ds.today.calls, 1);
        assert_eq!(ds.today.completed, 1);
        assert_eq!(ds.today.prompt_tokens, 1000);
        assert_eq!(ds.today.cached_prompt_tokens, 600);
        assert_eq!(ds.today.completion_tokens, 250);
        assert_eq!(ds.today.total_tokens, 1250);
        assert_eq!(ds.today.token_known_calls, 1);

        assert_eq!(ds.last_7d.calls, 2);
        assert_eq!(ds.last_7d.total_tokens, 3650); // 1250 + fallback (2000 + 400)
        assert_eq!(ds.last_7d.cached_prompt_tokens, 1600);
        assert_eq!(ds.last_7d.avg_latency_ms, Some(1500));

        assert_eq!(ds.all_time.calls, 3);
        assert_eq!(ds.all_time.completed, 2);
        assert_eq!(ds.all_time.failed, 1);
        assert_eq!(ds.all_time.total_tokens, 9150);
        assert_eq!(ds.all_time.avg_latency_ms, Some(2000));

        let cli = &windows["cli:slot-a"];
        assert_eq!(cli.today.calls, 2);
        assert_eq!(cli.today.completed, 1);
        assert_eq!(cli.today.failed, 1);
        assert_eq!(cli.today.token_known_calls, 0);
        assert_eq!(cli.today.total_tokens, 0);
        assert_eq!(cli.today.avg_latency_ms, Some(5000));
    }

    #[test]
    fn queries_slot_ledger_filtered_ordered_and_handles_missing_slot() {
        let store = SqliteStore::open_in_memory().unwrap();
        let base = 1_700_000_000_000u64;
        seed_row(
            &store,
            "a1",
            "ep-a",
            "completed",
            base + 1000,
            100,
            Some(100),
            Some(20),
            Some(30),
            Some(130),
        );
        seed_row(
            &store,
            "a2",
            "ep-a",
            "completed",
            base + 5000,
            200,
            Some(200),
            Some(50),
            Some(40),
            Some(240),
        );
        seed_row(
            &store,
            "b1",
            "ep-b",
            "completed",
            base + 9000,
            300,
            Some(300),
            Some(0),
            Some(10),
            Some(310),
        );

        let all = store.query_slot_ledger("ep-a", None, 10).unwrap();
        assert_eq!(all.slot_id, "ep-a");
        assert_eq!(all.summary.calls, 2);
        assert_eq!(all.summary.total_tokens, 370);
        assert_eq!(all.entries.len(), 2);
        assert_eq!(all.entries[0].request_id, "a2");
        assert_eq!(all.entries[1].request_id, "a1");

        let limited = store.query_slot_ledger("ep-a", None, 1).unwrap();
        assert_eq!(limited.summary.calls, 2);
        assert_eq!(limited.entries.len(), 1);
        assert_eq!(limited.entries[0].request_id, "a2");

        let since = store
            .query_slot_ledger("ep-a", Some(base + 3000), 10)
            .unwrap();
        assert_eq!(since.summary.calls, 1);
        assert_eq!(since.summary.total_tokens, 240);
        assert_eq!(since.entries.len(), 1);
        assert_eq!(since.entries[0].request_id, "a2");

        let missing = store.query_slot_ledger("no-such-slot", None, 10).unwrap();
        assert_eq!(missing.summary.calls, 0);
        assert!(missing.entries.is_empty());
    }
}
