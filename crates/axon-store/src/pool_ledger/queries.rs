use std::collections::BTreeMap;

use rusqlite::params;

use crate::error::StoreError;
use crate::schema::{table_exists, table_has_column};
use crate::store::SqliteStore;

use super::{
    LogicalTaskDeliveryCost, ScopedSlotObservations, StageTimings, StoredDispatchRow,
    StoredLedgerSummary, StoredSlotObservation, TokenUsageBreakdown, default_unverified,
};

const EXTENDED_SELECT_COLS: &str =
    "request_id, backend_kind, slot_id, family, model, cost_tier, status,
    prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
    cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms,
    run_id, logical_task_id, task_id, attempt_id, reservation_id, empty_output,
    failure_class, failure_reason,
    queue_wait_ms, worktree_ms, llm_wait_ms, verify_ms, teardown_ms,
    prefix_hash, prefix_bytes, redaction_hits, redaction_categories,
    routing_reason, routing_snapshot_sha256";

impl SqliteStore {
    fn has_full_extended_dispatch_cols(&self) -> Result<bool, StoreError> {
        Ok(table_has_column(&self.conn, "dispatch_log", "run_id")?
            && table_has_column(&self.conn, "dispatch_log", "logical_task_id")?
            && table_has_column(&self.conn, "dispatch_log", "failure_class")?
            && table_has_column(&self.conn, "dispatch_log", "queue_wait_ms")?
            && table_has_column(&self.conn, "dispatch_log", "routing_snapshot_sha256")?)
    }

    fn dispatch_log_extended_select(&self) -> Result<String, StoreError> {
        let cached_expr = if table_has_column(&self.conn, "dispatch_log", "cached_prompt_tokens")? {
            "cached_prompt_tokens"
        } else {
            "NULL"
        };
        let finish_expr = if table_has_column(&self.conn, "dispatch_log", "finish_reason")? {
            "finish_reason"
        } else {
            "NULL"
        };
        let outcome_expr = if table_has_column(&self.conn, "dispatch_log", "verification_outcome")?
        {
            "verification_outcome"
        } else {
            "'unverified'"
        };
        let sig_expr = if table_has_column(&self.conn, "dispatch_log", "failure_signature")? {
            "failure_signature"
        } else {
            "NULL"
        };
        let tests_expr = if table_has_column(&self.conn, "dispatch_log", "tests_run")? {
            "tests_run"
        } else {
            "NULL"
        };
        let base_tests_expr = if table_has_column(&self.conn, "dispatch_log", "baseline_tests_run")?
        {
            "baseline_tests_run"
        } else {
            "NULL"
        };
        let profile_expr = if table_has_column(&self.conn, "dispatch_log", "task_profile_key")? {
            "task_profile_key"
        } else {
            "NULL"
        };
        Ok(format!(
            "{EXTENDED_SELECT_COLS}, {cached_expr}, {finish_expr}, {outcome_expr}, {sig_expr}, {tests_expr}, {base_tests_expr}, {profile_expr}"
        ))
    }

    pub fn recent_dispatches(&self, limit: usize) -> Result<Vec<StoredDispatchRow>, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(Vec::new());
        }
        if self.has_full_extended_dispatch_cols()? {
            let cols = self.dispatch_log_extended_select()?;
            let sql = format!("SELECT {cols} FROM dispatch_log ORDER BY id DESC LIMIT ?1");
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt.query_map(params![limit.max(1) as i64], map_extended_dispatch_row)?;
            return rows.collect::<Result<Vec<_>, _>>().map_err(Into::into);
        }
        let mut stmt = self.conn.prepare(
            "SELECT request_id, backend_kind, slot_id, family, model, cost_tier, status,
                    prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                    cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms
             FROM dispatch_log
             ORDER BY id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.max(1) as i64], map_legacy_dispatch_row)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Query sanitized dispatch rows across v0.1.x, 18-col, 36-col, 38-col, and 43-col DBs.
    pub fn query_dispatch_logs(
        &self,
        run_id: Option<&str>,
    ) -> Result<Vec<StoredDispatchRow>, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(Vec::new());
        }
        if self.has_full_extended_dispatch_cols()? {
            return match run_id {
                Some(rid) => self.query_dispatch_logs_for_run(rid),
                None => {
                    let cols = self.dispatch_log_extended_select()?;
                    let sql = format!("SELECT {cols} FROM dispatch_log ORDER BY id ASC");
                    let mut stmt = self.conn.prepare(&sql)?;
                    let rows = stmt.query_map([], map_extended_dispatch_row)?;
                    rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
                }
            };
        }
        if run_id.is_some() {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT request_id, backend_kind, slot_id, family, model, cost_tier, status,
                    prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                    cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms
             FROM dispatch_log
             ORDER BY id ASC",
        )?;
        let rows = stmt.query_map([], map_legacy_dispatch_row)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Query all sanitized dispatch rows linked to `run_id` (safe read-only on legacy DBs).
    pub fn query_dispatch_logs_for_run(
        &self,
        run_id: &str,
    ) -> Result<Vec<StoredDispatchRow>, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? || !self.has_full_extended_dispatch_cols()? {
            return Ok(Vec::new());
        }
        let cols = self.dispatch_log_extended_select()?;
        let sql = format!("SELECT {cols} FROM dispatch_log WHERE run_id = ?1 ORDER BY id ASC");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![run_id], map_extended_dispatch_row)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Aggregate retries, failures, empty receipts, stage timings, and known/unknown costs for
    /// one `logical_task_id` ("single successful delivery cost"). Safe in read-only mode.
    pub fn summarize_logical_task_cost(
        &self,
        logical_task_id: &str,
    ) -> Result<LogicalTaskDeliveryCost, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? || !self.has_full_extended_dispatch_cols()? {
            return Ok(LogicalTaskDeliveryCost {
                logical_task_id: logical_task_id.to_string(),
                ..LogicalTaskDeliveryCost::default()
            });
        }
        let cols = self.dispatch_log_extended_select()?;
        let sql =
            format!("SELECT {cols} FROM dispatch_log WHERE logical_task_id = ?1 ORDER BY id ASC");
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![logical_task_id], map_extended_dispatch_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(accumulate_logical_task_cost(logical_task_id, &rows))
    }

    /// Load up to `window_per_slot` recent terminal observations per slot for online routing.
    /// Excludes `running`, `blocked_l0`, and `cancelled`.
    pub fn load_slot_observations(
        &self,
        window_per_slot: usize,
        since_ms: Option<u64>,
    ) -> Result<BTreeMap<String, Vec<StoredSlotObservation>>, StoreError> {
        self.load_slot_observations_filtered(None, window_per_slot, since_ms)
    }

    /// Load `(scoped_by_slot, global_by_slot)` terminal observations, capping each slot bucket
    /// independently to `window_per_slot.max(1)` so heavy traffic in one profile never evicts
    /// observations for another profile.
    pub fn load_scoped_slot_observations(
        &self,
        task_profile_key: &str,
        window_per_slot: usize,
        since_ms: Option<u64>,
    ) -> Result<ScopedSlotObservations, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok((BTreeMap::new(), BTreeMap::new()));
        }
        let global = self.load_slot_observations(window_per_slot, since_ms)?;
        if !table_has_column(&self.conn, "dispatch_log", "task_profile_key")? {
            return Ok((BTreeMap::new(), global));
        }
        let scoped = self.load_slot_observations_filtered(
            Some(task_profile_key),
            window_per_slot,
            since_ms,
        )?;
        Ok((scoped, global))
    }

    fn load_slot_observations_filtered(
        &self,
        task_profile_key: Option<&str>,
        window_per_slot: usize,
        since_ms: Option<u64>,
    ) -> Result<BTreeMap<String, Vec<StoredSlotObservation>>, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(BTreeMap::new());
        }
        let has_empty = table_has_column(&self.conn, "dispatch_log", "empty_output")?;
        let has_fc = table_has_column(&self.conn, "dispatch_log", "failure_class")?;
        let has_fr = table_has_column(&self.conn, "dispatch_log", "failure_reason")?;
        let has_vo = table_has_column(&self.conn, "dispatch_log", "verification_outcome")?;
        let has_fs = table_has_column(&self.conn, "dispatch_log", "failure_signature")?;
        let has_tp = table_has_column(&self.conn, "dispatch_log", "task_profile_key")?;
        if task_profile_key.is_some() && !has_tp {
            return Ok(BTreeMap::new());
        }
        let empty_expr = if has_empty { "empty_output" } else { "0" };
        let fc_expr = if has_fc { "failure_class" } else { "NULL" };
        let fr_expr = if has_fr { "failure_reason" } else { "NULL" };
        let vo_expr = if has_vo {
            "verification_outcome"
        } else {
            "'unverified'"
        };
        let fs_expr = if has_fs { "failure_signature" } else { "NULL" };
        let tp_expr = if has_tp { "task_profile_key" } else { "NULL" };

        let cap = window_per_slot.max(1);
        let since_i64 = since_ms.unwrap_or(0) as i64;
        let sql = if task_profile_key.is_some() {
            format!(
                "SELECT slot_id, status, {empty_expr}, cost_known, latency_ms, error_code,
                        {fc_expr}, {fr_expr}, created_at_ms, {vo_expr}, {fs_expr}, {tp_expr}
                 FROM dispatch_log
                 WHERE status NOT IN ('running', 'blocked_l0', 'cancelled')
                   AND created_at_ms >= ?1
                   AND task_profile_key = ?2
                 ORDER BY id DESC"
            )
        } else {
            format!(
                "SELECT slot_id, status, {empty_expr}, cost_known, latency_ms, error_code,
                        {fc_expr}, {fr_expr}, created_at_ms, {vo_expr}, {fs_expr}, {tp_expr}
                 FROM dispatch_log
                 WHERE status NOT IN ('running', 'blocked_l0', 'cancelled')
                   AND created_at_ms >= ?1
                 ORDER BY id DESC"
            )
        };
        let mut stmt = self.conn.prepare(&sql)?;
        let mapper = |r: &rusqlite::Row<'_>| {
            Ok(StoredSlotObservation {
                slot_id: r.get(0)?,
                status: r.get(1)?,
                empty_output: r.get::<_, i64>(2)? != 0,
                cost_known: r.get::<_, i64>(3)? != 0,
                latency_ms: r.get::<_, i64>(4)?.max(0) as u64,
                error_code: r.get(5)?,
                failure_class: r.get(6)?,
                failure_reason: r.get(7)?,
                created_at_ms: r.get::<_, i64>(8)?.max(0) as u64,
                verification_outcome: r
                    .get::<_, Option<String>>(9)?
                    .unwrap_or_else(default_unverified),
                failure_signature: r.get(10)?,
                task_profile_key: r.get(11)?,
            })
        };
        let rows = match task_profile_key {
            Some(key) => stmt.query_map(params![since_i64, key], mapper)?,
            None => stmt.query_map(params![since_i64], mapper)?,
        };
        let mut grouped: BTreeMap<String, Vec<StoredSlotObservation>> = BTreeMap::new();
        for row in rows {
            let obs = row?;
            let bucket = grouped.entry(obs.slot_id.clone()).or_default();
            if bucket.len() < cap {
                bucket.push(obs);
            }
        }
        Ok(grouped)
    }

    pub fn pool_summary_counts(&self) -> Result<StoredLedgerSummary, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(StoredLedgerSummary::default());
        }
        let has_empty = table_has_column(&self.conn, "dispatch_log", "empty_output")?;
        let has_fc = table_has_column(&self.conn, "dispatch_log", "failure_class")?;
        let has_cached = table_has_column(&self.conn, "dispatch_log", "cached_prompt_tokens")?;
        let (completed_expr, failed_expr, empty_expr, trunc_expr, blocked_expr, cap_expr, tr_expr) =
            if has_empty && has_fc {
                (
                    "COALESCE(SUM(CASE WHEN status = 'completed' AND empty_output = 0 THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN status IN ('failed','timeout','cancelled','empty_output','truncated') THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN empty_output != 0 OR status = 'empty_output' THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN status = 'truncated' THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN status = 'blocked_l0' THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN failure_class = 'capability' THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN failure_class = 'transient' THEN 1 ELSE 0 END), 0)",
                )
            } else {
                (
                    "COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0)",
                    "COALESCE(SUM(CASE WHEN status IN ('failed','timeout','cancelled','truncated') THEN 1 ELSE 0 END), 0)",
                    "0",
                    "COALESCE(SUM(CASE WHEN status = 'truncated' THEN 1 ELSE 0 END), 0)",
                    "0",
                    "0",
                    "0",
                )
            };
        let (uncached_expr, cached_expr, known_split_expr, unknown_split_expr) = if has_cached {
            (
                "CASE WHEN COALESCE(SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_prompt_tokens IS NOT NULL THEN 1 ELSE 0 END), 0) > 0 THEN SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_prompt_tokens IS NOT NULL THEN (CASE WHEN prompt_tokens >= cached_prompt_tokens THEN prompt_tokens - cached_prompt_tokens ELSE 0 END) ELSE 0 END) ELSE NULL END",
                "CASE WHEN COUNT(cached_prompt_tokens) > 0 THEN SUM(cached_prompt_tokens) ELSE NULL END",
                "COALESCE(SUM(CASE WHEN prompt_tokens IS NOT NULL AND cached_prompt_tokens IS NOT NULL THEN 1 ELSE 0 END), 0)",
                "COALESCE(SUM(CASE WHEN prompt_tokens IS NULL OR cached_prompt_tokens IS NULL THEN 1 ELSE 0 END), 0)",
            )
        } else {
            ("NULL", "NULL", "0", "COUNT(*)")
        };
        let sql = format!(
            "SELECT
                COUNT(*),
                {completed_expr},
                {failed_expr},
                COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(COALESCE(total_tokens, 0)), 0),
                {empty_expr},
                {trunc_expr},
                {blocked_expr},
                {cap_expr},
                {tr_expr},
                {uncached_expr},
                {cached_expr},
                CASE WHEN COUNT(completion_tokens) > 0 THEN SUM(completion_tokens) ELSE NULL END,
                {known_split_expr},
                {unknown_split_expr}
             FROM dispatch_log"
        );
        let row = self.conn.query_row(&sql, [], |r| {
            let uncached_prompt_tokens = r.get::<_, Option<i64>>(10)?.map(|v| v.max(0) as u64);
            let cached_prompt_tokens = r.get::<_, Option<i64>>(11)?.map(|v| v.max(0) as u64);
            let completion_tokens = r.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64);
            let known_cache_split_rows = r.get::<_, i64>(13)?.max(0) as u64;
            let unknown_cache_split_rows = r.get::<_, i64>(14)?.max(0) as u64;
            Ok(StoredLedgerSummary {
                total_dispatches: r.get::<_, i64>(0)?.max(0) as u64,
                completed: r.get::<_, i64>(1)?.max(0) as u64,
                failed: r.get::<_, i64>(2)?.max(0) as u64,
                running: r.get::<_, i64>(3)?.max(0) as u64,
                total_tokens: r.get::<_, i64>(4)?.max(0) as u64,
                empty_outputs: r.get::<_, i64>(5)?.max(0) as u64,
                truncated_outputs: r.get::<_, i64>(6)?.max(0) as u64,
                blocked_l0: r.get::<_, i64>(7)?.max(0) as u64,
                capability_failures: r.get::<_, i64>(8)?.max(0) as u64,
                transient_failures: r.get::<_, i64>(9)?.max(0) as u64,
                uncached_prompt_tokens,
                cached_prompt_tokens,
                completion_tokens,
                token_breakdown: TokenUsageBreakdown {
                    uncached_prompt_tokens,
                    cached_prompt_tokens,
                    completion_tokens,
                    known_cache_split_rows,
                    unknown_cache_split_rows,
                },
            })
        })?;
        Ok(row)
    }
}

/// Accumulate delivery cost, token breakdowns, and verification outcomes for `logical_task_id`
/// from already-loaded dispatch rows.
pub fn accumulate_logical_task_cost(
    logical_task_id: &str,
    rows: &[StoredDispatchRow],
) -> LogicalTaskDeliveryCost {
    let mut summary = LogicalTaskDeliveryCost {
        logical_task_id: logical_task_id.to_string(),
        ..LogicalTaskDeliveryCost::default()
    };
    for row in rows {
        summary.total_attempts = summary.total_attempts.saturating_add(1);
        summary.timings.add(&row.timings);
        summary.total_tokens = summary
            .total_tokens
            .saturating_add(row.total_tokens.unwrap_or(0));
        if let (Some(prompt), Some(cached)) = (row.prompt_tokens, row.cached_prompt_tokens) {
            let uncached = prompt.saturating_sub(cached);
            let bd = &mut summary.token_breakdown;
            bd.uncached_prompt_tokens = Some(
                bd.uncached_prompt_tokens
                    .unwrap_or(0)
                    .saturating_add(uncached),
            );
            bd.cached_prompt_tokens =
                Some(bd.cached_prompt_tokens.unwrap_or(0).saturating_add(cached));
            bd.known_cache_split_rows = bd.known_cache_split_rows.saturating_add(1);
        } else {
            summary.token_breakdown.unknown_cache_split_rows = summary
                .token_breakdown
                .unknown_cache_split_rows
                .saturating_add(1);
            if let Some(cached) = row.cached_prompt_tokens {
                let bd = &mut summary.token_breakdown;
                bd.cached_prompt_tokens =
                    Some(bd.cached_prompt_tokens.unwrap_or(0).saturating_add(cached));
            }
        }
        if let Some(completion) = row.completion_tokens {
            let bd = &mut summary.token_breakdown;
            bd.completion_tokens =
                Some(bd.completion_tokens.unwrap_or(0).saturating_add(completion));
        }

        let outcome = row.verification_outcome.as_str();
        let outcome_is_verify_failure = matches!(
            outcome,
            "verify_failed" | "reward_tamper" | "rollback_failed"
        );
        match outcome {
            "verified_ok" => {
                summary.verified_ok_attempts = summary.verified_ok_attempts.saturating_add(1);
                summary.delivered_successfully = true;
            }
            "reward_tamper" => {
                summary.reward_tamper_attempts = summary.reward_tamper_attempts.saturating_add(1);
                summary.verify_failures = summary.verify_failures.saturating_add(1);
            }
            "verify_failed" | "rollback_failed" => {
                summary.verify_failures = summary.verify_failures.saturating_add(1);
            }
            _ => {}
        }
        if row.failure_reason.as_deref() == Some("verify_failed") && !outcome_is_verify_failure {
            summary.verify_failures = summary.verify_failures.saturating_add(1);
        }
        if row.status == "cancelled" {
            summary.cancelled_attempts = summary.cancelled_attempts.saturating_add(1);
        }
        if row.status == "completed" && !row.empty_output {
            summary.completed_attempts = summary.completed_attempts.saturating_add(1);
            if outcome == "unverified" {
                summary.delivered_successfully = true;
            }
        }
        if row.empty_output || row.status == "empty_output" {
            summary.empty_receipts = summary.empty_receipts.saturating_add(1);
        }
        if row.failure_reason.as_deref() == Some("l0_rejected") || row.status == "blocked_l0" {
            summary.l0_rejections = summary.l0_rejections.saturating_add(1);
        }
        match row.failure_class.as_deref() {
            Some("capability") => {
                summary.capability_failures = summary.capability_failures.saturating_add(1);
            }
            Some("transient") => {
                summary.transient_failures = summary.transient_failures.saturating_add(1);
            }
            _ => {}
        }
        if row.cost_known
            && let (Some(unit), Some(amount)) = (row.cost_unit.as_ref(), row.cost_amount)
        {
            *summary.known_cost_by_unit.entry(unit.clone()).or_insert(0) = summary
                .known_cost_by_unit
                .get(unit)
                .copied()
                .unwrap_or(0)
                .saturating_add(amount);
        } else if row.status != "blocked_l0" {
            summary.unknown_cost_attempts = summary.unknown_cost_attempts.saturating_add(1);
        }
    }
    summary
}

fn map_extended_dispatch_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredDispatchRow> {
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

fn map_legacy_dispatch_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredDispatchRow> {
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
