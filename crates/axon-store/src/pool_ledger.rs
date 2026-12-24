//! Unified pool dispatch ledger and slot-health persistence inside `SqliteStore`.
//!
//! Strictly additive over `v0.1.0`–`v0.2.0-rc.1` databases and compatible with legacy 18-column
//! standalone `pool.db` tables. Never persists prompts, completions, API keys, or auth headers.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::negative_results::{MAX_NEGATIVE_SUMMARY_BYTES, sanitize_and_truncate_summary};
use crate::schema::{configure_wal, init_schema, table_exists, table_has_column};
use crate::store::SqliteStore;

/// `(scoped_by_slot, global_by_slot)` terminal observation maps keyed by `slot_id`.
pub type ScopedSlotObservations = (
    BTreeMap<String, Vec<StoredSlotObservation>>,
    BTreeMap<String, Vec<StoredSlotObservation>>,
);

/// Post-execution verification outcome recorded on `dispatch_log` without mutating cost/status.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationOutcome {
    #[default]
    Unverified,
    VerifiedOk,
    VerifyFailed,
    RewardTamper,
    RollbackFailed,
}

impl VerificationOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unverified => "unverified",
            Self::VerifiedOk => "verified_ok",
            Self::VerifyFailed => "verify_failed",
            Self::RewardTamper => "reward_tamper",
            Self::RollbackFailed => "rollback_failed",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "unverified" => Some(Self::Unverified),
            "verified_ok" => Some(Self::VerifiedOk),
            "verify_failed" => Some(Self::VerifyFailed),
            "reward_tamper" => Some(Self::RewardTamper),
            "rollback_failed" => Some(Self::RollbackFailed),
            _ => None,
        }
    }
}

/// Verification-stage update persisted onto an existing `dispatch_log` row.
#[derive(Debug, Clone)]
pub struct StoredDispatchVerification<'a> {
    pub outcome: VerificationOutcome,
    pub failure_signature: Option<&'a str>,
    pub tests_run: Option<u32>,
    pub baseline_tests_run: Option<u32>,
    pub verify_ms: Option<u64>,
}

fn default_unverified() -> String {
    VerificationOutcome::Unverified.as_str().to_string()
}

/// Failure classification separating model/candidate capability issues from transient infra issues.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchFailureClass {
    Capability,
    Transient,
}

impl DispatchFailureClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Capability => "capability",
            Self::Transient => "transient",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "capability" => Some(Self::Capability),
            "transient" => Some(Self::Transient),
            _ => None,
        }
    }
}

/// Measured per-stage durations in milliseconds for one dispatch attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StageTimings {
    pub queue_wait_ms: u64,
    pub worktree_ms: u64,
    pub llm_wait_ms: u64,
    pub verify_ms: u64,
    pub teardown_ms: u64,
}

impl StageTimings {
    pub fn add(&mut self, other: &Self) {
        self.queue_wait_ms = self.queue_wait_ms.saturating_add(other.queue_wait_ms);
        self.worktree_ms = self.worktree_ms.saturating_add(other.worktree_ms);
        self.llm_wait_ms = self.llm_wait_ms.saturating_add(other.llm_wait_ms);
        self.verify_ms = self.verify_ms.saturating_add(other.verify_ms);
        self.teardown_ms = self.teardown_ms.saturating_add(other.teardown_ms);
    }
}

/// Start record inserted before executing a pool backend request.
#[derive(Debug, Clone)]
pub struct StoredDispatchStart<'a> {
    pub request_id: &'a str,
    pub backend_kind: &'a str,
    pub slot_id: &'a str,
    pub family: &'a str,
    pub model: &'a str,
    pub cost_tier: &'a str,
    pub created_at_ms: u64,
    pub run_id: Option<&'a str>,
    pub logical_task_id: Option<&'a str>,
    pub task_id: Option<&'a str>,
    pub attempt_id: Option<&'a str>,
    pub reservation_id: Option<&'a str>,
    pub prefix_hash: Option<&'a str>,
    pub prefix_bytes: u64,
    pub redaction_hits: u32,
    pub redaction_categories: Option<&'a str>,
    pub routing_reason: Option<&'a str>,
    pub routing_snapshot_sha256: Option<&'a str>,
    pub task_profile_key: Option<&'a str>,
}

/// Terminal update written after a pool backend request finishes (or is blocked at L0).
#[derive(Debug, Clone)]
pub struct StoredDispatchFinish<'a> {
    pub request_id: &'a str,
    pub status: &'a str,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cached_prompt_tokens: Option<u64>,
    pub finish_reason: Option<&'a str>,
    pub cost_known: bool,
    pub cost_unit: Option<&'a str>,
    pub cost_amount: Option<u64>,
    pub latency_ms: u64,
    pub error_code: Option<&'a str>,
    pub finished_at_ms: u64,
    pub empty_output: bool,
    pub failure_class: Option<&'a str>,
    pub failure_reason: Option<&'a str>,
    pub timings: StageTimings,
    pub redaction_hits: Option<u32>,
    pub redaction_categories: Option<&'a str>,
    pub routing_reason: Option<&'a str>,
    pub routing_snapshot_sha256: Option<&'a str>,
}

/// Persisted cooldown and consecutive-failure state for one compute-pool slot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSlotHealth {
    pub slot_id: String,
    pub consecutive_failures: u32,
    pub cooldown_until_ms: u64,
    pub last_error_code: Option<String>,
    pub last_ok_at_ms: Option<u64>,
    pub last_failed_at_ms: Option<u64>,
    #[serde(default)]
    pub cooldown_reason: Option<String>,
    #[serde(default)]
    pub hard_failure_streak: u32,
    #[serde(default)]
    pub aimd_concurrency_cap: Option<usize>,
    #[serde(default)]
    pub last_remaining_pct: Option<u8>,
    #[serde(default)]
    pub last_latency_ewma_ms: Option<u64>,
}

/// Sanitized dispatch row returned by unified store queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredDispatchRow {
    pub request_id: String,
    pub backend_kind: String,
    pub slot_id: String,
    pub family: String,
    pub model: String,
    pub cost_tier: String,
    pub status: String,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cost_known: bool,
    pub cost_unit: Option<String>,
    pub cost_amount: Option<u64>,
    pub latency_ms: u64,
    pub error_code: Option<String>,
    pub created_at_ms: u64,
    pub finished_at_ms: Option<u64>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub logical_task_id: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub reservation_id: Option<String>,
    #[serde(default)]
    pub empty_output: bool,
    #[serde(default)]
    pub failure_class: Option<String>,
    #[serde(default)]
    pub failure_reason: Option<String>,
    #[serde(default)]
    pub timings: StageTimings,
    #[serde(default)]
    pub prefix_hash: Option<String>,
    #[serde(default)]
    pub prefix_bytes: u64,
    #[serde(default)]
    pub redaction_hits: u32,
    #[serde(default)]
    pub redaction_categories: Option<String>,
    #[serde(default)]
    pub routing_reason: Option<String>,
    #[serde(default)]
    pub routing_snapshot_sha256: Option<String>,
    #[serde(default)]
    pub cached_prompt_tokens: Option<u64>,
    #[serde(default)]
    pub finish_reason: Option<String>,
    #[serde(default = "default_unverified")]
    pub verification_outcome: String,
    #[serde(default)]
    pub failure_signature: Option<String>,
    #[serde(default)]
    pub tests_run: Option<u32>,
    #[serde(default)]
    pub baseline_tests_run: Option<u32>,
    #[serde(default)]
    pub task_profile_key: Option<String>,
}

/// Compact observation row fed into `axon-router` online slot profiling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredSlotObservation {
    pub slot_id: String,
    pub status: String,
    pub empty_output: bool,
    pub cost_known: bool,
    pub latency_ms: u64,
    pub error_code: Option<String>,
    #[serde(default)]
    pub failure_class: Option<String>,
    #[serde(default)]
    pub failure_reason: Option<String>,
    pub created_at_ms: u64,
    #[serde(default = "default_unverified")]
    pub verification_outcome: String,
    #[serde(default)]
    pub failure_signature: Option<String>,
    #[serde(default)]
    pub task_profile_key: Option<String>,
}

/// Three-segment token usage breakdown keeping unknown cache splits explicit (never coerced to 0).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageBreakdown {
    pub uncached_prompt_tokens: Option<u64>,
    pub cached_prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub known_cache_split_rows: u64,
    pub unknown_cache_split_rows: u64,
}

/// Aggregated cost and retry roll-up for one `logical_task_id` ("cost per successful delivery").
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogicalTaskDeliveryCost {
    pub logical_task_id: String,
    pub total_attempts: u64,
    pub completed_attempts: u64,
    pub capability_failures: u64,
    pub transient_failures: u64,
    pub empty_receipts: u64,
    pub l0_rejections: u64,
    pub verify_failures: u64,
    #[serde(default)]
    pub verified_ok_attempts: u64,
    #[serde(default)]
    pub reward_tamper_attempts: u64,
    #[serde(default)]
    pub cancelled_attempts: u64,
    pub known_cost_by_unit: BTreeMap<String, u64>,
    pub unknown_cost_attempts: u64,
    pub timings: StageTimings,
    pub total_tokens: u64,
    #[serde(default)]
    pub token_breakdown: TokenUsageBreakdown,
    pub delivered_successfully: bool,
}

/// Aggregate pool ledger counts surfaced in `axon pool status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredLedgerSummary {
    pub total_dispatches: u64,
    pub completed: u64,
    pub failed: u64,
    pub running: u64,
    pub total_tokens: u64,
    #[serde(default)]
    pub empty_outputs: u64,
    #[serde(default)]
    pub truncated_outputs: u64,
    #[serde(default)]
    pub blocked_l0: u64,
    #[serde(default)]
    pub capability_failures: u64,
    #[serde(default)]
    pub transient_failures: u64,
    #[serde(default)]
    pub uncached_prompt_tokens: Option<u64>,
    #[serde(default)]
    pub cached_prompt_tokens: Option<u64>,
    #[serde(default)]
    pub completion_tokens: Option<u64>,
    #[serde(default)]
    pub token_breakdown: TokenUsageBreakdown,
}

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
    /// Open an isolated in-memory unified SQLite store with the full additive schema.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        configure_wal(&conn)?;
        init_schema(&conn)?;
        Ok(Self {
            conn,
            read_only: false,
        })
    }

    /// Return true when both `dispatch_log` and `slot_health` tables exist (safe read-only).
    pub fn has_pool_tables(&self) -> Result<bool, StoreError> {
        Ok(table_exists(&self.conn, "dispatch_log")? && table_exists(&self.conn, "slot_health")?)
    }

    /// Check whether a `runs` row exists for `run_id` (safe read-only).
    pub fn has_run(&self, run_id: &str) -> Result<bool, StoreError> {
        if !table_exists(&self.conn, "runs")? {
            return Ok(false);
        }
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM runs WHERE run_id = ?1 LIMIT 1",
                params![run_id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    pub fn record_dispatch_start(&self, entry: &StoredDispatchStart<'_>) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        self.conn.execute(
            "INSERT INTO dispatch_log (
                request_id, backend_kind, slot_id, family, model, cost_tier, status, created_at_ms,
                run_id, logical_task_id, task_id, attempt_id, reservation_id,
                prefix_hash, prefix_bytes, redaction_hits, redaction_categories,
                routing_reason, routing_snapshot_sha256, task_profile_key
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, 'running', ?7,
                ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16,
                ?17, ?18, ?19
             )",
            params![
                entry.request_id,
                entry.backend_kind,
                entry.slot_id,
                entry.family,
                entry.model,
                entry.cost_tier,
                entry.created_at_ms as i64,
                entry.run_id,
                entry.logical_task_id,
                entry.task_id,
                entry.attempt_id,
                entry.reservation_id,
                entry.prefix_hash,
                entry.prefix_bytes as i64,
                i64::from(entry.redaction_hits),
                entry.redaction_categories,
                entry.routing_reason,
                entry.routing_snapshot_sha256,
                entry.task_profile_key,
            ],
        )?;
        Ok(())
    }

    /// Return true when a `dispatch_log` row exists for `request_id` (safe read-only).
    pub fn has_dispatch_request(&self, request_id: &str) -> Result<bool, StoreError> {
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(false);
        }
        let found: Option<i64> = self
            .conn
            .query_row(
                "SELECT 1 FROM dispatch_log WHERE request_id = ?1 LIMIT 1",
                params![request_id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Record post-execution verification outcome without mutating dispatch status, cost,
    /// latency, timestamps, or token usage columns.
    pub fn record_dispatch_verification(
        &self,
        request_id: &str,
        update: &StoredDispatchVerification<'_>,
    ) -> Result<bool, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        if !table_exists(&self.conn, "dispatch_log")? {
            return Ok(false);
        }
        let sanitized_sig = update
            .failure_signature
            .map(|sig| sanitize_and_truncate_summary(sig, MAX_NEGATIVE_SUMMARY_BYTES));
        let changed = self.conn.execute(
            "UPDATE dispatch_log SET
                verification_outcome = ?2,
                failure_signature = ?3,
                tests_run = COALESCE(?4, tests_run),
                baseline_tests_run = COALESCE(?5, baseline_tests_run),
                verify_ms = COALESCE(?6, verify_ms)
             WHERE request_id = ?1",
            params![
                request_id,
                update.outcome.as_str(),
                sanitized_sig,
                update.tests_run.map(i64::from),
                update.baseline_tests_run.map(i64::from),
                update.verify_ms.map(|v| v as i64),
            ],
        )?;
        Ok(changed > 0)
    }

    pub fn record_dispatch_finish(
        &self,
        entry: &StoredDispatchFinish<'_>,
    ) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        self.conn.execute(
            "UPDATE dispatch_log SET
                status = ?2,
                prompt_tokens = ?3,
                completion_tokens = ?4,
                total_tokens = ?5,
                cost_known = ?6,
                cost_unit = ?7,
                cost_amount = ?8,
                latency_ms = ?9,
                error_code = ?10,
                finished_at_ms = ?11,
                empty_output = ?12,
                failure_class = ?13,
                failure_reason = ?14,
                queue_wait_ms = ?15,
                worktree_ms = ?16,
                llm_wait_ms = ?17,
                verify_ms = ?18,
                teardown_ms = ?19,
                redaction_hits = COALESCE(?20, redaction_hits),
                redaction_categories = COALESCE(?21, redaction_categories),
                routing_reason = COALESCE(?22, routing_reason),
                routing_snapshot_sha256 = COALESCE(?23, routing_snapshot_sha256),
                cached_prompt_tokens = ?24,
                finish_reason = ?25
             WHERE request_id = ?1",
            params![
                entry.request_id,
                entry.status,
                entry.prompt_tokens.map(|v| v as i64),
                entry.completion_tokens.map(|v| v as i64),
                entry.total_tokens.map(|v| v as i64),
                if entry.cost_known { 1i64 } else { 0i64 },
                entry.cost_unit,
                entry.cost_amount.map(|v| v as i64),
                entry.latency_ms as i64,
                entry.error_code,
                entry.finished_at_ms as i64,
                if entry.empty_output { 1i64 } else { 0i64 },
                entry.failure_class,
                entry.failure_reason,
                entry.timings.queue_wait_ms as i64,
                entry.timings.worktree_ms as i64,
                entry.timings.llm_wait_ms as i64,
                entry.timings.verify_ms as i64,
                entry.timings.teardown_ms as i64,
                entry.redaction_hits.map(i64::from),
                entry.redaction_categories,
                entry.routing_reason,
                entry.routing_snapshot_sha256,
                entry.cached_prompt_tokens.map(|v| v as i64),
                entry.finish_reason,
            ],
        )?;
        Ok(())
    }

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

pub(crate) fn read_only_err() -> StoreError {
    StoreError::Sqlite(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
        Some("store opened read-only".into()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::table_has_column;
    use tempfile::tempdir;

    #[test]
    fn legacy_slot_health_migration_adds_all_five_columns_and_reads_legacy_ro() {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("legacy_pool.db");

        // Create a legacy 6-column slot_health table without the 5 new columns.
        {
            let conn = Connection::open(&db_path).expect("open raw sqlite");
            conn.execute_batch(
                "CREATE TABLE slot_health (
                    slot_id TEXT PRIMARY KEY,
                    consecutive_failures INTEGER NOT NULL DEFAULT 0,
                    cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                    last_error_code TEXT,
                    last_ok_at_ms INTEGER,
                    last_failed_at_ms INTEGER
                );
                INSERT INTO slot_health (slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_ok_at_ms, last_failed_at_ms)
                VALUES ('legacy-slot', 1, 5000, 'timeout', 1000, 2000);",
            )
            .expect("seed legacy table");
        }

        // Read-only open on unmigrated legacy DB must succeed and default the 5 columns.
        {
            let ro = SqliteStore::open_read_only(&db_path).expect("open read-only legacy");
            let loaded = ro.load_slot_health().expect("load legacy slot_health");
            let slot = loaded.get("legacy-slot").expect("legacy-slot row");
            assert_eq!(slot.consecutive_failures, 1);
            assert_eq!(slot.cooldown_until_ms, 5000);
            assert_eq!(slot.cooldown_reason, None);
            assert_eq!(slot.hard_failure_streak, 0);
            assert_eq!(slot.aimd_concurrency_cap, None);
            assert_eq!(slot.last_remaining_pct, None);
            assert_eq!(slot.last_latency_ewma_ms, None);
        }

        // Read-write open triggers migrate_schema and adds all 5 columns idempotently.
        let rw = SqliteStore::open(&db_path).expect("open rw and migrate");
        for col in [
            "cooldown_reason",
            "hard_failure_streak",
            "aimd_concurrency_cap",
            "last_remaining_pct",
            "last_latency_ewma_ms",
        ] {
            assert!(
                table_has_column(&rw.conn, "slot_health", col).expect("check col"),
                "expected column {col} after migration"
            );
        }
        let migrated = rw.load_slot_health().expect("load migrated slot_health");
        let slot = migrated.get("legacy-slot").expect("migrated legacy-slot");
        assert_eq!(slot.consecutive_failures, 1);
        assert_eq!(slot.cooldown_until_ms, 5000);
        assert_eq!(slot.hard_failure_streak, 0);
    }

    #[test]
    fn hard_failure_two_strike_cooldown_applies_on_second_strike_and_keeps_longer() {
        let store = SqliteStore::open_in_memory().expect("open in memory");

        let (streak1, cd1) = store
            .record_slot_hard_failure("slot-a", "exit_1", 10_000)
            .expect("strike 1");
        assert_eq!((streak1, cd1), (1, 0));
        let row1 = store
            .load_slot_health()
            .expect("load 1")
            .remove("slot-a")
            .expect("slot-a");
        assert_eq!(row1.consecutive_failures, 1);
        assert_eq!(row1.hard_failure_streak, 1);
        assert_eq!(row1.cooldown_until_ms, 0);
        assert_eq!(row1.cooldown_reason, None);

        let (streak2, cd2) = store
            .record_slot_hard_failure("slot-a", "exit_1", 20_000)
            .expect("strike 2");
        assert_eq!((streak2, cd2), (2, 920_000));
        let row2 = store
            .load_slot_health()
            .expect("load 2")
            .remove("slot-a")
            .expect("slot-a");
        assert_eq!(row2.consecutive_failures, 2);
        assert_eq!(row2.hard_failure_streak, 2);
        assert_eq!(row2.cooldown_until_ms, 920_000);
        assert_eq!(row2.cooldown_reason.as_deref(), Some("short_hard_failure"));

        // An existing longer cooldown (24h) is preserved on subsequent hard failure.
        let long_until = 86_420_000;
        store
            .record_slot_long_cooldown("slot-a", "risk_control_24h", "http_403", long_until, 25_000)
            .expect("long cooldown");
        let (streak3, cd3) = store
            .record_slot_hard_failure("slot-a", "exit_1", 30_000)
            .expect("strike 3");
        assert_eq!((streak3, cd3), (3, long_until));
        let row3 = store
            .load_slot_health()
            .expect("load 3")
            .remove("slot-a")
            .expect("slot-a");
        assert_eq!(row3.cooldown_until_ms, long_until);
        assert_eq!(row3.cooldown_reason.as_deref(), Some("risk_control_24h"));
    }

    #[test]
    fn long_cooldown_persists_across_reopen_and_ok_preserves_aimd_state() {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("v41_slot_health.db");

        {
            let store = SqliteStore::open(&db_path).expect("open rw");
            store
                .record_slot_aimd_state("slot-b", 4, Some(72), Some(1_250), 1_000)
                .expect("aimd initial");
            // Updating cap with None remaining/ewma preserves prior telemetry values.
            store
                .record_slot_aimd_state("slot-b", 3, None, None, 2_000)
                .expect("aimd update cap");
            store
                .record_slot_hard_failure("slot-b", "crash", 3_000)
                .expect("hard failure 1");
            store
                .record_slot_long_cooldown(
                    "slot-b",
                    "risk_control_24h",
                    "account_blocked",
                    86_405_000,
                    5_000,
                )
                .expect("long cooldown");
        }

        // Reopen from disk and verify persistence.
        let reopened = SqliteStore::open(&db_path).expect("reopen rw");
        let before_ok = reopened
            .load_slot_health()
            .expect("load reopened")
            .remove("slot-b")
            .expect("slot-b");
        assert_eq!(before_ok.cooldown_until_ms, 86_405_000);
        assert_eq!(
            before_ok.cooldown_reason.as_deref(),
            Some("risk_control_24h")
        );
        assert_eq!(before_ok.consecutive_failures, 2);
        assert_eq!(before_ok.hard_failure_streak, 1);
        assert_eq!(
            before_ok.last_error_code.as_deref(),
            Some("account_blocked")
        );
        assert_eq!(before_ok.aimd_concurrency_cap, Some(3));
        assert_eq!(before_ok.last_remaining_pct, Some(72));
        assert_eq!(before_ok.last_latency_ewma_ms, Some(1_250));

        // record_slot_ok resets failures/streak/cooldown_reason while preserving AIMD fields.
        reopened
            .record_slot_ok("slot-b", 90_000_000)
            .expect("record ok");
        let after_ok = reopened
            .load_slot_health()
            .expect("load after ok")
            .remove("slot-b")
            .expect("slot-b");
        assert_eq!(after_ok.consecutive_failures, 0);
        assert_eq!(after_ok.cooldown_until_ms, 0);
        assert_eq!(after_ok.cooldown_reason, None);
        assert_eq!(after_ok.hard_failure_streak, 0);
        assert_eq!(after_ok.last_error_code, None);
        assert_eq!(after_ok.last_ok_at_ms, Some(90_000_000));
        assert_eq!(after_ok.aimd_concurrency_cap, Some(3));
        assert_eq!(after_ok.last_remaining_pct, Some(72));
        assert_eq!(after_ok.last_latency_ewma_ms, Some(1_250));
    }
}
