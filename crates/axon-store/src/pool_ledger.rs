//! Unified pool dispatch ledger and slot-health persistence inside `SqliteStore`.
//!
//! Strictly additive over `v0.1.0`–`v0.2.0-rc.1` databases and compatible with legacy 18-column
//! standalone `pool.db` tables. Never persists prompts, completions, API keys, or auth headers.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::negative_results::{MAX_NEGATIVE_SUMMARY_BYTES, sanitize_and_truncate_summary};
use crate::schema::{configure_wal, init_schema, table_exists};
use crate::store::SqliteStore;

mod queries;
mod slot_health;

pub use queries::accumulate_logical_task_cost;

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

    fn ensure_dispatch_status_completed(&self, request_id: &str) -> Result<bool, StoreError> {
        let current_status: Option<String> = self
            .conn
            .query_row(
                "SELECT status FROM dispatch_log WHERE request_id = ?1 LIMIT 1",
                params![request_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(status) = current_status else {
            return Ok(false);
        };
        if status != "completed" {
            return Err(StoreError::InvalidStateTransition {
                request_id: request_id.to_string(),
                from_status: status,
                attempted_outcome: VerificationOutcome::VerifiedOk.as_str().to_string(),
            });
        }
        Ok(true)
    }

    fn ensure_dispatch_not_verified_ok(
        &self,
        request_id: &str,
        attempted_status: &str,
    ) -> Result<(), StoreError> {
        let current_outcome: Option<String> = self
            .conn
            .query_row(
                "SELECT verification_outcome FROM dispatch_log WHERE request_id = ?1 LIMIT 1",
                params![request_id],
                |r| r.get(0),
            )
            .optional()?;
        if current_outcome.as_deref() == Some(VerificationOutcome::VerifiedOk.as_str()) {
            return Err(StoreError::InvalidStateTransition {
                request_id: request_id.to_string(),
                from_status: VerificationOutcome::VerifiedOk.as_str().to_string(),
                attempted_outcome: attempted_status.to_string(),
            });
        }
        Ok(())
    }

    /// Record post-execution verification outcome without mutating dispatch status, cost,
    /// latency, timestamps, or token usage columns.
    ///
    /// Enforces an anti-split-brain state-machine guard: refuses to write `verified_ok` onto any
    /// `dispatch_log` row whose `status` is not `'completed'` (e.g. `timeout`, `failed`,
    /// `cancelled`, `running`), preventing contradictory terminal rows.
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
        let require_completed = update.outcome == VerificationOutcome::VerifiedOk;
        if require_completed && !self.ensure_dispatch_status_completed(request_id)? {
            return Ok(false);
        }
        let sanitized_sig = update
            .failure_signature
            .map(|sig| sanitize_and_truncate_summary(sig, MAX_NEGATIVE_SUMMARY_BYTES));
        let where_clause = if require_completed {
            "WHERE request_id = ?1 AND status = 'completed'"
        } else {
            "WHERE request_id = ?1"
        };
        let sql = format!(
            "UPDATE dispatch_log SET
                verification_outcome = ?2,
                failure_signature = ?3,
                tests_run = COALESCE(?4, tests_run),
                baseline_tests_run = COALESCE(?5, baseline_tests_run),
                verify_ms = COALESCE(?6, verify_ms)
             {where_clause}"
        );
        let changed = self.conn.execute(
            &sql,
            params![
                request_id,
                update.outcome.as_str(),
                sanitized_sig,
                update.tests_run.map(i64::from),
                update.baseline_tests_run.map(i64::from),
                update.verify_ms.map(|v| v as i64),
            ],
        )?;
        if changed == 0 && require_completed {
            let _ = self.ensure_dispatch_status_completed(request_id)?;
        }
        Ok(changed > 0)
    }

    pub fn record_dispatch_finish(
        &self,
        entry: &StoredDispatchFinish<'_>,
    ) -> Result<(), StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let guard_verified_ok = entry.status != "completed"
            && crate::schema::table_has_column(&self.conn, "dispatch_log", "verification_outcome")?;
        if guard_verified_ok {
            self.ensure_dispatch_not_verified_ok(entry.request_id, entry.status)?;
        }
        let where_clause = if guard_verified_ok {
            "WHERE request_id = ?1 AND verification_outcome != 'verified_ok'"
        } else {
            "WHERE request_id = ?1"
        };
        let sql = format!(
            "UPDATE dispatch_log SET
                status = ?2, prompt_tokens = ?3, completion_tokens = ?4, total_tokens = ?5,
                cost_known = ?6, cost_unit = ?7, cost_amount = ?8, latency_ms = ?9,
                error_code = ?10, finished_at_ms = ?11, empty_output = ?12,
                failure_class = ?13, failure_reason = ?14,
                queue_wait_ms = ?15, worktree_ms = ?16, llm_wait_ms = ?17,
                verify_ms = ?18, teardown_ms = ?19,
                redaction_hits = COALESCE(?20, redaction_hits),
                redaction_categories = COALESCE(?21, redaction_categories),
                routing_reason = COALESCE(?22, routing_reason),
                routing_snapshot_sha256 = COALESCE(?23, routing_snapshot_sha256),
                cached_prompt_tokens = ?24, finish_reason = ?25
             {where_clause}"
        );
        let changed = self.conn.execute(
            &sql,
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
        if changed == 0 && guard_verified_ok {
            self.ensure_dispatch_not_verified_ok(entry.request_id, entry.status)?;
        }
        Ok(())
    }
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
