//! SQLite WAL dispatch and slot-health ledger for `axon-pool`.
//!
//! Never persists prompts, completion texts, API keys, or authorization headers.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use crate::PoolError;

/// Start record inserted before executing a backend request.
#[derive(Debug, Clone)]
pub struct DispatchStart<'a> {
    pub request_id: &'a str,
    pub backend_kind: &'a str,
    pub slot_id: &'a str,
    pub family: &'a str,
    pub model: &'a str,
    pub cost_tier: &'a str,
    pub created_at_ms: u64,
}

/// Terminal update written after a backend request finishes.
#[derive(Debug, Clone)]
pub struct DispatchFinish<'a> {
    pub request_id: &'a str,
    pub status: &'a str,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cost_known: bool,
    pub cost_unit: Option<&'a str>,
    pub cost_amount: Option<u64>,
    pub latency_ms: u64,
    pub error_code: Option<&'a str>,
    pub finished_at_ms: u64,
}

/// Persisted cooldown and consecutive-failure state for one slot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotHealth {
    pub slot_id: String,
    pub consecutive_failures: u32,
    pub cooldown_until_ms: u64,
    pub last_error_code: Option<String>,
    pub last_ok_at_ms: Option<u64>,
    pub last_failed_at_ms: Option<u64>,
}

/// Sanitized dispatch row returned by queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchLogEntry {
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
}

/// Aggregate ledger counts surfaced in `axon pool status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerSummary {
    pub total_dispatches: u64,
    pub completed: u64,
    pub failed: u64,
    pub running: u64,
    pub total_tokens: u64,
}

/// SQLite WAL-backed dispatch and health store.
#[derive(Debug)]
pub struct PoolLedger {
    conn: Connection,
}

impl PoolLedger {
    pub fn open(path: &Path) -> Result<Self, PoolError> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS dispatch_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL UNIQUE,
                backend_kind TEXT NOT NULL,
                slot_id TEXT NOT NULL,
                family TEXT NOT NULL,
                model TEXT NOT NULL,
                cost_tier TEXT NOT NULL,
                status TEXT NOT NULL,
                prompt_tokens INTEGER,
                completion_tokens INTEGER,
                total_tokens INTEGER,
                cost_known INTEGER NOT NULL DEFAULT 0,
                cost_unit TEXT,
                cost_amount INTEGER,
                latency_ms INTEGER NOT NULL DEFAULT 0,
                error_code TEXT,
                created_at_ms INTEGER NOT NULL,
                finished_at_ms INTEGER
            );
            CREATE TABLE IF NOT EXISTS slot_health (
                slot_id TEXT PRIMARY KEY,
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                last_error_code TEXT,
                last_ok_at_ms INTEGER,
                last_failed_at_ms INTEGER
            );",
        )?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self, PoolError> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS dispatch_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL UNIQUE,
                backend_kind TEXT NOT NULL,
                slot_id TEXT NOT NULL,
                family TEXT NOT NULL,
                model TEXT NOT NULL,
                cost_tier TEXT NOT NULL,
                status TEXT NOT NULL,
                prompt_tokens INTEGER,
                completion_tokens INTEGER,
                total_tokens INTEGER,
                cost_known INTEGER NOT NULL DEFAULT 0,
                cost_unit TEXT,
                cost_amount INTEGER,
                latency_ms INTEGER NOT NULL DEFAULT 0,
                error_code TEXT,
                created_at_ms INTEGER NOT NULL,
                finished_at_ms INTEGER
            );
            CREATE TABLE IF NOT EXISTS slot_health (
                slot_id TEXT PRIMARY KEY,
                consecutive_failures INTEGER NOT NULL DEFAULT 0,
                cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
                last_error_code TEXT,
                last_ok_at_ms INTEGER,
                last_failed_at_ms INTEGER
            );",
        )?;
        Ok(Self { conn })
    }

    pub fn record_start(&self, entry: &DispatchStart<'_>) -> Result<(), PoolError> {
        self.conn.execute(
            "INSERT INTO dispatch_log (
                request_id, backend_kind, slot_id, family, model, cost_tier, status, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'running', ?7)",
            params![
                entry.request_id,
                entry.backend_kind,
                entry.slot_id,
                entry.family,
                entry.model,
                entry.cost_tier,
                entry.created_at_ms as i64,
            ],
        )?;
        Ok(())
    }

    pub fn record_finish(&self, entry: &DispatchFinish<'_>) -> Result<(), PoolError> {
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
                finished_at_ms = ?11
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
            ],
        )?;
        Ok(())
    }

    pub fn record_slot_ok(&self, slot_id: &str, now_ms: u64) -> Result<(), PoolError> {
        self.conn.execute(
            "INSERT INTO slot_health (slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_ok_at_ms)
             VALUES (?1, 0, 0, NULL, ?2)
             ON CONFLICT(slot_id) DO UPDATE SET
                consecutive_failures = 0,
                cooldown_until_ms = 0,
                last_error_code = NULL,
                last_ok_at_ms = excluded.last_ok_at_ms",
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
    ) -> Result<u32, PoolError> {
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

    pub fn load_slot_health(&self) -> Result<BTreeMap<String, SlotHealth>, PoolError> {
        let mut stmt = self.conn.prepare(
            "SELECT slot_id, consecutive_failures, cooldown_until_ms, last_error_code, last_ok_at_ms, last_failed_at_ms
             FROM slot_health",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SlotHealth {
                slot_id: row.get(0)?,
                consecutive_failures: row.get(1)?,
                cooldown_until_ms: row.get::<_, i64>(2)?.max(0) as u64,
                last_error_code: row.get(3)?,
                last_ok_at_ms: row.get::<_, Option<i64>>(4)?.map(|v| v.max(0) as u64),
                last_failed_at_ms: row.get::<_, Option<i64>>(5)?.map(|v| v.max(0) as u64),
            })
        })?;
        let mut map = BTreeMap::new();
        for row in rows {
            let item = row?;
            map.insert(item.slot_id.clone(), item);
        }
        Ok(map)
    }

    pub fn recent_dispatches(&self, limit: usize) -> Result<Vec<DispatchLogEntry>, PoolError> {
        let mut stmt = self.conn.prepare(
            "SELECT request_id, backend_kind, slot_id, family, model, cost_tier, status,
                    prompt_tokens, completion_tokens, total_tokens, cost_known, cost_unit,
                    cost_amount, latency_ms, error_code, created_at_ms, finished_at_ms
             FROM dispatch_log
             ORDER BY id DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.max(1) as i64], |row| {
            Ok(DispatchLogEntry {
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
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn summary_counts(&self) -> Result<LedgerSummary, PoolError> {
        let row = self.conn.query_row(
            "SELECT
                COUNT(*),
                COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN status IN ('failed','timeout','cancelled') THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(COALESCE(total_tokens, 0)), 0)
             FROM dispatch_log",
            [],
            |r| {
                Ok(LedgerSummary {
                    total_dispatches: r.get::<_, i64>(0)?.max(0) as u64,
                    completed: r.get::<_, i64>(1)?.max(0) as u64,
                    failed: r.get::<_, i64>(2)?.max(0) as u64,
                    running: r.get::<_, i64>(3)?.max(0) as u64,
                    total_tokens: r.get::<_, i64>(4)?.max(0) as u64,
                })
            },
        )?;
        Ok(row)
    }
}
