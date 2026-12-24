//! Atomic SQLite WAL store supporting idempotent command execution, crash hooks, and read-only replay.

use std::fmt;
use std::path::Path;
use std::thread;
use std::time::Duration;

use axon_core::{
    CheckpointData, Command, Effect, EventEnvelope, KernelState, SCHEMA_VERSION, replay_events,
    sha256_hex,
};
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::replay_projection::{
    BudgetLedgerRow, FullAttemptDbRow, FullBudgetDbRow, FullTaskDbRow, ReplaySnapshot,
    StoredEventRow, StoredIdempotencyRow, enum_label, event_kind_label, project_budget_ledger_row,
    to_i64, verify_replay_snapshot,
};
use crate::schema::{configure_read_only, configure_wal, init_schema, table_has_column};

const MAX_BUSY_RETRIES: u32 = 80;

/// Crash-injection point used strictly by process-termination tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashStage {
    BeforeCommit,
    AfterCommit,
}

/// Optional lifecycle hook around a SQLite commit boundary.
pub trait CrashHook {
    fn on_stage(&mut self, stage: CrashStage);
}

/// Default no-op hook used in normal production and CLI execution.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopHook;

impl CrashHook for NoopHook {
    fn on_stage(&mut self, _stage: CrashStage) {}
}

/// Result of submitting a command through [`SqliteStore::execute_command`].
#[derive(Debug, Clone)]
pub struct CommandOutcome {
    pub replayed_idempotently: bool,
    pub result_seq: u64,
    pub state: KernelState,
    pub events: Vec<EventEnvelope>,
    pub effects: Vec<Effect>,
}

/// Materialized budget account row read back from SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredBudgetRow {
    pub unit: String,
    pub is_real_currency: bool,
    pub initial: u64,
    pub available: u64,
    pub reserved: u64,
    pub settled: u64,
    pub unknown_pending_count: u64,
    pub unknown_held: u64,
}

/// Materialized task row read back from SQLite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredTaskRow {
    pub task_id: String,
    pub phase: String,
    pub execution_status: String,
    pub verification_status: String,
    pub merge_status: String,
    pub delivery_status: String,
    pub attempt_count: u32,
}

/// Per-table reconciliation verdicts produced by [`SqliteStore::replay_verify`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayTableChecks {
    pub runs_match: bool,
    pub events_match: bool,
    pub checkpoints_match: bool,
    pub budget_accounts_match: bool,
    pub budget_ledger_match: bool,
    pub tasks_match: bool,
    pub attempts_match: bool,
    pub idempotency_keys_match: bool,
}

/// Result of read-only replay verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayVerification {
    pub ok: bool,
    #[serde(rename = "run_id")]
    pub run_id: String,
    pub event_count: usize,
    pub checkpoint_seq: Option<u64>,
    pub tail_event_count: usize,
    pub final_seq: u64,
    pub states_match: bool,
    pub db_tables_match: bool,
    pub conservation_ok: bool,
    pub table_checks: ReplayTableChecks,
    pub mismatches: Vec<String>,
    pub state_sha256: String,
    pub tasks: Vec<StoredTaskRow>,
    pub budgets: Vec<StoredBudgetRow>,
}

/// Handle to a SQLite WAL database backing AXON runs.
pub struct SqliteStore {
    pub(crate) conn: Connection,
    pub(crate) read_only: bool,
}

impl fmt::Debug for SqliteStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqliteStore")
            .field("read_only", &self.read_only)
            .finish()
    }
}

impl SqliteStore {
    /// Open or create a read-write SQLite WAL store at `path`.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, StoreError> {
        if let Some(parent) = path.as_ref().parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        configure_wal(&conn)?;
        init_schema(&conn)?;
        Ok(Self {
            conn,
            read_only: false,
        })
    }

    /// Open an existing SQLite database in strict read-only mode (`query_only = ON`).
    pub fn open_read_only<P: AsRef<Path>>(path: P) -> Result<Self, StoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)?;
        configure_read_only(&conn)?;
        Ok(Self {
            conn,
            read_only: true,
        })
    }

    /// Run `PRAGMA integrity_check` and return an error if anything other than `ok` is reported.
    pub fn integrity_check(&self) -> Result<(), StoreError> {
        let mut stmt = self.conn.prepare("PRAGMA integrity_check;")?;
        let rows: Vec<String> = stmt
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        if rows.len() == 1 && rows[0].eq_ignore_ascii_case("ok") {
            Ok(())
        } else {
            Err(StoreError::IntegrityFailed {
                detail: rows.join("; "),
            })
        }
    }

    /// Execute a command atomically with optional idempotency key.
    pub fn execute_command(
        &mut self,
        run_id: &str,
        idempotency_key: Option<&str>,
        timestamp_ms: u64,
        cmd: Command,
    ) -> Result<CommandOutcome, StoreError> {
        let mut hook = NoopHook;
        self.execute_command_with_hook(run_id, idempotency_key, timestamp_ms, cmd, &mut hook)
    }

    /// Execute a command atomically while notifying `hook` before and after SQLite commit.
    pub fn execute_command_with_hook<H: CrashHook>(
        &mut self,
        run_id: &str,
        idempotency_key: Option<&str>,
        timestamp_ms: u64,
        cmd: Command,
        hook: &mut H,
    ) -> Result<CommandOutcome, StoreError> {
        if self.read_only {
            return Err(StoreError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_READONLY),
                Some("store opened read-only".into()),
            )));
        }
        let cmd_json =
            serde_json::to_string(&cmd).map_err(|e| StoreError::Serialization(e.to_string()))?;
        let request_fingerprint = sha256_hex(cmd_json.as_bytes());

        let mut attempt = 0u32;
        loop {
            let tx = match self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
            {
                Ok(t) => t,
                Err(err) if is_busy_error(&err) && attempt < MAX_BUSY_RETRIES => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(10 + u64::from(attempt % 20)));
                    continue;
                }
                Err(err) => return Err(StoreError::Sqlite(err)),
            };

            if let Some(key) = idempotency_key {
                let existing: Option<(String, i64)> = tx
                    .query_row(
                        "SELECT request_fingerprint, result_seq FROM idempotency_keys WHERE run_id = ?1 AND idempotency_key = ?2",
                        params![run_id, key],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
                if let Some((fp, result_seq)) = existing {
                    if fp != request_fingerprint {
                        return Err(StoreError::IdempotencyConflict {
                            run_id: run_id.to_string(),
                            key: key.to_string(),
                        });
                    }
                    let state = load_current_state_in_tx(&tx, run_id)?;
                    tx.commit()?;
                    return Ok(CommandOutcome {
                        replayed_idempotently: true,
                        result_seq: result_seq.max(0) as u64,
                        state,
                        events: Vec::new(),
                        effects: Vec::new(),
                    });
                }
            }

            let current_state = load_current_state_in_tx(&tx, run_id)?;
            let event_prefix = format!("{run_id}-ev");
            let out = current_state.transition(
                cmd.clone(),
                run_id,
                &event_prefix,
                idempotency_key.map(ToOwned::to_owned),
                timestamp_ms,
            )?;

            let ts_i64 = to_i64("timestamp_ms", timestamp_ms)?;
            let final_seq = out.state.last_seq;
            let final_seq_i64 = to_i64("last_seq", final_seq)?;

            // Ensure run row exists/updated first to satisfy FK constraints.
            if !current_state.initialized {
                tx.execute(
                    "INSERT INTO runs (run_id, schema_version, created_at_ms, last_seq, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![run_id, SCHEMA_VERSION, ts_i64, final_seq_i64, ts_i64],
                )?;
            } else {
                tx.execute(
                    "UPDATE runs SET last_seq = ?1, updated_at_ms = ?2 WHERE run_id = ?3",
                    params![final_seq_i64, ts_i64, run_id],
                )?;
            }

            for env in &out.events {
                let seq_i64 = to_i64("seq", env.seq)?;
                let payload_json = serde_json::to_string(&env.payload)
                    .map_err(|e| StoreError::Serialization(e.to_string()))?;
                let envelope_json = serde_json::to_string(env)
                    .map_err(|e| StoreError::Serialization(e.to_string()))?;
                let event_type = event_kind_label(&env.payload);
                tx.execute(
                    "INSERT INTO events (run_id, seq, event_id, idempotency_key, timestamp_ms, event_type, payload_json, envelope_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        env.run_id,
                        seq_i64,
                        env.event_id,
                        env.idempotency_key,
                        to_i64("event_timestamp_ms", env.timestamp_ms)?,
                        event_type,
                        payload_json,
                        envelope_json
                    ],
                )?;
                append_ledger_row(&tx, env)?;
            }

            sync_budget_accounts(&tx, run_id, &out.state)?;
            sync_tasks_and_attempts(&tx, run_id, &out.state)?;

            if let Some(key) = idempotency_key {
                tx.execute(
                    "INSERT INTO idempotency_keys (run_id, idempotency_key, request_fingerprint, request_json, result_seq, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![run_id, key, request_fingerprint, cmd_json, final_seq_i64, ts_i64],
                )?;
            }

            hook.on_stage(CrashStage::BeforeCommit);
            tx.commit()?;
            hook.on_stage(CrashStage::AfterCommit);

            return Ok(CommandOutcome {
                replayed_idempotently: false,
                result_seq: final_seq,
                state: out.state,
                events: out.events,
                effects: out.effects,
            });
        }
    }

    /// Persist a canonical SHA-256-verified checkpoint for `run_id`.
    pub fn save_checkpoint(
        &mut self,
        run_id: &str,
        timestamp_ms: u64,
    ) -> Result<CheckpointData, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = load_current_state_in_tx(&tx, run_id)?;
        if !state.initialized {
            return Err(StoreError::RunNotFound {
                run_id: run_id.to_string(),
            });
        }
        let cp = state.create_checkpoint(timestamp_ms)?;
        tx.execute(
            "INSERT OR REPLACE INTO checkpoints (run_id, last_seq, schema_version, state_json, state_sha256, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                cp.run_id,
                to_i64("checkpoint_last_seq", cp.last_seq)?,
                cp.schema_version,
                cp.state_json,
                cp.state_sha256,
                to_i64("checkpoint_created_at_ms", cp.created_at_ms)?
            ],
        )?;
        tx.commit()?;
        Ok(cp)
    }

    /// Load the latest checkpoint for a run, if any exists.
    pub fn load_latest_checkpoint(
        &self,
        run_id: &str,
    ) -> Result<Option<CheckpointData>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT schema_version, run_id, last_seq, state_json, state_sha256, created_at_ms
                 FROM checkpoints WHERE run_id = ?1 ORDER BY last_seq DESC LIMIT 1",
                params![run_id],
                |r| {
                    Ok(CheckpointData {
                        schema_version: r.get(0)?,
                        run_id: r.get(1)?,
                        last_seq: r.get::<_, i64>(2)?.max(0) as u64,
                        state_json: r.get(3)?,
                        state_sha256: r.get(4)?,
                        created_at_ms: r.get::<_, i64>(5)?.max(0) as u64,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    /// Read all event envelopes for `run_id` strictly ordered by `seq`.
    pub fn load_events(
        &self,
        run_id: &str,
        after_seq: u64,
    ) -> Result<Vec<EventEnvelope>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT envelope_json FROM events WHERE run_id = ?1 AND seq > ?2 ORDER BY seq ASC",
        )?;
        let after_i64 = to_i64("after_seq", after_seq)?;
        let jsons: Vec<String> = stmt
            .query_map(params![run_id, after_i64], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        let mut events = Vec::with_capacity(jsons.len());
        for j in jsons {
            let env: EventEnvelope =
                serde_json::from_str(&j).map_err(|e| StoreError::Serialization(e.to_string()))?;
            events.push(env);
        }
        Ok(events)
    }

    /// Perform full strictly read-only replay verification across all run tables:
    /// 1. `runs` metadata (`schema_version`, `last_seq`).
    /// 2. `events` row columns vs parsed `EventEnvelope` stream (seq 1..=N).
    /// 3. All `checkpoints` integrity, prefix replay match, and latest checkpoint+tail match.
    /// 4. `budget_accounts` full column equality + conservation invariants.
    /// 5. `budget_ledger` exact row-by-row reconstruction & per-unit net delta sums.
    /// 6. `tasks` full 19-column equality.
    /// 7. `attempts` full 23-column equality.
    /// 8. `idempotency_keys` presence, key set, fingerprint format, sequence bounds, timestamps.
    pub fn replay_verify(&self, run_id: &str) -> Result<ReplayVerification, StoreError> {
        let run_row: Option<(u32, i64)> = self
            .conn
            .query_row(
                "SELECT schema_version, last_seq FROM runs WHERE run_id = ?1",
                params![run_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((run_schema_version, run_last_seq)) = run_row else {
            return Err(StoreError::RunNotFound {
                run_id: run_id.to_string(),
            });
        };

        let event_rows: Vec<StoredEventRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT seq, event_id, idempotency_key, timestamp_ms, event_type, payload_json, envelope_json
                 FROM events WHERE run_id = ?1 ORDER BY seq ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(StoredEventRow {
                    seq: r.get(0)?,
                    event_id: r.get(1)?,
                    idempotency_key: r.get(2)?,
                    timestamp_ms: r.get(3)?,
                    event_type: r.get(4)?,
                    payload_json: r.get(5)?,
                    envelope_json: r.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let checkpoints = self.load_all_checkpoints(run_id)?;

        let budget_accounts: Vec<FullBudgetDbRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT unit, is_real_currency, initial_amount, available_amount, reserved_amount,
                        settled_amount, unknown_pending_count, unknown_held_amount
                 FROM budget_accounts WHERE run_id = ?1 ORDER BY unit ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(FullBudgetDbRow {
                    unit: r.get(0)?,
                    is_real_currency: r.get(1)?,
                    initial: r.get(2)?,
                    available: r.get(3)?,
                    reserved: r.get(4)?,
                    settled: r.get(5)?,
                    unknown_pending_count: r.get(6)?,
                    unknown_held: r.get(7)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let budget_ledger: Vec<BudgetLedgerRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT seq, unit, reservation_id, task_id, entry_kind,
                        delta_available, delta_reserved, delta_settled, amount, note, created_at_ms
                 FROM budget_ledger WHERE run_id = ?1 ORDER BY seq ASC, id ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(BudgetLedgerRow {
                    seq: r.get(0)?,
                    unit: r.get(1)?,
                    reservation_id: r.get(2)?,
                    task_id: r.get(3)?,
                    entry_kind: r.get(4)?,
                    delta_available: r.get(5)?,
                    delta_reserved: r.get(6)?,
                    delta_settled: r.get(7)?,
                    amount: r.get(8)?,
                    note: r.get(9)?,
                    created_at_ms: r.get(10)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let tasks: Vec<FullTaskDbRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT task_id, title, phase, execution_status, verification_status, merge_status,
                        delivery_status, attempt_count, active_attempt_id, active_reservation_id,
                        baseline_commit, baseline_clean, merged_commit, post_merge_verified,
                        patch_path, last_diagnostic, unknown_pending_reservations,
                        created_at_ms, updated_at_ms
                 FROM tasks WHERE run_id = ?1 ORDER BY task_id ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(FullTaskDbRow {
                    task_id: r.get(0)?,
                    title: r.get(1)?,
                    phase: r.get(2)?,
                    execution_status: r.get(3)?,
                    verification_status: r.get(4)?,
                    merge_status: r.get(5)?,
                    delivery_status: r.get(6)?,
                    attempt_count: r.get(7)?,
                    active_attempt_id: r.get(8)?,
                    active_reservation_id: r.get(9)?,
                    baseline_commit: r.get(10)?,
                    baseline_clean: r.get(11)?,
                    merged_commit: r.get(12)?,
                    post_merge_verified: r.get(13)?,
                    patch_path: r.get(14)?,
                    last_diagnostic: r.get(15)?,
                    unknown_pending_reservations: r.get(16)?,
                    created_at_ms: r.get(17)?,
                    updated_at_ms: r.get(18)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let attempts: Vec<FullAttemptDbRow> = {
            let mut stmt = self.conn.prepare(
                "SELECT attempt_id, task_id, attempt_number, reservation_id, baseline_commit,
                        observed_baseline_commit, baseline_clean, merged_commit, patch_path,
                        execution_status, verification_status, verification_exit_code,
                        verification_tests_run, verification_tests_failed, merge_status,
                        post_merge_verification_status, post_merge_exit_code,
                        post_merge_tests_run, post_merge_tests_failed, delivery_status,
                        diagnostic, started_at_ms, updated_at_ms
                 FROM attempts WHERE run_id = ?1 ORDER BY attempt_id ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(FullAttemptDbRow {
                    attempt_id: r.get(0)?,
                    task_id: r.get(1)?,
                    attempt_number: r.get(2)?,
                    reservation_id: r.get(3)?,
                    baseline_commit: r.get(4)?,
                    observed_baseline_commit: r.get(5)?,
                    baseline_clean: r.get(6)?,
                    merged_commit: r.get(7)?,
                    patch_path: r.get(8)?,
                    execution_status: r.get(9)?,
                    verification_status: r.get(10)?,
                    verification_exit_code: r.get(11)?,
                    verification_tests_run: r.get(12)?,
                    verification_tests_failed: r.get(13)?,
                    merge_status: r.get(14)?,
                    post_merge_verification_status: r.get(15)?,
                    post_merge_exit_code: r.get(16)?,
                    post_merge_tests_run: r.get(17)?,
                    post_merge_tests_failed: r.get(18)?,
                    delivery_status: r.get(19)?,
                    diagnostic: r.get(20)?,
                    started_at_ms: r.get(21)?,
                    updated_at_ms: r.get(22)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let has_request_json = table_has_column(&self.conn, "idempotency_keys", "request_json")?;
        let idempotency_keys: Vec<StoredIdempotencyRow> = if has_request_json {
            let mut stmt = self.conn.prepare(
                "SELECT idempotency_key, request_fingerprint, request_json, result_seq, created_at_ms
                 FROM idempotency_keys WHERE run_id = ?1 ORDER BY idempotency_key ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(StoredIdempotencyRow {
                    idempotency_key: r.get(0)?,
                    request_fingerprint: r.get(1)?,
                    request_json: r.get(2)?,
                    result_seq: r.get(3)?,
                    created_at_ms: r.get(4)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT idempotency_key, request_fingerprint, result_seq, created_at_ms
                 FROM idempotency_keys WHERE run_id = ?1 ORDER BY idempotency_key ASC",
            )?;

            stmt.query_map(params![run_id], |r| {
                Ok(StoredIdempotencyRow {
                    idempotency_key: r.get(0)?,
                    request_fingerprint: r.get(1)?,
                    request_json: None,
                    result_seq: r.get(2)?,
                    created_at_ms: r.get(3)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let linked_dispatches = self.query_dispatch_logs_for_run(run_id)?;

        let snapshot = ReplaySnapshot {
            run_id: run_id.to_string(),
            run_schema_version,
            run_last_seq,
            event_rows,
            checkpoints,
            budget_accounts,
            budget_ledger,
            tasks,
            attempts,
            idempotency_keys,
            linked_dispatches,
        };
        verify_replay_snapshot(&snapshot)
    }

    fn load_all_checkpoints(&self, run_id: &str) -> Result<Vec<CheckpointData>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT schema_version, run_id, last_seq, state_json, state_sha256, created_at_ms
             FROM checkpoints WHERE run_id = ?1 ORDER BY last_seq ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
                Ok(CheckpointData {
                    schema_version: r.get(0)?,
                    run_id: r.get(1)?,
                    last_seq: r.get::<_, i64>(2)?.max(0) as u64,
                    state_json: r.get(3)?,
                    state_sha256: r.get(4)?,
                    created_at_ms: r.get::<_, i64>(5)?.max(0) as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_budget_rows(&self, run_id: &str) -> Result<Vec<StoredBudgetRow>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT unit, is_real_currency, initial_amount, available_amount, reserved_amount,
                    settled_amount, unknown_pending_count, unknown_held_amount
             FROM budget_accounts WHERE run_id = ?1 ORDER BY unit ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
                Ok(StoredBudgetRow {
                    unit: r.get(0)?,
                    is_real_currency: r.get::<_, i64>(1)? != 0,
                    initial: r.get::<_, i64>(2)?.max(0) as u64,
                    available: r.get::<_, i64>(3)?.max(0) as u64,
                    reserved: r.get::<_, i64>(4)?.max(0) as u64,
                    settled: r.get::<_, i64>(5)?.max(0) as u64,
                    unknown_pending_count: r.get::<_, i64>(6)?.max(0) as u64,
                    unknown_held: r.get::<_, i64>(7)?.max(0) as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_task_rows(&self, run_id: &str) -> Result<Vec<StoredTaskRow>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT task_id, phase, execution_status, verification_status, merge_status,
                    delivery_status, attempt_count
             FROM tasks WHERE run_id = ?1 ORDER BY task_id ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
                Ok(StoredTaskRow {
                    task_id: r.get(0)?,
                    phase: r.get(1)?,
                    execution_status: r.get(2)?,
                    verification_status: r.get(3)?,
                    merge_status: r.get(4)?,
                    delivery_status: r.get(5)?,
                    attempt_count: r.get::<_, i64>(6)?.max(0) as u32,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Expose raw connection strictly for negative-path / corruption tests in integration suites.
    #[doc(hidden)]
    pub fn execute_raw_sql_for_test(&self, sql: &str) -> Result<(), StoreError> {
        self.conn.execute_batch(sql)?;
        Ok(())
    }

    /// Force a WAL checkpoint (TRUNCATE) so external readers can inspect a fully folded DB.
    pub fn checkpoint_wal(&self) -> Result<(), StoreError> {
        self.conn
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    }
}

fn load_current_state_in_tx(
    tx: &rusqlite::Transaction<'_>,
    run_id: &str,
) -> Result<KernelState, StoreError> {
    let checkpoint = tx
        .query_row(
            "SELECT schema_version, run_id, last_seq, state_json, state_sha256, created_at_ms
             FROM checkpoints WHERE run_id = ?1 ORDER BY last_seq DESC LIMIT 1",
            params![run_id],
            |r| {
                Ok(CheckpointData {
                    schema_version: r.get(0)?,
                    run_id: r.get(1)?,
                    last_seq: r.get::<_, i64>(2)?.max(0) as u64,
                    state_json: r.get(3)?,
                    state_sha256: r.get(4)?,
                    created_at_ms: r.get::<_, i64>(5)?.max(0) as u64,
                })
            },
        )
        .optional()?;
    let after_seq = checkpoint.as_ref().map(|c| c.last_seq).unwrap_or(0);
    let mut stmt = tx.prepare(
        "SELECT envelope_json FROM events WHERE run_id = ?1 AND seq > ?2 ORDER BY seq ASC",
    )?;
    let jsons: Vec<String> = stmt
        .query_map(params![run_id, to_i64("after_seq", after_seq)?], |r| {
            r.get(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut events = Vec::with_capacity(jsons.len());
    for j in jsons {
        let env: EventEnvelope =
            serde_json::from_str(&j).map_err(|e| StoreError::Serialization(e.to_string()))?;
        events.push(env);
    }
    Ok(replay_events(checkpoint.as_ref(), &events)?)
}

fn sync_budget_accounts(
    tx: &rusqlite::Transaction<'_>,
    run_id: &str,
    state: &KernelState,
) -> Result<(), StoreError> {
    for acct in state.budgets.values() {
        tx.execute(
            "INSERT INTO budget_accounts (
                run_id, unit, is_real_currency, initial_amount, available_amount,
                reserved_amount, settled_amount, unknown_pending_count, unknown_held_amount
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(run_id, unit) DO UPDATE SET
                available_amount = excluded.available_amount,
                reserved_amount = excluded.reserved_amount,
                settled_amount = excluded.settled_amount,
                unknown_pending_count = excluded.unknown_pending_count,
                unknown_held_amount = excluded.unknown_held_amount",
            params![
                run_id,
                acct.unit,
                i64::from(acct.is_real_currency),
                to_i64("initial_amount", acct.initial)?,
                to_i64("available_amount", acct.available)?,
                to_i64("reserved_amount", acct.reserved)?,
                to_i64("settled_amount", acct.settled)?,
                to_i64("unknown_pending_count", acct.unknown_pending_count)?,
                to_i64("unknown_held_amount", acct.unknown_held)?,
            ],
        )?;
    }
    Ok(())
}

fn sync_tasks_and_attempts(
    tx: &rusqlite::Transaction<'_>,
    run_id: &str,
    state: &KernelState,
) -> Result<(), StoreError> {
    for task in state.tasks.values() {
        tx.execute(
            "INSERT INTO tasks (
                run_id, task_id, title, phase, execution_status, verification_status,
                merge_status, delivery_status, attempt_count, active_attempt_id,
                active_reservation_id, baseline_commit, baseline_clean, merged_commit,
                post_merge_verified, patch_path, last_diagnostic, unknown_pending_reservations,
                created_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)
             ON CONFLICT(run_id, task_id) DO UPDATE SET
                title = excluded.title,
                phase = excluded.phase,
                execution_status = excluded.execution_status,
                verification_status = excluded.verification_status,
                merge_status = excluded.merge_status,
                delivery_status = excluded.delivery_status,
                attempt_count = excluded.attempt_count,
                active_attempt_id = excluded.active_attempt_id,
                active_reservation_id = excluded.active_reservation_id,
                baseline_commit = excluded.baseline_commit,
                baseline_clean = excluded.baseline_clean,
                merged_commit = excluded.merged_commit,
                post_merge_verified = excluded.post_merge_verified,
                patch_path = excluded.patch_path,
                last_diagnostic = excluded.last_diagnostic,
                unknown_pending_reservations = excluded.unknown_pending_reservations,
                updated_at_ms = excluded.updated_at_ms",
            params![
                run_id,
                task.task_id,
                task.title,
                enum_label(&task.phase)?,
                enum_label(&task.four_state.execution_status)?,
                enum_label(&task.four_state.verification_status)?,
                enum_label(&task.four_state.merge_status)?,
                enum_label(&task.four_state.delivery_status)?,
                i64::from(task.attempt_count),
                task.active_attempt_id,
                task.active_reservation_id,
                task.baseline_commit,
                task.baseline_clean.map(i64::from),
                task.merged_commit,
                task.post_merge_verified.map(i64::from),
                task.patch_path,
                task.last_diagnostic,
                to_i64("unknown_pending_reservations", task.unknown_pending_reservations)?,
                to_i64("created_at_ms", task.created_at_ms)?,
                to_i64("updated_at_ms", task.updated_at_ms)?,
            ],
        )?;
    }

    for att in state.attempts.values() {
        tx.execute(
            "INSERT INTO attempts (
                run_id, attempt_id, task_id, attempt_number, reservation_id, baseline_commit,
                observed_baseline_commit, baseline_clean, merged_commit, patch_path,
                execution_status, verification_status, verification_exit_code,
                verification_tests_run, verification_tests_failed, merge_status,
                post_merge_verification_status, post_merge_exit_code,
                post_merge_tests_run, post_merge_tests_failed, delivery_status,
                diagnostic, started_at_ms, updated_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)
             ON CONFLICT(run_id, attempt_id) DO UPDATE SET
                observed_baseline_commit = excluded.observed_baseline_commit,
                baseline_clean = excluded.baseline_clean,
                merged_commit = excluded.merged_commit,
                patch_path = excluded.patch_path,
                execution_status = excluded.execution_status,
                verification_status = excluded.verification_status,
                verification_exit_code = excluded.verification_exit_code,
                verification_tests_run = excluded.verification_tests_run,
                verification_tests_failed = excluded.verification_tests_failed,
                merge_status = excluded.merge_status,
                post_merge_verification_status = excluded.post_merge_verification_status,
                post_merge_exit_code = excluded.post_merge_exit_code,
                post_merge_tests_run = excluded.post_merge_tests_run,
                post_merge_tests_failed = excluded.post_merge_tests_failed,
                delivery_status = excluded.delivery_status,
                diagnostic = excluded.diagnostic,
                updated_at_ms = excluded.updated_at_ms",
            params![
                run_id,
                att.attempt_id,
                att.task_id,
                i64::from(att.attempt_number),
                att.reservation_id,
                att.baseline_commit,
                att.observed_baseline_commit,
                att.baseline_clean.map(i64::from),
                att.merged_commit,
                att.patch_path,
                enum_label(&att.execution_status)?,
                enum_label(&att.verification_status)?,
                att.verification_exit_code,
                i64::from(att.verification_tests_run),
                i64::from(att.verification_tests_failed),
                enum_label(&att.merge_status)?,
                enum_label(&att.post_merge_verification_status)?,
                att.post_merge_exit_code,
                i64::from(att.post_merge_tests_run),
                i64::from(att.post_merge_tests_failed),
                enum_label(&att.delivery_status)?,
                att.diagnostic,
                to_i64("started_at_ms", att.started_at_ms)?,
                to_i64("updated_at_ms", att.updated_at_ms)?,
            ],
        )?;
    }
    Ok(())
}

fn append_ledger_row(
    tx: &rusqlite::Transaction<'_>,
    env: &EventEnvelope,
) -> Result<(), StoreError> {
    let Some(row) = project_budget_ledger_row(env)? else {
        return Ok(());
    };
    tx.execute(
        "INSERT INTO budget_ledger (run_id, seq, unit, reservation_id, task_id, entry_kind, delta_available, delta_reserved, delta_settled, amount, note, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            env.run_id,
            row.seq,
            row.unit,
            row.reservation_id,
            row.task_id,
            row.entry_kind,
            row.delta_available,
            row.delta_reserved,
            row.delta_settled,
            row.amount,
            row.note,
            row.created_at_ms,
        ],
    )?;
    Ok(())
}

fn is_busy_error(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(ffi_err.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}
