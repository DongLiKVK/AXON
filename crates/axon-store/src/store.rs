//! Atomic SQLite WAL store supporting idempotent command execution, crash hooks, and read-only replay.

use std::fmt;
use std::path::Path;
use std::thread;
use std::time::Duration;

use axon_core::{
    CheckpointData, Command, Effect, EventEnvelope, EventPayload, KernelState, SCHEMA_VERSION,
    replay_events, sha256_hex,
};
use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::schema::{configure_read_only, configure_wal, init_schema};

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
    pub state_sha256: String,
    pub tasks: Vec<StoredTaskRow>,
    pub budgets: Vec<StoredBudgetRow>,
}

/// Handle to a SQLite WAL database backing AXON runs.
pub struct SqliteStore {
    conn: Connection,
    read_only: bool,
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
                    "INSERT INTO idempotency_keys (run_id, idempotency_key, request_fingerprint, result_seq, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![run_id, key, request_fingerprint, final_seq_i64, ts_i64],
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

    /// Perform full read-only replay verification:
    /// 1. Full event stream replay from seq 1.
    /// 2. Latest checkpoint + tail event replay (when a checkpoint exists).
    /// 3. Equality & SHA-256 hash match between (1) and (2).
    /// 4. Consistency with materialized `tasks` and `budget_accounts` tables.
    /// 5. Ledger conservation check for every budget unit.
    pub fn replay_verify(&self, run_id: &str) -> Result<ReplayVerification, StoreError> {
        let run_exists: Option<String> = self
            .conn
            .query_row(
                "SELECT run_id FROM runs WHERE run_id = ?1",
                params![run_id],
                |r| r.get(0),
            )
            .optional()?;
        if run_exists.is_none() {
            return Err(StoreError::RunNotFound {
                run_id: run_id.to_string(),
            });
        }

        let all_events = self.load_events(run_id, 0)?;
        let full_state = replay_events(None, &all_events)?;

        let checkpoint = self.load_latest_checkpoint(run_id)?;
        let (checkpoint_seq, tail_count, cp_state) = match &checkpoint {
            Some(cp) => {
                let tail = self.load_events(run_id, cp.last_seq)?;
                let n = tail.len();
                let st = replay_events(Some(cp), &tail)?;
                (Some(cp.last_seq), n, st)
            }
            None => (None, all_events.len(), full_state.clone()),
        };

        let states_match =
            full_state == cp_state && full_state.state_hash()? == cp_state.state_hash()?;
        let conservation_ok = full_state.verify_invariants().is_ok();

        let budgets = self.query_budget_rows(run_id)?;
        let tasks = self.query_task_rows(run_id)?;

        let db_tables_match = compare_tables_with_state(&full_state, &budgets, &tasks);
        let ok = states_match && conservation_ok && db_tables_match;

        Ok(ReplayVerification {
            ok,
            run_id: run_id.to_string(),
            event_count: all_events.len(),
            checkpoint_seq,
            tail_event_count: tail_count,
            final_seq: full_state.last_seq,
            states_match,
            db_tables_match,
            conservation_ok,
            state_sha256: full_state.state_hash()?,
            tasks,
            budgets,
        })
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
    let seq_i64 = to_i64("seq", env.seq)?;
    let ts_i64 = to_i64("timestamp_ms", env.timestamp_ms)?;
    match &env.payload {
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => {
            let amt = to_i64("reserve_amount", *amount)?;
            tx.execute(
                "INSERT INTO budget_ledger (run_id, seq, unit, reservation_id, task_id, entry_kind, delta_available, delta_reserved, delta_settled, amount, note, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'reserve', ?6, ?7, 0, ?7, NULL, ?8)",
                params![env.run_id, seq_i64, unit, reservation_id, task_id, -amt, amt, ts_i64],
            )?;
        }
        EventPayload::BudgetSettled {
            reservation_id,
            task_id,
            unit,
            reserved_amount,
            actual_amount,
            note,
        }
        | EventPayload::BudgetUnknownReconciled {
            reservation_id,
            task_id,
            unit,
            held_amount: reserved_amount,
            actual_amount,
            note,
        } => {
            let held = to_i64("reserved_amount", *reserved_amount)?;
            let actual = to_i64("actual_amount", *actual_amount)?;
            let delta_avail = held - actual;
            let entry_kind = if matches!(env.payload, EventPayload::BudgetSettled { .. }) {
                "settle"
            } else {
                "reconcile_unknown"
            };
            tx.execute(
                "INSERT INTO budget_ledger (run_id, seq, unit, reservation_id, task_id, entry_kind, delta_available, delta_reserved, delta_settled, amount, note, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9, ?10, ?11)",
                params![
                    env.run_id,
                    seq_i64,
                    unit,
                    reservation_id,
                    task_id,
                    entry_kind,
                    delta_avail,
                    -held,
                    actual,
                    note,
                    ts_i64
                ],
            )?;
        }
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            task_id,
            unit,
            held_amount,
            reason,
        } => {
            let held = to_i64("held_amount", *held_amount)?;
            tx.execute(
                "INSERT INTO budget_ledger (run_id, seq, unit, reservation_id, task_id, entry_kind, delta_available, delta_reserved, delta_settled, amount, note, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'mark_unknown', 0, 0, 0, ?6, ?7, ?8)",
                params![env.run_id, seq_i64, unit, reservation_id, task_id, held, reason, ts_i64],
            )?;
        }
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            unit,
            released_amount,
            reason,
        } => {
            let rel = to_i64("released_amount", *released_amount)?;
            tx.execute(
                "INSERT INTO budget_ledger (run_id, seq, unit, reservation_id, task_id, entry_kind, delta_available, delta_reserved, delta_settled, amount, note, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, 'release', ?6, ?7, 0, ?6, ?8, ?9)",
                params![env.run_id, seq_i64, unit, reservation_id, task_id, rel, -rel, reason, ts_i64],
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn compare_tables_with_state(
    state: &KernelState,
    budgets: &[StoredBudgetRow],
    tasks: &[StoredTaskRow],
) -> bool {
    if budgets.len() != state.budgets.len() || tasks.len() != state.tasks.len() {
        return false;
    }
    for row in budgets {
        let Some(acct) = state.budgets.get(&row.unit) else {
            return false;
        };
        if row.is_real_currency != acct.is_real_currency
            || row.initial != acct.initial
            || row.available != acct.available
            || row.reserved != acct.reserved
            || row.settled != acct.settled
            || row.unknown_pending_count != acct.unknown_pending_count
            || row.unknown_held != acct.unknown_held
        {
            return false;
        }
    }
    for row in tasks {
        let Some(task) = state.tasks.get(&row.task_id) else {
            return false;
        };
        let Ok(phase) = enum_label(&task.phase) else {
            return false;
        };
        let Ok(exec) = enum_label(&task.four_state.execution_status) else {
            return false;
        };
        let Ok(ver) = enum_label(&task.four_state.verification_status) else {
            return false;
        };
        let Ok(merge) = enum_label(&task.four_state.merge_status) else {
            return false;
        };
        let Ok(deliv) = enum_label(&task.four_state.delivery_status) else {
            return false;
        };
        if row.phase != phase
            || row.execution_status != exec
            || row.verification_status != ver
            || row.merge_status != merge
            || row.delivery_status != deliv
            || row.attempt_count != task.attempt_count
        {
            return false;
        }
    }
    true
}

fn to_i64(context: &str, value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::AmountOutOfRange {
        context: context.to_string(),
        value,
    })
}

fn enum_label<T: Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_value(value)
        .map_err(|e| StoreError::Serialization(e.to_string()))?
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| StoreError::Serialization("expected string enum label".into()))
}

fn event_kind_label(payload: &EventPayload) -> &'static str {
    match payload {
        EventPayload::RunInitialized { .. } => "run_initialized",
        EventPayload::TaskCreated { .. } => "task_created",
        EventPayload::BudgetReserved { .. } => "budget_reserved",
        EventPayload::AttemptDispatched { .. } => "attempt_dispatched",
        EventPayload::ExecutionFinished { .. } => "execution_finished",
        EventPayload::VerificationRecorded { .. } => "verification_recorded",
        EventPayload::BaselineChecked { .. } => "baseline_checked",
        EventPayload::MergeRecorded { .. } => "merge_recorded",
        EventPayload::PostMergeVerificationRecorded { .. } => "post_merge_verification_recorded",
        EventPayload::DeliveryRecorded { .. } => "delivery_recorded",
        EventPayload::BudgetSettled { .. } => "budget_settled",
        EventPayload::BudgetMarkedUnknown { .. } => "budget_marked_unknown",
        EventPayload::BudgetUnknownReconciled { .. } => "budget_unknown_reconciled",
        EventPayload::BudgetReleased { .. } => "budget_released",
        EventPayload::TaskCancelled { .. } => "task_cancelled",
    }
}

fn is_busy_error(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(ffi_err.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}
