//! Atomic SQLite WAL store supporting idempotent command execution, crash hooks, and read-only replay.

use std::collections::BTreeMap;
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
        let Some((run_schema_version, run_last_seq_i64)) = run_row else {
            return Err(StoreError::RunNotFound {
                run_id: run_id.to_string(),
            });
        };

        let mut mismatches = Vec::new();

        // 1 & 2. Load event rows and reconcile columns against parsed envelope_json.
        let (event_rows, all_events) = self.load_event_rows_for_verify(run_id)?;
        let full_state = replay_events(None, &all_events)?;

        let mut runs_match = true;
        if run_schema_version != SCHEMA_VERSION {
            runs_match = false;
            mismatches.push(format!(
                "runs.schema_version mismatch: db={run_schema_version}, expected={SCHEMA_VERSION}"
            ));
        }
        if run_last_seq_i64 < 0 || run_last_seq_i64 as u64 != full_state.last_seq {
            runs_match = false;
            mismatches.push(format!(
                "runs.last_seq mismatch: db={run_last_seq_i64}, replayed={}",
                full_state.last_seq
            ));
        }

        let mut events_match = true;
        if all_events.is_empty() || !full_state.initialized {
            events_match = false;
            mismatches.push(format!(
                "events stream is empty or run `{run_id}` is uninitialized"
            ));
        }
        for (row, env) in event_rows.iter().zip(all_events.iter()) {
            let expected_type = event_kind_label(&env.payload);
            let payload_parsed = serde_json::from_str::<EventPayload>(&row.payload_json).ok();
            if row.seq < 0 || row.seq as u64 != env.seq {
                events_match = false;
                mismatches.push(format!(
                    "events.seq mismatch at seq={}: db={}",
                    env.seq, row.seq
                ));
            }
            if row.event_id != env.event_id {
                events_match = false;
                mismatches.push(format!(
                    "events.event_id mismatch at seq={}: db={}, envelope={}",
                    env.seq, row.event_id, env.event_id
                ));
            }
            if row.idempotency_key != env.idempotency_key {
                events_match = false;
                mismatches.push(format!(
                    "events.idempotency_key mismatch at seq={}: db={:?}, envelope={:?}",
                    env.seq, row.idempotency_key, env.idempotency_key
                ));
            }
            if row.timestamp_ms < 0 || row.timestamp_ms as u64 != env.timestamp_ms {
                events_match = false;
                mismatches.push(format!(
                    "events.timestamp_ms mismatch at seq={}: db={}, envelope={}",
                    env.seq, row.timestamp_ms, env.timestamp_ms
                ));
            }
            if row.event_type != expected_type {
                events_match = false;
                mismatches.push(format!(
                    "events.event_type mismatch at seq={}: db={}, expected={expected_type}",
                    env.seq, row.event_type
                ));
            }
            if payload_parsed.as_ref() != Some(&env.payload) {
                events_match = false;
                mismatches.push(format!(
                    "events.payload_json mismatch with envelope_json at seq={}",
                    env.seq
                ));
            }
        }

        // 3. Reconcile ALL checkpoints against event prefixes and latest checkpoint+tail vs full replay.
        let checkpoints = self.load_all_checkpoints(run_id)?;
        let mut checkpoints_match = true;
        let full_hash = full_state.state_hash()?;
        let (checkpoint_seq, tail_count, states_match) = if let Some(latest_cp) = checkpoints.last()
        {
            for cp in &checkpoints {
                let restored = KernelState::restore_checkpoint(cp)?;
                if cp.last_seq > full_state.last_seq {
                    checkpoints_match = false;
                    mismatches.push(format!(
                        "checkpoint last_seq={} exceeds replayed last_seq={}",
                        cp.last_seq, full_state.last_seq
                    ));
                    continue;
                }
                let prefix: Vec<EventEnvelope> = all_events
                    .iter()
                    .filter(|ev| ev.seq <= cp.last_seq)
                    .cloned()
                    .collect();
                let prefix_state = replay_events(None, &prefix)?;
                if prefix_state != restored
                    || prefix_state.state_hash()? != restored.state_hash()?
                {
                    checkpoints_match = false;
                    mismatches.push(format!(
                        "checkpoint at last_seq={} does not match event prefix replay",
                        cp.last_seq
                    ));
                }
            }
            let tail: Vec<EventEnvelope> = all_events
                .iter()
                .filter(|ev| ev.seq > latest_cp.last_seq)
                .cloned()
                .collect();
            let n = tail.len();
            let cp_state = replay_events(Some(latest_cp), &tail)?;
            let matched = full_state == cp_state && full_hash == cp_state.state_hash()?;
            if !matched {
                checkpoints_match = false;
                mismatches.push(format!(
                    "latest checkpoint (last_seq={}) + tail replay differs from full event replay",
                    latest_cp.last_seq
                ));
            }
            (Some(latest_cp.last_seq), n, matched)
        } else {
            (None, all_events.len(), true)
        };

        let conservation_ok = match full_state.verify_invariants() {
            Ok(()) => true,
            Err(err) => {
                mismatches.push(format!("kernel invariant violation: {err}"));
                false
            }
        };

        // 4. budget_accounts
        let budgets = self.query_budget_rows(run_id)?;
        let budget_accounts_match =
            self.verify_budget_accounts_table(run_id, &full_state, &mut mismatches)?;

        // 5. budget_ledger
        let budget_ledger_match =
            self.verify_budget_ledger_table(run_id, &full_state, &all_events, &mut mismatches)?;

        // 6. tasks (all columns)
        let tasks = self.query_task_rows(run_id)?;
        let tasks_match = self.verify_tasks_table(run_id, &full_state, &mut mismatches)?;

        // 7. attempts (all columns)
        let attempts_match = self.verify_attempts_table(run_id, &full_state, &mut mismatches)?;

        // 8. idempotency_keys
        let idempotency_keys_match =
            self.verify_idempotency_keys_table(run_id, &full_state, &all_events, &mut mismatches)?;

        // 9. Additive cross-check for linked pool dispatch_log rows (no-op on legacy DBs).
        let dispatch_cross_ok =
            self.verify_linked_pool_dispatches(run_id, &full_state, &all_events, &mut mismatches)?;

        let table_checks = ReplayTableChecks {
            runs_match,
            events_match,
            checkpoints_match,
            budget_accounts_match,
            budget_ledger_match,
            tasks_match,
            attempts_match,
            idempotency_keys_match,
        };
        let db_tables_match = table_checks.runs_match
            && table_checks.events_match
            && table_checks.checkpoints_match
            && table_checks.budget_accounts_match
            && table_checks.budget_ledger_match
            && table_checks.tasks_match
            && table_checks.attempts_match
            && table_checks.idempotency_keys_match
            && dispatch_cross_ok;
        let ok = states_match && conservation_ok && db_tables_match && mismatches.is_empty();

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
            table_checks,
            mismatches,
            state_sha256: full_hash,
            tasks,
            budgets,
        })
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

    fn load_event_rows_for_verify(
        &self,
        run_id: &str,
    ) -> Result<(Vec<StoredEventRow>, Vec<EventEnvelope>), StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, event_id, idempotency_key, timestamp_ms, event_type, payload_json, envelope_json
             FROM events WHERE run_id = ?1 ORDER BY seq ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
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
            .collect::<Result<Vec<_>, _>>()?;
        let mut envelopes = Vec::with_capacity(rows.len());
        for row in &rows {
            let env: EventEnvelope = serde_json::from_str(&row.envelope_json)
                .map_err(|e| StoreError::Serialization(e.to_string()))?;
            envelopes.push(env);
        }
        Ok((rows, envelopes))
    }

    fn verify_budget_accounts_table(
        &self,
        run_id: &str,
        state: &KernelState,
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT unit, is_real_currency, initial_amount, available_amount, reserved_amount,
                    settled_amount, unknown_pending_count, unknown_held_amount
             FROM budget_accounts WHERE run_id = ?1 ORDER BY unit ASC",
        )?;
        let rows: Vec<FullBudgetDbRow> = stmt
            .query_map(params![run_id], |r| {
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
            .collect::<Result<Vec<_>, _>>()?;
        let mut ok = true;
        if rows.len() != state.budgets.len() {
            ok = false;
            mismatches.push(format!(
                "budget_accounts row count mismatch: db={}, replayed={}",
                rows.len(),
                state.budgets.len()
            ));
        }
        for row in rows {
            let Some(acct) = state.budgets.get(&row.unit) else {
                ok = false;
                mismatches.push(format!(
                    "budget_accounts contains unexpected unit `{}`",
                    row.unit
                ));
                continue;
            };
            let matches_vals = (row.is_real_currency == 0 || row.is_real_currency == 1)
                && (row.is_real_currency != 0) == acct.is_real_currency
                && i64_eq_u64(row.initial, acct.initial)
                && i64_eq_u64(row.available, acct.available)
                && i64_eq_u64(row.reserved, acct.reserved)
                && i64_eq_u64(row.settled, acct.settled)
                && i64_eq_u64(row.unknown_pending_count, acct.unknown_pending_count)
                && i64_eq_u64(row.unknown_held, acct.unknown_held);
            if !matches_vals {
                ok = false;
                mismatches.push(format!("budget_accounts mismatch for unit `{}`", row.unit));
            }
        }
        Ok(ok)
    }

    fn verify_budget_ledger_table(
        &self,
        run_id: &str,
        state: &KernelState,
        all_events: &[EventEnvelope],
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
        let mut expected = Vec::new();
        for env in all_events {
            if let Some(row) = expected_ledger_row(env)? {
                expected.push(row);
            }
        }
        let mut stmt = self.conn.prepare(
            "SELECT seq, unit, reservation_id, task_id, entry_kind,
                    delta_available, delta_reserved, delta_settled, amount, note, created_at_ms
             FROM budget_ledger WHERE run_id = ?1 ORDER BY seq ASC, id ASC",
        )?;
        let actual: Vec<ExpectedLedgerRow> = stmt
            .query_map(params![run_id], |r| {
                Ok(ExpectedLedgerRow {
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
            .collect::<Result<Vec<_>, _>>()?;

        let mut ok = true;
        if actual.len() != expected.len() {
            ok = false;
            mismatches.push(format!(
                "budget_ledger row count mismatch: db={}, expected_from_events={}",
                actual.len(),
                expected.len()
            ));
        }
        for (idx, (db_row, exp_row)) in actual.iter().zip(expected.iter()).enumerate() {
            if db_row != exp_row {
                ok = false;
                mismatches.push(format!(
                    "budget_ledger row mismatch at index={idx} (db seq={}, kind={}; expected seq={}, kind={})",
                    db_row.seq, db_row.entry_kind, exp_row.seq, exp_row.entry_kind
                ));
            }
        }

        // Verify per-unit net ledger sums match budget_accounts balances.
        let mut sums: BTreeMap<String, (i128, i128, i128)> = BTreeMap::new();
        for row in &actual {
            let entry = sums.entry(row.unit.clone()).or_insert((0, 0, 0));
            entry.0 += i128::from(row.delta_available);
            entry.1 += i128::from(row.delta_reserved);
            entry.2 += i128::from(row.delta_settled);
        }
        for (unit, acct) in &state.budgets {
            let (da, dr, ds) = sums.get(unit).copied().unwrap_or((0, 0, 0));
            let exp_da = i128::from(acct.available) - i128::from(acct.initial);
            let exp_dr = i128::from(acct.reserved);
            let exp_ds = i128::from(acct.settled);
            if (da, dr, ds) != (exp_da, exp_dr, exp_ds) {
                ok = false;
                mismatches.push(format!(
                    "budget_ledger delta sum mismatch for unit `{unit}`: db=({da},{dr},{ds}), expected=({exp_da},{exp_dr},{exp_ds})"
                ));
            }
        }
        Ok(ok)
    }

    fn verify_tasks_table(
        &self,
        run_id: &str,
        state: &KernelState,
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT task_id, title, phase, execution_status, verification_status, merge_status,
                    delivery_status, attempt_count, active_attempt_id, active_reservation_id,
                    baseline_commit, baseline_clean, merged_commit, post_merge_verified,
                    patch_path, last_diagnostic, unknown_pending_reservations,
                    created_at_ms, updated_at_ms
             FROM tasks WHERE run_id = ?1 ORDER BY task_id ASC",
        )?;
        let rows = stmt
            .query_map(params![run_id], |r| {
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
            .collect::<Result<Vec<_>, _>>()?;

        let mut ok = true;
        if rows.len() != state.tasks.len() {
            ok = false;
            mismatches.push(format!(
                "tasks row count mismatch: db={}, replayed={}",
                rows.len(),
                state.tasks.len()
            ));
        }
        for row in rows {
            let Some(task) = state.tasks.get(&row.task_id) else {
                ok = false;
                mismatches.push(format!(
                    "tasks contains unexpected task_id `{}`",
                    row.task_id
                ));
                continue;
            };
            let phase = enum_label(&task.phase)?;
            let exec = enum_label(&task.four_state.execution_status)?;
            let ver = enum_label(&task.four_state.verification_status)?;
            let merge = enum_label(&task.four_state.merge_status)?;
            let deliv = enum_label(&task.four_state.delivery_status)?;
            if row.title != task.title
                || row.phase != phase
                || row.execution_status != exec
                || row.verification_status != ver
                || row.merge_status != merge
                || row.delivery_status != deliv
                || !i64_eq_u64(row.attempt_count, u64::from(task.attempt_count))
                || row.active_attempt_id != task.active_attempt_id
                || row.active_reservation_id != task.active_reservation_id
                || row.baseline_commit != task.baseline_commit
                || !opt_i64_eq_bool(row.baseline_clean, task.baseline_clean)
                || row.merged_commit != task.merged_commit
                || !opt_i64_eq_bool(row.post_merge_verified, task.post_merge_verified)
                || row.patch_path != task.patch_path
                || row.last_diagnostic != task.last_diagnostic
                || !i64_eq_u64(
                    row.unknown_pending_reservations,
                    task.unknown_pending_reservations,
                )
                || !i64_eq_u64(row.created_at_ms, task.created_at_ms)
                || !i64_eq_u64(row.updated_at_ms, task.updated_at_ms)
            {
                ok = false;
                mismatches.push(format!(
                    "tasks column mismatch for task_id `{}`",
                    row.task_id
                ));
            }
        }
        Ok(ok)
    }

    fn verify_attempts_table(
        &self,
        run_id: &str,
        state: &KernelState,
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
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
        let rows = stmt
            .query_map(params![run_id], |r| {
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
            .collect::<Result<Vec<_>, _>>()?;

        let mut ok = true;
        if rows.len() != state.attempts.len() {
            ok = false;
            mismatches.push(format!(
                "attempts row count mismatch: db={}, replayed={}",
                rows.len(),
                state.attempts.len()
            ));
        }
        for row in rows {
            let Some(att) = state.attempts.get(&row.attempt_id) else {
                ok = false;
                mismatches.push(format!(
                    "attempts contains unexpected attempt_id `{}`",
                    row.attempt_id
                ));
                continue;
            };
            let exec = enum_label(&att.execution_status)?;
            let ver = enum_label(&att.verification_status)?;
            let merge = enum_label(&att.merge_status)?;
            let pm_ver = enum_label(&att.post_merge_verification_status)?;
            let deliv = enum_label(&att.delivery_status)?;
            if row.task_id != att.task_id
                || !i64_eq_u64(row.attempt_number, u64::from(att.attempt_number))
                || row.reservation_id != att.reservation_id
                || row.baseline_commit != att.baseline_commit
                || row.observed_baseline_commit != att.observed_baseline_commit
                || !opt_i64_eq_bool(row.baseline_clean, att.baseline_clean)
                || row.merged_commit != att.merged_commit
                || row.patch_path != att.patch_path
                || row.execution_status != exec
                || row.verification_status != ver
                || row.verification_exit_code != att.verification_exit_code
                || !i64_eq_u64(
                    row.verification_tests_run,
                    u64::from(att.verification_tests_run),
                )
                || !i64_eq_u64(
                    row.verification_tests_failed,
                    u64::from(att.verification_tests_failed),
                )
                || row.merge_status != merge
                || row.post_merge_verification_status != pm_ver
                || row.post_merge_exit_code != att.post_merge_exit_code
                || !i64_eq_u64(
                    row.post_merge_tests_run,
                    u64::from(att.post_merge_tests_run),
                )
                || !i64_eq_u64(
                    row.post_merge_tests_failed,
                    u64::from(att.post_merge_tests_failed),
                )
                || row.delivery_status != deliv
                || row.diagnostic != att.diagnostic
                || !i64_eq_u64(row.started_at_ms, att.started_at_ms)
                || !i64_eq_u64(row.updated_at_ms, att.updated_at_ms)
            {
                ok = false;
                mismatches.push(format!(
                    "attempts column mismatch for attempt_id `{}`",
                    row.attempt_id
                ));
            }
        }
        Ok(ok)
    }

    fn verify_idempotency_keys_table(
        &self,
        run_id: &str,
        state: &KernelState,
        all_events: &[EventEnvelope],
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
        let mut ok = true;
        // Walk the event stream deterministically to capture each keyed command's exact
        // event slice `[start_idx..end_idx]`, pre-command state, and reconstructed Command.
        let mut expected_keys: BTreeMap<String, ExpectedIdempotencyEntry> = BTreeMap::new();
        let mut pre_state = KernelState::new_empty();
        let mut i = 0usize;
        while i < all_events.len() {
            let ev = &all_events[i];
            if let Some(key) = ev.idempotency_key.as_deref() {
                let (group_len, reconstructed_cmd) = reconstruct_command_group(&all_events[i..]);
                let end_idx = i + group_len;
                let group_events = &all_events[i..end_idx];
                let expected_result_seq = group_events.last().map(|e| e.seq).unwrap_or(ev.seq);
                let expected_fp = reconstructed_cmd.as_ref().and_then(|cmd| {
                    serde_json::to_string(cmd)
                        .ok()
                        .map(|j| sha256_hex(j.as_bytes()))
                });
                if expected_keys
                    .insert(
                        key.to_string(),
                        ExpectedIdempotencyEntry {
                            first_seq: ev.seq,
                            expected_result_seq,
                            event_ts: ev.timestamp_ms,
                            expected_fp,
                            pre_state: pre_state.clone(),
                            group_events: group_events.to_vec(),
                        },
                    )
                    .is_some()
                {
                    ok = false;
                    mismatches.push(format!(
                        "duplicate idempotency_key `{key}` found in events stream"
                    ));
                }
            }
            let _ = pre_state.apply_envelope(ev);
            i += 1;
        }

        let has_request_json = table_has_column(&self.conn, "idempotency_keys", "request_json")?;
        let rows: Vec<(String, String, Option<String>, i64, i64)> = if has_request_json {
            let mut stmt = self.conn.prepare(
                "SELECT idempotency_key, request_fingerprint, request_json, result_seq, created_at_ms
                 FROM idempotency_keys WHERE run_id = ?1 ORDER BY idempotency_key ASC",
            )?;
            stmt.query_map(params![run_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = self.conn.prepare(
                "SELECT idempotency_key, request_fingerprint, result_seq, created_at_ms
                 FROM idempotency_keys WHERE run_id = ?1 ORDER BY idempotency_key ASC",
            )?;
            stmt.query_map(params![run_id], |r| {
                Ok((r.get(0)?, r.get(1)?, None, r.get(2)?, r.get(3)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        if rows.len() != expected_keys.len() {
            ok = false;
            mismatches.push(format!(
                "idempotency_keys row count mismatch: db={}, expected_from_events={}",
                rows.len(),
                expected_keys.len()
            ));
        }

        let mut seen_db = BTreeMap::new();
        for (key, fp, request_json_opt, result_seq_i64, created_at_i64) in rows {
            seen_db.insert(key.clone(), ());
            let Some(exp) = expected_keys.get(&key) else {
                ok = false;
                mismatches.push(format!("idempotency_keys contains unexpected key `{key}`"));
                continue;
            };
            let valid_fp = fp.len() == 64 && fp.bytes().all(|b| b.is_ascii_hexdigit());
            if !valid_fp {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys invalid request_fingerprint for key `{key}`"
                ));
            }
            if result_seq_i64 < 0
                || result_seq_i64 as u64 != exp.expected_result_seq
                || (result_seq_i64 as u64) < exp.first_seq
                || (result_seq_i64 as u64) > state.last_seq
            {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys.result_seq mismatch for key `{key}`: db={result_seq_i64}, expected={}",
                    exp.expected_result_seq
                ));
            }
            if !i64_eq_u64(created_at_i64, exp.event_ts) {
                ok = false;
                mismatches.push(format!(
                    "idempotency_keys.created_at_ms mismatch for key `{key}`: db={created_at_i64}, expected={}",
                    exp.event_ts
                ));
            }
            match &exp.expected_fp {
                Some(expected_fp) if expected_fp != &fp => {
                    ok = false;
                    mismatches.push(format!(
                        "idempotency_keys.request_fingerprint mismatch with correlated events for key `{key}`: db={fp}, expected={expected_fp}"
                    ));
                }
                None => {
                    ok = false;
                    mismatches.push(format!(
                        "idempotency_keys could not correlate events for key `{key}`"
                    ));
                }
                _ => {}
            }
            if let Some(raw_req) = request_json_opt {
                let raw_fp = sha256_hex(raw_req.as_bytes());
                if raw_fp != fp {
                    ok = false;
                    mismatches.push(format!(
                        "idempotency_keys.request_json digest mismatch for key `{key}`: request_sha256={raw_fp}, stored_fp={fp}"
                    ));
                }
                match serde_json::from_str::<Command>(&raw_req) {
                    Ok(cmd) => {
                        let event_prefix = format!("{run_id}-ev");
                        match exp.pre_state.transition(
                            cmd,
                            run_id,
                            &event_prefix,
                            Some(key.clone()),
                            exp.event_ts,
                        ) {
                            Ok(out) => {
                                let expected_payloads: Vec<&EventPayload> =
                                    exp.group_events.iter().map(|e| &e.payload).collect();
                                let actual_payloads: Vec<&EventPayload> =
                                    out.events.iter().map(|e| &e.payload).collect();
                                if actual_payloads != expected_payloads
                                    || out.state.last_seq != exp.expected_result_seq
                                {
                                    ok = false;
                                    mismatches.push(format!(
                                        "idempotency_keys.request_json transition mismatch for key `{key}`"
                                    ));
                                }
                            }
                            Err(err) => {
                                ok = false;
                                mismatches.push(format!(
                                    "idempotency_keys.request_json replay error for key `{key}`: {err}"
                                ));
                            }
                        }
                    }
                    Err(err) => {
                        ok = false;
                        mismatches.push(format!(
                            "idempotency_keys.request_json parse error for key `{key}`: {err}"
                        ));
                    }
                }
            }
        }
        for key in expected_keys.keys() {
            if !seen_db.contains_key(key) {
                ok = false;
                mismatches.push(format!("idempotency_keys missing expected key `{key}`"));
            }
        }
        Ok(ok)
    }

    fn verify_linked_pool_dispatches(
        &self,
        run_id: &str,
        state: &KernelState,
        all_events: &[EventEnvelope],
        mismatches: &mut Vec<String>,
    ) -> Result<bool, StoreError> {
        let rows = self.query_dispatch_logs_for_run(run_id)?;
        if rows.is_empty() {
            return Ok(true);
        }
        let mut ok = true;
        for row in rows {
            if let Some(tid) = row.task_id.as_deref()
                && !state.tasks.contains_key(tid)
            {
                ok = false;
                mismatches.push(format!(
                    "dispatch_log `{}` references missing task_id `{tid}`",
                    row.request_id
                ));
            }
            if let Some(aid) = row.attempt_id.as_deref()
                && !state.attempts.contains_key(aid)
            {
                ok = false;
                mismatches.push(format!(
                    "dispatch_log `{}` references missing attempt_id `{aid}`",
                    row.request_id
                ));
            }
            if let Some(rid) = row.reservation_id.as_deref() {
                let Some(res) = state.reservations.get(rid) else {
                    ok = false;
                    mismatches.push(format!(
                        "dispatch_log `{}` references missing reservation_id `{rid}`",
                        row.request_id
                    ));
                    continue;
                };
                if !row.cost_known
                    && row.status != "blocked_l0"
                    && matches!(
                        res.status,
                        axon_core::ReservationStatus::Settled { actual: 0, .. }
                    )
                {
                    let has_explicit_reconcile = all_events.iter().any(|ev| {
                        matches!(
                            &ev.payload,
                            EventPayload::BudgetUnknownReconciled {
                                reservation_id,
                                ..
                            } if reservation_id == rid
                        )
                    });
                    if !has_explicit_reconcile {
                        ok = false;
                        mismatches.push(format!(
                            "dispatch_log `{}` has unknown cost yet reservation `{rid}` was settled to 0 without explicit reconciliation",
                            row.request_id
                        ));
                    }
                }
            }
            if let Some(snap_sha) = row.routing_snapshot_sha256.as_deref()
                && !snap_sha.is_empty()
            {
                let snap_prefix: String = snap_sha.chars().take(16).collect();
                let found_in_events = all_events.iter().any(|ev| match &ev.payload {
                    EventPayload::ExecutionFinished { summary, .. } => {
                        summary.contains(&format!("snap={snap_prefix}"))
                    }
                    EventPayload::TaskCreated { title, .. } => {
                        title.contains(&format!("snap={snap_prefix}"))
                    }
                    EventPayload::BudgetSettled {
                        note: Some(note), ..
                    }
                    | EventPayload::BudgetUnknownReconciled {
                        note: Some(note), ..
                    } => note.contains(&format!("snap={snap_prefix}")),
                    EventPayload::BudgetMarkedUnknown { reason, .. } => {
                        reason.contains(&format!("snap={snap_prefix}"))
                    }
                    _ => false,
                });
                if !found_in_events {
                    ok = false;
                    mismatches.push(format!(
                        "dispatch_log `{}` routing_snapshot_sha256 prefix `{snap_prefix}` missing from immutable events stream",
                        row.request_id
                    ));
                }
            }
        }
        Ok(ok)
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

#[derive(Debug, PartialEq, Eq)]
struct ExpectedLedgerRow {
    seq: i64,
    unit: String,
    reservation_id: String,
    task_id: String,
    entry_kind: String,
    delta_available: i64,
    delta_reserved: i64,
    delta_settled: i64,
    amount: i64,
    note: Option<String>,
    created_at_ms: i64,
}

#[derive(Debug)]
struct StoredEventRow {
    seq: i64,
    event_id: String,
    idempotency_key: Option<String>,
    timestamp_ms: i64,
    event_type: String,
    payload_json: String,
    envelope_json: String,
}

#[derive(Debug)]
struct FullBudgetDbRow {
    unit: String,
    is_real_currency: i64,
    initial: i64,
    available: i64,
    reserved: i64,
    settled: i64,
    unknown_pending_count: i64,
    unknown_held: i64,
}

#[derive(Debug)]
struct FullTaskDbRow {
    task_id: String,
    title: String,
    phase: String,
    execution_status: String,
    verification_status: String,
    merge_status: String,
    delivery_status: String,
    attempt_count: i64,
    active_attempt_id: Option<String>,
    active_reservation_id: Option<String>,
    baseline_commit: Option<String>,
    baseline_clean: Option<i64>,
    merged_commit: Option<String>,
    post_merge_verified: Option<i64>,
    patch_path: Option<String>,
    last_diagnostic: Option<String>,
    unknown_pending_reservations: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

#[derive(Debug)]
struct FullAttemptDbRow {
    attempt_id: String,
    task_id: String,
    attempt_number: i64,
    reservation_id: String,
    baseline_commit: String,
    observed_baseline_commit: Option<String>,
    baseline_clean: Option<i64>,
    merged_commit: Option<String>,
    patch_path: Option<String>,
    execution_status: String,
    verification_status: String,
    verification_exit_code: Option<i32>,
    verification_tests_run: i64,
    verification_tests_failed: i64,
    merge_status: String,
    post_merge_verification_status: String,
    post_merge_exit_code: Option<i32>,
    post_merge_tests_run: i64,
    post_merge_tests_failed: i64,
    delivery_status: String,
    diagnostic: Option<String>,
    started_at_ms: i64,
    updated_at_ms: i64,
}

fn i64_eq_u64(db_val: i64, expected: u64) -> bool {
    db_val >= 0 && db_val as u64 == expected
}

fn opt_i64_eq_bool(db_val: Option<i64>, expected: Option<bool>) -> bool {
    matches!(
        (db_val, expected),
        (None, None) | (Some(0), Some(false)) | (Some(1), Some(true))
    )
}

fn expected_ledger_row(env: &EventEnvelope) -> Result<Option<ExpectedLedgerRow>, StoreError> {
    let seq = to_i64("seq", env.seq)?;
    let ts = to_i64("timestamp_ms", env.timestamp_ms)?;
    let row = match &env.payload {
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => {
            let amt = to_i64("reserve_amount", *amount)?;
            Some(ExpectedLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "reserve".into(),
                delta_available: -amt,
                delta_reserved: amt,
                delta_settled: 0,
                amount: amt,
                note: None,
                created_at_ms: ts,
            })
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
            let entry_kind = if matches!(env.payload, EventPayload::BudgetSettled { .. }) {
                "settle"
            } else {
                "reconcile_unknown"
            };
            Some(ExpectedLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: entry_kind.into(),
                delta_available: held - actual,
                delta_reserved: -held,
                delta_settled: actual,
                amount: actual,
                note: note.clone(),
                created_at_ms: ts,
            })
        }
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            task_id,
            unit,
            held_amount,
            reason,
        } => {
            let held = to_i64("held_amount", *held_amount)?;
            Some(ExpectedLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "mark_unknown".into(),
                delta_available: 0,
                delta_reserved: 0,
                delta_settled: 0,
                amount: held,
                note: Some(reason.clone()),
                created_at_ms: ts,
            })
        }
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            unit,
            released_amount,
            reason,
        } => {
            let rel = to_i64("released_amount", *released_amount)?;
            Some(ExpectedLedgerRow {
                seq,
                unit: unit.clone(),
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                entry_kind: "release".into(),
                delta_available: rel,
                delta_reserved: -rel,
                delta_settled: 0,
                amount: rel,
                note: Some(reason.clone()),
                created_at_ms: ts,
            })
        }
        _ => None,
    };
    Ok(row)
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

struct ExpectedIdempotencyEntry {
    first_seq: u64,
    expected_result_seq: u64,
    event_ts: u64,
    expected_fp: Option<String>,
    pre_state: KernelState,
    group_events: Vec<EventEnvelope>,
}

/// Bijectively reconstruct the originating [`Command`] and event-group length from a slice
/// starting at the first event emitted by that command (where `idempotency_key` is attached).
fn reconstruct_command_group(slice: &[EventEnvelope]) -> (usize, Option<Command>) {
    let Some(first) = slice.first() else {
        return (0, None);
    };
    let next_is_unkeyed =
        |idx: usize| -> bool { slice.get(idx).is_some_and(|e| e.idempotency_key.is_none()) };
    match &first.payload {
        EventPayload::RunInitialized { budgets } => (
            1,
            Some(Command::InitializeRun {
                budgets: budgets.clone(),
            }),
        ),
        EventPayload::TaskCreated { task_id, title } => (
            1,
            Some(Command::CreateTask {
                task_id: task_id.clone(),
                title: title.clone(),
            }),
        ),
        EventPayload::BudgetReserved {
            reservation_id,
            task_id,
            unit,
            amount,
        } => (
            1,
            Some(Command::ReserveBudget {
                reservation_id: reservation_id.clone(),
                task_id: task_id.clone(),
                unit: unit.clone(),
                amount: *amount,
            }),
        ),
        EventPayload::AttemptDispatched {
            task_id,
            attempt_id,
            reservation_id,
            attempt_number: _,
            baseline_commit,
        } => (
            1,
            Some(Command::DispatchAttempt {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                reservation_id: reservation_id.clone(),
                baseline_commit: baseline_commit.clone(),
            }),
        ),
        EventPayload::ExecutionFinished {
            task_id,
            attempt_id,
            status,
            summary,
        } => {
            // Check multi-event CancelTask: [ExecutionFinished(Cancelled), TaskCancelled, BudgetMarkedUnknown]
            if *status == axon_core::ExecutionStatus::Cancelled
                && next_is_unkeyed(1)
                && next_is_unkeyed(2)
                && let EventPayload::TaskCancelled {
                    task_id: ct_tid,
                    reason,
                } = &slice[1].payload
                && ct_tid == task_id
                && matches!(slice[2].payload, EventPayload::BudgetMarkedUnknown { .. })
                && summary == &format!("task cancelled while running: {reason}")
            {
                return (
                    3,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            // Check multi-event MarkBudgetUnknown: [ExecutionFinished(Failed), BudgetMarkedUnknown]
            if *status == axon_core::ExecutionStatus::Failed
                && next_is_unkeyed(1)
                && let EventPayload::BudgetMarkedUnknown {
                    reservation_id,
                    task_id: bu_tid,
                    reason,
                    ..
                } = &slice[1].payload
                && bu_tid == task_id
                && summary == &format!("execution stopped with unknown cost: {reason}")
            {
                return (
                    2,
                    Some(Command::MarkBudgetUnknown {
                        reservation_id: reservation_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::FinishExecution {
                    task_id: task_id.clone(),
                    attempt_id: attempt_id.clone(),
                    status: *status,
                    summary: summary.clone(),
                }),
            )
        }
        EventPayload::VerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => (
            1,
            Some(Command::RecordVerification {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                exit_code: *exit_code,
                tests_run: *tests_run,
                tests_failed: *tests_failed,
                summary: summary.clone(),
            }),
        ),
        EventPayload::BaselineChecked {
            task_id,
            attempt_id,
            observed_commit,
            clean,
            reason,
        } => (
            1,
            Some(Command::RecordBaselineCheck {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                observed_commit: observed_commit.clone(),
                clean: *clean,
                reason: reason.clone(),
            }),
        ),
        EventPayload::MergeRecorded {
            task_id,
            attempt_id,
            status,
            merged_commit,
            patch_path,
            diagnostic,
        } => (
            1,
            Some(Command::RecordMerge {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                merged_commit: merged_commit.clone(),
                patch_path: patch_path.clone(),
                diagnostic: diagnostic.clone(),
            }),
        ),
        EventPayload::PostMergeVerificationRecorded {
            task_id,
            attempt_id,
            status,
            exit_code,
            tests_run,
            tests_failed,
            summary,
        } => (
            1,
            Some(Command::RecordPostMergeVerification {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
                status: *status,
                exit_code: *exit_code,
                tests_run: *tests_run,
                tests_failed: *tests_failed,
                summary: summary.clone(),
            }),
        ),
        EventPayload::DeliveryRecorded {
            task_id,
            attempt_id,
        } => (
            1,
            Some(Command::RecordDelivery {
                task_id: task_id.clone(),
                attempt_id: attempt_id.clone(),
            }),
        ),
        EventPayload::BudgetSettled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => (
            1,
            Some(Command::SettleBudget {
                reservation_id: reservation_id.clone(),
                actual_amount: *actual_amount,
                note: note.clone(),
            }),
        ),
        EventPayload::BudgetUnknownReconciled {
            reservation_id,
            actual_amount,
            note,
            ..
        } => (
            1,
            Some(Command::ReconcileBudgetUnknown {
                reservation_id: reservation_id.clone(),
                actual_amount: *actual_amount,
                note: note.clone(),
            }),
        ),
        EventPayload::BudgetMarkedUnknown {
            reservation_id,
            reason,
            ..
        } => (
            1,
            Some(Command::MarkBudgetUnknown {
                reservation_id: reservation_id.clone(),
                reason: reason.clone(),
            }),
        ),
        EventPayload::BudgetReleased {
            reservation_id,
            task_id,
            reason: rel_reason,
            ..
        } => {
            // Check multi-event CancelTask before dispatch: [BudgetReleased, TaskCancelled]
            if next_is_unkeyed(1)
                && let EventPayload::TaskCancelled {
                    task_id: ct_tid,
                    reason,
                } = &slice[1].payload
                && ct_tid == task_id
                && rel_reason == &format!("task cancelled before dispatch: {reason}")
            {
                return (
                    2,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::ReleaseBudget {
                    reservation_id: reservation_id.clone(),
                    reason: rel_reason.clone(),
                }),
            )
        }
        EventPayload::TaskCancelled { task_id, reason } => {
            // Check multi-event CancelTask after dispatch without running attempt: [TaskCancelled, BudgetMarkedUnknown]
            if next_is_unkeyed(1)
                && let EventPayload::BudgetMarkedUnknown {
                    task_id: bu_tid,
                    reason: bu_reason,
                    ..
                } = &slice[1].payload
                && bu_tid == task_id
                && bu_reason
                    == &format!("task cancelled after dispatch before cost confirmation: {reason}")
            {
                return (
                    2,
                    Some(Command::CancelTask {
                        task_id: task_id.clone(),
                        reason: reason.clone(),
                    }),
                );
            }
            (
                1,
                Some(Command::CancelTask {
                    task_id: task_id.clone(),
                    reason: reason.clone(),
                }),
            )
        }
    }
}

fn is_busy_error(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(ffi_err.code, ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}
