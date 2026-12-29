//! Synoe control-plane SQLite WAL persistence, idempotent envelope execution,
//! logical-task deduplication, cursor catch-up, crash-recovery verification,
//! and L07 overhead telemetry (V1.1.2 §8.4–8.5, §19.2–19.6 U04/L07).

#[path = "synoe_dispatch.rs"]
mod synoe_dispatch;
#[path = "synoe_overhead.rs"]
mod synoe_overhead;
#[path = "synoe_schema.rs"]
mod synoe_schema;

use std::collections::BTreeMap;
use std::path::Path;

use axon_core::{
    CommandAuthorization, ControlState, ManagedCommandKind, ManagedTaskRecord,
    ManagedTaskStateMachine, OperationIntent, SynoeEnvelope, VerificationObservation,
    authorize_envelope, sha256_hex,
};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};
use serde_json::json;

use crate::schema::{configure_read_only, configure_wal};
use crate::synoe_cursor::{
    CatchUpOutcome, CursorConfig, EventNotifier, EventRecord, PendingStopCommand, StopGate,
    SubscriberCursor,
};

use synoe_dispatch::{
    apply_audit_only, apply_reconcile_intent, apply_record_intent, apply_stop_execution,
    apply_submit_task, apply_task_mutation,
};
use synoe_schema::{
    CONTROL_RUN_ID, RECONCILED_STOP_NO_DIGEST_SHA256, SYNOE_SCHEMA_SQL, append_event,
    build_snapshot_at_seq, de_json, delivery_status_label, execution_path_label,
    has_halted_unfinished_task, has_persisted_stop_record, is_reconciled_stop_replay,
    load_task_record_conn, load_task_scope, lookup_command_row, opt_to_i64, overhead_from_row,
    query_events_range, query_unresolved_intents, read_epoch_row, save_task_record, ser_json,
    stop_tasks_for_reconcile, terminal_state_label, to_i64, upsert_epoch_stopped,
};

pub use synoe_overhead::{
    ComponentDecision, MAX_OVERHEAD_ID_BYTES, MAX_OVERHEAD_REASON_BYTES, MAX_OVERHEAD_REF_BYTES,
    OverheadRecord, StageDurationsMs,
};
pub use synoe_schema::{
    CommandApplyStatus, RecoveredIntentOutcome, RecoveryReport, ReplayConsistencyReport,
    SynoeCommandResult, SynoeStoreError,
};

/// Durable Synoe control-plane store backed by independent SQLite WAL tables.
#[derive(Debug)]
pub struct SynoeControlStore {
    conn: Connection,
    stop_gate: StopGate,
    notifier: EventNotifier,
    cursor_config: CursorConfig,
    read_only: bool,
}

impl SynoeControlStore {
    /// Open or create a WAL + `synchronous=FULL` SQLite control database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, SynoeStoreError> {
        let conn = Connection::open(path)?;
        Self::init_connection(conn, false)
    }

    /// Open an existing control database in strict read-only mode (inspection and U04 fault tests).
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, SynoeStoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)?;
        configure_read_only(&conn)?;
        let (epoch, stopped) = read_epoch_row(&conn)?;
        let halted = has_halted_unfinished_task(&conn)?;
        Ok(Self {
            conn,
            stop_gate: StopGate::with_state(epoch, stopped || halted),
            notifier: EventNotifier::new(),
            cursor_config: CursorConfig::default(),
            read_only: true,
        })
    }

    /// Open an in-memory control database for isolated tests.
    pub fn open_in_memory() -> Result<Self, SynoeStoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init_connection(conn, false)
    }

    fn init_connection(conn: Connection, read_only: bool) -> Result<Self, SynoeStoreError> {
        configure_wal(&conn)?;
        conn.execute_batch(SYNOE_SCHEMA_SQL)?;
        conn.execute(
            "INSERT OR IGNORE INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, 1, 0, 0)",
            [],
        )?;
        let (epoch, stopped) = read_epoch_row(&conn)?;
        let halted = has_halted_unfinished_task(&conn)?;
        Ok(Self {
            conn,
            stop_gate: StopGate::with_state(epoch, stopped || halted),
            notifier: EventNotifier::new(),
            cursor_config: CursorConfig::default(),
            read_only,
        })
    }

    /// Override the trailing event retention window used for cursor catch-up.
    pub fn with_retention_window(mut self, window: u64) -> Result<Self, SynoeStoreError> {
        self.cursor_config = CursorConfig::new(window)?;
        Ok(self)
    }

    /// Cloneable handle to the memory-first [`StopGate`].
    #[must_use]
    pub fn stop_gate(&self) -> StopGate {
        self.stop_gate.clone()
    }

    /// Cloneable handle to the non-blocking [`EventNotifier`].
    #[must_use]
    pub fn notifier(&self) -> EventNotifier {
        self.notifier.clone()
    }

    /// Return whether this connection was opened read-only.
    #[must_use]
    pub const fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Read the active SQLite `journal_mode` pragma.
    pub fn query_journal_mode(&self) -> Result<String, SynoeStoreError> {
        Ok(self
            .conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))?)
    }

    /// Read the active SQLite `synchronous` pragma (`2` == `FULL`).
    pub fn query_synchronous(&self) -> Result<i64, SynoeStoreError> {
        Ok(self
            .conn
            .query_row("PRAGMA synchronous", [], |r| r.get(0))?)
    }

    /// Read the active SQLite `foreign_keys` pragma (`1` == `ON`).
    pub fn query_foreign_keys(&self) -> Result<i64, SynoeStoreError> {
        Ok(self
            .conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))?)
    }

    /// Return the authoritative persisted epoch from `synoe_epochs`.
    pub fn current_epoch(&self) -> Result<u64, SynoeStoreError> {
        Ok(read_epoch_row(&self.conn)?.0)
    }

    fn note_if_storage_fault(&self, err: &SynoeStoreError) {
        if err.is_storage_fault() {
            self.stop_gate.mark_storage_faulted(true);
        }
    }

    /// Validate and atomically apply a Synoe v1 protocol envelope.
    pub fn apply_envelope(
        &self,
        raw: &[u8],
        now_ms: u64,
        max_bytes: usize,
    ) -> Result<SynoeCommandResult, SynoeStoreError> {
        let epoch_floor = read_epoch_row(&self.conn)?
            .0
            .max(self.stop_gate.current_generation());
        let env = SynoeEnvelope::parse_and_validate(raw, epoch_floor, now_ms, max_bytes)?;
        self.apply_validated_envelope(&env, raw, now_ms)
    }

    /// Validate, authorize against explicit grant + persisted task scope, and atomically apply
    /// a Synoe v1 protocol envelope. Unauthorized or scope-mismatched calls never trip `StopGate`
    /// or write to SQLite.
    pub fn apply_authorized_envelope(
        &self,
        raw: &[u8],
        auth: &CommandAuthorization,
        now_ms: u64,
        max_bytes: usize,
    ) -> Result<SynoeCommandResult, SynoeStoreError> {
        let epoch_floor = read_epoch_row(&self.conn)?
            .0
            .max(self.stop_gate.current_generation());
        let env = SynoeEnvelope::parse_and_validate(raw, epoch_floor, now_ms, max_bytes)?;
        let stored_scope = match load_task_scope(&self.conn, &env.task_id) {
            Ok(s) => s,
            Err(err) => {
                self.note_if_storage_fault(&err);
                return Err(err);
            }
        };
        authorize_envelope(&env, stored_scope.as_ref(), auth)?;
        self.apply_validated_envelope(&env, raw, now_ms)
    }

    fn resolve_run_id(conn: &Connection, env: &SynoeEnvelope) -> Result<String, SynoeStoreError> {
        match &env.run_id {
            Some(r) => Ok(r.clone()),
            None => Ok(conn
                .query_row(
                    "SELECT run_id FROM synoe_tasks WHERE task_id = ?1",
                    params![env.task_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .unwrap_or_else(|| env.session_id.clone())),
        }
    }

    fn precheck_stop_non_blocking(
        &self,
        env: &SynoeEnvelope,
        req_sha256: &str,
        run_id: &str,
    ) -> Result<Option<SynoeCommandResult>, SynoeStoreError> {
        if let Some((stored_sha, stored_json)) = lookup_command_row(&self.conn, &env.command_id)? {
            if stored_sha == req_sha256 {
                self.stop_gate.clear_pending_stop(&env.command_id);
                self.stop_gate.mark_stop_persisted(env.generation);
                let mut replay: SynoeCommandResult = de_json(&stored_json)?;
                replay.status = CommandApplyStatus::IdempotentReplay;
                return Ok(Some(replay));
            }
            if let Some(replay) = is_reconciled_stop_replay(
                &stored_sha,
                &stored_json,
                env,
                ManagedCommandKind::StopExecution,
                run_id,
            )? {
                self.stop_gate.clear_pending_stop(&env.command_id);
                self.stop_gate.mark_stop_persisted(env.generation);
                return Ok(Some(replay));
            }
            return Err(SynoeStoreError::CommandConflict {
                command_id: env.command_id.clone(),
                existing_sha256: stored_sha,
                incoming_sha256: req_sha256.to_string(),
            });
        }
        if let Some((_, mut rec)) = load_task_record_conn(&self.conn, &env.task_id)? {
            ManagedTaskStateMachine::request_stop_checked(&mut rec, env.generation)?;
        }
        Ok(None)
    }

    fn apply_validated_envelope(
        &self,
        env: &SynoeEnvelope,
        raw: &[u8],
        now_ms: u64,
    ) -> Result<SynoeCommandResult, SynoeStoreError> {
        let cmd_kind = env.canonical_command_kind()?;
        let req_sha256 = sha256_hex(raw);
        let is_stop = cmd_kind == ManagedCommandKind::StopExecution;
        if is_stop {
            let run_id = Self::resolve_run_id(&self.conn, env)?;
            if let Some(replay) = self.precheck_stop_non_blocking(env, &req_sha256, &run_id)? {
                return Ok(replay);
            }
            // U04: close outbound sends in memory strictly BEFORE acquiring BEGIN IMMEDIATE.
            self.stop_gate.accept_stop_and_close_send(env.generation);
            self.stop_gate.record_pending_stop(PendingStopCommand {
                command_id: env.command_id.clone(),
                request_sha256: req_sha256.clone(),
                run_id,
                task_id: env.task_id.clone(),
                generation: env.generation,
                raw_kind: env.kind.clone(),
                reason: env
                    .payload
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string),
            });
        }
        match self.apply_envelope_tx(env, cmd_kind, &req_sha256, now_ms) {
            Ok((res, Some(seq))) => {
                if is_stop {
                    self.stop_gate.clear_pending_stop(&env.command_id);
                    self.stop_gate.mark_stop_persisted(env.generation);
                }
                let _ = self.notifier.notify_non_blocking(seq);
                Ok(res)
            }
            Ok((res, None)) => {
                if is_stop {
                    self.stop_gate.clear_pending_stop(&env.command_id);
                    self.stop_gate.mark_stop_persisted(env.generation);
                }
                Ok(res)
            }
            Err(err) => {
                if err.is_storage_fault() {
                    if is_stop {
                        self.stop_gate.accept_stop_and_close_send(env.generation);
                    }
                    self.stop_gate.mark_storage_faulted(true);
                }
                Err(err)
            }
        }
    }

    fn apply_envelope_tx(
        &self,
        env: &SynoeEnvelope,
        cmd_kind: ManagedCommandKind,
        req_sha256: &str,
        now_ms: u64,
    ) -> Result<(SynoeCommandResult, Option<u64>), SynoeStoreError> {
        let canonical = cmd_kind.as_str();
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let (tx_epoch, _) = read_epoch_row(&tx)?;
        if env.generation < tx_epoch {
            return Err(SynoeStoreError::StaleGeneration {
                caller: env.generation,
                current: tx_epoch,
            });
        }
        let run_id = Self::resolve_run_id(&tx, env)?;
        if let Some((stored_sha, stored_json)) = lookup_command_row(&tx, &env.command_id)? {
            if stored_sha == req_sha256 {
                let mut replay: SynoeCommandResult = de_json(&stored_json)?;
                replay.status = CommandApplyStatus::IdempotentReplay;
                return Ok((replay, None));
            }
            if let Some(replay) =
                is_reconciled_stop_replay(&stored_sha, &stored_json, env, cmd_kind, &run_id)?
            {
                return Ok((replay, None));
            }
            return Err(SynoeStoreError::CommandConflict {
                command_id: env.command_id.clone(),
                existing_sha256: stored_sha,
                incoming_sha256: req_sha256.to_string(),
            });
        }
        let trans = match cmd_kind {
            ManagedCommandKind::SubmitTask => apply_submit_task(&tx, env, &run_id, now_ms)?,
            ManagedCommandKind::RecordIntent => apply_record_intent(&tx, env, now_ms)?,
            ManagedCommandKind::ReconcileIntent => apply_reconcile_intent(&tx, env, now_ms)?,
            ManagedCommandKind::PauseTask
            | ManagedCommandKind::ResumeTask
            | ManagedCommandKind::RecordAcceptance
            | ManagedCommandKind::ExportArtifact => apply_task_mutation(&tx, env, now_ms)?,
            ManagedCommandKind::StopExecution => apply_stop_execution(&tx, env, &run_id, now_ms)?,
            ManagedCommandKind::ReserveRequest
            | ManagedCommandKind::ReconcileUsage
            | ManagedCommandKind::ScheduleDag
            | ManagedCommandKind::ReworkAttribution => apply_audit_only(&tx, env, &run_id)?,
        };
        let event_seq = append_event(
            &tx,
            &trans.run_id,
            env.generation,
            canonical,
            &trans.event_payload,
            now_ms,
        )?;
        let result = SynoeCommandResult {
            status: CommandApplyStatus::Applied,
            command_id: env.command_id.clone(),
            kind: canonical.to_string(),
            run_id: trans.run_id,
            task_id: trans.task_id,
            generation: env.generation,
            event_seq,
            deduplicated: trans.deduplicated,
            control_state: trans.control_state,
            terminal_state: trans.terminal_state,
            delivery_status: trans.delivery_status,
        };
        tx.execute(
            "INSERT INTO synoe_commands (command_id, request_sha256, generation, kind, run_id, task_id,
             result_json, event_seq, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![env.command_id, req_sha256, to_i64("generation", env.generation)?, canonical,
                result.run_id, result.task_id, ser_json(&result)?, to_i64("event_seq", event_seq)?, to_i64("now_ms", now_ms)?],
        )?;
        tx.commit()?;
        Ok((result, Some(event_seq)))
    }

    /// Backfill a durable stop event after storage recovers from a fault (U04). Never clears `stopped`.
    pub fn record_stop_event(
        &self,
        run_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<EventRecord, SynoeStoreError> {
        let stop_gen = self
            .stop_gate
            .accepted_stop_generation()
            .max(self.stop_gate.current_generation());
        self.stop_gate.accept_stop_and_close_send(stop_gen);
        let result = (|| -> Result<EventRecord, SynoeStoreError> {
            let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
            let (cur_epoch, _) = read_epoch_row(&tx)?;
            let target_epoch = cur_epoch.max(stop_gen);
            upsert_epoch_stopped(&tx, target_epoch, true, now_ms)?;
            let payload = json!({ "reason": reason, "backfilled_after_fault": true });
            let seq = append_event(&tx, run_id, target_epoch, "stop_recorded", &payload, now_ms)?;
            tx.commit()?;
            self.stop_gate.mark_stop_persisted(target_epoch);
            self.stop_gate.mark_storage_faulted(false);
            Ok(EventRecord {
                run_id: run_id.to_string(),
                event_seq: seq,
                generation: target_epoch,
                event_kind: "stop_recorded".to_string(),
                payload_json: ser_json(&payload)?,
                created_at_ms: now_ms,
            })
        })();
        if let Err(ref err) = result {
            self.note_if_storage_fault(err);
        }
        result
    }

    /// Reconcile a pending/faulted in-memory stop against durable SQLite state (U04).
    ///
    /// Returns `Ok(None)` without writing when a matching durable stop record already exists;
    /// otherwise writes one `stop_recorded` backfill event, marks the gate `Persisted`, and
    /// clears `storage_faulted` (never clearing `stopped`).
    pub fn reconcile_pending_stop(
        &self,
        run_id: &str,
        command_id: Option<&str>,
        reason: &str,
        now_ms: u64,
    ) -> Result<Option<EventRecord>, SynoeStoreError> {
        let pending = command_id.and_then(|cid| self.stop_gate.get_pending_stop(cid));
        let floor_epoch = pending
            .as_ref()
            .map_or(0, |p| p.generation)
            .max(self.stop_gate.accepted_stop_generation())
            .max(self.stop_gate.current_generation());
        if has_persisted_stop_record(&self.conn, run_id, command_id, floor_epoch)? {
            self.finish_reconcile_gate(command_id, run_id, floor_epoch);
            return Ok(None);
        }
        let result = self.reconcile_pending_stop_tx(
            run_id,
            command_id,
            pending.as_ref(),
            floor_epoch,
            reason,
            now_ms,
        );
        if let Err(ref err) = result {
            self.note_if_storage_fault(err);
        }
        result
    }

    fn finish_reconcile_gate(&self, command_id: Option<&str>, run_id: &str, epoch: u64) {
        if let Some(cid) = command_id {
            self.stop_gate.clear_pending_stop(cid);
        } else {
            self.stop_gate.clear_pending_stops_for_run(run_id);
        }
        self.stop_gate.mark_stop_persisted(epoch);
        self.stop_gate.mark_storage_faulted(false);
    }

    fn reconcile_pending_stop_tx(
        &self,
        run_id: &str,
        command_id: Option<&str>,
        pending: Option<&PendingStopCommand>,
        floor_epoch: u64,
        reason: &str,
        now_ms: u64,
    ) -> Result<Option<EventRecord>, SynoeStoreError> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let (cur_epoch, _) = read_epoch_row(&tx)?;
        let target_epoch = cur_epoch.max(floor_epoch);
        if has_persisted_stop_record(&tx, run_id, command_id, target_epoch)? {
            tx.commit()?;
            self.finish_reconcile_gate(command_id, run_id, target_epoch);
            return Ok(None);
        }
        upsert_epoch_stopped(&tx, target_epoch, true, now_ms)?;
        let target_tid = pending.map(|p| p.task_id.as_str());
        let (task_id, ctrl_state, term_state, deliv_state) =
            stop_tasks_for_reconcile(&tx, run_id, target_tid, target_epoch, now_ms)?;
        let raw_kind = pending.map_or("stop_recorded", |p| p.raw_kind.as_str());
        let eff_reason = pending.and_then(|p| p.reason.as_deref()).unwrap_or(reason);
        let payload = json!({
            "reason": eff_reason,
            "command_id": command_id,
            "task_id": (!task_id.is_empty()).then_some(task_id.as_str()),
            "raw_kind": raw_kind,
            "canonical_kind": "stop_execution",
            "backfilled_after_fault": true,
        });
        let seq = append_event(&tx, run_id, target_epoch, "stop_recorded", &payload, now_ms)?;
        if let Some(cid) = command_id {
            let req_sha = pending.map_or(RECONCILED_STOP_NO_DIGEST_SHA256, |p| {
                p.request_sha256.as_str()
            });
            let result = SynoeCommandResult {
                status: CommandApplyStatus::Applied,
                command_id: cid.to_string(),
                kind: "stop_execution".to_string(),
                run_id: run_id.to_string(),
                task_id,
                generation: target_epoch,
                event_seq: seq,
                deduplicated: false,
                control_state: ctrl_state,
                terminal_state: term_state,
                delivery_status: deliv_state,
            };
            tx.execute(
                "INSERT INTO synoe_commands (command_id, request_sha256, generation, kind, run_id, task_id,
                 result_json, event_seq, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![cid, req_sha, to_i64("generation", target_epoch)?, "stop_execution",
                    run_id, result.task_id, ser_json(&result)?, to_i64("event_seq", seq)?, to_i64("now_ms", now_ms)?],
            )?;
        }
        tx.commit()?;
        self.finish_reconcile_gate(command_id, run_id, target_epoch);
        Ok(Some(EventRecord {
            run_id: run_id.to_string(),
            event_seq: seq,
            generation: target_epoch,
            event_kind: "stop_recorded".to_string(),
            payload_json: ser_json(&payload)?,
            created_at_ms: now_ms,
        }))
    }

    /// Restart recovery: advance persistent epoch, halt unfinished tasks to `AwaitingResume`,
    /// and classify unresolved intents via read-only `verify_fn`. Zero auto-consumption or duplicate writes.
    pub fn recover_on_restart(
        &self,
        now_ms: u64,
        verify_fn: impl Fn(&OperationIntent) -> VerificationObservation,
    ) -> Result<RecoveryReport, SynoeStoreError> {
        let observed: Vec<(String, OperationIntent, VerificationObservation)> =
            query_unresolved_intents(&self.conn)?
                .into_iter()
                .map(|(run_id, intent)| {
                    let obs = verify_fn(&intent);
                    (run_id, intent, obs)
                })
                .collect();
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let (prev_epoch, _) = read_epoch_row(&tx)?;
        let new_epoch = prev_epoch
            .max(self.stop_gate.current_generation())
            .checked_add(1)
            .ok_or(SynoeStoreError::ArithmeticOverflow("epoch"))?;
        upsert_epoch_stopped(&tx, new_epoch, true, now_ms)?;
        let mut report = RecoveryReport {
            previous_epoch: prev_epoch,
            new_epoch,
            awaiting_resume_tasks: Vec::new(),
            verified_not_written: Vec::new(),
            verified_applied: Vec::new(),
            conflicted_intents: Vec::new(),
            still_unknown_intents: Vec::new(),
            observations: Vec::new(),
            auto_consumed: false,
        };
        let task_rows: Vec<(String, String)> = {
            let mut stmt =
                tx.prepare("SELECT run_id, record_json FROM synoe_tasks ORDER BY task_id ASC")?;
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut tasks = BTreeMap::new();
        for (run_id, json_str) in task_rows {
            let mut rec: ManagedTaskRecord = de_json(&json_str)?;
            if !rec.terminal_state.is_terminal() {
                ManagedTaskStateMachine::enter_awaiting_resume(&mut rec, new_epoch)?;
                report.awaiting_resume_tasks.push(rec.task_id.clone());
                append_event(
                    &tx,
                    &run_id,
                    new_epoch,
                    "task_awaiting_resume",
                    &json!({ "task_id": rec.task_id, "new_epoch": new_epoch }),
                    now_ms,
                )?;
            }
            tasks.insert(rec.task_id.clone(), (run_id, rec));
        }
        for (run_id, intent, obs) in observed {
            let db_label = match &obs {
                VerificationObservation::NotWritten => {
                    report.verified_not_written.push(intent.op_id.clone());
                    "verified_not_written"
                }
                VerificationObservation::Applied { .. } => {
                    report.verified_applied.push(intent.op_id.clone());
                    "verified_applied"
                }
                VerificationObservation::Conflict { .. } => {
                    report.conflicted_intents.push(intent.op_id.clone());
                    "conflict"
                }
                VerificationObservation::Unknown { .. } => {
                    report.still_unknown_intents.push(intent.op_id.clone());
                    "unknown_pending"
                }
            };
            tx.execute(
                "UPDATE synoe_op_intents SET status = ?2, observation_json = ?3, updated_at_ms = ?4 WHERE op_id = ?1",
                params![intent.op_id, db_label, ser_json(&obs)?, to_i64("now_ms", now_ms)?],
            )?;
            if let Some((_, rec)) = tasks.get_mut(&intent.task_id)
                && rec.intents.contains_key(&intent.op_id)
            {
                let _ = ManagedTaskStateMachine::reconcile_intent(
                    rec,
                    &intent.op_id,
                    obs.clone(),
                    now_ms,
                )?;
            }
            append_event(
                &tx,
                &run_id,
                new_epoch,
                "intent_verified_on_recovery",
                &json!({ "op_id": intent.op_id, "task_id": intent.task_id, "status": db_label }),
                now_ms,
            )?;
            report.observations.push(RecoveredIntentOutcome {
                op_id: intent.op_id,
                task_id: intent.task_id,
                new_status: db_label.to_string(),
                observation: obs,
            });
        }
        for (_, rec) in tasks.values() {
            save_task_record(&tx, rec, now_ms)?;
        }
        append_event(
            &tx,
            CONTROL_RUN_ID,
            new_epoch,
            "epoch_recovered",
            &json!({ "previous_epoch": prev_epoch, "new_epoch": new_epoch }),
            now_ms,
        )?;
        tx.commit()?;
        self.stop_gate.trip_stop(new_epoch);
        Ok(report)
    }

    /// Persist a durable subscriber cursor position (monotonic `last_event_seq`).
    pub fn save_cursor(&self, cursor: &SubscriberCursor) -> Result<(), SynoeStoreError> {
        self.conn.execute(
            "INSERT INTO synoe_cursors (subscriber_id, run_id, last_event_seq, updated_at_ms) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(subscriber_id, run_id) DO UPDATE SET
             last_event_seq = MAX(synoe_cursors.last_event_seq, excluded.last_event_seq), updated_at_ms = excluded.updated_at_ms",
            params![cursor.subscriber_id, cursor.run_id, to_i64("last_event_seq", cursor.last_event_seq)?, to_i64("updated_at_ms", cursor.updated_at_ms)?],
        )?;
        Ok(())
    }

    /// Load a durable subscriber cursor if present.
    pub fn load_cursor(
        &self,
        subscriber_id: &str,
        run_id: &str,
    ) -> Result<Option<SubscriberCursor>, SynoeStoreError> {
        let row: Option<(i64, i64)> = self.conn
            .query_row("SELECT last_event_seq, updated_at_ms FROM synoe_cursors WHERE subscriber_id = ?1 AND run_id = ?2",
                params![subscriber_id, run_id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        Ok(row.map(|(seq, ts)| SubscriberCursor {
            subscriber_id: subscriber_id.to_string(),
            run_id: run_id.to_string(),
            last_event_seq: u64::try_from(seq).unwrap_or(0),
            updated_at_ms: u64::try_from(ts).unwrap_or(0),
        }))
    }

    /// Catch up a subscriber from `last_event_seq`; returns snapshot + delta when lagging beyond `retention_window`.
    pub fn catch_up_events(
        &self,
        run_id: &str,
        last_event_seq: u64,
    ) -> Result<CatchUpOutcome, SynoeStoreError> {
        let latest_i: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(event_seq), 0) FROM synoe_events WHERE run_id = ?1",
            params![run_id],
            |r| r.get(0),
        )?;
        let latest_seq = u64::try_from(latest_i).unwrap_or(0);
        if let Some(snapshot_seq) = self
            .cursor_config
            .snapshot_cutoff(latest_seq, last_event_seq)
        {
            let epoch = read_epoch_row(&self.conn)?.0;
            let snapshot_json = build_snapshot_at_seq(&self.conn, run_id, snapshot_seq, epoch)?;
            let delta_events = query_events_range(&self.conn, run_id, snapshot_seq, latest_seq)?;
            Ok(CatchUpOutcome::SnapshotRequired {
                snapshot_seq,
                snapshot_json,
                delta_events,
                next_seq: latest_seq,
            })
        } else {
            let events = query_events_range(&self.conn, run_id, last_event_seq, latest_seq)?;
            Ok(CatchUpOutcome::Delta {
                events,
                next_seq: latest_seq,
            })
        }
    }

    /// Load a task record by `task_id`.
    pub fn get_task(&self, task_id: &str) -> Result<Option<ManagedTaskRecord>, SynoeStoreError> {
        let s: Option<String> = self
            .conn
            .query_row(
                "SELECT record_json FROM synoe_tasks WHERE task_id = ?1",
                params![task_id],
                |r| r.get(0),
            )
            .optional()?;
        s.map(|text| de_json(&text)).transpose()
    }

    /// Verify event ordering, command/event parity, stop-gate alignment, and persisted task state.
    pub fn verify_replay_consistency(
        &self,
        run_id: &str,
    ) -> Result<ReplayConsistencyReport, SynoeStoreError> {
        let mut issues = Vec::new();
        let (epoch, epoch_stopped) = read_epoch_row(&self.conn)?;
        let stop_gate_stopped = self.stop_gate.is_stopped();
        let (
            event_count,
            command_count,
            stop_events_count,
            last_stop_seq,
            last_resume_seq,
            run_stop_seq,
        ) = audit_events_and_commands(&self.conn, run_id, &mut issues)?;
        if stop_events_count > 0 {
            if !epoch_stopped {
                issues.push("stop event exists in log but synoe_epochs.stopped == 0".into());
            }
            if !stop_gate_stopped {
                issues.push("stop event exists in log but StopGate::is_stopped() == false".into());
            }
        }
        let tasks_checked = audit_persisted_tasks(
            &self.conn,
            run_id,
            &last_stop_seq,
            &last_resume_seq,
            run_stop_seq,
            &mut issues,
        )?;
        let consistent = issues.is_empty();
        Ok(ReplayConsistencyReport {
            run_id: run_id.to_string(),
            event_count,
            command_count,
            epoch,
            epoch_stopped,
            stop_gate_stopped,
            stop_events_count,
            tasks_checked,
            consistent,
            issues,
        })
    }

    /// Return total row count in `synoe_tasks`.
    pub fn count_tasks(&self) -> Result<u64, SynoeStoreError> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM synoe_tasks", [], |r| r.get(0))?;
        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// Validate and persist an L07 [`OverheadRecord`], preserving missing timings as SQL `NULL`.
    pub fn record_overhead(&self, record: &OverheadRecord) -> Result<(), SynoeStoreError> {
        record.validate()?;
        let res = self.conn.execute(
            "INSERT INTO synoe_overhead_records (
                record_id, run_id, task_id, execution_path, planning_json, memory_json, tools_json,
                isolation_json, verification_json, route_ms, plan_ms, execute_ms, verify_ms, total_ms,
                extra_planning_requests, outbound_send_count, content_refs_json, created_at_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
            params![
                record.record_id, record.run_id, record.task_id, execution_path_label(record.execution_path),
                ser_json(&record.planning)?, ser_json(&record.memory)?, ser_json(&record.tools)?,
                ser_json(&record.isolation)?, ser_json(&record.verification)?,
                opt_to_i64("route_ms", record.durations_ms.route_ms)?, opt_to_i64("plan_ms", record.durations_ms.plan_ms)?,
                opt_to_i64("execute_ms", record.durations_ms.execute_ms)?, opt_to_i64("verify_ms", record.durations_ms.verify_ms)?,
                opt_to_i64("total_ms", record.durations_ms.total_ms)?,
                i64::from(record.extra_planning_requests), i64::from(record.outbound_send_count),
                ser_json(&record.content_refs)?, to_i64("created_at_ms", record.created_at_ms)?,
            ],
        );
        if let Err(err) = res {
            let wrapped = SynoeStoreError::from(err);
            self.note_if_storage_fault(&wrapped);
            return Err(wrapped);
        }
        Ok(())
    }

    /// Load a persisted L07 [`OverheadRecord`] by `record_id`.
    pub fn get_overhead(&self, record_id: &str) -> Result<Option<OverheadRecord>, SynoeStoreError> {
        Ok(self.conn
            .query_row(
                "SELECT record_id, run_id, task_id, execution_path, planning_json, memory_json, tools_json,
                        isolation_json, verification_json, route_ms, plan_ms, execute_ms, verify_ms, total_ms,
                        extra_planning_requests, outbound_send_count, content_refs_json, created_at_ms
                 FROM synoe_overhead_records WHERE record_id = ?1",
                params![record_id], overhead_from_row,
            )
            .optional()?)
    }

    /// List persisted L07 [`OverheadRecord`] rows for a given `run_id`.
    pub fn list_overhead_for_run(
        &self,
        run_id: &str,
    ) -> Result<Vec<OverheadRecord>, SynoeStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT record_id, run_id, task_id, execution_path, planning_json, memory_json, tools_json,
                    isolation_json, verification_json, route_ms, plan_ms, execute_ms, verify_ms, total_ms,
                    extra_planning_requests, outbound_send_count, content_refs_json, created_at_ms
             FROM synoe_overhead_records WHERE run_id = ?1 ORDER BY created_at_ms ASC, record_id ASC",
        )?;
        Ok(stmt
            .query_map(params![run_id], overhead_from_row)?
            .collect::<Result<Vec<_>, _>>()?)
    }
}

type ReplayEventsAudit = (
    usize,
    usize,
    usize,
    BTreeMap<String, u64>,
    BTreeMap<String, u64>,
    Option<u64>,
);

fn audit_events_and_commands(
    conn: &Connection,
    run_id: &str,
    issues: &mut Vec<String>,
) -> Result<ReplayEventsAudit, SynoeStoreError> {
    let events = query_events_range(conn, run_id, 0, i64::MAX as u64)?;
    let mut event_by_seq = BTreeMap::new();
    let mut stop_events_count = 0usize;
    let mut unresumed_stop_events = 0usize;
    let mut run_stop_seq: Option<u64> = None;
    let mut last_stop_seq = BTreeMap::new();
    let mut last_resume_seq = BTreeMap::new();
    for (idx, ev) in events.iter().enumerate() {
        let expected = (idx as u64) + 1;
        if ev.event_seq != expected {
            issues.push(format!(
                "event_seq gap/order mismatch: expected {expected}, got {}",
                ev.event_seq
            ));
        }
        if matches!(ev.event_kind.as_str(), "stop_execution" | "stop_recorded") {
            stop_events_count += 1;
            unresumed_stop_events += 1;
            if unresumed_stop_events > 1 {
                issues.push(format!(
                    "duplicate unresumed stop event `{}` at event_seq {}",
                    ev.event_kind, ev.event_seq
                ));
            }
            run_stop_seq = Some(ev.event_seq);
        } else if matches!(
            ev.event_kind.as_str(),
            "resume_task" | "task_awaiting_resume"
        ) {
            unresumed_stop_events = 0;
            run_stop_seq = None;
        }
        if let Ok(payload) = serde_json::from_str::<serde_json::Value>(&ev.payload_json)
            && let Some(tid) = payload.get("task_id").and_then(serde_json::Value::as_str)
        {
            if matches!(ev.event_kind.as_str(), "stop_execution" | "stop_recorded") {
                last_stop_seq.insert(tid.to_string(), ev.event_seq);
            } else if matches!(
                ev.event_kind.as_str(),
                "resume_task" | "task_awaiting_resume"
            ) {
                last_resume_seq.insert(tid.to_string(), ev.event_seq);
            }
        }
        event_by_seq.insert(ev.event_seq, ev);
    }
    let mut stmt = conn.prepare(
        "SELECT command_id, kind, generation, event_seq
         FROM synoe_commands WHERE run_id = ?1 ORDER BY event_seq ASC",
    )?;
    let cmd_rows = stmt
        .query_map(params![run_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (cmd_id, kind, gen_i, seq_i) in &cmd_rows {
        let seq = u64::try_from(*seq_i).unwrap_or(0);
        let generation = u64::try_from(*gen_i).unwrap_or(0);
        match event_by_seq.get(&seq) {
            None => issues.push(format!(
                "command `{cmd_id}` references missing event_seq {seq}"
            )),
            Some(ev) => {
                let kind_ok = ev.event_kind == *kind
                    || (*kind == "stop_execution" && ev.event_kind == "stop_recorded");
                if !kind_ok {
                    issues.push(format!(
                        "command `{cmd_id}` kind `{kind}` != event_kind `{}`",
                        ev.event_kind
                    ));
                }
                if ev.generation != generation {
                    issues.push(format!(
                        "command `{cmd_id}` generation {generation} != event generation {}",
                        ev.generation
                    ));
                }
            }
        }
    }
    Ok((
        events.len(),
        cmd_rows.len(),
        stop_events_count,
        last_stop_seq,
        last_resume_seq,
        run_stop_seq,
    ))
}

fn audit_persisted_tasks(
    conn: &Connection,
    run_id: &str,
    last_stop_seq: &BTreeMap<String, u64>,
    last_resume_seq: &BTreeMap<String, u64>,
    run_stop_seq: Option<u64>,
    issues: &mut Vec<String>,
) -> Result<usize, SynoeStoreError> {
    let mut stmt = conn.prepare(
        "SELECT task_id, generation, control_state, terminal_state, delivery_status, record_json
         FROM synoe_tasks WHERE run_id = ?1 ORDER BY task_id ASC",
    )?;
    let task_rows = stmt
        .query_map(params![run_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (tid, gen_i, ctrl_col, term_col, deliv_col, rec_json) in &task_rows {
        let rec: ManagedTaskRecord = de_json(rec_json)?;
        if let Err(err) = ManagedTaskStateMachine::check_invariants(&rec) {
            issues.push(format!("task `{tid}` invariant failure: {err}"));
        }
        if u64::try_from(*gen_i).unwrap_or(0) != rec.generation
            || ctrl_col != rec.control_state.label()
            || term_col != terminal_state_label(&rec.terminal_state)
            || deliv_col != delivery_status_label(rec.four_state.delivery_status)
        {
            issues.push(format!(
                "task `{tid}` index columns diverge from record_json"
            ));
        }
        if let Some(&stop_seq) = last_stop_seq.get(tid) {
            let resumed_after = last_resume_seq.get(tid).is_some_and(|&r| r > stop_seq);
            if !resumed_after
                && !rec.terminal_state.is_terminal()
                && rec.control_state != ControlState::Stopping
            {
                issues.push(format!(
                    "task `{tid}` has unresumed stop@{stop_seq} but state is `{}`",
                    rec.control_state.label()
                ));
            }
        } else if let Some(stop_seq) = run_stop_seq
            && !rec.terminal_state.is_terminal()
            && rec.control_state == ControlState::Ready
        {
            issues.push(format!(
                "task `{tid}` remains ready despite unresumed run stop@{stop_seq}"
            ));
        }
    }
    Ok(task_rows.len())
}
