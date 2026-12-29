//! Synoe control-plane SQLite schema, error types, result structs, enum codecs,
//! and low-level query helpers.

use axon_core::{
    DeliveryContract, DeliveryStatus, ExecutionPath, IntentKind, IntentStatus, ManagedCommandKind,
    ManagedScope, ManagedTaskRecord, ManagedTaskStateMachine, MilestoneStage, OperationIntent,
    SynoeEnvelope, SynoeProtocolError, SynoeStateError, SynoeTerminalState,
    VerificationObservation,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

use crate::error::StoreError;
use crate::synoe_control::{ComponentDecision, OverheadRecord, StageDurationsMs};
use crate::synoe_cursor::{CursorError, EventRecord};

pub(super) const CONTROL_RUN_ID: &str = "__synoe_control__";
pub(super) const RECONCILED_STOP_NO_DIGEST_SHA256: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

pub(super) const SYNOE_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS synoe_epochs (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    epoch INTEGER NOT NULL CHECK (epoch >= 1),
    stopped INTEGER NOT NULL DEFAULT 0 CHECK (stopped IN (0, 1)),
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS synoe_commands (
    command_id TEXT PRIMARY KEY,
    request_sha256 TEXT NOT NULL CHECK (length(request_sha256) = 64),
    generation INTEGER NOT NULL CHECK (generation >= 1),
    kind TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    result_json TEXT NOT NULL,
    event_seq INTEGER NOT NULL CHECK (event_seq >= 1),
    created_at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS synoe_tasks (
    task_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    goal_id TEXT NOT NULL,
    logical_work_key TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    control_state TEXT NOT NULL,
    terminal_state TEXT NOT NULL,
    delivery_status TEXT NOT NULL,
    record_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE (run_id, project_id, goal_id, logical_work_key)
);
CREATE TABLE IF NOT EXISTS synoe_op_intents (
    op_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    intent_kind TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    digest_before TEXT,
    expected_digest_after TEXT,
    status TEXT NOT NULL CHECK (status IN (
        'recorded', 'unknown_pending', 'verified_not_written', 'verified_applied', 'conflict'
    )),
    observation_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    FOREIGN KEY (task_id) REFERENCES synoe_tasks(task_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS synoe_events (
    run_id TEXT NOT NULL,
    event_seq INTEGER NOT NULL CHECK (event_seq >= 1),
    generation INTEGER NOT NULL CHECK (generation >= 1),
    event_kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, event_seq)
);
CREATE TABLE IF NOT EXISTS synoe_cursors (
    subscriber_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    last_event_seq INTEGER NOT NULL CHECK (last_event_seq >= 0),
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (subscriber_id, run_id)
);
CREATE TABLE IF NOT EXISTS synoe_overhead_records (
    record_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    execution_path TEXT NOT NULL,
    planning_json TEXT NOT NULL,
    memory_json TEXT NOT NULL,
    tools_json TEXT NOT NULL,
    isolation_json TEXT NOT NULL,
    verification_json TEXT NOT NULL,
    route_ms INTEGER,
    plan_ms INTEGER,
    execute_ms INTEGER,
    verify_ms INTEGER,
    total_ms INTEGER,
    extra_planning_requests INTEGER NOT NULL CHECK (extra_planning_requests >= 0),
    outbound_send_count INTEGER NOT NULL CHECK (outbound_send_count >= 0),
    content_refs_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);
"#;

/// Errors returned by [`crate::synoe_control::SynoeControlStore`].
#[derive(Debug, Error)]
pub enum SynoeStoreError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("protocol validation error: {0}")]
    Protocol(#[from] SynoeProtocolError),
    #[error("state machine error: {0}")]
    State(#[from] SynoeStateError),
    #[error("cursor error: {0}")]
    Cursor(#[from] CursorError),
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("stale generation: caller={caller}, current={current}")]
    StaleGeneration { caller: u64, current: u64 },
    #[error(
        "command_id `{command_id}` conflict: digest mismatch ({existing_sha256} != {incoming_sha256})"
    )]
    CommandConflict {
        command_id: String,
        existing_sha256: String,
        incoming_sha256: String,
    },
    #[error("task not found: {task_id}")]
    TaskNotFound { task_id: String },
    #[error("operation intent not found: {op_id}")]
    IntentNotFound { op_id: String },
    #[error("invalid envelope payload: {reason}")]
    InvalidPayload { reason: String },
    #[error("overhead record rejected at `{field}`: {reason}")]
    OverheadRejected { field: String, reason: String },
    #[error("integer out of SQLite i64 range for {context}: {value}")]
    IntegerOutOfRange { context: &'static str, value: u64 },
    #[error("arithmetic overflow while updating {0}")]
    ArithmeticOverflow(&'static str),
}

impl SynoeStoreError {
    /// Returns `true` when this error reflects a SQLite write/I/O/read-only storage fault.
    #[must_use]
    pub fn is_storage_fault(&self) -> bool {
        match self {
            Self::Sqlite(_) => true,
            Self::Store(err) => {
                err.is_busy_or_locked() || err.is_read_only() || matches!(err, StoreError::Io(_))
            }
            _ => false,
        }
    }
}

/// Whether `apply_envelope` executed freshly or replayed a committed command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandApplyStatus {
    Applied,
    IdempotentReplay,
}

/// Outcome returned by [`crate::synoe_control::SynoeControlStore::apply_envelope`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct SynoeCommandResult {
    pub status: CommandApplyStatus,
    pub command_id: String,
    pub kind: String,
    pub run_id: String,
    pub task_id: String,
    pub generation: u64,
    pub event_seq: u64,
    pub deduplicated: bool,
    pub control_state: String,
    pub terminal_state: String,
    pub delivery_status: String,
}

/// Per-intent classification recorded during restart recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RecoveredIntentOutcome {
    pub op_id: String,
    pub task_id: String,
    pub new_status: String,
    pub observation: VerificationObservation,
}

/// Summary report returned by restart recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct RecoveryReport {
    pub previous_epoch: u64,
    pub new_epoch: u64,
    pub awaiting_resume_tasks: Vec<String>,
    pub verified_not_written: Vec<String>,
    pub verified_applied: Vec<String>,
    pub conflicted_intents: Vec<String>,
    pub still_unknown_intents: Vec<String>,
    pub observations: Vec<RecoveredIntentOutcome>,
    pub auto_consumed: bool,
}

/// Replay and state-consistency audit report for a control-plane run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct ReplayConsistencyReport {
    pub run_id: String,
    pub event_count: usize,
    pub command_count: usize,
    pub epoch: u64,
    pub epoch_stopped: bool,
    pub stop_gate_stopped: bool,
    pub stop_events_count: usize,
    pub tasks_checked: usize,
    pub consistent: bool,
    pub issues: Vec<String>,
}

pub(super) fn to_i64(context: &'static str, value: u64) -> Result<i64, SynoeStoreError> {
    i64::try_from(value).map_err(|_| SynoeStoreError::IntegerOutOfRange { context, value })
}

pub(super) fn opt_to_i64(
    context: &'static str,
    value: Option<u64>,
) -> Result<Option<i64>, SynoeStoreError> {
    value.map(|v| to_i64(context, v)).transpose()
}

pub(super) fn opt_from_i64(value: Option<i64>) -> Option<u64> {
    value.and_then(|v| u64::try_from(v).ok())
}

pub(super) fn ser_json<T: Serialize>(value: &T) -> Result<String, SynoeStoreError> {
    serde_json::to_string(value).map_err(|e| SynoeStoreError::Serialization(e.to_string()))
}

pub(super) fn de_json<T: for<'de> Deserialize<'de>>(text: &str) -> Result<T, SynoeStoreError> {
    serde_json::from_str(text).map_err(|e| SynoeStoreError::Serialization(e.to_string()))
}

pub(super) fn delivery_status_label(status: DeliveryStatus) -> &'static str {
    match status {
        DeliveryStatus::Pending => "pending",
        DeliveryStatus::Delivered => "delivered",
        DeliveryStatus::Failed => "failed",
        DeliveryStatus::RolledBack => "rolled_back",
        DeliveryStatus::Blocked => "blocked",
    }
}

pub(super) fn terminal_state_label(state: &SynoeTerminalState) -> &'static str {
    match state {
        SynoeTerminalState::Active => "active",
        SynoeTerminalState::CandidateAccepted { .. } => "candidate_accepted",
        SynoeTerminalState::ArtifactExported { .. } => "artifact_exported",
        SynoeTerminalState::MergedAndDelivered { .. } => "merged_and_delivered",
        SynoeTerminalState::Failed { .. } => "failed",
        SynoeTerminalState::Cancelled { .. } => "cancelled",
    }
}

pub(super) fn intent_status_db_label(status: IntentStatus) -> &'static str {
    match status {
        IntentStatus::Pending => "recorded",
        IntentStatus::Unknown => "unknown_pending",
        IntentStatus::VerifiedNotWritten => "verified_not_written",
        IntentStatus::VerifiedApplied => "verified_applied",
        IntentStatus::Conflict => "conflict",
    }
}

pub(super) fn parse_intent_status_db(label: &str) -> Result<IntentStatus, SynoeStoreError> {
    match label {
        "recorded" => Ok(IntentStatus::Pending),
        "unknown_pending" => Ok(IntentStatus::Unknown),
        "verified_not_written" => Ok(IntentStatus::VerifiedNotWritten),
        "verified_applied" => Ok(IntentStatus::VerifiedApplied),
        "conflict" => Ok(IntentStatus::Conflict),
        other => Err(SynoeStoreError::InvalidPayload {
            reason: format!("unknown intent status `{other}`"),
        }),
    }
}

pub(super) fn parse_intent_kind(s: &str) -> Result<IntentKind, SynoeStoreError> {
    match s {
        "file_write" => Ok(IntentKind::FileWrite),
        "artifact_export" => Ok(IntentKind::ArtifactExport),
        "git_merge" => Ok(IntentKind::GitMerge),
        "external_api_call" => Ok(IntentKind::ExternalApiCall),
        "model_send" => Ok(IntentKind::ModelSend),
        other => Err(SynoeStoreError::InvalidPayload {
            reason: format!("unknown intent_kind `{other}`"),
        }),
    }
}

pub(super) fn intent_kind_label(kind: IntentKind) -> &'static str {
    match kind {
        IntentKind::FileWrite => "file_write",
        IntentKind::ArtifactExport => "artifact_export",
        IntentKind::GitMerge => "git_merge",
        IntentKind::ExternalApiCall => "external_api_call",
        IntentKind::ModelSend => "model_send",
    }
}

pub(super) fn parse_milestone_stage(s: &str) -> Result<MilestoneStage, SynoeStoreError> {
    match s {
        "execution_completed" => Ok(MilestoneStage::ExecutionCompleted),
        "candidate_produced" => Ok(MilestoneStage::CandidateProduced),
        "tests_passed" => Ok(MilestoneStage::TestsPassed),
        "review_passed" => Ok(MilestoneStage::ReviewPassed),
        "acceptance_passed" => Ok(MilestoneStage::AcceptancePassed),
        "delivered_or_exported" => Ok(MilestoneStage::DeliveredOrExported),
        other => Err(SynoeStoreError::InvalidPayload {
            reason: format!("unknown milestone `{other}`"),
        }),
    }
}

pub(super) fn execution_path_label(path: ExecutionPath) -> &'static str {
    match path {
        ExecutionPath::InstantChat => "instant_chat",
        ExecutionPath::LightweightDev => "lightweight_dev",
        ExecutionPath::CollaborativeDev => "collaborative_dev",
        ExecutionPath::LongRunningAutonomous => "long_running_autonomous",
    }
}

pub(super) fn parse_observation(
    payload: &serde_json::Map<String, Value>,
) -> Result<VerificationObservation, SynoeStoreError> {
    let obs = payload
        .get("observation")
        .and_then(Value::as_str)
        .ok_or_else(|| SynoeStoreError::InvalidPayload {
            reason: "missing string field `observation`".into(),
        })?;
    let get_str = |k: &str| {
        payload
            .get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    match obs {
        "not_written" => Ok(VerificationObservation::NotWritten),
        "applied" => Ok(VerificationObservation::Applied {
            observed_digest: get_str("observed_digest"),
        }),
        "conflict" => Ok(VerificationObservation::Conflict {
            expected_digest: get_str("expected_digest"),
            observed_digest: get_str("observed_digest"),
        }),
        "unknown" => Ok(VerificationObservation::Unknown {
            reason: payload
                .get("reason")
                .or_else(|| payload.get("evidence"))
                .and_then(Value::as_str)
                .unwrap_or("unspecified")
                .to_string(),
        }),
        other => Err(SynoeStoreError::InvalidPayload {
            reason: format!("unknown observation `{other}`"),
        }),
    }
}

pub(super) fn parse_delivery_contract(
    env: &SynoeEnvelope,
) -> Result<(DeliveryContract, String), SynoeStoreError> {
    let cv = env
        .contract_version
        .clone()
        .unwrap_or_else(|| axon_core::SYNOE_CONTRACT_VERSION.to_string());
    let contract = match env
        .payload
        .get("delivery_contract")
        .and_then(Value::as_str)
        .unwrap_or("candidate_only")
    {
        "artifact_only" => DeliveryContract::ArtifactOnly {
            contract_version: cv.clone(),
        },
        "merge_to_branch" => DeliveryContract::MergeToBranch {
            target_branch: env
                .payload
                .get("target_branch")
                .and_then(Value::as_str)
                .unwrap_or("main")
                .to_string(),
        },
        "candidate_only" => DeliveryContract::CandidateOnly,
        other => {
            return Err(SynoeStoreError::InvalidPayload {
                reason: format!("unknown delivery_contract `{other}`"),
            });
        }
    };
    Ok((contract, cv))
}

pub(super) fn read_epoch_row(conn: &Connection) -> Result<(u64, bool), SynoeStoreError> {
    let row: Option<(i64, i64)> = conn
        .query_row(
            "SELECT epoch, stopped FROM synoe_epochs WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(row.map_or((1, false), |(e, s)| {
        (u64::try_from(e).unwrap_or(1).max(1), s != 0)
    }))
}

pub(super) fn has_halted_unfinished_task(conn: &Connection) -> Result<bool, SynoeStoreError> {
    let found: Option<i64> = conn
        .query_row("SELECT 1 FROM synoe_tasks WHERE terminal_state = 'active' AND control_state != 'ready' LIMIT 1", [], |r| r.get(0))
        .optional()?;
    Ok(found.is_some())
}

pub(super) fn upsert_epoch_stopped(
    tx: &Transaction<'_>,
    epoch: u64,
    stopped: bool,
    now_ms: u64,
) -> Result<(), SynoeStoreError> {
    tx.execute(
        "INSERT INTO synoe_epochs (id, epoch, stopped, updated_at_ms) VALUES (1, ?1, ?2, ?3)
         ON CONFLICT(id) DO UPDATE SET epoch = MAX(synoe_epochs.epoch, excluded.epoch),
         stopped = excluded.stopped, updated_at_ms = excluded.updated_at_ms",
        params![
            to_i64("epoch", epoch)?,
            i64::from(stopped),
            to_i64("now_ms", now_ms)?
        ],
    )?;
    Ok(())
}

pub(super) fn append_event(
    tx: &Transaction<'_>,
    run_id: &str,
    generation: u64,
    event_kind: &str,
    payload: &Value,
    created_at_ms: u64,
) -> Result<u64, SynoeStoreError> {
    let max_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(event_seq), 0) FROM synoe_events WHERE run_id = ?1",
        params![run_id],
        |r| r.get(0),
    )?;
    let next_seq = u64::try_from(max_seq)
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(SynoeStoreError::ArithmeticOverflow("event_seq"))?;
    tx.execute(
        "INSERT INTO synoe_events (run_id, event_seq, generation, event_kind, payload_json, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![run_id, to_i64("event_seq", next_seq)?, to_i64("generation", generation)?, event_kind, ser_json(payload)?, to_i64("created_at_ms", created_at_ms)?],
    )?;
    Ok(next_seq)
}

pub(super) fn lookup_command_row(
    conn: &Connection,
    command_id: &str,
) -> Result<Option<(String, String)>, SynoeStoreError> {
    Ok(conn
        .query_row(
            "SELECT request_sha256, result_json FROM synoe_commands WHERE command_id = ?1",
            params![command_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?)
}

pub(super) fn load_task_record_conn(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<(String, ManagedTaskRecord)>, SynoeStoreError> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT run_id, record_json FROM synoe_tasks WHERE task_id = ?1",
            params![task_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(run_id, s)| Ok((run_id, de_json(&s)?)))
        .transpose()
}

pub(super) fn is_reconciled_stop_replay(
    stored_sha: &str,
    stored_json: &str,
    env: &SynoeEnvelope,
    cmd_kind: ManagedCommandKind,
    run_id: &str,
) -> Result<Option<SynoeCommandResult>, SynoeStoreError> {
    if stored_sha != RECONCILED_STOP_NO_DIGEST_SHA256 {
        return Ok(None);
    }
    if cmd_kind != ManagedCommandKind::StopExecution {
        return Ok(None);
    }
    let mut replay: SynoeCommandResult = de_json(stored_json)?;
    if replay.run_id == run_id && replay.generation == env.generation {
        replay.status = CommandApplyStatus::IdempotentReplay;
        return Ok(Some(replay));
    }
    Ok(None)
}

pub(super) fn stop_tasks_for_reconcile(
    tx: &Transaction<'_>,
    run_id: &str,
    target_task_id: Option<&str>,
    target_epoch: u64,
    now_ms: u64,
) -> Result<(String, String, String, String), SynoeStoreError> {
    let task_rows: Vec<(String, String)> = match target_task_id {
        Some(tid) => {
            let mut stmt = tx.prepare(
                "SELECT task_id, record_json FROM synoe_tasks WHERE task_id = ?1 AND run_id = ?2",
            )?;
            stmt.query_map(params![tid, run_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        }
        None => {
            let mut stmt = tx.prepare(
                "SELECT task_id, record_json FROM synoe_tasks WHERE run_id = ?1 ORDER BY task_id ASC",
            )?;
            stmt.query_map(params![run_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        }
    };
    let mut primary: Option<(String, String, String, String)> = None;
    for (_tid, rec_json) in task_rows {
        let mut rec: ManagedTaskRecord = de_json(&rec_json)?;
        if !rec.terminal_state.is_terminal() {
            ManagedTaskStateMachine::request_stop_checked(&mut rec, target_epoch)?;
            save_task_record(tx, &rec, now_ms)?;
        }
        if primary.is_none() {
            primary = Some((
                rec.task_id.clone(),
                rec.control_state.label().to_string(),
                terminal_state_label(&rec.terminal_state).to_string(),
                delivery_status_label(rec.four_state.delivery_status).to_string(),
            ));
        }
    }
    Ok(primary.unwrap_or_else(|| {
        (
            target_task_id.unwrap_or("").to_string(),
            "stopping".to_string(),
            "active".to_string(),
            "pending".to_string(),
        )
    }))
}

pub(super) fn has_persisted_stop_record(
    conn: &Connection,
    run_id: &str,
    command_id: Option<&str>,
    min_epoch: u64,
) -> Result<bool, SynoeStoreError> {
    if let Some(cid) = command_id {
        let found: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM synoe_commands
                 WHERE command_id = ?1 AND run_id = ?2 AND kind = 'stop_execution'
                 LIMIT 1",
                params![cid, run_id],
                |r| r.get(0),
            )
            .optional()?;
        if found.is_some() {
            return Ok(true);
        }
    }
    let ev_found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM synoe_events
             WHERE run_id = ?1 AND event_kind IN ('stop_execution', 'stop_recorded')
               AND generation >= ?2
             LIMIT 1",
            params![run_id, to_i64("min_epoch", min_epoch)?],
            |r| r.get(0),
        )
        .optional()?;
    Ok(ev_found.is_some())
}

pub(super) fn load_task_scope(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<ManagedScope>, SynoeStoreError> {
    let s: Option<String> = conn
        .query_row(
            "SELECT record_json FROM synoe_tasks WHERE task_id = ?1",
            params![task_id],
            |r| r.get(0),
        )
        .optional()?;
    match s {
        Some(text) => {
            let rec: ManagedTaskRecord = de_json(&text)?;
            Ok(rec.scope)
        }
        None => Ok(None),
    }
}

pub(super) fn load_task_record(
    tx: &Transaction<'_>,
    task_id: &str,
) -> Result<Option<(String, ManagedTaskRecord)>, SynoeStoreError> {
    let row: Option<(String, String)> = tx
        .query_row(
            "SELECT run_id, record_json FROM synoe_tasks WHERE task_id = ?1",
            params![task_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(run_id, s)| Ok((run_id, de_json(&s)?)))
        .transpose()
}

pub(super) fn save_task_record(
    tx: &Transaction<'_>,
    rec: &ManagedTaskRecord,
    updated_at_ms: u64,
) -> Result<(), SynoeStoreError> {
    tx.execute(
        "UPDATE synoe_tasks SET generation = ?2, control_state = ?3, terminal_state = ?4,
         delivery_status = ?5, record_json = ?6, updated_at_ms = ?7 WHERE task_id = ?1",
        params![
            rec.task_id,
            to_i64("generation", rec.generation)?,
            rec.control_state.label(),
            terminal_state_label(&rec.terminal_state),
            delivery_status_label(rec.four_state.delivery_status),
            ser_json(rec)?,
            to_i64("updated_at_ms", updated_at_ms)?
        ],
    )?;
    Ok(())
}

pub(super) fn query_unresolved_intents(
    conn: &Connection,
) -> Result<Vec<(String, OperationIntent)>, SynoeStoreError> {
    let mut stmt = conn.prepare(
        "SELECT run_id, op_id, task_id, attempt_id, generation, intent_kind, target_ref,
                digest_before, expected_digest_after, status, created_at_ms, updated_at_ms
         FROM synoe_op_intents WHERE status IN ('recorded', 'unknown_pending')
         ORDER BY created_at_ms ASC, op_id ASC",
    )?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, i64>(10)?,
                r.get::<_, i64>(11)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(
                run_id,
                op_id,
                task_id,
                attempt_id,
                gen_i,
                kind_s,
                target_ref,
                digest_before,
                expected_digest_after,
                status_s,
                c_ms,
                u_ms,
            )| {
                Ok((
                    run_id,
                    OperationIntent {
                        op_id,
                        task_id,
                        attempt_id,
                        generation: u64::try_from(gen_i).unwrap_or(1).max(1),
                        kind: parse_intent_kind(&kind_s)?,
                        target_ref,
                        digest_before,
                        expected_digest_after,
                        status: parse_intent_status_db(&status_s)?,
                        created_at_ms: u64::try_from(c_ms).unwrap_or(0),
                        updated_at_ms: u64::try_from(u_ms).unwrap_or(0),
                    },
                ))
            },
        )
        .collect()
}

pub(super) fn query_events_range(
    conn: &Connection,
    run_id: &str,
    after_seq: u64,
    through_seq: u64,
) -> Result<Vec<EventRecord>, SynoeStoreError> {
    let mut stmt = conn.prepare(
        "SELECT run_id, event_seq, generation, event_kind, payload_json, created_at_ms
         FROM synoe_events WHERE run_id = ?1 AND event_seq > ?2 AND event_seq <= ?3 ORDER BY event_seq ASC",
    )?;
    let rows = stmt
        .query_map(
            params![
                run_id,
                to_i64("after_seq", after_seq)?,
                to_i64("through_seq", through_seq)?
            ],
            |r| {
                Ok(EventRecord {
                    run_id: r.get(0)?,
                    event_seq: u64::try_from(r.get::<_, i64>(1)?).unwrap_or(0),
                    generation: u64::try_from(r.get::<_, i64>(2)?).unwrap_or(1),
                    event_kind: r.get(3)?,
                    payload_json: r.get(4)?,
                    created_at_ms: u64::try_from(r.get::<_, i64>(5)?).unwrap_or(0),
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn build_snapshot_at_seq(
    conn: &Connection,
    run_id: &str,
    snapshot_seq: u64,
    epoch: u64,
) -> Result<String, SynoeStoreError> {
    let event_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM synoe_events WHERE run_id = ?1 AND event_seq <= ?2",
        params![run_id, to_i64("snapshot_seq", snapshot_seq)?],
        |r| r.get(0),
    )?;
    let mut stmt = conn.prepare("SELECT task_id, control_state, terminal_state, delivery_status, generation FROM synoe_tasks WHERE run_id = ?1 ORDER BY task_id ASC")?;
    let tasks: Vec<Value> = stmt
        .query_map(params![run_id], |r| {
            Ok(
                json!({ "task_id": r.get::<_, String>(0)?, "control_state": r.get::<_, String>(1)?,
            "terminal_state": r.get::<_, String>(2)?, "delivery_status": r.get::<_, String>(3)?,
            "generation": r.get::<_, i64>(4)? }),
            )
        })?
        .collect::<Result<Vec<_>, _>>()?;
    ser_json(
        &json!({ "run_id": run_id, "snapshot_seq": snapshot_seq, "epoch": epoch, "events_compacted": event_count, "tasks": tasks }),
    )
}

pub(super) fn overhead_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<OverheadRecord> {
    let path = match r.get::<_, String>(3)?.as_str() {
        "instant_chat" => ExecutionPath::InstantChat,
        "collaborative_dev" => ExecutionPath::CollaborativeDev,
        "long_running_autonomous" => ExecutionPath::LongRunningAutonomous,
        _ => ExecutionPath::LightweightDev,
    };
    let dec = |idx: usize| -> rusqlite::Result<ComponentDecision> {
        Ok(
            de_json(&r.get::<_, String>(idx)?).unwrap_or(ComponentDecision::Skipped {
                reason: "decode_error".into(),
            }),
        )
    };
    Ok(OverheadRecord {
        record_id: r.get(0)?,
        run_id: r.get(1)?,
        task_id: r.get(2)?,
        execution_path: path,
        planning: dec(4)?,
        memory: dec(5)?,
        tools: dec(6)?,
        isolation: dec(7)?,
        verification: dec(8)?,
        durations_ms: StageDurationsMs {
            route_ms: opt_from_i64(r.get(9)?),
            plan_ms: opt_from_i64(r.get(10)?),
            execute_ms: opt_from_i64(r.get(11)?),
            verify_ms: opt_from_i64(r.get(12)?),
            total_ms: opt_from_i64(r.get(13)?),
        },
        extra_planning_requests: u32::try_from(r.get::<_, i64>(14)?).unwrap_or(0),
        outbound_send_count: u32::try_from(r.get::<_, i64>(15)?).unwrap_or(0),
        content_refs: de_json(&r.get::<_, String>(16)?).unwrap_or_default(),
        created_at_ms: u64::try_from(r.get::<_, i64>(17)?).unwrap_or(0),
    })
}
