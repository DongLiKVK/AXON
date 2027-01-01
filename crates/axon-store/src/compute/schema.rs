//! Standalone SQLite WAL schema (`aecp_*` tables) and shared codecs for `axon-store::compute`.

use axon_core::compute::{
    ComputeError, ComputeLease, LeaseState, ResourceState, SchedulingPolicy, StateTransitionRecord,
};
use rusqlite::{Connection, ErrorCode, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::registry::{blocking_gpu_claims, load_gpu, save_gpu};

/// Standalone AECP V1.0 schema using exclusively `aecp_*` tables.
///
/// Decoupled from the existing 16 kernel tables so `replay_verify` is completely untouched.
pub const AECP_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS aecp_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    fencing_token INTEGER NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    policy_json TEXT NOT NULL,
    scheduler_paused INTEGER NOT NULL DEFAULT 0 CHECK (scheduler_paused IN (0, 1)),
    background_enabled INTEGER NOT NULL DEFAULT 1 CHECK (background_enabled IN (0, 1)),
    updated_at_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS aecp_nodes (
    node_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    maintenance_mode INTEGER NOT NULL CHECK (maintenance_mode IN (0, 1)),
    power_controllable INTEGER NOT NULL CHECK (power_controllable IN (0, 1)),
    last_heartbeat_ms INTEGER NOT NULL CHECK (last_heartbeat_ms >= 0),
    generation INTEGER NOT NULL CHECK (generation >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_gpus (
    gpu_uuid TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    state TEXT NOT NULL,
    vram_total_mib INTEGER NOT NULL CHECK (vram_total_mib >= 0),
    vram_available_mib INTEGER NOT NULL CHECK (vram_available_mib >= 0),
    reserved_vram_mib INTEGER NOT NULL DEFAULT 0 CHECK (reserved_vram_mib >= 0),
    health_score INTEGER NOT NULL CHECK (health_score >= 0 AND health_score <= 100),
    generation INTEGER NOT NULL CHECK (generation >= 0),
    last_heartbeat_ms INTEGER NOT NULL CHECK (last_heartbeat_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_models (
    model_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    vram_mib INTEGER NOT NULL CHECK (vram_mib >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_state_transitions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    entity_kind TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL CHECK (timestamp_ms >= 0),
    reason TEXT NOT NULL,
    task_id TEXT,
    lease_id TEXT,
    source TEXT NOT NULL,
    verified INTEGER NOT NULL CHECK (verified IN (0, 1))
);

CREATE TABLE IF NOT EXISTS aecp_leases (
    lease_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    node_id TEXT NOT NULL,
    caller TEXT NOT NULL,
    expires_at_ms INTEGER NOT NULL CHECK (expires_at_ms >= 0),
    grace_deadline_ms INTEGER NOT NULL CHECK (grace_deadline_ms >= 0),
    generation INTEGER NOT NULL CHECK (generation >= 1),
    fencing_token INTEGER NOT NULL UNIQUE CHECK (fencing_token >= 1),
    worker_release_acked INTEGER NOT NULL DEFAULT 0 CHECK (worker_release_acked IN (0, 1)),
    idempotency_key TEXT,
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_lease_gpus (
    lease_id TEXT NOT NULL,
    gpu_uuid TEXT NOT NULL,
    exclusive INTEGER NOT NULL CHECK (exclusive IN (0, 1)),
    reserved_vram_mib INTEGER NOT NULL CHECK (reserved_vram_mib >= 0),
    PRIMARY KEY (lease_id, gpu_uuid),
    FOREIGN KEY (lease_id) REFERENCES aecp_leases(lease_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS aecp_idempotency (
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_sha256 TEXT NOT NULL CHECK (length(request_sha256) = 64),
    response_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0),
    PRIMARY KEY (scope, idempotency_key)
);

CREATE TABLE IF NOT EXISTS aecp_jobs (
    job_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    project_id TEXT NOT NULL,
    caller TEXT NOT NULL,
    priority INTEGER NOT NULL CHECK (priority >= 0 AND priority <= 5),
    created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0),
    updated_at_ms INTEGER NOT NULL CHECK (updated_at_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_receipts (
    receipt_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    caller TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    result_digest TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL CHECK (length(payload_sha256) = 64),
    verdict TEXT NOT NULL,
    accepted_at_ms INTEGER NOT NULL CHECK (accepted_at_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_queued_requests (
    job_id TEXT PRIMARY KEY,
    request_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0)
);

CREATE TABLE IF NOT EXISTS aecp_device_verifications (
    verification_id TEXT PRIMARY KEY,
    lease_id TEXT,
    job_id TEXT,
    node_id TEXT,
    status TEXT NOT NULL,
    verified INTEGER NOT NULL CHECK (verified IN (0, 1)),
    verified_at_ms INTEGER NOT NULL CHECK (verified_at_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_gpu_recoveries (
    recovery_id TEXT PRIMARY KEY,
    gpu_uuid TEXT NOT NULL,
    node_id TEXT NOT NULL,
    verified INTEGER NOT NULL CHECK (verified IN (0, 1)),
    verified_at_ms INTEGER NOT NULL CHECK (verified_at_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_timeline_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL CHECK (timestamp_ms >= 0),
    job_id TEXT,
    lease_id TEXT,
    gpu_uuid TEXT,
    node_id TEXT,
    run_id TEXT,
    round_id TEXT,
    case_id TEXT,
    detail_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_active_context (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    run_id TEXT,
    round_id TEXT,
    case_id TEXT,
    updated_at_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS aecp_receipt_audits (
    audit_id TEXT PRIMARY KEY,
    receipt_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    chunk_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    error_code TEXT,
    timestamp_ms INTEGER NOT NULL CHECK (timestamp_ms >= 0),
    record_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS aecp_metrics_counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS aecp_perf_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    observation_id TEXT NOT NULL UNIQUE,
    node_id TEXT NOT NULL,
    gpu_model TEXT NOT NULL,
    workload_type TEXT NOT NULL,
    model_id TEXT,
    recorded_at_ms INTEGER NOT NULL CHECK (recorded_at_ms >= 0),
    duration_ms INTEGER NOT NULL CHECK (duration_ms >= 0),
    peak_vram_mib INTEGER NOT NULL CHECK (peak_vram_mib >= 0),
    power_watts INTEGER,
    ok INTEGER NOT NULL CHECK (ok IN (0, 1)),
    oom INTEGER NOT NULL CHECK (oom IN (0, 1))
);

CREATE INDEX IF NOT EXISTS idx_aecp_nodes_state ON aecp_nodes(state);
CREATE INDEX IF NOT EXISTS idx_aecp_gpus_node_id ON aecp_gpus(node_id);
CREATE INDEX IF NOT EXISTS idx_aecp_gpus_state ON aecp_gpus(state);
CREATE INDEX IF NOT EXISTS idx_aecp_transitions_entity
    ON aecp_state_transitions(entity_kind, entity_id, timestamp_ms DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_aecp_leases_state ON aecp_leases(state);
CREATE INDEX IF NOT EXISTS idx_aecp_leases_node_id ON aecp_leases(node_id);
CREATE INDEX IF NOT EXISTS idx_aecp_leases_caller ON aecp_leases(caller);
CREATE INDEX IF NOT EXISTS idx_aecp_leases_expires ON aecp_leases(expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_aecp_leases_idempotency_key ON aecp_leases(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_aecp_lease_gpus_gpu ON aecp_lease_gpus(gpu_uuid);
CREATE INDEX IF NOT EXISTS idx_aecp_jobs_state ON aecp_jobs(state);
CREATE INDEX IF NOT EXISTS idx_aecp_jobs_project ON aecp_jobs(project_id);
CREATE INDEX IF NOT EXISTS idx_aecp_jobs_caller ON aecp_jobs(caller);
CREATE INDEX IF NOT EXISTS idx_aecp_jobs_priority_created ON aecp_jobs(priority, created_at_ms);
CREATE INDEX IF NOT EXISTS idx_aecp_receipts_job_id
    ON aecp_receipts(job_id, accepted_at_ms ASC, receipt_id ASC);
CREATE INDEX IF NOT EXISTS idx_aecp_receipts_lease_id ON aecp_receipts(lease_id);
CREATE INDEX IF NOT EXISTS idx_aecp_receipts_project_caller
    ON aecp_receipts(project_id, caller);
CREATE INDEX IF NOT EXISTS idx_aecp_receipts_chunk_attempt
    ON aecp_receipts(chunk_id, attempt_id);
CREATE INDEX IF NOT EXISTS idx_aecp_receipts_job_chunk
    ON aecp_receipts(job_id, chunk_id);
CREATE INDEX IF NOT EXISTS idx_aecp_receipt_audits_job ON aecp_receipt_audits(job_id);
CREATE INDEX IF NOT EXISTS idx_aecp_receipt_audits_receipt ON aecp_receipt_audits(receipt_id);
CREATE INDEX IF NOT EXISTS idx_aecp_receipt_audits_verdict ON aecp_receipt_audits(verdict);
CREATE INDEX IF NOT EXISTS idx_aecp_device_verif_lease ON aecp_device_verifications(lease_id);
CREATE INDEX IF NOT EXISTS idx_aecp_device_verif_job ON aecp_device_verifications(job_id);
CREATE INDEX IF NOT EXISTS idx_aecp_device_verif_status ON aecp_device_verifications(status);
CREATE INDEX IF NOT EXISTS idx_aecp_gpu_recov_gpu ON aecp_gpu_recoveries(gpu_uuid);
CREATE INDEX IF NOT EXISTS idx_aecp_gpu_recov_node ON aecp_gpu_recoveries(node_id);
CREATE INDEX IF NOT EXISTS idx_aecp_timeline_ts ON aecp_timeline_events(timestamp_ms ASC, id ASC);
CREATE INDEX IF NOT EXISTS idx_aecp_timeline_job ON aecp_timeline_events(job_id);
CREATE INDEX IF NOT EXISTS idx_aecp_timeline_lease ON aecp_timeline_events(lease_id);
CREATE INDEX IF NOT EXISTS idx_aecp_timeline_gpu ON aecp_timeline_events(gpu_uuid);
CREATE INDEX IF NOT EXISTS idx_aecp_perf_lookup
    ON aecp_perf_observations(node_id, gpu_model, workload_type, recorded_at_ms DESC);
"#;

/// Initializes all `aecp_*` tables, runs idempotent V1.0 -> V1.0.1 migrations, and seeds `aecp_meta`.
pub fn init_schema(conn: &Connection) -> Result<(), ComputeError> {
    conn.execute_batch(AECP_SCHEMA_SQL).map_err(sqlite_err)?;
    migrate_drop_global_lease_idempotency_unique(conn)?;
    migrate_timeline_context_columns(conn)?;
    let default_policy = ser_json(&SchedulingPolicy::default())?;
    conn.execute(
        "INSERT OR IGNORE INTO aecp_meta \
         (id, fencing_token, policy_json, scheduler_paused, background_enabled, updated_at_ms) \
         VALUES (1, 0, ?1, 0, 1, 0)",
        params![default_policy],
    )
    .map_err(sqlite_err)?;
    conn.execute(
        "INSERT OR IGNORE INTO aecp_active_context \
         (id, run_id, round_id, case_id, updated_at_ms) \
         VALUES (1, NULL, NULL, NULL, 0)",
        [],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

/// Safely adds `case_id`, `run_id`, and `round_id` TEXT columns to legacy `aecp_timeline_events`.
fn migrate_timeline_context_columns(conn: &Connection) -> Result<(), ComputeError> {
    let mut stmt = conn
        .prepare("PRAGMA table_info(aecp_timeline_events)")
        .map_err(sqlite_err)?;
    let existing: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(sqlite_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_err)?;
    drop(stmt);
    for col in ["case_id", "run_id", "round_id"] {
        if existing.iter().any(|c| c == col) {
            continue;
        }
        let sql = format!("ALTER TABLE aecp_timeline_events ADD COLUMN {col} TEXT");
        match conn.execute(&sql, []) {
            Ok(_) => {}
            Err(err) if err.to_string().to_ascii_lowercase().contains("duplicate column") => {}
            Err(err) => return Err(sqlite_err(err)),
        }
    }
    Ok(())
}

/// Drops the legacy global `UNIQUE` constraint on `aecp_leases.idempotency_key` if present.
///
/// Cross-project uniqueness is enforced in `aecp_idempotency(scope, idempotency_key)` instead.
fn migrate_drop_global_lease_idempotency_unique(conn: &Connection) -> Result<(), ComputeError> {
    let table_sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'aecp_leases'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(sqlite_err)?;
    let Some(sql) = table_sql else {
        return Ok(());
    };
    let normalized = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if !normalized.contains("idempotency_key text unique") {
        return Ok(());
    }
    conn.execute_batch(
        "PRAGMA foreign_keys = OFF;
         BEGIN IMMEDIATE;
         CREATE TABLE aecp_leases_v101 (
             lease_id TEXT PRIMARY KEY,
             state TEXT NOT NULL,
             node_id TEXT NOT NULL,
             caller TEXT NOT NULL,
             expires_at_ms INTEGER NOT NULL CHECK (expires_at_ms >= 0),
             grace_deadline_ms INTEGER NOT NULL CHECK (grace_deadline_ms >= 0),
             generation INTEGER NOT NULL CHECK (generation >= 1),
             fencing_token INTEGER NOT NULL UNIQUE CHECK (fencing_token >= 1),
             worker_release_acked INTEGER NOT NULL DEFAULT 0 CHECK (worker_release_acked IN (0, 1)),
             idempotency_key TEXT,
             record_json TEXT NOT NULL
         );
         INSERT INTO aecp_leases_v101
             (lease_id, state, node_id, caller, expires_at_ms, grace_deadline_ms, generation,
              fencing_token, worker_release_acked, idempotency_key, record_json)
         SELECT lease_id, state, node_id, caller, expires_at_ms, grace_deadline_ms, generation,
                fencing_token, worker_release_acked, idempotency_key, record_json
         FROM aecp_leases;
         DROP TABLE aecp_leases;
         ALTER TABLE aecp_leases_v101 RENAME TO aecp_leases;
         CREATE INDEX IF NOT EXISTS idx_aecp_leases_state ON aecp_leases(state);
         CREATE INDEX IF NOT EXISTS idx_aecp_leases_node_id ON aecp_leases(node_id);
         CREATE INDEX IF NOT EXISTS idx_aecp_leases_caller ON aecp_leases(caller);
         CREATE INDEX IF NOT EXISTS idx_aecp_leases_expires ON aecp_leases(expires_at_ms);
         CREATE INDEX IF NOT EXISTS idx_aecp_leases_idempotency_key ON aecp_leases(idempotency_key);
         COMMIT;
         PRAGMA foreign_keys = ON;",
    )
    .map_err(|err| {
        let _ = conn.execute_batch("ROLLBACK; PRAGMA foreign_keys = ON;");
        sqlite_err(err)
    })?;
    Ok(())
}

pub(crate) fn sqlite_err(err: rusqlite::Error) -> ComputeError {
    match &err {
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if ffi_err.code == ErrorCode::ReadOnly =>
        {
            ComputeError::PermissionDenied {
                caller: "compute_store".to_string(),
                action: "write".to_string(),
                reason: format!("database opened read-only: {err}"),
            }
        }
        _ => ComputeError::Internal {
            message: format!("sqlite error: {err}"),
        },
    }
}

pub(crate) fn is_busy_err(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if matches!(
                ffi_err.code,
                ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
            )
    )
}

pub(crate) fn to_i64(val: u64, context: &str) -> Result<i64, ComputeError> {
    i64::try_from(val).map_err(|_| ComputeError::InvalidRequest {
        field: context.to_string(),
        reason: format!("value {val} exceeds SQLite i64::MAX"),
    })
}

pub(crate) fn opt_u32_to_i64(val: Option<u32>) -> Option<i64> {
    val.map(i64::from)
}

pub(crate) fn from_i64(val: i64) -> u64 {
    if val < 0 { 0 } else { val as u64 }
}

pub(crate) fn ser_json<T: Serialize>(value: &T) -> Result<String, ComputeError> {
    serde_json::to_string(value).map_err(|err| ComputeError::Internal {
        message: format!("json serialize error: {err}"),
    })
}

pub(crate) fn de_json<T: for<'de> Deserialize<'de>>(raw: &str) -> Result<T, ComputeError> {
    serde_json::from_str(raw).map_err(|err| ComputeError::Internal {
        message: format!("json deserialize error: {err}"),
    })
}

pub(crate) fn insert_transition(
    conn: &Connection,
    rec: &StateTransitionRecord,
) -> Result<(), ComputeError> {
    conn.execute(
        "INSERT INTO aecp_state_transitions \
         (entity_kind, entity_id, from_state, to_state, timestamp_ms, reason, task_id, lease_id, source, verified) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            rec.entity_kind,
            rec.entity_id,
            rec.from_state,
            rec.to_state,
            to_i64(rec.timestamp_ms, "timestamp_ms")?,
            rec.reason,
            rec.task_id,
            rec.lease_id,
            rec.source,
            i64::from(rec.verified),
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

pub(crate) fn next_fencing_token(conn: &Connection, now_ms: u64) -> Result<u64, ComputeError> {
    let token: i64 = conn
        .query_row(
            "UPDATE aecp_meta \
             SET fencing_token = fencing_token + 1, updated_at_ms = MAX(updated_at_ms, ?1) \
             WHERE id = 1 \
             RETURNING fencing_token",
            params![to_i64(now_ms, "now_ms")?],
            |row| row.get(0),
        )
        .map_err(sqlite_err)?;
    Ok(from_i64(token))
}

impl super::ComputeStore {
    /// Monotonically raises the persistent fencing token counter floor (never regresses).
    ///
    /// Supports values above 2^53 (up to `i64::MAX`) so callers can verify lossless integer tokens.
    pub fn set_fencing_token_floor(
        &mut self,
        floor: u64,
        now_ms: u64,
    ) -> Result<u64, ComputeError> {
        let floor_i64 = to_i64(floor, "fencing_token_floor")?;
        let now_i64 = to_i64(now_ms, "now_ms")?;
        let tx = self.begin_immediate()?;
        let updated: i64 = tx
            .query_row(
                "UPDATE aecp_meta \
                 SET fencing_token = MAX(fencing_token, ?1), \
                     updated_at_ms = MAX(updated_at_ms, ?2) \
                 WHERE id = 1 \
                 RETURNING fencing_token",
                params![floor_i64, now_i64],
                |row| row.get(0),
            )
            .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;
        Ok(from_i64(updated))
    }
}

pub(crate) fn quarantine_gpus_for_lease(
    conn: &Connection,
    lease: &ComputeLease,
    now_ms: u64,
    reason: &str,
    source: &str,
) -> Result<Vec<String>, ComputeError> {
    let mut sorted_gpus = lease.gpu_uuids.clone();
    sorted_gpus.sort();
    sorted_gpus.dedup();
    let mut quarantined = Vec::new();
    for gpu_uuid in sorted_gpus {
        if let Some(mut gpu) = load_gpu(conn, &gpu_uuid)?
            && gpu.state != ResourceState::Quarantined
            && axon_core::compute::can_transition(gpu.state, ResourceState::Quarantined)
        {
            let g_from = gpu.state;
            gpu.state = ResourceState::Quarantined;
            gpu.generation = gpu.generation.saturating_add(1);
            gpu.last_heartbeat_ms = gpu.last_heartbeat_ms.max(now_ms);
            save_gpu(conn, &gpu)?;
            insert_transition(
                conn,
                &StateTransitionRecord::for_resource(
                    "gpu",
                    &gpu_uuid,
                    g_from,
                    ResourceState::Quarantined,
                    now_ms,
                    reason,
                    Some(lease.task_id.clone()),
                    Some(lease.lease_id.clone()),
                    source,
                    false,
                ),
            )?;
            quarantined.push(gpu_uuid);
        }
    }
    Ok(quarantined)
}

pub(crate) fn load_lease(conn: &Connection, lease_id: &str) -> Result<Option<ComputeLease>, ComputeError> {
    conn.query_row(
        "SELECT record_json FROM aecp_leases WHERE lease_id = ?1",
        params![lease_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sqlite_err)?
    .map(|raw| de_json(&raw))
    .transpose()
}

pub(crate) fn save_lease(conn: &Connection, lease: &ComputeLease) -> Result<(), ComputeError> {
    let json = ser_json(lease)?;
    conn.execute(
        "INSERT INTO aecp_leases \
         (lease_id, state, node_id, caller, expires_at_ms, grace_deadline_ms, generation, fencing_token, worker_release_acked, idempotency_key, record_json) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
         ON CONFLICT(lease_id) DO UPDATE SET \
           state = excluded.state, \
           node_id = excluded.node_id, \
           caller = excluded.caller, \
           expires_at_ms = excluded.expires_at_ms, \
           grace_deadline_ms = excluded.grace_deadline_ms, \
           generation = excluded.generation, \
           fencing_token = excluded.fencing_token, \
           worker_release_acked = excluded.worker_release_acked, \
           idempotency_key = excluded.idempotency_key, \
           record_json = excluded.record_json",
        params![
            lease.lease_id,
            lease.state.as_str(),
            lease.node_id,
            lease.caller.as_str(),
            to_i64(lease.expires_at_ms, "expires_at_ms")?,
            to_i64(lease.grace_deadline_ms, "grace_deadline_ms")?,
            to_i64(lease.generation, "generation")?,
            to_i64(lease.fencing_token, "fencing_token")?,
            i64::from(lease.worker_release_acked),
            lease.idempotency_key,
            json,
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn audit_lease(
    conn: &Connection,
    lease_id: &str,
    from: &str,
    to: LeaseState,
    timestamp_ms: u64,
    reason: &str,
    task_id: Option<&str>,
    source: &str,
) -> Result<(), ComputeError> {
    insert_transition(
        conn,
        &StateTransitionRecord {
            entity_kind: "lease".to_string(),
            entity_id: lease_id.to_string(),
            from_state: from.to_string(),
            to_state: to.as_str().to_string(),
            timestamp_ms,
            reason: reason.to_string(),
            task_id: task_id.map(str::to_string),
            lease_id: Some(lease_id.to_string()),
            source: source.to_string(),
            verified: false,
        },
    )
}

pub(crate) fn check_fencing_cas(
    lease: &ComputeLease,
    generation: u64,
    fencing_token: u64,
) -> Result<(), ComputeError> {
    if !lease.matches_fencing(generation, fencing_token) {
        return Err(ComputeError::FencingTokenStale {
            lease_id: lease.lease_id.clone(),
            expected_generation: lease.generation,
            actual_generation: generation,
            expected_fencing_token: lease.fencing_token,
            actual_fencing_token: fencing_token,
        });
    }
    Ok(())
}

pub(crate) fn release_gpu_claims(
    conn: &Connection,
    lease: &ComputeLease,
    now_ms: u64,
    reason: &str,
) -> Result<(), ComputeError> {
    let mut stmt = conn
        .prepare(
            "SELECT gpu_uuid, reserved_vram_mib FROM aecp_lease_gpus \
             WHERE lease_id = ?1 ORDER BY gpu_uuid ASC",
        )
        .map_err(sqlite_err)?;
    let claims: Vec<(String, u64)> = stmt
        .query_map(params![lease.lease_id], |row| {
            Ok((row.get::<_, String>(0)?, from_i64(row.get::<_, i64>(1)?)))
        })
        .map_err(sqlite_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sqlite_err)?;
    drop(stmt);

    conn.execute(
        "DELETE FROM aecp_lease_gpus WHERE lease_id = ?1",
        params![lease.lease_id],
    )
    .map_err(sqlite_err)?;

    for (gpu_uuid, claimed_vram) in claims {
        let Some(mut gpu) = load_gpu(conn, &gpu_uuid)? else {
            continue;
        };
        gpu.reserved_vram_mib = gpu.reserved_vram_mib.saturating_sub(claimed_vram);
        gpu.active_leases.retain(|id| id != &lease.lease_id);
        let (remaining_claims, _, _) = blocking_gpu_claims(conn, &gpu_uuid)?;
        // Never auto-recover faulted/quarantined/offline/disabled/maintenance GPUs.
        let can_return_idle = remaining_claims.is_empty()
            && matches!(
                gpu.state,
                ResourceState::Reserved
                    | ResourceState::Loading
                    | ResourceState::Running
                    | ResourceState::Preempting
                    | ResourceState::Cooling
                    | ResourceState::Draining
            );
        if can_return_idle {
            let from = gpu.state;
            gpu.state = ResourceState::Idle;
            gpu.generation = gpu.generation.saturating_add(1);
            gpu.last_heartbeat_ms = gpu.last_heartbeat_ms.max(now_ms);
            insert_transition(
                conn,
                &StateTransitionRecord::for_resource(
                    "gpu",
                    &gpu_uuid,
                    from,
                    ResourceState::Idle,
                    now_ms,
                    reason,
                    Some(lease.task_id.clone()),
                    Some(lease.lease_id.clone()),
                    "lease_engine",
                    true,
                ),
            )?;
        }
        save_gpu(conn, &gpu)?;
    }
    Ok(())
}
