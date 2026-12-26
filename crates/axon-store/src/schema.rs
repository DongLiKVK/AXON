//! SQLite WAL schema initialization with strict primary keys, unique constraints, and CHECK guards.

use rusqlite::Connection;

use crate::error::StoreError;

pub const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL CHECK (seq >= 1),
    event_id TEXT NOT NULL UNIQUE,
    idempotency_key TEXT,
    timestamp_ms INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    envelope_json TEXT NOT NULL,
    PRIMARY KEY (run_id, seq),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    run_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    request_json TEXT,
    result_seq INTEGER NOT NULL CHECK (result_seq >= 1),
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, idempotency_key),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS budget_accounts (
    run_id TEXT NOT NULL,
    unit TEXT NOT NULL,
    is_real_currency INTEGER NOT NULL CHECK (is_real_currency IN (0, 1)),
    initial_amount INTEGER NOT NULL CHECK (initial_amount >= 0),
    available_amount INTEGER NOT NULL CHECK (available_amount >= 0),
    reserved_amount INTEGER NOT NULL CHECK (reserved_amount >= 0),
    settled_amount INTEGER NOT NULL CHECK (settled_amount >= 0),
    unknown_pending_count INTEGER NOT NULL DEFAULT 0 CHECK (unknown_pending_count >= 0),
    unknown_held_amount INTEGER NOT NULL DEFAULT 0 CHECK (unknown_held_amount >= 0),
    PRIMARY KEY (run_id, unit),
    CHECK (available_amount + reserved_amount + settled_amount = initial_amount),
    CHECK (reserved_amount >= unknown_held_amount),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS budget_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    unit TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    entry_kind TEXT NOT NULL,
    delta_available INTEGER NOT NULL,
    delta_reserved INTEGER NOT NULL,
    delta_settled INTEGER NOT NULL,
    amount INTEGER NOT NULL CHECK (amount >= 0),
    note TEXT,
    created_at_ms INTEGER NOT NULL,
    UNIQUE (run_id, seq, reservation_id, entry_kind),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS tasks (
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    title TEXT NOT NULL,
    phase TEXT NOT NULL,
    execution_status TEXT NOT NULL,
    verification_status TEXT NOT NULL,
    merge_status TEXT NOT NULL,
    delivery_status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL CHECK (attempt_count >= 0),
    active_attempt_id TEXT,
    active_reservation_id TEXT,
    baseline_commit TEXT,
    baseline_clean INTEGER,
    merged_commit TEXT,
    post_merge_verified INTEGER,
    patch_path TEXT,
    last_diagnostic TEXT,
    unknown_pending_reservations INTEGER NOT NULL DEFAULT 0 CHECK (unknown_pending_reservations >= 0),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS attempts (
    run_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    reservation_id TEXT NOT NULL,
    baseline_commit TEXT NOT NULL,
    observed_baseline_commit TEXT,
    baseline_clean INTEGER,
    merged_commit TEXT,
    patch_path TEXT,
    execution_status TEXT NOT NULL,
    verification_status TEXT NOT NULL,
    verification_exit_code INTEGER,
    verification_tests_run INTEGER NOT NULL DEFAULT 0,
    verification_tests_failed INTEGER NOT NULL DEFAULT 0,
    merge_status TEXT NOT NULL,
    post_merge_verification_status TEXT NOT NULL,
    post_merge_exit_code INTEGER,
    post_merge_tests_run INTEGER NOT NULL DEFAULT 0,
    post_merge_tests_failed INTEGER NOT NULL DEFAULT 0,
    delivery_status TEXT NOT NULL,
    diagnostic TEXT,
    started_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, attempt_id),
    FOREIGN KEY (run_id, task_id) REFERENCES tasks(run_id, task_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS checkpoints (
    run_id TEXT NOT NULL,
    last_seq INTEGER NOT NULL CHECK (last_seq >= 0),
    schema_version INTEGER NOT NULL,
    state_json TEXT NOT NULL,
    state_sha256 TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, last_seq),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS task_queue (
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('queued', 'leased', 'dispatched', 'reconciliation_pending', 'completed', 'failed', 'cancelled', 'user_cancelled')),
    user_cancelled INTEGER NOT NULL DEFAULT 0 CHECK (user_cancelled IN (0, 1)),
    fencing_epoch INTEGER NOT NULL DEFAULT 0 CHECK (fencing_epoch >= 0),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
    reservation_id TEXT,
    payload_json TEXT,
    last_error TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id),
    FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS worker_leases (
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    fencing_epoch INTEGER NOT NULL CHECK (fencing_epoch >= 1),
    lease_token TEXT NOT NULL UNIQUE,
    worker_id TEXT NOT NULL,
    dispatched INTEGER NOT NULL DEFAULT 0 CHECK (dispatched IN (0, 1)),
    reservation_id TEXT,
    acquired_at_ms INTEGER NOT NULL,
    heartbeat_at_ms INTEGER NOT NULL,
    lease_until_ms INTEGER NOT NULL,
    released_at_ms INTEGER,
    outcome TEXT,
    PRIMARY KEY (run_id, task_id, fencing_epoch),
    FOREIGN KEY (run_id, task_id) REFERENCES task_queue(run_id, task_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS dispatch_log (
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
    finished_at_ms INTEGER,
    run_id TEXT,
    logical_task_id TEXT,
    task_id TEXT,
    attempt_id TEXT,
    reservation_id TEXT,
    empty_output INTEGER NOT NULL DEFAULT 0,
    failure_class TEXT,
    failure_reason TEXT,
    queue_wait_ms INTEGER NOT NULL DEFAULT 0,
    worktree_ms INTEGER NOT NULL DEFAULT 0,
    llm_wait_ms INTEGER NOT NULL DEFAULT 0,
    verify_ms INTEGER NOT NULL DEFAULT 0,
    teardown_ms INTEGER NOT NULL DEFAULT 0,
    prefix_hash TEXT,
    prefix_bytes INTEGER NOT NULL DEFAULT 0,
    redaction_hits INTEGER NOT NULL DEFAULT 0,
    redaction_categories TEXT,
    routing_reason TEXT,
    routing_snapshot_sha256 TEXT,
    cached_prompt_tokens INTEGER,
    finish_reason TEXT,
    verification_outcome TEXT NOT NULL DEFAULT 'unverified',
    failure_signature TEXT,
    tests_run INTEGER,
    baseline_tests_run INTEGER,
    task_profile_key TEXT
);

CREATE TABLE IF NOT EXISTS negative_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    logical_task_id TEXT,
    repo_baseline TEXT NOT NULL,
    patch_sha256 TEXT NOT NULL,
    failure_stage TEXT NOT NULL,
    failure_class TEXT NOT NULL,
    failure_signature TEXT NOT NULL,
    sanitized_summary TEXT NOT NULL,
    slot_id TEXT,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS slot_health (
    slot_id TEXT PRIMARY KEY,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    cooldown_until_ms INTEGER NOT NULL DEFAULT 0,
    last_error_code TEXT,
    last_ok_at_ms INTEGER,
    last_failed_at_ms INTEGER,
    cooldown_reason TEXT,
    hard_failure_streak INTEGER NOT NULL DEFAULT 0,
    aimd_concurrency_cap INTEGER,
    last_remaining_pct INTEGER,
    last_latency_ewma_ms INTEGER
);

CREATE TABLE IF NOT EXISTS wave_file_leases (
    repo_root TEXT NOT NULL,
    norm_path TEXT NOT NULL,
    mission_id TEXT NOT NULL,
    wave_idx INTEGER NOT NULL CHECK (wave_idx >= 0),
    daemon_epoch TEXT NOT NULL,
    acquired_at_ms INTEGER NOT NULL,
    PRIMARY KEY (repo_root, norm_path)
);

CREATE TABLE IF NOT EXISTS mission_checkpoints (
    mission_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    repo_root TEXT NOT NULL,
    state_json TEXT NOT NULL,
    status TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS managed_jobs (
    run_id TEXT PRIMARY KEY,
    pid INTEGER NOT NULL CHECK (pid > 0),
    process_create_time INTEGER NOT NULL CHECK (process_create_time >= 0),
    job_object_name TEXT,
    workspace_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'stopped', 'still_alive', 'unknown', 'exited')),
    stop_reason TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
"#;

const DISPATCH_LOG_ADDITIVE_COLS: &[(&str, &str)] = &[
    ("run_id", "TEXT"),
    ("logical_task_id", "TEXT"),
    ("task_id", "TEXT"),
    ("attempt_id", "TEXT"),
    ("reservation_id", "TEXT"),
    ("empty_output", "INTEGER NOT NULL DEFAULT 0"),
    ("failure_class", "TEXT"),
    ("failure_reason", "TEXT"),
    ("queue_wait_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("worktree_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("llm_wait_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("verify_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("teardown_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("prefix_hash", "TEXT"),
    ("prefix_bytes", "INTEGER NOT NULL DEFAULT 0"),
    ("redaction_hits", "INTEGER NOT NULL DEFAULT 0"),
    ("redaction_categories", "TEXT"),
    ("routing_reason", "TEXT"),
    ("routing_snapshot_sha256", "TEXT"),
    ("cached_prompt_tokens", "INTEGER"),
    ("finish_reason", "TEXT"),
    ("verification_outcome", "TEXT NOT NULL DEFAULT 'unverified'"),
    ("failure_signature", "TEXT"),
    ("tests_run", "INTEGER"),
    ("baseline_tests_run", "INTEGER"),
    ("task_profile_key", "TEXT"),
];

const SLOT_HEALTH_ADDITIVE_COLS: &[(&str, &str)] = &[
    ("cooldown_reason", "TEXT"),
    ("hard_failure_streak", "INTEGER NOT NULL DEFAULT 0"),
    ("aimd_concurrency_cap", "INTEGER"),
    ("last_remaining_pct", "INTEGER"),
    ("last_latency_ewma_ms", "INTEGER"),
];

pub fn configure_wal(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

pub fn configure_read_only(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(
        "PRAGMA query_only = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

pub fn init_schema(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(SCHEMA_SQL)?;
    migrate_schema(conn)?;
    Ok(())
}

/// Non-destructive additive schema migration for legacy v0.1.0 / v0.1.1 / standalone pool databases.
pub fn migrate_schema(conn: &Connection) -> Result<(), StoreError> {
    if !table_has_column(conn, "idempotency_keys", "request_json")? {
        conn.execute(
            "ALTER TABLE idempotency_keys ADD COLUMN request_json TEXT",
            [],
        )?;
    }
    if table_exists(conn, "dispatch_log")? {
        for (col, ddl) in DISPATCH_LOG_ADDITIVE_COLS {
            if !table_has_column(conn, "dispatch_log", col)? {
                let sql = format!("ALTER TABLE dispatch_log ADD COLUMN {col} {ddl}");
                conn.execute(&sql, [])?;
            }
        }
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_dispatch_log_run_id ON dispatch_log(run_id);
             CREATE INDEX IF NOT EXISTS idx_dispatch_log_logical_task ON dispatch_log(logical_task_id);
             CREATE INDEX IF NOT EXISTS idx_dispatch_log_slot_created ON dispatch_log(slot_id, id DESC);
             CREATE INDEX IF NOT EXISTS idx_dispatch_log_slot_profile ON dispatch_log(slot_id, task_profile_key, id DESC);",
        )?;
    }
    if table_exists(conn, "negative_results")? {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_negative_results_baseline_patch ON negative_results(repo_baseline, patch_sha256);
             CREATE INDEX IF NOT EXISTS idx_negative_results_logical_task ON negative_results(logical_task_id, id DESC);",
        )?;
    }
    if table_exists(conn, "slot_health")? {
        for (col, ddl) in SLOT_HEALTH_ADDITIVE_COLS {
            if !table_has_column(conn, "slot_health", col)? {
                let sql = format!("ALTER TABLE slot_health ADD COLUMN {col} {ddl}");
                conn.execute(&sql, [])?;
            }
        }
    }
    if table_exists(conn, "wave_file_leases")? {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_wave_file_leases_mission ON wave_file_leases(mission_id);
             CREATE INDEX IF NOT EXISTS idx_wave_file_leases_epoch ON wave_file_leases(daemon_epoch);",
        )?;
    }
    if table_exists(conn, "mission_checkpoints")? {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_mission_checkpoints_status ON mission_checkpoints(status, updated_at_ms DESC);",
        )?;
    }
    if table_exists(conn, "task_queue")? && !table_has_column(conn, "task_queue", "user_cancelled")?
    {
        conn.execute(
            "ALTER TABLE task_queue ADD COLUMN user_cancelled INTEGER NOT NULL DEFAULT 0",
            [],
        )?;
    }
    if table_exists(conn, "managed_jobs")? {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_managed_jobs_status ON managed_jobs(status, updated_at_ms DESC);",
        )?;
    }
    Ok(())
}

/// Check whether a table currently exists in `sqlite_master` (safe in read-only mode).
pub fn table_exists(conn: &Connection, table: &str) -> Result<bool, StoreError> {
    let found: Option<i64> = conn
        .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1")?
        .query_map([table], |r| r.get(0))?
        .next()
        .transpose()?;
    Ok(found.is_some())
}

/// Check whether a table currently contains a named column (safe in read-only mode).
pub fn table_has_column(conn: &Connection, table: &str, column: &str) -> Result<bool, StoreError> {
    let pragma = format!("PRAGMA table_info({table})");
    let mut stmt = conn.prepare(&pragma)?;
    let cols: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(cols.iter().any(|c| c == column))
}
