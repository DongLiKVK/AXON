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
    status TEXT NOT NULL CHECK (status IN ('queued', 'leased', 'dispatched', 'reconciliation_pending', 'completed', 'failed', 'cancelled')),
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
"#;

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

/// Non-destructive additive schema migration for legacy v0.1.0 / v0.1.1 databases.
pub fn migrate_schema(conn: &Connection) -> Result<(), StoreError> {
    if !table_has_column(conn, "idempotency_keys", "request_json")? {
        conn.execute(
            "ALTER TABLE idempotency_keys ADD COLUMN request_json TEXT",
            [],
        )?;
    }
    Ok(())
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
