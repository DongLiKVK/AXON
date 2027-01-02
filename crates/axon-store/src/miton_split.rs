//! Offline dual-DB splitter for Miton Phase 1 (`pool.db` -> `miton.db` + `axon.db`).
//!
//! Opens the legacy SQLite database strictly read-only (`SQLITE_OPEN_READ_ONLY`),
//! copies Miton-owned tables into `miton.db` and Axon-owned tables into `axon.db`,
//! and verifies exact row-count parity for every copied table.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags, types::Value as SqlValue};
use serde::{Deserialize, Serialize};

use crate::compute::ComputeStore;
use crate::error::StoreError;
use crate::schema::configure_wal;
use crate::store::SqliteStore;

/// Tables owned by Miton (`miton.db`): slot health, dispatch ledger, budget accounts/ledger, and AECP compute pool.
pub const MITON_TABLES: &[&str] = &[
    "budget_accounts",
    "budget_ledger",
    "slot_health",
    "dispatch_log",
    "aecp_meta",
    "aecp_nodes",
    "aecp_gpus",
    "aecp_models",
    "aecp_state_transitions",
    "aecp_leases",
    "aecp_leases_v101",
    "aecp_lease_gpus",
    "aecp_idempotency",
    "aecp_jobs",
    "aecp_receipts",
    "aecp_queued_requests",
    "aecp_device_verifications",
    "aecp_gpu_recoveries",
    "aecp_timeline_events",
    "aecp_active_context",
    "aecp_receipt_audits",
    "aecp_metrics_counters",
    "aecp_perf_observations",
];

/// Tables owned by Axon (`axon.db`): task/run orchestration, worktree leases, checkpoints, managed jobs, and Synoe control plane.
pub const AXON_TABLES: &[&str] = &[
    "runs",
    "events",
    "idempotency_keys",
    "tasks",
    "attempts",
    "checkpoints",
    "task_queue",
    "worker_leases",
    "negative_results",
    "wave_file_leases",
    "mission_checkpoints",
    "managed_jobs",
    "synoe_epochs",
    "synoe_commands",
    "synoe_tasks",
    "synoe_op_intents",
    "synoe_events",
    "synoe_cursors",
    "synoe_overhead_records",
];

/// Verification report returned by [`split_legacy_db_offline`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DbSplitReport {
    pub legacy_path: PathBuf,
    pub miton_db_path: PathBuf,
    pub axon_db_path: PathBuf,
    pub miton_tables_copied: BTreeMap<String, u64>,
    pub axon_tables_copied: BTreeMap<String, u64>,
    pub unclassified_tables: Vec<String>,
    pub verified: bool,
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn query_table_ddls(conn: &Connection) -> Result<Vec<(String, String)>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT name, sql FROM sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL
         ORDER BY name ASC",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn query_index_ddls_for_table(conn: &Connection, table: &str) -> Result<Vec<String>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT sql FROM sqlite_master
         WHERE type = 'index' AND tbl_name = ?1 AND sql IS NOT NULL
         ORDER BY name ASC",
    )?;
    let rows = stmt.query_map([table], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

fn count_rows(conn: &Connection, table: &str) -> Result<u64, StoreError> {
    let sql = format!("SELECT COUNT(*) FROM {}", quote_ident(table));
    let count: i64 = conn.query_row(&sql, [], |row| row.get(0))?;
    Ok(count.max(0) as u64)
}

fn copy_table_data(
    src: &Connection,
    dst: &Connection,
    table: &str,
    create_sql: &str,
    index_ddls: &[String],
) -> Result<u64, StoreError> {
    dst.execute_batch(create_sql)?;

    let select_sql = format!("SELECT * FROM {}", quote_ident(table));
    let mut select_stmt = src.prepare(&select_sql)?;
    let col_count = select_stmt.column_count();
    let col_names: Vec<String> = (0..col_count)
        .map(|i| quote_ident(select_stmt.column_name(i).unwrap_or("col")))
        .collect();

    if col_count > 0 {
        let placeholders = (1..=col_count)
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let insert_sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote_ident(table),
            col_names.join(", "),
            placeholders
        );

        let tx = dst.unchecked_transaction()?;
        {
            let mut insert_stmt = tx.prepare(&insert_sql)?;
            let mut rows = select_stmt.query([])?;
            while let Some(row) = rows.next()? {
                let mut vals: Vec<SqlValue> = Vec::with_capacity(col_count);
                for idx in 0..col_count {
                    vals.push(row.get::<_, SqlValue>(idx)?);
                }
                let params_refs: Vec<&dyn rusqlite::ToSql> =
                    vals.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
                insert_stmt.execute(params_refs.as_slice())?;
            }
        }
        tx.commit()?;
    }

    for idx_sql in index_ddls {
        dst.execute_batch(idx_sql)?;
    }

    let src_count = count_rows(src, table)?;
    let dst_count = count_rows(dst, table)?;
    if src_count != dst_count {
        return Err(StoreError::IntegrityFailed {
            detail: format!(
                "row count mismatch while splitting table `{table}`: legacy={src_count}, target={dst_count}"
            ),
        });
    }
    Ok(dst_count)
}

/// Split a legacy unified `pool.db` into separate `miton.db` and `axon.db` files offline.
///
/// The source database is opened strictly read-only and never modified.
/// Fails if either target file already exists to prevent accidental clobbering.
pub fn split_legacy_db_offline(
    legacy_path: &Path,
    miton_db_path: &Path,
    axon_db_path: &Path,
) -> Result<DbSplitReport, StoreError> {
    if !legacy_path.exists() {
        return Err(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("legacy database does not exist: {}", legacy_path.display()),
        )));
    }
    if miton_db_path.exists() {
        return Err(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "target miton database already exists: {}",
                miton_db_path.display()
            ),
        )));
    }
    if axon_db_path.exists() {
        return Err(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "target axon database already exists: {}",
                axon_db_path.display()
            ),
        )));
    }
    if let Some(parent) = miton_db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    if let Some(parent) = axon_db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }

    let src = Connection::open_with_flags(
        legacy_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;

    let miton_conn = Connection::open_with_flags(
        miton_db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    configure_wal(&miton_conn)?;
    miton_conn.execute_batch("PRAGMA foreign_keys = OFF;")?;

    let axon_conn = Connection::open_with_flags(
        axon_db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    configure_wal(&axon_conn)?;
    axon_conn.execute_batch("PRAGMA foreign_keys = OFF;")?;

    let miton_set: BTreeSet<&str> = MITON_TABLES.iter().copied().collect();
    let axon_set: BTreeSet<&str> = AXON_TABLES.iter().copied().collect();

    let mut miton_tables_copied = BTreeMap::new();
    let mut axon_tables_copied = BTreeMap::new();
    let mut unclassified_tables = Vec::new();

    for (table, create_sql) in query_table_ddls(&src)? {
        let index_ddls = query_index_ddls_for_table(&src, &table)?;
        if miton_set.contains(table.as_str()) {
            let count = copy_table_data(&src, &miton_conn, &table, &create_sql, &index_ddls)?;
            miton_tables_copied.insert(table, count);
        } else if axon_set.contains(table.as_str()) {
            let count = copy_table_data(&src, &axon_conn, &table, &create_sql, &index_ddls)?;
            axon_tables_copied.insert(table, count);
        } else {
            unclassified_tables.push(table);
        }
    }

    drop(miton_conn);
    drop(axon_conn);

    // Ensure standard schemas are ready on both split DBs without disturbing copied rows.
    let miton_store = SqliteStore::open(miton_db_path)?;
    miton_store.checkpoint_wal()?;
    drop(miton_store);
    let _compute_store = ComputeStore::open(miton_db_path).map_err(|e| {
        StoreError::IntegrityFailed {
            detail: format!("failed to initialize compute schema on miton.db: {e}"),
        }
    })?;

    let axon_store = SqliteStore::open(axon_db_path)?;
    axon_store.checkpoint_wal()?;
    drop(axon_store);

    // Re-verify row counts after schema initialization.
    let miton_verify = Connection::open_with_flags(
        miton_db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    for (table, expected) in &miton_tables_copied {
        let actual = count_rows(&miton_verify, table)?;
        if actual != *expected {
            return Err(StoreError::IntegrityFailed {
                detail: format!(
                    "post-init miton.db row count mismatch for `{table}`: expected={expected}, actual={actual}"
                ),
            });
        }
    }

    let axon_verify = Connection::open_with_flags(
        axon_db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    for (table, expected) in &axon_tables_copied {
        let actual = count_rows(&axon_verify, table)?;
        if actual != *expected {
            return Err(StoreError::IntegrityFailed {
                detail: format!(
                    "post-init axon.db row count mismatch for `{table}`: expected={expected}, actual={actual}"
                ),
            });
        }
    }

    Ok(DbSplitReport {
        legacy_path: legacy_path.to_path_buf(),
        miton_db_path: miton_db_path.to_path_buf(),
        axon_db_path: axon_db_path.to_path_buf(),
        miton_tables_copied,
        axon_tables_copied,
        unclassified_tables,
        verified: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool_ledger::{StoredDispatchFinish, StoredDispatchStart};
    use tempfile::tempdir;

    #[test]
    fn split_legacy_db_preserves_counts_and_keeps_source_untouched() -> Result<(), StoreError> {
        let dir = tempdir()?;
        let legacy_path = dir.path().join("legacy-pool.db");
        let miton_path = dir.path().join("miton.db");
        let axon_path = dir.path().join("axon.db");

        {
            let store = SqliteStore::open(&legacy_path)?;
            store.record_slot_ok("slot-a", 1_000)?;
            store.record_slot_failure("slot-orphan", "timeout", 9_000, 2_000)?;
            store.record_dispatch_start(&StoredDispatchStart {
                request_id: "req-split-1",
                backend_kind: "http",
                slot_id: "slot-a",
                family: "openai",
                model: "gpt-4o-mini",
                cost_tier: "free_pool",
                created_at_ms: 1_000,
                run_id: None,
                logical_task_id: None,
                task_id: None,
                attempt_id: None,
                reservation_id: None,
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: None,
            })?;
            store.record_dispatch_finish(&StoredDispatchFinish {
                request_id: "req-split-1",
                status: "completed",
                prompt_tokens: Some(12),
                completion_tokens: Some(8),
                total_tokens: Some(20),
                cached_prompt_tokens: None,
                finish_reason: Some("stop"),
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms: 50,
                error_code: None,
                finished_at_ms: 1_050,
                empty_output: false,
                failure_class: None,
                failure_reason: None,
                timings: Default::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
            })?;
            store.record_negative_result(&crate::NewNegativeResult {
                run_id: Some("run-1"),
                logical_task_id: Some("lt-1"),
                repo_baseline: "abc123",
                patch_sha256: "def456",
                failure_stage: "verify",
                failure_class: "test_failure",
                failure_signature: "sig-1",
                summary: "sample negative result",
                slot_id: Some("slot-a"),
                created_at_ms: 1_100,
            })?;
            store.checkpoint_wal()?;
        }

        let report = split_legacy_db_offline(&legacy_path, &miton_path, &axon_path)?;
        assert!(report.verified);
        assert_eq!(report.miton_tables_copied.get("slot_health"), Some(&2));
        assert_eq!(report.miton_tables_copied.get("dispatch_log"), Some(&1));
        assert_eq!(report.axon_tables_copied.get("negative_results"), Some(&1));

        let miton_store = SqliteStore::open(&miton_path)?;
        assert_eq!(miton_store.load_slot_health()?.len(), 2);
        assert!(miton_store.has_dispatch_request("req-split-1")?);
        assert_eq!(
            miton_store.prune_orphan_slot_health(&["slot-a".to_string()])?,
            1
        );
        assert_eq!(miton_store.load_slot_health()?.len(), 1);
        // Dispatch log untouched by orphan slot_health pruning.
        assert!(miton_store.has_dispatch_request("req-split-1")?);

        let axon_store = SqliteStore::open(&axon_path)?;
        assert_eq!(axon_store.recent_negative_results("lt-1", 10)?.len(), 1);
        Ok(())
    }
}
