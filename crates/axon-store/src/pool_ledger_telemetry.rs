//! Additive telemetry update helpers keeping `pool_ledger.rs` within its line budget.

use rusqlite::params;

use crate::error::StoreError;
use crate::negative_results::{MAX_NEGATIVE_SUMMARY_BYTES, sanitize_and_truncate_summary};
use crate::pool_ledger::read_only_err;
use crate::schema::table_exists;
use crate::store::SqliteStore;

impl SqliteStore {
    /// Persist a sanitized `failure_signature` on `dispatch_log` without altering `verification_outcome`.
    /// When `overwrite` is `false`, preserves any richer signature already recorded for the row.
    pub fn record_dispatch_failure_signature(
        &self,
        request_id: &str,
        signature: &str,
        overwrite: bool,
    ) -> Result<bool, StoreError> {
        if self.read_only {
            return Err(read_only_err());
        }
        let trimmed = signature.trim();
        if trimmed.is_empty() || !table_exists(&self.conn, "dispatch_log")? {
            return Ok(false);
        }
        let sanitized = sanitize_and_truncate_summary(trimmed, MAX_NEGATIVE_SUMMARY_BYTES);
        let sql = if overwrite {
            "UPDATE dispatch_log SET failure_signature = ?2 WHERE request_id = ?1"
        } else {
            "UPDATE dispatch_log SET failure_signature = COALESCE(failure_signature, ?2) WHERE request_id = ?1"
        };
        let changed = self.conn.execute(sql, params![request_id, sanitized])?;
        Ok(changed > 0)
    }
}
