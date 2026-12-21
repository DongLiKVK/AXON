//! Strict read-only replay command implementation.

use std::path::Path;

use axon_store::{ReplayVerification, SqliteStore, StoreError};

/// Open `db_path` strictly read-only and verify full replay vs checkpoint+tail replay vs DB rows.
pub fn run_replay(db_path: &Path, run_id: &str) -> Result<ReplayVerification, StoreError> {
    let store = SqliteStore::open_read_only(db_path)?;
    store.replay_verify(run_id)
}
