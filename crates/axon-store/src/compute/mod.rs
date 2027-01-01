//! Persistent compute store backing AECP V1.0 registry, leases, jobs, and perf history.

pub mod atomic_ops;
pub mod gpu_recovery;
pub mod idempotency;
pub mod jobs;
pub mod leases;
pub mod perf_history;
pub mod receipts;
pub mod registry;
pub mod schema;
pub mod telemetry;

use std::ops::Deref;
use std::path::Path;
use std::thread;
use std::time::Duration;

use axon_core::compute::ComputeError;
use rusqlite::{Connection, OpenFlags};

use crate::schema::{configure_read_only, configure_wal};

pub use atomic_ops::{CancelJobOutcome, ReleaseAckOutcome, ReleaseAckRequest};
pub use idempotency::{IDEMPOTENCY_RETENTION_MS, IdempotencyEntry, idempotency_scope};
pub use jobs::JobFilter;
pub use leases::{LeaseAcquireRequest, LeaseRecoveryReport, PersistedQueuedRequest, ReapReport};
pub use perf_history::ControlFlags;
pub use axon_core::compute::chunk_in_range;
pub use registry::{GpuHeartbeat, NodeHeartbeat, VramReconciliationReport};
pub use schema::{AECP_SCHEMA_SQL, init_schema};
pub use telemetry::{
    COUNTER_IDEMPOTENCY_HIT, COUNTER_RECEIPT_ACCEPTED, COUNTER_RECEIPT_REJECTED,
};

const MAX_BUSY_RETRIES: u32 = 80;

/// RAII guard for an active SQLite `BEGIN IMMEDIATE` write transaction.
///
/// Rolls back automatically on drop unless [`Self::commit`] succeeds.
pub(crate) struct ImmediateTx<'a> {
    conn: &'a Connection,
    committed: bool,
}

impl<'a> ImmediateTx<'a> {
    pub(crate) fn commit(mut self) -> Result<(), rusqlite::Error> {
        self.conn.execute_batch("COMMIT")?;
        self.committed = true;
        Ok(())
    }
}

impl Deref for ImmediateTx<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl Drop for ImmediateTx<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

/// SQLite WAL store for the Axon Elastic Compute Pool (AECP V1.0).
///
/// Uses exclusively `aecp_*` tables and never modifies existing AXON kernel tables.
#[derive(Debug)]
pub struct ComputeStore {
    pub(crate) conn: Connection,
    pub(crate) read_only: bool,
}

impl ComputeStore {
    /// Opens or creates a WAL + `synchronous=FULL` AECP database at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ComputeError> {
        let conn = Connection::open(path).map_err(schema::sqlite_err)?;
        configure_wal(&conn).map_err(|e| ComputeError::Internal {
            message: format!("configure WAL failed: {e}"),
        })?;
        init_schema(&conn)?;
        Ok(Self {
            conn,
            read_only: false,
        })
    }

    /// Opens an isolated in-memory AECP database for unit and integration tests.
    pub fn open_in_memory() -> Result<Self, ComputeError> {
        let conn = Connection::open_in_memory().map_err(schema::sqlite_err)?;
        configure_wal(&conn).map_err(|e| ComputeError::Internal {
            message: format!("configure WAL failed: {e}"),
        })?;
        init_schema(&conn)?;
        Ok(Self {
            conn,
            read_only: false,
        })
    }

    /// Opens an existing AECP database in strict read-only mode.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, ComputeError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags).map_err(schema::sqlite_err)?;
        configure_read_only(&conn).map_err(|e| ComputeError::Internal {
            message: format!("configure read-only failed: {e}"),
        })?;
        Ok(Self {
            conn,
            read_only: true,
        })
    }

    /// Returns `true` when this store handle was opened read-only.
    #[must_use]
    pub const fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Exposes the underlying SQLite connection for inspection.
    #[must_use]
    pub const fn connection(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn begin_immediate(&mut self) -> Result<ImmediateTx<'_>, ComputeError> {
        if self.read_only {
            return Err(ComputeError::PermissionDenied {
                caller: "compute_store".to_string(),
                action: "write".to_string(),
                reason: "store opened in read-only mode".to_string(),
            });
        }
        for attempt in 0..MAX_BUSY_RETRIES {
            match self.conn.execute_batch("BEGIN IMMEDIATE") {
                Ok(()) => {
                    return Ok(ImmediateTx {
                        conn: &self.conn,
                        committed: false,
                    });
                }
                Err(err) if schema::is_busy_err(&err) && attempt + 1 < MAX_BUSY_RETRIES => {
                    let wait_ms = (u64::from(attempt % 8) + 1) * 5;
                    thread::sleep(Duration::from_millis(wait_ms));
                }
                Err(err) => return Err(schema::sqlite_err(err)),
            }
        }
        Err(ComputeError::ResourceBusy {
            resource_id: "aecp_sqlite".to_string(),
            reason: "busy timeout exceeded acquiring write transaction".to_string(),
        })
    }
}
