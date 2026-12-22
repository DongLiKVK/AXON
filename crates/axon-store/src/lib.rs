//! SQLite WAL persistence layer for AXON.

pub mod error;
pub mod schema;
pub mod store;

pub use error::StoreError;
pub use store::{
    CommandOutcome, CrashHook, CrashStage, NoopHook, ReplayTableChecks, ReplayVerification,
    SqliteStore, StoredBudgetRow, StoredTaskRow,
};
