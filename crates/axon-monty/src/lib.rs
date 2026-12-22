//! Feature-gated experimental Monty subprocess runner.
//!
//! Disabled by default so the core AXON workspace builds fast without optional
//! dynamic-execution dependencies. Enable explicitly with `--features monty-experimental`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[cfg(feature = "monty-experimental")]
pub mod subprocess;

/// Compile-time flag indicating whether the experimental Monty backend is enabled.
pub const EXPERIMENTAL_ENABLED: bool = cfg!(feature = "monty-experimental");

/// Resource limits applied to an experimental Monty worker session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MontyLimits {
    pub max_memory_bytes: usize,
    pub request_timeout_ms: u64,
    pub max_processes: usize,
}

impl Default for MontyLimits {
    fn default() -> Self {
        Self {
            max_memory_bytes: 2 * 1024 * 1024,
            request_timeout_ms: 800,
            max_processes: 1,
        }
    }
}

/// Machine-readable report produced by `axon-monty-runner probe --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MontyExperimentReport {
    pub ok: bool,
    pub experimental_feature: bool,
    pub normal_turn_passed: bool,
    pub memory_limit_rejected: bool,
    pub memory_limit_error: Option<String>,
    pub crash_detected: bool,
    pub crash_error: Option<String>,
    pub pid_initial: u32,
    pub pid_before_crash: u32,
    pub pid_after_rebuild: u32,
    pub rebuilt_task_passed: bool,
    pub residual_workers_cleaned: bool,
    pub limits: MontyLimits,
}

/// Machine-readable report produced by `axon-monty-runner pool-probe --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MontyPoolExperimentReport {
    pub ok: bool,
    pub workers: usize,
    pub tasks_completed: usize,
    pub concurrent_tasks_passed: bool,
    pub memory_limit_rejected: bool,
    pub timeout_crash_rebuilt: bool,
    pub rebuilt_pids_distinct: bool,
    pub residual_workers_cleaned: bool,
    pub elapsed_ms: u64,
    pub limits: MontyLimits,
}

/// Typed errors for the experimental Monty gate and subprocess runner.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MontyError {
    #[error(
        "axon-monty experimental feature is disabled (compile with --features monty-experimental)"
    )]
    FeatureDisabled,

    #[error("monty pool initialization failed: {0}")]
    PoolInit(String),

    #[error("monty execution failed: {0}")]
    ExecutionFailed(String),

    #[error("monty resource limit exceeded: {0}")]
    ResourceLimitExceeded(String),

    #[error("monty worker crashed (old_pid={old_pid}) and rebuilt (new_pid={new_pid})")]
    WorkerCrashedAndRebuilt { old_pid: u32, new_pid: u32 },
}

/// Return whether `--features monty-experimental` was enabled at compile time.
pub fn is_enabled() -> bool {
    EXPERIMENTAL_ENABLED
}

/// Guard helper returning `Err(MontyError::FeatureDisabled)` when compiled without the feature.
pub fn require_enabled() -> Result<(), MontyError> {
    if EXPERIMENTAL_ENABLED {
        Ok(())
    } else {
        Err(MontyError::FeatureDisabled)
    }
}
