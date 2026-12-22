//! Strict benchmark corpus loader, security validator, and real `node --test` self-checker.

pub mod builtin;
pub mod runner;
pub mod schema;
pub mod validator;

pub use builtin::builtin_tasks;
pub use runner::{
    BenchAnomaly, BenchConfig, InfraErrorKind, RunOutcome, SelfCheckReport, TaskCheckResult,
    check_single_task, run_loaded_self_check, run_self_check, run_task_variant,
};
pub use schema::{
    BenchSuite, BenchTask, CorpusFile, CorpusSourceInfo, LoadedSuite, ModelTaskInput, load_suite,
    load_suite_with_metadata,
};
pub use validator::{ValidationError, safe_write_files, validate_relative_path, validate_tasks};
