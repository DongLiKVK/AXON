//! Strict benchmark corpus loader, security validator, and real `node --test` self-checker.

pub mod builtin;
pub mod leak_guard;
pub mod runner;
pub mod sandbox;
pub mod schema;
pub mod validator;

pub use builtin::builtin_tasks;
pub use leak_guard::{
    BaselineGuardPolicy, ExperienceEntry, ExperienceEvalSummary, ExperienceTaskOutcome,
    LeakageViolation, LeakageViolationKind, check_experience_leakage, score_experience_outcomes,
};
pub use runner::{
    BenchAnomaly, BenchConfig, InfraErrorKind, RunOutcome, SelfCheckReport, TaskCheckResult,
    check_single_task, evaluate_experience_comparison, run_loaded_self_check, run_self_check,
    run_task_variant,
};
pub use schema::{
    BASE100_FILE_SHA256, BASE100_HEAD20_IDS_SHA256, BASE100_IDS_SHA256, BUILTIN_IDS_SHA256,
    BenchSuite, BenchTask, CorpusFile, CorpusSourceInfo, LoadedSuite, MULTI_FILE_SHA256,
    MULTI_IDS_SHA256, ModelTaskInput, W4_23_IDS_SHA256, expected_suite_ids_sha256,
    load_custom_suite, load_suite, load_suite_with_metadata, ordered_ids_sha256, sha256_bytes,
};
pub use validator::{ValidationError, safe_write_files, validate_relative_path, validate_tasks};
