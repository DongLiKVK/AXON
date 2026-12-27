//! Pure-Rust compute pool foundation for AXON.
//!
//! Provides strict non-secret TOML configuration, read-only legacy `preferences.json` import,
//! HTTP/1.1 + HTTPS (`rustls` + `ring` + `webpki-root-certs`) OpenAI-compatible completion client,
//! standalone `dispatch.mjs` multi-account CLI driver, isolated Git worktree management,
//! SQLite WAL dispatch/health ledger, cost-capped circuit-breaking scheduler, and a loopback
//! `axon daemon` speaking JSON-RPC 2.0 on `/mcp`.

pub mod adaptive_admission;
pub mod apply_batch;
pub mod build_cache;
pub mod burst_rotation;
pub mod cli_driver;
pub mod config;
pub mod context_pack;
pub mod daemon;
pub mod dashboard;
pub mod diff_brief;
pub mod endpoint_admin;
pub mod fast_path;
pub mod file_budget;
pub mod host_guard;
pub mod http;
pub mod http_explorer;
pub mod http_writer;
pub mod http_writer_loop;
pub mod ledger;
pub mod legacy_import;
pub mod merge_queue;
pub mod mission;
pub mod mission_audit;
pub mod mission_exec;
pub mod policy_profile;
pub mod prefill_heartbeat;
pub mod retry_after;
pub mod retry_support;
pub mod scheduler;
mod scheduler_writer;
pub mod scheduler_writer_policy;
pub mod secrets;
pub mod slot_profile;
pub mod staging;
pub mod test_guard;
pub mod worktree;
pub mod worktree_conflict_cache;
pub mod worktree_pool;
pub mod write_receipt_reconcile;

pub use adaptive_admission::{
    AdaptiveAdmissionController, CoordinatorWaitGuard, PendingVerifyGuard, PoolConcurrencyMode,
};
pub use apply_batch::{
    BatchAppliedItem, BatchApplyItemInput, BatchApplyReport, BatchRejectedItem,
    apply_candidate_batch,
};
pub use axon_store::{MissionCheckpointRow, WaveLeaseAcquisition, WaveLeaseRecord};
pub use build_cache::{
    BUILD_CACHE_DIR_NAME, BuildCachePool, BuildCacheSlotGuard, attach_readonly_node_modules,
    default_build_cache_dir, detach_readonly_node_modules, repo_cache_hash,
};
pub use burst_rotation::{
    BURST_STICKY_MAX, BurstRotationTracker, resolve_burst_rotation_seed, rotate_equivalent_prefix,
};

pub use cli_driver::{
    AXON_PROGRESS_ENV, AXON_PROGRESS_PREFIX, CLI_CONSERVE_THRESHOLD, CLI_RESERVE_THRESHOLD,
    CliAccountProbe, CliBudgetState, CliDriver, CliDriverRunResult, CliProgressCallback,
    CliProgressEvent, is_blocked_human_error, parse_progress_line, resolve_dispatch_script,
    resolve_node_exe, validate_cli_model, validate_cli_prompt,
};
pub use config::{
    CliAccountConfig, CostTier, EndpointConfig, HARD_MAX_BEST_OF_N, PoolConfig, PoolPolicy,
    RoutingObjective, default_config_path, default_ledger_path, load_config, save_config,
};
pub use context_pack::{
    ContextPackFn, DEFAULT_CONTEXT_BUDGET_BYTES, DaemonHooks, OutputFoldFn,
    append_packed_context_to_prompt, clamp_context_budget_bytes, pack_context_symbols_fallback,
    resolve_packed_context,
};
pub use daemon::{
    DEFAULT_DAEMON_PORT, DEFAULT_INLINE_UTF16_LIMIT, DaemonHandle, DaemonHardeningConfig,
    DaemonOptions, DaemonRuntimeMeta, SandboxProbeHook, ServerBlockingState, query_daemon_health,
    query_daemon_status, request_daemon_shutdown, runtime_meta_path, serve_daemon,
    serve_daemon_with_hardening, serve_daemon_with_hooks, slice_utf16, spawn_daemon,
    spawn_daemon_with_hardening, spawn_daemon_with_hooks, wait_daemon_jobs,
};
pub use diff_brief::{
    DiffBrief, DiffBriefBudgetWarning, DiffBriefFileEntry, MAX_DIFF_BRIEF_BYTES,
    build_diff_brief_from_unified_diff, compute_worktree_diff_brief,
};
pub use fast_path::{
    FastPathDecision, PublicApiGuard, SeedPatchHandoff, evaluate_direct_fast_path,
    extract_seed_patch, verify_public_api_guard,
};
pub use file_budget::{
    FileBudgetHint, LongFnInfo, PROTECTED_REFEREE_PATHS, PROTECTED_REFEREE_PREFIXES,
    detect_long_prod_functions, inspect_owned_file_budgets, is_controlled_evolution_mode,
    is_referee_protected_path, validate_candidate_writes, validate_candidate_writes_with_mode,
    validate_referee_protection,
};
pub use host_guard::{
    CpuTickSample, HostGuard, HostGuardPolicy, HostGuardStatus, HostPressureState,
    HostResourceSnapshot, ResourceProfile, compute_hardware_caps, probe_host_resources,
};
pub use http::{
    EndpointCallResult, ModelsListResult, ParsedUrl, ToolCall, ToolCallResult, ToolChatMessage,
    ToolFunctionCall, accumulate_usage, build_tls_config, fetch_openai_models, parse_endpoint_url,
    post_openai_chat, post_openai_chat_with_tools, post_openai_chat_with_tools_with_effort,
};
pub use http_writer::{
    HttpWriterConfig, HttpWriterError, HttpWriterOutcome, VerifyRunOutput, build_writer_tools,
    execute_verify_command, run_http_tool_writer,
};
pub use http_writer_loop::{
    LoopGuardAction, MAX_LOOP_NUDGES, WriterLoopGuard, ZERO_PROGRESS_SPIN_TURNS,
};
pub use ledger::{
    DispatchFailureClass, DispatchFinish, DispatchLogEntry, DispatchStart, LedgerSummary,
    LogicalTaskDeliveryCost, NewNegativeResult, PoolLedger, SlotHealth, SlotObservation,
    StageTimings, StoredDispatchVerification, StoredNegativeResult, TokenUsageBreakdown,
    VerificationOutcome,
};
pub use legacy_import::{ImportSummary, import_legacy_preferences};
pub use merge_queue::{
    BatchLandingItemReport, BatchLandingReport, MergeLandingOutcome, MergeLandingRequest,
    MergeQueueMetricsSnapshot, RepoMergeQueueRegistry, UndoOutcome, UndoTarget,
    default_protected_branches, land_staging_batch, land_staging_batch_with_report,
    land_staging_mission, safe_undo_mission,
};
pub use mission::{
    ApprovalChoice, MAX_ESCALATION_STEPS, MAX_MISSION_EVENTS, MAX_MISSION_RECORDS,
    MAX_REPLAN_ROUNDS, MAX_SAME_SLOT_AUDIT_FIX, MAX_TRANSIENT_RETRIES, MissionAction, MissionEvent,
    MissionManager, MissionPhase, MissionRecord, MissionWatchResponse, NeedsActionPayload,
    SteerMode, TaskTraceEntry, VerificationLevel, WatchState,
};
pub use mission_audit::{
    AuditNextStep, AuditVerdict, MAX_AUDIT_ROUNDS, audit_exclude_families,
    build_review_audit_prompt, decide_audit_next_step, parse_audit_verdict,
    prefer_heterogeneous_family, should_run_review_audit,
};
pub use mission_exec::{
    MissionRunInput, MissionRuntime, cancel_mission, pause_mission, resume_mission, rework_mission,
    start_mission, steer_mission, undo_mission,
};
pub use retry_after::{
    DEAD_MODEL_COOLDOWN_MS, MAX_RETRY_AFTER_MS, extract_retry_after_ms, is_dead_model_http_error,
    parse_retry_after_ms,
};
pub use retry_support::{
    DEFAULT_FAILED_WORKTREE_TTL_MS, MAX_FOLDED_FAILURE_BYTES, WRITER_FAILURE_DIAG_FILE,
    WriterFailureDiag, build_retry_prompt, fold_failure_output_fallback, read_writer_failure_diag,
    seed_retry_worktree_from_failed, sweep_expired_failed_worktrees, write_writer_failure_diag,
};
pub use scheduler::{
    AdmissionCheck, BestOfNAttemptSummary, BestOfNCandidateOutcome, BestOfNPlan, BestOfNResult,
    CliSlotStatus, DispatchBudgetSpec, DispatchLiveCallback, DispatchLiveEvent, DispatchReceipt,
    DispatchRequest, EndpointSlotStatus, PoolScheduler, PoolSchedulingMode, PoolStatusReport,
    ReadonlyPermit, WriterDispatchRequest, WriterPermits, wall_now_ms,
};
pub use secrets::{
    SECRET_STORE_SCHEMA_VERSION, SecretStore, secrets_path_for_config, secrets_path_for_state_dir,
};
pub use slot_profile::{
    DEFAULT_COMPACT_MAX_PROFILES, DEFAULT_PROFILE_MAX_ROWS, DEFAULT_PROFILE_WINDOW_MS,
    SlotCapabilityProfile, aggregate_slot_profiles, truncate_profiles_to_budget,
};
pub use staging::{
    ARCHIVE_REF_PREFIX, MISSION_BRANCH_PREFIX, STAGING_REF_PREFIX, UNDO_BRANCH_PREFIX,
    WaveStagingCommit, archive_and_reset_staging, archive_staging_ref, commit_wave_to_staging,
    extract_diff_summary, init_staging_ref, mission_branch_name, staging_ref_name,
    undo_branch_name,
};
pub use test_guard::{
    FileTestMetrics, TestAuditReport, TestAuditViolation, analyze_test_metrics,
    audit_test_anti_dilution, is_test_file_path, validate_mission_verify_command,
};
pub use worktree::{
    IsolatedWorktree, ReaperOutcome, WORKTREE_OWNER_STAMP_FILE, WorktreeApplyReport,
    WorktreeChangeReport, WorktreeOwnerStamp, apply_candidate_worktree, dos_git_path,
    normalize_owned_path, reap_abandoned_writer_worktree, sweep_abandoned_writer_worktrees,
    validate_owned_files,
};
pub use write_receipt_reconcile::{
    WriteReceiptReconciliation, WriteReceiptVerdict, is_receipt_loss_error,
    reconcile_lost_write_receipt,
};

use thiserror::Error;

/// Errors returned by `axon-pool`.
///
/// Error strings never include API key values, authorization headers, cookies, or full prompts.
#[derive(Debug, Error)]
pub enum PoolError {
    #[error("invalid pool config: {0}")]
    InvalidConfig(String),

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("cli driver error: {0}")]
    CliDriver(String),

    #[error("worktree error: {0}")]
    Worktree(String),

    #[error("daemon error: {0}")]
    Daemon(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("toml parse error: {0}")]
    TomlParse(#[from] toml::de::Error),

    #[error("toml serialize error: {0}")]
    TomlSerialize(#[from] toml::ser::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("empty output received from slot `{slot_id}`")]
    EmptyOutput { slot_id: String },

    #[error("output truncated by slot `{slot_id}` (finish_reason=length)")]
    OutputTruncated { slot_id: String },

    #[error("outbound payload blocked by L0 secret guard ({hit_count} hit(s): {categories:?})")]
    L0SecretBlocked {
        hit_count: usize,
        categories: Vec<String>,
    },

    #[error("no eligible endpoint available: {0}")]
    NoEligibleEndpoint(String),

    #[error("missing environment variable `{0}`")]
    MissingEnvVar(String),

    #[error("http error ({status:?}): {message}")]
    Http {
        status: Option<u16>,
        message: String,
    },

    #[error("tls error: {0}")]
    Tls(String),

    #[error("cancelled")]
    Cancelled,

    #[error("timeout")]
    Timeout,

    #[error("invalid provider response: {0}")]
    InvalidResponse(String),
}
