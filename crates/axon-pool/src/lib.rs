//! Pure-Rust compute pool foundation for AXON.
//!
//! Provides strict non-secret TOML configuration, read-only legacy `preferences.json` import,
//! HTTP/1.1 + HTTPS (`rustls` + `ring` + `webpki-root-certs`) OpenAI-compatible completion client,
//! standalone `dispatch.mjs` multi-account CLI driver, isolated Git worktree management,
//! SQLite WAL dispatch/health ledger, cost-capped circuit-breaking scheduler, and a loopback
//! `axon daemon` speaking JSON-RPC 2.0 on `/mcp`.

pub use axon_pool_transport::{
    AXON_PROGRESS_ENV, AXON_PROGRESS_PREFIX, AdaptiveAdmissionController, BURST_STICKY_MAX,
    BurstRotationTracker, CLI_CONSERVE_THRESHOLD, CLI_RESERVE_THRESHOLD, CliAccountConfig,
    CliAccountProbe, CliBudgetState, CliDriver, CliDriverRunResult, CliProgressCallback,
    CliProgressEvent, ContextPackFn, CoordinatorWaitGuard, CostTier, CpuTickSample,
    DEAD_MODEL_COOLDOWN_MS, DEFAULT_COMPACT_MAX_PROFILES, DEFAULT_CONTEXT_BUDGET_BYTES,
    DEFAULT_PROFILE_MAX_ROWS, DEFAULT_PROFILE_WINDOW_MS, DaemonHooks, DispatchFailureClass,
    DispatchFinish, DispatchLogEntry, DispatchStart, EndpointCallResult, EndpointConfig,
    HARD_MAX_BEST_OF_N, HostGuard, HostGuardPolicy, HostGuardStatus, HostPressureState,
    HostResourceSnapshot, ImportSummary, LedgerSummary, LogicalTaskDeliveryCost,
    MAX_RETRY_AFTER_MS, ModelsListResult, NewNegativeResult, OutputFoldFn, ParsedUrl,
    PendingVerifyGuard, PoolConcurrencyMode, PoolConfig, PoolLedger, PoolPolicy, ResourceProfile,
    RoutingObjective, SECRET_STORE_SCHEMA_VERSION, SecretStore, SlotCapabilityProfile, SlotHealth,
    SlotObservation, StageTimings, StoredDispatchVerification, StoredNegativeResult,
    TokenUsageBreakdown, ToolCall, ToolCallResult, ToolChatMessage, ToolFunctionCall,
    VerificationOutcome, WriteReceiptReconciliation, WriteReceiptVerdict, accumulate_usage,
    aggregate_slot_profiles, append_packed_context_to_prompt, build_tls_config,
    clamp_context_budget_bytes, compute_hardware_caps, default_config_path, default_ledger_path,
    extract_retry_after_ms, fetch_openai_models, import_legacy_preferences, is_blocked_human_error,
    is_dead_model_http_error, is_receipt_loss_error, load_config, pack_context_symbols_fallback,
    parse_endpoint_url, parse_progress_line, parse_retry_after_ms, post_openai_chat,
    post_openai_chat_with_tools, post_openai_chat_with_tools_with_effort, probe_host_resources,
    reconcile_lost_write_receipt, resolve_burst_rotation_seed, resolve_dispatch_script,
    resolve_node_exe, resolve_packed_context, rotate_equivalent_prefix, save_config,
    secrets_path_for_config, secrets_path_for_state_dir, truncate_profiles_to_budget,
    validate_cli_model, validate_cli_prompt,
};
pub use axon_pool_transport::{
    PoolError, adaptive_admission, burst_rotation, cli_driver, config, context_pack, host_guard,
    http, ledger, legacy_import, policy_profile, prefill_heartbeat, retry_after, secrets,
    slot_profile, write_receipt_reconcile,
};
pub use axon_pool_worktree::{
    ARCHIVE_REF_PREFIX, BUILD_CACHE_DIR_NAME, BatchLandingItemReport, BatchLandingReport,
    BuildCachePool, BuildCacheSlotGuard, DEFAULT_FAILED_WORKTREE_TTL_MS, DiffBrief,
    DiffBriefBudgetWarning, DiffBriefFileEntry, FastPathDecision, FileBudgetHint, FileTestMetrics,
    HttpWriterConfig, HttpWriterError, HttpWriterOutcome, IsolatedWorktree, LongFnInfo,
    LoopGuardAction, MAX_DIFF_BRIEF_BYTES, MAX_FOLDED_FAILURE_BYTES, MAX_LOOP_NUDGES,
    MISSION_BRANCH_PREFIX, MergeLandingOutcome, MergeLandingRequest, MergeQueueMetricsSnapshot,
    PROTECTED_REFEREE_PATHS, PROTECTED_REFEREE_PREFIXES, PublicApiGuard, ReaperOutcome,
    RepoMergeQueueRegistry, STAGING_REF_PREFIX, SeedPatchHandoff, TestAuditReport,
    TestAuditViolation, UNDO_BRANCH_PREFIX, UndoOutcome, UndoTarget, VerifyRunOutput,
    WORKTREE_OWNER_STAMP_FILE, WRITER_FAILURE_DIAG_FILE, WaveStagingCommit, WorktreeApplyReport,
    WorktreeChangeReport, WorktreeOwnerStamp, WriterFailureDiag, WriterLoopGuard,
    ZERO_PROGRESS_SPIN_TURNS, analyze_test_metrics, apply_candidate_worktree,
    archive_and_reset_staging, archive_staging_ref, attach_readonly_node_modules,
    audit_test_anti_dilution, build_diff_brief_from_unified_diff, build_retry_prompt,
    build_writer_tools, commit_wave_to_staging, compute_worktree_diff_brief,
    default_build_cache_dir, default_protected_branches, detach_readonly_node_modules,
    detect_long_prod_functions, dos_git_path, evaluate_direct_fast_path, execute_verify_command,
    extract_diff_summary, extract_seed_patch, fold_failure_output_fallback, init_staging_ref,
    inspect_owned_file_budgets, is_controlled_evolution_mode, is_referee_protected_path,
    is_test_file_path, land_staging_batch, land_staging_batch_with_report, land_staging_mission,
    mission_branch_name, normalize_owned_path, read_writer_failure_diag,
    reap_abandoned_writer_worktree, repo_cache_hash, run_http_tool_writer, safe_undo_mission,
    seed_retry_worktree_from_failed, staging_ref_name, sweep_abandoned_writer_worktrees,
    sweep_expired_failed_worktrees, undo_branch_name, validate_candidate_writes,
    validate_candidate_writes_with_mode, validate_mission_verify_command, validate_owned_files,
    validate_referee_protection, verify_public_api_guard, write_writer_failure_diag,
};
pub use axon_pool_worktree::{
    build_cache, diff_brief, fast_path, file_budget, http_explorer, http_writer, http_writer_loop,
    merge_queue, retry_support, staging, test_guard, worktree, worktree_conflict_cache,
    worktree_pool,
};

pub use axon_pool_scheduler::{
    AdmissionCheck, ApprovalChoice, AuditNextStep, AuditVerdict, BatchAppliedItem,
    BatchApplyItemInput, BatchApplyReport, BatchRejectedItem, BestOfNAttemptSummary,
    BestOfNCandidateOutcome, BestOfNPlan, BestOfNResult, CliSlotStatus, DispatchBudgetSpec,
    DispatchLiveCallback, DispatchLiveEvent, DispatchReceipt, DispatchRequest, EndpointSlotStatus,
    MAX_AUDIT_ROUNDS, MAX_ESCALATION_STEPS, MAX_MISSION_EVENTS, MAX_MISSION_RECORDS,
    MAX_REPLAN_ROUNDS, MAX_SAME_SLOT_AUDIT_FIX, MAX_TRANSIENT_RETRIES, MissionAction, MissionEvent,
    MissionManager, MissionPhase, MissionRecord, MissionRunInput, MissionRuntime,
    MissionWatchResponse, NeedsActionPayload, PoolScheduler, PoolSchedulingMode, PoolStatusReport,
    ReadonlyPermit, SteerMode, TaskTraceEntry, VerificationLevel, WatchState,
    BonPairRecord, HARD_MAX_WRITER_BEST_OF_N, WriterBestOfNAttempt, WriterBestOfNPlan,
    WriterBestOfNResult, WriterBonStrategy,
    WriterDispatchRequest, WriterPermits, apply_candidate_batch, audit_exclude_families,
    build_review_audit_prompt, cancel_mission, decide_audit_next_step, parse_audit_verdict,
    pause_mission, prefer_heterogeneous_family, resume_mission, rework_mission,
    should_run_review_audit, start_mission, steer_mission, undo_mission, wall_now_ms,
};
pub use axon_pool_scheduler::{
    apply_batch, compute, endpoint_admin, mission, mission_audit, mission_exec, scheduler,
    scheduler_writer_policy,
};

pub use axon_pool_daemon::{
    DEFAULT_DAEMON_PORT, DEFAULT_INLINE_UTF16_LIMIT, DaemonHandle, DaemonHardeningConfig,
    DaemonOptions, DaemonRuntimeMeta, SandboxProbeHook, ServerBlockingState, query_daemon_health,
    query_daemon_status, request_daemon_shutdown, runtime_meta_path, serve_daemon,
    serve_daemon_with_hardening, serve_daemon_with_hooks, serve_daemon_with_miton, slice_utf16,
    spawn_daemon, spawn_daemon_with_hardening, spawn_daemon_with_hooks, spawn_daemon_with_miton,
    wait_daemon_jobs,
};
pub use axon_pool_daemon::{daemon, dashboard};
pub use axon_store::{MissionCheckpointRow, WaveLeaseAcquisition, WaveLeaseRecord};
