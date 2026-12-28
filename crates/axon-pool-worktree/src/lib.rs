//! Isolated Git worktree manager, referee/file-budget/test guards, staging merge queue, and constrained HTTP tool writer for `axon-pool`.

pub mod build_cache;
pub mod diff_brief;
pub mod fast_path;
pub mod file_budget;
pub mod http_explorer;
pub mod http_writer;
pub mod http_writer_loop;
pub mod merge_queue;
pub mod retry_support;
pub mod staging;
pub mod test_guard;
pub mod worktree;
pub mod worktree_artifact_manifest;
pub mod worktree_conflict_cache;
pub mod worktree_pool;

pub use build_cache::{
    BUILD_CACHE_DIR_NAME, BuildCachePool, BuildCacheSlotGuard, attach_readonly_node_modules,
    default_build_cache_dir, detach_readonly_node_modules, repo_cache_hash,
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
pub use http_writer::{
    HttpWriterConfig, HttpWriterError, HttpWriterOutcome, VerifyRunOutput, build_writer_tools,
    execute_verify_command, run_http_tool_writer,
};
pub use http_writer_loop::{
    LoopGuardAction, MAX_LOOP_NUDGES, WriterLoopGuard, ZERO_PROGRESS_SPIN_TURNS,
};
pub use merge_queue::{
    BatchLandingItemReport, BatchLandingReport, MergeLandingOutcome, MergeLandingRequest,
    MergeQueueMetricsSnapshot, RepoMergeQueueRegistry, UndoOutcome, UndoTarget,
    default_protected_branches, land_staging_batch, land_staging_batch_with_report,
    land_staging_mission, safe_undo_mission,
};
pub use retry_support::{
    DEFAULT_FAILED_WORKTREE_TTL_MS, MAX_FOLDED_FAILURE_BYTES, WRITER_FAILURE_DIAG_FILE,
    WriterFailureDiag, build_retry_prompt, fold_failure_output_fallback, read_writer_failure_diag,
    seed_retry_worktree_from_failed, sweep_expired_failed_worktrees, write_writer_failure_diag,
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
pub use worktree_artifact_manifest::{
    ARTIFACT_MANIFEST_FILE, ArtifactFileStat, ArtifactManifest, DIRTY_FAILED_MAX_BYTES,
    DIRTY_FAILED_MAX_TREES, DIRTY_FAILED_RETENTION_TTL_MS, DirtyRetentionSweepReport,
    apply_failed_worktree_retention, collect_artifact_manifest, dir_size_bytes, is_worktree_dirty,
    read_artifact_manifest, should_retain_failed_worktree, sweep_dirty_failed_worktrees_lru,
    write_artifact_manifest, write_artifact_manifest_to_dir,
};
