//! Concurrent multi-worker DAG orchestration, file-ownership enforcement,
//! parallel Git worktree isolation, baseline-drift protection, and targeted rollback.

pub mod acceptance;
pub mod dag;
pub mod dispatch_policy;
pub mod git_support;
mod guard;
pub use guard::validate_candidate_path;
pub mod orchestrator;
pub mod spin_breaker;
pub mod worktree;
pub mod worktree_conflict_cache;

pub use acceptance::{
    AcceptanceBinding, AcceptanceReceipt, AcceptanceRegistry, AcceptanceRejection,
    resolve_tree_digest,
};
pub use dag::{
    DagTaskSpec, DualEdgeDag, DualEdgePlan, DualEdgeTaskSpec, SwarmDag, SwarmError,
    verify_diff_within_ownership,
};
pub use orchestrator::{
    DagWorkerOutcome, DagWorkerStatus, SwarmControl, SwarmDagReport, SwarmDemoReport, WaveReport,
    WorkerOutcomeSummary, WorkerSpec, run_concurrent_demo, run_controlled_dag, run_swarm_dag,
    run_swarm_wave,
};
pub use worktree::{
    HeadIdentity, SwarmMergeOutcome, SwarmWorktreeOwnership, WorkspaceIdentity,
    capture_changed_files, capture_tracked_dirty_files, capture_workspace_identity,
    create_owned_worktree, merge_branch_safely_with_hook, merge_branch_safely_with_identity,
    remove_owned_worktree, targeted_rollback, targeted_rollback_with_identity,
};
