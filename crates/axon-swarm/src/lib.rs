//! Concurrent multi-worker DAG orchestration, file-ownership enforcement,
//! parallel Git worktree isolation, baseline-drift protection, and targeted rollback.

pub mod dag;
pub mod orchestrator;
pub mod worktree;

pub use dag::{DagTaskSpec, SwarmDag, SwarmError, verify_diff_within_ownership};
pub use orchestrator::{
    DagWorkerOutcome, DagWorkerStatus, SwarmDagReport, SwarmDemoReport, WaveReport,
    WorkerOutcomeSummary, WorkerSpec, run_concurrent_demo, run_swarm_dag, run_swarm_wave,
};
pub use worktree::{
    HeadIdentity, SwarmMergeOutcome, WorkspaceIdentity, capture_changed_files,
    capture_tracked_dirty_files, capture_workspace_identity, merge_branch_safely_with_hook,
    merge_branch_safely_with_identity, targeted_rollback, targeted_rollback_with_identity,
};
