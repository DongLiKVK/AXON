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
    SwarmMergeOutcome, capture_changed_files, capture_tracked_dirty_files,
    merge_branch_safely_with_hook, targeted_rollback,
};
