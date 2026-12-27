//! Batched disjoint merge-train landing, bisection on verification failure, and
//! per-repository merge-queue latency and outcome telemetry.

use std::collections::{BTreeSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use axon_store::worktree_git::{git_bytes, normalize_fs_path};
use serde::{Deserialize, Serialize};

use super::{
    MergeLandingOutcome, MergeLandingRequest, RepoMergeQueueRegistry, check_main_landing_guards,
    land_on_mission_branch, land_staging_mission, land_staging_mission_locked, parse_nul_paths,
    prepare_squash_commit, resolve_current_branch, resolve_head_commit, run_verify_in_dir,
};
use crate::staging::{
    TempDetachedWorktree, archive_staging_ref, create_temp_detached_worktree, ref_exists,
    staging_ref_name,
};
use axon_pool_transport::PoolError;

const MAX_LATENCY_SAMPLES: usize = 4096;

/// Point-in-time snapshot of merge-queue throughput, fallback, and latency metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeQueueMetricsSnapshot {
    pub total_landings: u64,
    pub merged_count: u64,
    pub batch_runs: u64,
    pub batch_merged_count: u64,
    pub batch_bisections: u64,
    pub landed_on_branch_count: u64,
    pub conflict_fallback_count: u64,
    pub verify_failed_count: u64,
    pub dirty_overlap_count: u64,
    pub queue_wait_p50_ms: u64,
    pub queue_wait_p95_ms: u64,
    pub queue_wait_max_ms: u64,
    pub merge_exec_p50_ms: u64,
    pub merge_exec_p95_ms: u64,
    pub merge_exec_max_ms: u64,
    pub peak_in_queue: usize,
    pub current_in_queue: usize,
}

/// Per-mission outcome returned by batched merge-queue landing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchLandingItemReport {
    pub mission_id: String,
    pub outcome: MergeLandingOutcome,
}

/// Aggregate report for a batched merge-queue landing run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchLandingReport {
    pub items: Vec<BatchLandingItemReport>,
    pub verify_invocations: usize,
    pub bisected: bool,
    pub batch_merged_count: usize,
}

#[derive(Debug, Default)]
pub(super) struct RepoQueueTelemetry {
    total_landings: u64,
    merged_count: u64,
    batch_runs: u64,
    batch_merged_count: u64,
    batch_bisections: u64,
    landed_on_branch_count: u64,
    conflict_fallback_count: u64,
    verify_failed_count: u64,
    dirty_overlap_count: u64,
    queue_wait_ms: VecDeque<u64>,
    merge_exec_ms: VecDeque<u64>,
    peak_in_queue: usize,
    current_in_queue: usize,
}

impl RepoQueueTelemetry {
    pub(super) fn enter_queue(&mut self) {
        self.current_in_queue = self.current_in_queue.saturating_add(1);
        self.peak_in_queue = self.peak_in_queue.max(self.current_in_queue);
    }

    pub(super) fn leave_queue(&mut self) {
        self.current_in_queue = self.current_in_queue.saturating_sub(1);
    }

    pub(super) fn record_landing(
        &mut self,
        queue_wait_ms: u64,
        exec_ms: u64,
        outcome: &MergeLandingOutcome,
    ) {
        self.total_landings = self.total_landings.saturating_add(1);
        push_bounded_sample(&mut self.queue_wait_ms, queue_wait_ms);
        push_bounded_sample(&mut self.merge_exec_ms, exec_ms);
        match outcome {
            MergeLandingOutcome::Merged { .. } => {
                self.merged_count = self.merged_count.saturating_add(1);
            }
            MergeLandingOutcome::LandedOnBranch { reason, .. } => {
                self.landed_on_branch_count = self.landed_on_branch_count.saturating_add(1);
                match reason.as_str() {
                    "merge_conflict" => {
                        self.conflict_fallback_count =
                            self.conflict_fallback_count.saturating_add(1);
                    }
                    "post_merge_verify_failed" => {
                        self.verify_failed_count = self.verify_failed_count.saturating_add(1);
                    }
                    "dirty_main_overlap" => {
                        self.dirty_overlap_count = self.dirty_overlap_count.saturating_add(1);
                    }
                    _ => {}
                }
            }
        }
    }

    pub(super) fn record_batch_summary(&mut self, batch_merged: usize, bisections: u64) {
        self.batch_runs = self.batch_runs.saturating_add(1);
        self.batch_merged_count = self.batch_merged_count.saturating_add(batch_merged as u64);
        self.batch_bisections = self.batch_bisections.saturating_add(bisections);
    }

    pub(super) fn snapshot(&self) -> MergeQueueMetricsSnapshot {
        let (queue_wait_p50_ms, queue_wait_p95_ms, queue_wait_max_ms) =
            summarize_samples(&self.queue_wait_ms);
        let (merge_exec_p50_ms, merge_exec_p95_ms, merge_exec_max_ms) =
            summarize_samples(&self.merge_exec_ms);
        MergeQueueMetricsSnapshot {
            total_landings: self.total_landings,
            merged_count: self.merged_count,
            batch_runs: self.batch_runs,
            batch_merged_count: self.batch_merged_count,
            batch_bisections: self.batch_bisections,
            landed_on_branch_count: self.landed_on_branch_count,
            conflict_fallback_count: self.conflict_fallback_count,
            verify_failed_count: self.verify_failed_count,
            dirty_overlap_count: self.dirty_overlap_count,
            queue_wait_p50_ms,
            queue_wait_p95_ms,
            queue_wait_max_ms,
            merge_exec_p50_ms,
            merge_exec_p95_ms,
            merge_exec_max_ms,
            peak_in_queue: self.peak_in_queue,
            current_in_queue: self.current_in_queue,
        }
    }
}

pub(super) struct QueueOccupancyGuard<'a> {
    telemetry: &'a Arc<Mutex<RepoQueueTelemetry>>,
}

impl<'a> QueueOccupancyGuard<'a> {
    pub(super) fn enter(telemetry: &'a Arc<Mutex<RepoQueueTelemetry>>) -> Self {
        telemetry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enter_queue();
        Self { telemetry }
    }
}

impl Drop for QueueOccupancyGuard<'_> {
    fn drop(&mut self) {
        self.telemetry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .leave_queue();
    }
}

/// Land a batch of staging missions onto the repository's current branch in input order.
pub fn land_staging_batch(
    registry: &RepoMergeQueueRegistry,
    requests: &[MergeLandingRequest],
) -> Result<Vec<BatchLandingItemReport>, PoolError> {
    Ok(land_staging_batch_with_report(registry, requests)?.items)
}

/// Land a batch of staging missions using a disjoint merge-train with automatic bisection
/// on verification failure, returning the full batch report.
pub fn land_staging_batch_with_report(
    registry: &RepoMergeQueueRegistry,
    requests: &[MergeLandingRequest],
) -> Result<BatchLandingReport, PoolError> {
    if requests.is_empty() {
        return Ok(BatchLandingReport::default());
    }
    if requests.len() == 1 {
        let req = &requests[0];
        let outcome = land_staging_mission(registry, req, None)?;
        let verify_invocations = usize::from(outcome_ran_verify(req, &outcome));
        return Ok(BatchLandingReport {
            items: vec![BatchLandingItemReport {
                mission_id: req.mission_id.clone(),
                outcome,
            }],
            verify_invocations,
            bisected: false,
            batch_merged_count: 0,
        });
    }

    let repo_root = &requests[0].repo_root;
    let expected_key = normalize_fs_path(repo_root);
    if requests[1..]
        .iter()
        .any(|r| normalize_fs_path(&r.repo_root) != expected_key)
    {
        return Err(PoolError::InvalidRequest(
            "batch landing requests must target the same repository root".into(),
        ));
    }

    let telemetry = registry.telemetry_handle(repo_root);
    let _occupancy = QueueOccupancyGuard::enter(&telemetry);
    let wait_start = Instant::now();
    let repo_mutex = registry.repo_lock(repo_root);
    let _lock = repo_mutex.lock().unwrap_or_else(|e| e.into_inner());
    let queue_wait_ms = u64::try_from(wait_start.elapsed().as_millis()).unwrap_or(u64::MAX);

    let exec_start = Instant::now();
    let (report, bisections) = land_batch_locked(repo_root, requests)?;
    let exec_ms = u64::try_from(exec_start.elapsed().as_millis()).unwrap_or(u64::MAX);

    let mut tel = telemetry.lock().unwrap_or_else(|e| e.into_inner());
    for item in &report.items {
        tel.record_landing(queue_wait_ms, exec_ms, &item.outcome);
    }
    if report.batch_merged_count > 0 || bisections > 0 {
        tel.record_batch_summary(report.batch_merged_count, bisections);
    }
    Ok(report)
}

struct BatchCandidate<'a> {
    orig_idx: usize,
    req: &'a MergeLandingRequest,
    staging_sha: String,
    changed_files: Vec<String>,
}

struct BatchPartition<'a> {
    disjoint: Vec<BatchCandidate<'a>>,
    deferred: Vec<(usize, &'a MergeLandingRequest)>,
}

struct StagedEntry<'a> {
    candidate: &'a BatchCandidate<'a>,
    commit_sha: String,
    changed_files: Vec<String>,
}

struct BatchExecState<'a> {
    repo_root: &'a Path,
    results: Vec<Option<BatchLandingItemReport>>,
    verify_invocations: usize,
    bisections: u64,
    batch_merged_count: usize,
}

impl BatchExecState<'_> {
    fn record(&mut self, orig_idx: usize, mission_id: &str, outcome: MergeLandingOutcome) {
        self.results[orig_idx] = Some(BatchLandingItemReport {
            mission_id: mission_id.to_string(),
            outcome,
        });
    }
}

fn land_batch_locked(
    repo_root: &Path,
    requests: &[MergeLandingRequest],
) -> Result<(BatchLandingReport, u64), PoolError> {
    let partition = partition_batch_requests(requests)?;
    let mut state = BatchExecState {
        repo_root,
        results: vec![None; requests.len()],
        verify_invocations: 0,
        bisections: 0,
        batch_merged_count: 0,
    };

    let disjoint_refs: Vec<&BatchCandidate<'_>> = partition.disjoint.iter().collect();
    execute_disjoint_train(&disjoint_refs, &mut state)?;
    for (orig_idx, req) in partition.deferred {
        run_serial_entry(orig_idx, req, &mut state)?;
    }

    let items = state
        .results
        .into_iter()
        .enumerate()
        .map(|(idx, slot)| {
            slot.ok_or_else(|| {
                PoolError::Worktree(format!("batch landing missing outcome for index {idx}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((
        BatchLandingReport {
            items,
            verify_invocations: state.verify_invocations,
            bisected: state.bisections > 0,
            batch_merged_count: state.batch_merged_count,
        },
        state.bisections,
    ))
}

fn partition_batch_requests(
    requests: &[MergeLandingRequest],
) -> Result<BatchPartition<'_>, PoolError> {
    let mut disjoint: Vec<BatchCandidate<'_>> = Vec::new();
    let mut deferred: Vec<(usize, &MergeLandingRequest)> = Vec::new();
    let mut claimed: BTreeSet<String> = BTreeSet::new();

    for (orig_idx, req) in requests.iter().enumerate() {
        let Some((staging_sha, changed_files)) = probe_batch_candidate(req)? else {
            deferred.push((orig_idx, req));
            continue;
        };
        let template_matches = disjoint.first().is_none_or(|first| {
            first.req.verify_command == req.verify_command
                && first.req.protected_branches == req.protected_branches
        });
        let norm_paths: Vec<String> = changed_files
            .iter()
            .map(|p| normalize_overlap_path(p))
            .filter(|p| !p.is_empty())
            .collect();
        if template_matches && !has_path_overlap(&claimed, &norm_paths) {
            claimed.extend(norm_paths);
            disjoint.push(BatchCandidate {
                orig_idx,
                req,
                staging_sha,
                changed_files,
            });
        } else {
            deferred.push((orig_idx, req));
        }
    }
    Ok(BatchPartition { disjoint, deferred })
}

fn probe_batch_candidate(
    req: &MergeLandingRequest,
) -> Result<Option<(String, Vec<String>)>, PoolError> {
    let Ok(staging_ref) = staging_ref_name(&req.mission_id) else {
        return Ok(None);
    };
    let Some(staging_sha) = ref_exists(&req.repo_root, &staging_ref)? else {
        return Ok(None);
    };
    if staging_sha == req.base_head {
        return Ok(None);
    }
    let Ok(raw_diff) = git_bytes(
        &req.repo_root,
        &["diff", "--name-only", "-z", &req.base_head, &staging_sha],
    ) else {
        return Ok(None);
    };
    Ok(Some((staging_sha, parse_nul_paths(&raw_diff))))
}

fn execute_disjoint_train(
    entries: &[&BatchCandidate<'_>],
    state: &mut BatchExecState<'_>,
) -> Result<(), PoolError> {
    if entries.is_empty() {
        return Ok(());
    }
    if entries.len() == 1 {
        return run_serial_entry(entries[0].orig_idx, entries[0].req, state);
    }

    let current_head = resolve_head_commit(state.repo_root)?;
    let current_branch = resolve_current_branch(state.repo_root);
    let merge_wt = create_temp_detached_worktree(
        state.repo_root,
        &entries[0].req.worktree_base_dir,
        "mrg-batch",
        &current_head,
    )?;

    let staged = stage_disjoint_entries(&merge_wt, &current_head, entries, state)?;
    if staged.is_empty() {
        return Ok(());
    }

    if let Some(vcmd) = staged[0].candidate.req.verify_command.as_deref() {
        let max_timeout_ms = staged
            .iter()
            .map(|s| s.candidate.req.verify_timeout_ms)
            .max()
            .unwrap_or(0);
        let cargo_dir = staged
            .iter()
            .find_map(|s| s.candidate.req.cargo_target_dir.as_deref());
        state.verify_invocations += 1;
        let (ok, detail) = run_verify_in_dir(merge_wt.path(), vcmd, max_timeout_ms, cargo_dir)?;
        if !ok {
            drop(merge_wt);
            if staged.len() > 1 {
                state.bisections += 1;
                let mid = staged.len() / 2;
                let left: Vec<_> = staged[..mid].iter().map(|s| s.candidate).collect();
                let right: Vec<_> = staged[mid..].iter().map(|s| s.candidate).collect();
                execute_disjoint_train(&left, state)?;
                execute_disjoint_train(&right, state)?;
            } else {
                land_single_on_branch(&staged[0], "post_merge_verify_failed", detail, state)?;
            }
            return Ok(());
        }
    }

    finalize_staged_train(merge_wt, &current_head, current_branch, staged, state)
}

fn stage_disjoint_entries<'a>(
    merge_wt: &TempDetachedWorktree,
    current_head: &str,
    entries: &[&'a BatchCandidate<'a>],
    state: &mut BatchExecState<'_>,
) -> Result<Vec<StagedEntry<'a>>, PoolError> {
    let mut prev_sha = current_head.to_string();
    let mut staged = Vec::with_capacity(entries.len());
    for &entry in entries {
        match prepare_squash_commit(
            merge_wt.path(),
            &entry.staging_sha,
            &entry.req.commit_message,
            &entry.changed_files,
        )? {
            Ok((commit_sha, changed_files)) => {
                prev_sha = commit_sha.clone();
                staged.push(StagedEntry {
                    candidate: entry,
                    commit_sha,
                    changed_files,
                });
            }
            Err(detail) => {
                git_bytes(merge_wt.path(), &["reset", "--hard", &prev_sha])?;
                git_bytes(merge_wt.path(), &["clean", "-fd"])?;
                let outcome = land_on_mission_branch(
                    entry.req,
                    &entry.staging_sha,
                    "merge_conflict",
                    detail,
                    entry.changed_files.clone(),
                )?;
                state.record(entry.orig_idx, &entry.req.mission_id, outcome);
            }
        }
    }
    Ok(staged)
}

fn finalize_staged_train(
    merge_wt: TempDetachedWorktree,
    current_head: &str,
    current_branch: Option<String>,
    staged: Vec<StagedEntry<'_>>,
    state: &mut BatchExecState<'_>,
) -> Result<(), PoolError> {
    let union_files: BTreeSet<String> = staged
        .iter()
        .flat_map(|s| s.changed_files.iter().cloned())
        .collect();
    let all_changed: Vec<String> = union_files.into_iter().collect();

    if let Some((reason, detail)) = check_main_landing_guards(
        state.repo_root,
        current_branch.as_deref(),
        &staged[0].candidate.req.protected_branches,
        current_head,
        &all_changed,
    )? {
        drop(merge_wt);
        return fallback_or_branch(&staged, reason, detail, state);
    }

    let tip_sha = staged[staged.len() - 1].commit_sha.clone();
    if let Err(err) = git_bytes(state.repo_root, &["merge", "--ff-only", &tip_sha]) {
        drop(merge_wt);
        return fallback_or_branch(&staged, "ff_only_failed", err.to_string(), state);
    }

    let branch = current_branch.unwrap_or_default();
    for item in &staged {
        let _ = archive_staging_ref(
            state.repo_root,
            &item.candidate.req.mission_id,
            item.candidate.req.now_ms,
        )?;
        state.record(
            item.candidate.orig_idx,
            &item.candidate.req.mission_id,
            MergeLandingOutcome::Merged {
                commit_sha: item.commit_sha.clone(),
                changed_files: item.changed_files.clone(),
                integration_fix_used: false,
                branch: branch.clone(),
            },
        );
    }
    if staged.len() >= 2 {
        state.batch_merged_count += staged.len();
    }
    drop(merge_wt);
    Ok(())
}

fn fallback_or_branch(
    staged: &[StagedEntry<'_>],
    reason: &str,
    detail: String,
    state: &mut BatchExecState<'_>,
) -> Result<(), PoolError> {
    if staged.len() > 1 {
        for item in staged {
            run_serial_entry(item.candidate.orig_idx, item.candidate.req, state)?;
        }
        Ok(())
    } else {
        land_single_on_branch(&staged[0], reason, detail, state)
    }
}

fn land_single_on_branch(
    only: &StagedEntry<'_>,
    reason: &str,
    detail: String,
    state: &mut BatchExecState<'_>,
) -> Result<(), PoolError> {
    let outcome = land_on_mission_branch(
        only.candidate.req,
        &only.commit_sha,
        reason,
        detail,
        only.changed_files.clone(),
    )?;
    state.record(
        only.candidate.orig_idx,
        &only.candidate.req.mission_id,
        outcome,
    );
    Ok(())
}

fn run_serial_entry(
    orig_idx: usize,
    req: &MergeLandingRequest,
    state: &mut BatchExecState<'_>,
) -> Result<(), PoolError> {
    let outcome = land_staging_mission_locked(req, None)?;
    if outcome_ran_verify(req, &outcome) {
        state.verify_invocations += 1;
    }
    state.record(orig_idx, &req.mission_id, outcome);
    Ok(())
}

fn outcome_ran_verify(req: &MergeLandingRequest, outcome: &MergeLandingOutcome) -> bool {
    req.verify_command.is_some()
        && !matches!(
            outcome,
            MergeLandingOutcome::LandedOnBranch { reason, .. } if reason == "merge_conflict"
        )
}

fn normalize_overlap_path(raw: &str) -> String {
    let mut s = raw.replace('\\', "/");
    while let Some(rest) = s.strip_prefix("./") {
        s = rest.to_string();
    }
    s.trim_end_matches('/').to_ascii_lowercase()
}

fn paths_overlap(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

fn has_path_overlap(claimed: &BTreeSet<String>, candidate_norm: &[String]) -> bool {
    candidate_norm
        .iter()
        .any(|c| claimed.iter().any(|existing| paths_overlap(existing, c)))
}

fn push_bounded_sample(buf: &mut VecDeque<u64>, sample: u64) {
    if buf.len() >= MAX_LATENCY_SAMPLES {
        buf.pop_front();
    }
    buf.push_back(sample);
}

fn summarize_samples(samples: &VecDeque<u64>) -> (u64, u64, u64) {
    if samples.is_empty() {
        return (0, 0, 0);
    }
    let mut sorted: Vec<u64> = samples.iter().copied().collect();
    sorted.sort_unstable();
    let n = sorted.len();
    let pct = |p: usize| sorted[(n * p).div_ceil(100).saturating_sub(1).min(n - 1)];
    (pct(50), pct(95), sorted[n - 1])
}
