use crate::acceptance::{
    AcceptanceBinding, AcceptanceReceipt, AcceptanceRegistry, resolve_tree_digest,
};
use crate::dag::SwarmError;
use crate::dispatch_policy::order_settlement_indices;
use crate::worktree::{
    SwarmMergeOutcome, WorkspaceIdentity, capture_workspace_identity,
    merge_branch_safely_with_identity, preserve_patch, targeted_rollback_with_identity,
};
use axon_bench::{BenchConfig, RunOutcome};
use axon_core::{Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use super::super::{PreparedWorker, WorkerOutcomeSummary, WorkerSpec, outcome_passed};
use super::{WaveRunCtx, WaveRunState, run_repo_tests};

pub(super) struct MergePhaseState {
    pub(super) applied_workers: Vec<(usize, String, String)>,
    pub(super) applied_owned_files: BTreeSet<String>,
    pub(super) summaries: Vec<WorkerOutcomeSummary>,
    pub(super) last_merged_commit: String,
    pub(super) expected_ws: WorkspaceIdentity,
    pub(super) any_failed_or_blocked: bool,
    pub(super) acceptance_registry: AcceptanceRegistry,
}

struct PostMergeRollbackInfo<'a> {
    pm: &'a RunOutcome,
    pm_err_msg: Option<&'a str>,
    post_merge_passed: bool,
    rb_ok: bool,
    rb_err_msg: Option<&'a str>,
}

fn make_summary(
    w: &WorkerSpec,
    statuses: (
        ExecutionStatus,
        VerificationStatus,
        MergeStatus,
        DeliveryStatus,
    ),
    patch_path: Option<String>,
    settled: u64,
) -> WorkerOutcomeSummary {
    WorkerOutcomeSummary {
        task_id: w.task.task_id.clone(),
        owned_files: w.task.owned_files.iter().cloned().collect(),
        execution_status: statuses.0,
        verification_status: statuses.1,
        merge_status: statuses.2,
        delivery_status: statuses.3,
        patch_path,
        settled,
    }
}

fn rollback_summary(
    w: &WorkerSpec,
    rb_ok: bool,
    patch_path: &Path,
    settled: u64,
) -> WorkerOutcomeSummary {
    let merge_status = if rb_ok {
        MergeStatus::RolledBack
    } else {
        MergeStatus::Applied
    };
    let delivery_status = if rb_ok {
        DeliveryStatus::RolledBack
    } else {
        DeliveryStatus::Blocked
    };
    make_summary(
        w,
        (
            ExecutionStatus::Succeeded,
            VerificationStatus::Passed,
            merge_status,
            delivery_status,
        ),
        Some(patch_path.display().to_string()),
        settled,
    )
}

pub(super) fn apply_prepared_workers(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    prepared: &[PreparedWorker],
) -> Result<MergePhaseState, SwarmError> {
    let mut merge = MergePhaseState {
        applied_workers: Vec::new(),
        applied_owned_files: BTreeSet::new(),
        summaries: Vec::with_capacity(ctx.workers.len()),
        last_merged_commit: state.pre_swarm_head.clone(),
        expected_ws: state.baseline_ws.clone(),
        any_failed_or_blocked: false,
        acceptance_registry: AcceptanceRegistry::default(),
    };

    for p in prepared {
        process_single_worker(ctx, state, &mut merge, p)?;
    }
    Ok(merge)
}

fn process_single_worker(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
) -> Result<(), SwarmError> {
    let w = &ctx.workers[p.idx];
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");

    if let Some(err_msg) = &p.candidate_err {
        return record_candidate_failure(ctx, state, merge, p, err_msg);
    }

    state.exec_cmd(
        &format!("finish-{tid}"),
        Command::FinishExecution {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: ExecutionStatus::Succeeded,
            summary: format!("changed {} file(s)", p.changed_files.len()),
        },
    )?;

    let pre_ver_status = if outcome_passed(&p.verify_outcome) {
        VerificationStatus::Passed
    } else {
        VerificationStatus::Failed
    };
    state.exec_cmd(
        &format!("verify-{tid}"),
        Command::RecordVerification {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            status: pre_ver_status,
            exit_code: p.verify_outcome.exit_code,
            tests_run: p.verify_outcome.tests_run,
            tests_failed: p.verify_outcome.tests_failed,
            summary: "isolated worktree node --test".into(),
        },
    )?;
    if pre_ver_status != VerificationStatus::Passed {
        return record_pre_verify_failure(ctx, state, merge, p);
    }

    // Check full workspace/branch identity matches either pre_swarm baseline or our own previous merge commit on the same branch/worktree.
    let observed_ws = capture_workspace_identity(ctx.repo_dir)?;
    if observed_ws != merge.expected_ws {
        return record_baseline_drift(ctx, state, merge, p, &observed_ws);
    }

    state.exec_cmd(
        &format!("baseline-{tid}"),
        Command::RecordBaselineCheck {
            task_id: tid.clone(),
            attempt_id: aid,
            observed_commit: state.pre_swarm_head.clone(),
            clean: true,
            reason: None,
        },
    )?;

    merge_verified_worker(ctx, state, merge, p)
}

fn record_candidate_failure(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
    err_msg: &str,
) -> Result<(), SwarmError> {
    let w = &ctx.workers[p.idx];
    let tid = &w.task.task_id;
    let res_id = format!("res-{tid}");
    merge.any_failed_or_blocked = true;
    let patch_path = ctx.patch_dir.join(format!("{tid}.patch"));
    preserve_patch(ctx.repo_dir, &state.pre_swarm_head, &p.branch, &patch_path)?;
    state.exec_cmd(
        &format!("finish-{tid}"),
        Command::FinishExecution {
            task_id: tid.clone(),
            attempt_id: format!("att-{tid}"),
            status: ExecutionStatus::Failed,
            summary: err_msg.to_string(),
        },
    )?;
    let (settled, _, _) = state.settle(
        ctx.budget_unit,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        err_msg,
    )?;
    merge.summaries.push(make_summary(
        w,
        (
            ExecutionStatus::Failed,
            VerificationStatus::NotRun,
            MergeStatus::NotApplicable,
            DeliveryStatus::Failed,
        ),
        Some(patch_path.display().to_string()),
        settled,
    ));
    Ok(())
}

fn record_pre_verify_failure(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
) -> Result<(), SwarmError> {
    let w = &ctx.workers[p.idx];
    let res_id = format!("res-{}", w.task.task_id);
    merge.any_failed_or_blocked = true;
    let (settled, _, _) = state.settle(
        ctx.budget_unit,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        "pre-merge verification failed",
    )?;
    merge.summaries.push(make_summary(
        w,
        (
            ExecutionStatus::Succeeded,
            VerificationStatus::Failed,
            MergeStatus::NotApplicable,
            DeliveryStatus::Pending,
        ),
        None,
        settled,
    ));
    Ok(())
}

fn record_baseline_drift(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
    observed_ws: &WorkspaceIdentity,
) -> Result<(), SwarmError> {
    let w = &ctx.workers[p.idx];
    let tid = &w.task.task_id;
    let res_id = format!("res-{tid}");
    let patch_path = ctx.patch_dir.join(format!("{tid}.patch"));
    merge.any_failed_or_blocked = true;
    preserve_patch(ctx.repo_dir, &state.pre_swarm_head, &p.branch, &patch_path)?;
    state.exec_cmd(
        &format!("baseline-{tid}"),
        Command::RecordBaselineCheck {
            task_id: tid.clone(),
            attempt_id: format!("att-{tid}"),
            observed_commit: observed_ws.head.commit().to_string(),
            clean: false,
            reason: Some(format!(
                "main workspace/branch drifted before swarm merge: expected=({}), observed=({})",
                merge.expected_ws.describe(),
                observed_ws.describe()
            )),
        },
    )?;
    let (settled, _, _) = state.settle(
        ctx.budget_unit,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        "baseline drifted",
    )?;
    merge.summaries.push(make_summary(
        w,
        (
            ExecutionStatus::Succeeded,
            VerificationStatus::Passed,
            MergeStatus::Drifted,
            DeliveryStatus::Blocked,
        ),
        Some(patch_path.display().to_string()),
        settled,
    ));
    Ok(())
}

fn authorize_worker_merge(
    ctx: &WaveRunCtx<'_>,
    state: &WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
    aid: &str,
) -> Result<Option<String>, SwarmError> {
    let tid = &ctx.workers[p.idx].task.task_id;
    let live_tree = resolve_tree_digest(ctx.repo_dir, &p.branch)?;
    let binding = AcceptanceBinding {
        run_id: state.run_id.clone(),
        task_id: tid.clone(),
        attempt_id: aid.to_owned(),
        expected_tree_digest: live_tree,
        expected_generation: p.generation,
    };
    let receipt = AcceptanceReceipt {
        run_id: state.run_id.clone(),
        task_id: tid.clone(),
        attempt_id: aid.to_owned(),
        candidate_tree_digest: p.candidate_tree_digest.clone(),
        generation: p.generation,
        verifier_passed: true,
        issued_at_ms: state.ts,
    };
    match merge
        .acceptance_registry
        .authorize_merge(&receipt, &binding)
    {
        Ok(()) => Ok(None),
        Err(rej) => Ok(Some(format!("acceptance receipt rejected: {rej}"))),
    }
}

fn merge_verified_worker(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    p: &PreparedWorker,
) -> Result<(), SwarmError> {
    let w = &ctx.workers[p.idx];
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");
    let patch_path = ctx.patch_dir.join(format!("{tid}.patch"));
    if let Some(diag) = authorize_worker_merge(ctx, state, merge, p, &aid)? {
        preserve_patch(ctx.repo_dir, &state.pre_swarm_head, &p.branch, &patch_path)?;
        let pp = patch_path.display().to_string();
        return record_merge_blocked(
            ctx,
            state,
            merge,
            p.idx,
            MergeStatus::Conflict,
            (pp, diag, "acceptance receipt rejected"),
        );
    }
    match merge_branch_safely_with_identity(
        ctx.repo_dir,
        &state.pre_swarm_head,
        &merge.expected_ws,
        &p.branch,
        &patch_path,
        &format!("merge(swarm): {tid}"),
        None,
    )? {
        SwarmMergeOutcome::Applied { merged_commit } => {
            state.exec_cmd(
                &format!("merge-{tid}"),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: MergeStatus::Applied,
                    merged_commit: Some(merged_commit.clone()),
                    patch_path: None,
                    diagnostic: None,
                },
            )?;
            merge.last_merged_commit = merged_commit.clone();
            merge.expected_ws = state.baseline_ws.with_commit(merged_commit.clone());
            merge
                .applied_owned_files
                .extend(w.task.owned_files.iter().cloned());
            merge
                .applied_workers
                .push((p.idx, p.branch.clone(), merged_commit));
            Ok(())
        }
        SwarmMergeOutcome::Drifted {
            patch_path: pp,
            diagnostic,
            ..
        } => record_merge_blocked(
            ctx,
            state,
            merge,
            p.idx,
            MergeStatus::Drifted,
            (pp, diagnostic, "baseline drifted during CAS merge"),
        ),
        SwarmMergeOutcome::Conflict {
            patch_path: pp,
            diagnostic,
        } => record_merge_blocked(
            ctx,
            state,
            merge,
            p.idx,
            MergeStatus::Conflict,
            (pp, diagnostic, "merge conflict"),
        ),
    }
}

fn record_merge_blocked(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    worker_idx: usize,
    status: MergeStatus,
    details: (String, String, &str),
) -> Result<(), SwarmError> {
    let (pp, diagnostic, settle_note) = details;
    let w = &ctx.workers[worker_idx];
    let tid = &w.task.task_id;
    let res_id = format!("res-{tid}");
    merge.any_failed_or_blocked = true;
    state.exec_cmd(
        &format!("merge-{tid}"),
        Command::RecordMerge {
            task_id: tid.clone(),
            attempt_id: format!("att-{tid}"),
            status,
            merged_commit: None,
            patch_path: Some(pp.clone()),
            diagnostic: Some(diagnostic),
        },
    )?;
    let (settled, _, _) = state.settle(
        ctx.budget_unit,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        settle_note,
    )?;
    merge.summaries.push(make_summary(
        w,
        (
            ExecutionStatus::Succeeded,
            VerificationStatus::Passed,
            status,
            DeliveryStatus::Blocked,
        ),
        Some(pp),
        settled,
    ));
    Ok(())
}

pub(super) fn run_post_merge_phase(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    cfg: &BenchConfig,
) -> Result<(bool, bool), SwarmError> {
    // Run combined post-merge verification over all applied workers.
    if merge.applied_workers.is_empty() {
        return Ok((false, false));
    }

    let (pm, pm_err_msg) = match run_repo_tests(ctx.repo_dir, ctx.post_merge_tests, cfg) {
        Ok(outcome) => (outcome, None),
        Err(err) => (RunOutcome::default(), Some(err.to_string())),
    };
    let post_merge_passed = pm_err_msg.is_none() && outcome_passed(&pm);

    if post_merge_passed && !merge.any_failed_or_blocked {
        let rolled_back = finalize_passed_post_merge(ctx, state, merge, &pm)?;
        Ok((post_merge_passed, rolled_back))
    } else {
        let rolled_back = rollback_failed_post_merge(
            ctx,
            state,
            merge,
            &pm,
            pm_err_msg.as_deref(),
            post_merge_passed,
        )?;
        Ok((post_merge_passed, rolled_back))
    }
}

fn finalize_passed_post_merge(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    pm: &RunOutcome,
) -> Result<bool, SwarmError> {
    for (idx, _branch, _mc) in &merge.applied_workers {
        let tid = &ctx.workers[*idx].task.task_id;
        state.exec_cmd(
            &format!("pm-{tid}"),
            Command::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: format!("att-{tid}"),
                status: VerificationStatus::Passed,
                exit_code: pm.exit_code,
                tests_run: pm.tests_run,
                tests_failed: pm.tests_failed,
                summary: "combined post-merge suite passed".into(),
            },
        )?;
    }

    // Settle ALL applied workers (refunding first) BEFORE recording delivery on any worker.
    let order_indices = order_settlement_indices(&merge.applied_workers, |(idx, _, _)| {
        let w = &ctx.workers[*idx];
        (w.actual_cost, w.task.reserve_amount)
    });
    let mut settled_map = BTreeMap::new();
    let mut any_settle_unknown = false;
    for pos in order_indices {
        let (idx, _branch, _mc) = &merge.applied_workers[pos];
        let w = &ctx.workers[*idx];
        let tid = &w.task.task_id;
        let (amt, is_unk, _) = state.settle(
            ctx.budget_unit,
            &format!("res-{tid}"),
            w.task.reserve_amount,
            w.actual_cost,
            "delivered",
        )?;
        settled_map.insert(tid.clone(), amt);
        if is_unk {
            any_settle_unknown = true;
        }
    }

    if any_settle_unknown {
        rollback_settlement_overrun(ctx, state, merge, &settled_map)
    } else {
        deliver_applied_workers(ctx, state, merge)?;
        Ok(false)
    }
}

fn rollback_settlement_overrun(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    settled_map: &BTreeMap<String, u64>,
) -> Result<bool, SwarmError> {
    merge.any_failed_or_blocked = true;
    for (idx, branch, _mc) in &merge.applied_workers {
        let tid = &ctx.workers[*idx].task.task_id;
        let _ = preserve_patch(
            ctx.repo_dir,
            &state.pre_swarm_head,
            branch,
            &ctx.patch_dir.join(format!("{tid}.rollback.patch")),
        );
    }
    let rb_ok = targeted_rollback_with_identity(
        ctx.repo_dir,
        &state.baseline_ws,
        &merge.last_merged_commit,
        &merge.applied_owned_files,
    )
    .is_ok();

    for (idx, _branch, mc) in &merge.applied_workers {
        let w = &ctx.workers[*idx];
        let tid = &w.task.task_id;
        let pp = ctx.patch_dir.join(format!("{tid}.rollback.patch"));
        if rb_ok {
            state.exec_cmd(
                &format!("rb-{tid}"),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: format!("att-{tid}"),
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(mc.clone()),
                    patch_path: Some(pp.display().to_string()),
                    diagnostic: Some("settlement overrun rolled back wave".into()),
                },
            )?;
        }
        let settled = settled_map.get(tid).copied().unwrap_or(0);
        merge
            .summaries
            .push(rollback_summary(w, rb_ok, &pp, settled));
    }
    Ok(rb_ok)
}

fn deliver_applied_workers(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
) -> Result<(), SwarmError> {
    for (idx, _branch, _mc) in &merge.applied_workers {
        let w = &ctx.workers[*idx];
        let tid = &w.task.task_id;
        state.exec_cmd(
            &format!("deliver-{tid}"),
            Command::RecordDelivery {
                task_id: tid.clone(),
                attempt_id: format!("att-{tid}"),
            },
        )?;
        merge.summaries.push(make_summary(
            w,
            (
                ExecutionStatus::Succeeded,
                VerificationStatus::Passed,
                MergeStatus::Applied,
                DeliveryStatus::Delivered,
            ),
            None,
            w.actual_cost,
        ));
    }
    Ok(())
}

fn rollback_failed_post_merge(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    pm: &RunOutcome,
    pm_err_msg: Option<&str>,
    post_merge_passed: bool,
) -> Result<bool, SwarmError> {
    // Preserve forensic patches and perform non-destructive targeted rollback of swarm-owned files only.
    for (idx, branch, _mc) in &merge.applied_workers {
        let tid = &ctx.workers[*idx].task.task_id;
        preserve_patch(
            ctx.repo_dir,
            &state.pre_swarm_head,
            branch,
            &ctx.patch_dir.join(format!("{tid}.rollback.patch")),
        )?;
    }
    let rb_res = targeted_rollback_with_identity(
        ctx.repo_dir,
        &state.baseline_ws,
        &merge.last_merged_commit,
        &merge.applied_owned_files,
    );
    let rb_ok = rb_res.is_ok();
    let rb_err_msg = rb_res.err().map(|e| e.to_string());
    if !rb_ok {
        merge.any_failed_or_blocked = true;
        let diag_file = ctx.patch_dir.join("wave-rollback-refused.diag.txt");
        let _ = fs::write(
            &diag_file,
            format!(
                "wave rollback refused\nbaseline={}\nmerged={}\npm_err={pm_err_msg:?}\nerr={rb_err_msg:?}\n",
                state.pre_swarm_head, merge.last_merged_commit
            ),
        );
    }

    let info = PostMergeRollbackInfo {
        pm,
        pm_err_msg,
        post_merge_passed,
        rb_ok,
        rb_err_msg: rb_err_msg.as_deref(),
    };
    record_rollback_worker_outcomes(ctx, state, merge, &info)?;
    Ok(rb_ok)
}

fn post_merge_rollback_summary(info: &PostMergeRollbackInfo<'_>) -> String {
    match (info.pm_err_msg, info.rb_ok) {
        (Some(err), true) => {
            format!("post-merge verifier error triggered targeted rollback: {err}")
        }
        (Some(err), false) => format!(
            "post-merge verifier error ({err}); rollback refused: {}",
            info.rb_err_msg.unwrap_or("unknown error")
        ),
        (None, true) => "post-merge regression triggered targeted rollback".into(),
        (None, false) => format!(
            "post-merge regression rollback refused: {}",
            info.rb_err_msg.unwrap_or("unknown error")
        ),
    }
}

fn record_rollback_worker_outcomes(
    ctx: &WaveRunCtx<'_>,
    state: &mut WaveRunState,
    merge: &mut MergePhaseState,
    info: &PostMergeRollbackInfo<'_>,
) -> Result<(), SwarmError> {
    for (idx, _branch, mc) in &merge.applied_workers {
        let w = &ctx.workers[*idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let pp = ctx.patch_dir.join(format!("{tid}.rollback.patch"));
        state.exec_cmd(
            &format!("pm-{tid}"),
            Command::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: if info.post_merge_passed {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: info.pm.exit_code,
                tests_run: info.pm.tests_run,
                tests_failed: info.pm.tests_failed,
                summary: post_merge_rollback_summary(info),
            },
        )?;
        if info.rb_ok {
            let rb_diag = match info.pm_err_msg {
                Some(err) => format!(
                    "targeted rollback restored swarm-owned files only after post-merge verifier error: {err}"
                ),
                None => "targeted rollback restored swarm-owned files only".into(),
            };
            state.exec_cmd(
                &format!("rb-{tid}"),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(mc.clone()),
                    patch_path: Some(pp.display().to_string()),
                    diagnostic: Some(rb_diag),
                },
            )?;
        }
        let (settled, _, _) = state.settle(
            ctx.budget_unit,
            &format!("res-{tid}"),
            w.task.reserve_amount,
            w.actual_cost,
            if info.rb_ok {
                "rolled back"
            } else {
                "rollback refused"
            },
        )?;
        merge
            .summaries
            .push(rollback_summary(w, info.rb_ok, &pp, settled));
    }
    Ok(())
}
