use crate::acceptance::{AcceptanceBinding, AcceptanceReceipt, resolve_tree_digest};
use crate::dag::SwarmError;
use crate::dispatch_policy::order_settlement_indices;
use crate::worktree::{
    SwarmMergeOutcome, WorkspaceIdentity, capture_workspace_identity, head_commit,
    merge_branch_safely_with_identity, preserve_patch, targeted_rollback_with_identity,
};
use axon_bench::RunOutcome;
use axon_core::{Command, DeliveryStatus, MergeStatus, VerificationStatus};
use std::collections::BTreeMap;
use std::fs;

use super::super::{PreparedWorker, WorkerSpec, outcome_passed};
use super::dag_wave::{WaveContext, WaveMergeState};
use super::{DagRunCtx, DagRunState, DagWorkerOutcome, DagWorkerStatus};

pub(super) fn merge_verified_worker(
    p: &PreparedWorker,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let w = wctx.ready[p.idx];
    let wave_idx = wctx.wave_idx;
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");

    let observed_ws = capture_workspace_identity(ctx.repo_dir)?;
    let patch_path = ctx.patch_dir.join(format!("w{wave_idx}-{tid}.patch"));
    if observed_ws != mstate.expected_wave_ws {
        return handle_baseline_drift(p, &observed_ws, wctx, mstate, ctx, state);
    }

    state.exec_cmd(
        Some(&format!("base-{tid}")),
        Command::RecordBaselineCheck {
            task_id: tid.clone(),
            attempt_id: aid.clone(),
            observed_commit: wctx.wave_start_head.clone(),
            clean: true,
            reason: None,
        },
    )?;

    if let Some(diag) = authorize_worker_merge(p, tid, &aid, ctx, state)? {
        let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, &p.branch, &patch_path);
        let pp = patch_path.display().to_string();
        handle_merge_failure(
            w,
            wave_idx,
            MergeFailureKind::Conflict,
            (pp, diag),
            mstate,
            ctx,
            state,
        )?;
        return Ok(());
    }

    match merge_branch_safely_with_identity(
        ctx.repo_dir,
        &wctx.wave_start_head,
        &mstate.expected_wave_ws,
        &p.branch,
        &patch_path,
        &format!("merge(dag/w{wave_idx}): {tid}"),
        ctx.pre_merge_hook,
    )? {
        SwarmMergeOutcome::Applied { merged_commit } => {
            state.exec_cmd(
                Some(&format!("merge-{tid}")),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: MergeStatus::Applied,
                    merged_commit: Some(merged_commit.clone()),
                    patch_path: None,
                    diagnostic: None,
                },
            )?;
            mstate.last_wave_commit = merged_commit.clone();
            mstate.expected_wave_ws = wctx.wave_start_ws.with_commit(merged_commit.clone());
            mstate
                .applied_owned
                .extend(w.task.owned_files.iter().cloned());
            mstate
                .applied
                .push((p.idx, p.branch.clone(), merged_commit));
        }
        SwarmMergeOutcome::Drifted {
            patch_path: pp,
            diagnostic,
            ..
        } => {
            handle_merge_failure(
                w,
                wave_idx,
                MergeFailureKind::Drifted,
                (pp, diagnostic),
                mstate,
                ctx,
                state,
            )?;
        }
        SwarmMergeOutcome::Conflict {
            patch_path: pp,
            diagnostic,
        } => {
            handle_merge_failure(
                w,
                wave_idx,
                MergeFailureKind::Conflict,
                (pp, diagnostic),
                mstate,
                ctx,
                state,
            )?;
        }
    }
    Ok(())
}

fn authorize_worker_merge(
    p: &PreparedWorker,
    tid: &str,
    aid: &str,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<Option<String>, SwarmError> {
    let live_tree = resolve_tree_digest(ctx.repo_dir, &p.branch)?;
    let binding = AcceptanceBinding {
        run_id: state.run_id.clone(),
        task_id: tid.to_owned(),
        attempt_id: aid.to_owned(),
        expected_tree_digest: live_tree,
        expected_generation: p.generation,
    };
    let receipt = ctx
        .control
        .acceptance_receipt_override(tid)
        .unwrap_or_else(|| AcceptanceReceipt {
            run_id: state.run_id.clone(),
            task_id: tid.to_owned(),
            attempt_id: aid.to_owned(),
            candidate_tree_digest: p.candidate_tree_digest.clone(),
            generation: p.generation,
            verifier_passed: true,
            issued_at_ms: state.ts,
        });
    match state
        .acceptance_registry
        .authorize_merge(&receipt, &binding)
    {
        Ok(()) => Ok(None),
        Err(rej) => Ok(Some(format!("acceptance receipt rejected: {rej}"))),
    }
}

fn handle_baseline_drift(
    p: &PreparedWorker,
    observed_ws: &WorkspaceIdentity,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let w = wctx.ready[p.idx];
    let wave_idx = wctx.wave_idx;
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");
    let res_id = format!("res-{tid}");
    let observed = observed_ws.head.commit().to_string();
    let patch_path = ctx.patch_dir.join(format!("w{wave_idx}-{tid}.patch"));

    mstate.wave_had_failure = true;
    state.any_problem = true;
    state.failed_or_blocked_ids.insert(tid.clone());
    let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, &p.branch, &patch_path);
    let diag = format!(
        "baseline/branch drifted before merge of `{tid}`: expected=({}), observed=({})",
        mstate.expected_wave_ws.describe(),
        observed_ws.describe()
    );
    let diag_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-drift.diag.txt"));
    let _ = fs::write(&diag_path, &diag);
    state.artifacts.push(patch_path.display().to_string());
    state.artifacts.push(diag_path.display().to_string());

    state.exec_cmd(
        Some(&format!("base-{tid}")),
        Command::RecordBaselineCheck {
            task_id: tid.clone(),
            attempt_id: aid,
            observed_commit: observed,
            clean: false,
            reason: Some(diag.clone()),
        },
    )?;
    let (settled_amt, _, _) = state.settle_worker(
        ctx,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        "baseline drift",
    )?;
    mstate.wave_outcomes.push(DagWorkerOutcome {
        task_id: tid.clone(),
        wave_index: wave_idx,
        status: DagWorkerStatus::Drifted,
        owned_files: w.task.owned_files.iter().cloned().collect(),
        delivery_status: DeliveryStatus::Blocked,
        merge_status: MergeStatus::Drifted,
        patch_path: Some(patch_path.display().to_string()),
        diagnostic: Some(diag),
        settled: settled_amt,
    });
    Ok(())
}

enum MergeFailureKind {
    Drifted,
    Conflict,
}

fn handle_merge_failure(
    w: &WorkerSpec,
    wave_idx: usize,
    kind: MergeFailureKind,
    patch_and_diag: (String, String),
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let (pp, diagnostic) = patch_and_diag;
    let tid = &w.task.task_id;
    let aid = format!("att-{tid}");
    let res_id = format!("res-{tid}");
    let (diag_suffix, merge_status, worker_status, settle_note) = match kind {
        MergeFailureKind::Drifted => (
            "drift",
            MergeStatus::Drifted,
            DagWorkerStatus::Drifted,
            "cas drift",
        ),
        MergeFailureKind::Conflict => (
            "conflict",
            MergeStatus::Conflict,
            DagWorkerStatus::Conflict,
            "merge conflict",
        ),
    };

    mstate.wave_had_failure = true;
    state.any_problem = true;
    state.failed_or_blocked_ids.insert(tid.clone());
    let diag_path = ctx
        .patch_dir
        .join(format!("w{wave_idx}-{tid}-{diag_suffix}.diag.txt"));
    let _ = fs::write(&diag_path, &diagnostic);
    state.artifacts.push(pp.clone());
    state.artifacts.push(diag_path.display().to_string());

    state.exec_cmd(
        Some(&format!("merge-{tid}")),
        Command::RecordMerge {
            task_id: tid.clone(),
            attempt_id: aid,
            status: merge_status,
            merged_commit: None,
            patch_path: Some(pp.clone()),
            diagnostic: Some(diagnostic.clone()),
        },
    )?;
    let (settled_amt, _, _) = state.settle_worker(
        ctx,
        &res_id,
        w.task.reserve_amount,
        w.actual_cost,
        settle_note,
    )?;
    mstate.wave_outcomes.push(DagWorkerOutcome {
        task_id: tid.clone(),
        wave_index: wave_idx,
        status: worker_status,
        owned_files: w.task.owned_files.iter().cloned().collect(),
        delivery_status: DeliveryStatus::Blocked,
        merge_status,
        patch_path: Some(pp),
        diagnostic: Some(diagnostic),
        settled: settled_amt,
    });
    Ok(())
}

pub(super) fn verify_and_finalize_wave(
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(Option<bool>, bool), SwarmError> {
    if mstate.applied.is_empty() {
        return Ok((None, false));
    }

    let (pm, pm_err_msg) =
        match ctx
            .control
            .verify("post-merge", ctx.repo_dir, ctx.post_merge_tests, &ctx.cfg)
        {
            Ok(outcome) => (outcome, None),
            Err(err) => (RunOutcome::default(), Some(err.to_string())),
        };
    let pm_ok = pm_err_msg.is_none() && outcome_passed(&pm);

    let wave_rolled_back = if pm_ok && !mstate.wave_had_failure {
        deliver_or_rollback_on_settlement(&pm, wctx, mstate, ctx, state)?
    } else {
        rollback_failed_wave(&pm, pm_ok, pm_err_msg.as_deref(), wctx, mstate, ctx, state)?
    };

    Ok((Some(pm_ok), wave_rolled_back))
}

fn deliver_or_rollback_on_settlement(
    pm: &RunOutcome,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<bool, SwarmError> {
    for (idx, _, _) in &mstate.applied {
        let w = wctx.ready[*idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        state.exec_cmd(
            Some(&format!("pm-{tid}")),
            Command::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: aid,
                status: VerificationStatus::Passed,
                exit_code: pm.exit_code,
                tests_run: pm.tests_run,
                tests_failed: pm.tests_failed,
                summary: "dag wave post-merge passed".into(),
            },
        )?;
    }

    // Settle ALL applied workers (refunding first) BEFORE recording delivery.
    let settle_indices = order_settlement_indices(&mstate.applied, |(idx, _, _)| {
        let w = wctx.ready[*idx];
        (w.actual_cost, w.task.reserve_amount)
    });
    let mut settled_map = BTreeMap::new();
    let mut any_settle_unknown = false;
    for pos in settle_indices {
        let (idx, _, _) = &mstate.applied[pos];
        let w = wctx.ready[*idx];
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        let (amt, is_unk, _) = state.settle_worker(
            ctx,
            &res_id,
            w.task.reserve_amount,
            w.actual_cost,
            "dag wave delivered",
        )?;
        settled_map.insert(tid.clone(), amt);
        if is_unk {
            any_settle_unknown = true;
        }
    }

    if any_settle_unknown {
        rollback_after_settlement_overrun(&settled_map, wctx, mstate, ctx, state)
    } else {
        record_wave_delivery(wctx, mstate, state)?;
        Ok(false)
    }
}

fn rollback_after_settlement_overrun(
    settled_map: &BTreeMap<String, u64>,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<bool, SwarmError> {
    let wave_idx = wctx.wave_idx;
    state.any_problem = true;
    preserve_rollback_patches(wctx, mstate, ctx, state);

    let rb_ok = targeted_rollback_with_identity(
        ctx.repo_dir,
        &wctx.wave_start_ws,
        &mstate.last_wave_commit,
        &mstate.applied_owned,
    )
    .is_ok();
    if rb_ok {
        state.any_rolled_back = true;
    }

    for (idx, _, mc) in &mstate.applied {
        let w = wctx.ready[*idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let rp = ctx
            .patch_dir
            .join(format!("w{wave_idx}-{tid}.rollback.patch"));
        state.failed_or_blocked_ids.insert(tid.clone());
        if rb_ok {
            state.exec_cmd(
                Some(&format!("rb-{tid}")),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(mc.clone()),
                    patch_path: Some(rp.display().to_string()),
                    diagnostic: Some("settlement overrun rolled back wave".into()),
                },
            )?;
        }
        mstate.wave_outcomes.push(DagWorkerOutcome {
            task_id: tid.clone(),
            wave_index: wave_idx,
            status: if rb_ok {
                DagWorkerStatus::RolledBack
            } else {
                DagWorkerStatus::RollbackRefused
            },
            owned_files: w.task.owned_files.iter().cloned().collect(),
            delivery_status: if rb_ok {
                DeliveryStatus::RolledBack
            } else {
                DeliveryStatus::Blocked
            },
            merge_status: if rb_ok {
                MergeStatus::RolledBack
            } else {
                MergeStatus::Applied
            },
            patch_path: Some(rp.display().to_string()),
            diagnostic: Some("settlement overrun prevented delivery".into()),
            settled: settled_map.get(tid).copied().unwrap_or(0),
        });
    }
    state.current_head = head_commit(ctx.repo_dir)?;
    state.current_ws = capture_workspace_identity(ctx.repo_dir)?;
    Ok(rb_ok)
}

fn record_wave_delivery(
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let wave_idx = wctx.wave_idx;
    for (idx, _, _) in &mstate.applied {
        let w = wctx.ready[*idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        state.exec_cmd(
            Some(&format!("del-{tid}")),
            Command::RecordDelivery {
                task_id: tid.clone(),
                attempt_id: aid,
            },
        )?;
        mstate.wave_outcomes.push(DagWorkerOutcome {
            task_id: tid.clone(),
            wave_index: wave_idx,
            status: DagWorkerStatus::Delivered,
            owned_files: w.task.owned_files.iter().cloned().collect(),
            delivery_status: DeliveryStatus::Delivered,
            merge_status: MergeStatus::Applied,
            patch_path: None,
            diagnostic: None,
            settled: w.actual_cost,
        });
    }
    state.current_head = mstate.last_wave_commit.clone();
    state.current_ws = mstate.expected_wave_ws.clone();
    Ok(())
}

fn rollback_failed_wave(
    pm: &RunOutcome,
    pm_ok: bool,
    pm_err_msg: Option<&str>,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<bool, SwarmError> {
    let wave_idx = wctx.wave_idx;
    state.any_problem = true;
    preserve_rollback_patches(wctx, mstate, ctx, state);

    let diag_file = ctx.patch_dir.join(format!("w{wave_idx}-rollback.diag.txt"));
    let rb_res = targeted_rollback_with_identity(
        ctx.repo_dir,
        &wctx.wave_start_ws,
        &mstate.last_wave_commit,
        &mstate.applied_owned,
    );
    let rb_ok = rb_res.is_ok();
    let rb_err_msg = rb_res.err().map(|e| e.to_string());
    let _ = fs::write(
        &diag_file,
        format!(
            "wave={wave_idx} start={} merged={} pm_ok={pm_ok} pm_err={pm_err_msg:?} rb_ok={rb_ok} err={rb_err_msg:?}\n",
            wctx.wave_start_head, mstate.last_wave_commit
        ),
    );
    state.artifacts.push(diag_file.display().to_string());
    if rb_ok {
        state.any_rolled_back = true;
    } else {
        state.recovery_commands.push(format!(
            "inspect {} and manually revert {}..{}",
            diag_file.display(),
            wctx.wave_start_head,
            mstate.last_wave_commit
        ));
    }

    let worker_diag = match (pm_err_msg, rb_err_msg.as_deref()) {
        (Some(pm_err), Some(rb_err)) => Some(format!(
            "post-merge verifier error: {pm_err}; rollback error: {rb_err}"
        )),
        (Some(pm_err), None) => Some(format!("post-merge verifier error: {pm_err}")),
        (None, Some(rb_err)) => Some(rb_err.to_owned()),
        (None, None) => None,
    };

    let info = FailedWaveRollbackInfo {
        pm,
        pm_ok,
        pm_err_msg,
        rb_ok,
        worker_diag: worker_diag.as_deref(),
    };
    record_failed_wave_worker_outcomes(&info, wctx, mstate, ctx, state)?;
    state.current_head = head_commit(ctx.repo_dir)?;
    state.current_ws = capture_workspace_identity(ctx.repo_dir)?;
    Ok(rb_ok)
}

struct FailedWaveRollbackInfo<'a> {
    pm: &'a RunOutcome,
    pm_ok: bool,
    pm_err_msg: Option<&'a str>,
    rb_ok: bool,
    worker_diag: Option<&'a str>,
}

fn record_failed_wave_worker_outcomes(
    info: &FailedWaveRollbackInfo<'_>,
    wctx: &WaveContext<'_>,
    mstate: &mut WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) -> Result<(), SwarmError> {
    let wave_idx = wctx.wave_idx;
    let rb_ok = info.rb_ok;
    for (idx, _, mc) in &mstate.applied {
        let w = wctx.ready[*idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let res_id = format!("res-{tid}");
        let rp = ctx
            .patch_dir
            .join(format!("w{wave_idx}-{tid}.rollback.patch"));
        state.failed_or_blocked_ids.insert(tid.clone());
        state.exec_cmd(
            Some(&format!("pm-{tid}")),
            Command::RecordPostMergeVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: if info.pm_ok {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: info.pm.exit_code,
                tests_run: info.pm.tests_run,
                tests_failed: info.pm.tests_failed,
                summary: match info.pm_err_msg {
                    Some(err) => format!("dag wave post-merge verifier error: {err}"),
                    None => "dag wave post-merge regression".into(),
                },
            },
        )?;
        if rb_ok {
            state.exec_cmd(
                Some(&format!("rb-{tid}")),
                Command::RecordMerge {
                    task_id: tid.clone(),
                    attempt_id: aid,
                    status: MergeStatus::RolledBack,
                    merged_commit: Some(mc.clone()),
                    patch_path: Some(rp.display().to_string()),
                    diagnostic: Some(match info.pm_err_msg {
                        Some(err) => format!(
                            "non-destructive wave rollback after post-merge verifier error: {err}"
                        ),
                        None => "non-destructive wave rollback".into(),
                    }),
                },
            )?;
        }
        let (settled_amt, _, _) = state.settle_worker(
            ctx,
            &res_id,
            w.task.reserve_amount,
            w.actual_cost,
            if rb_ok {
                "wave rolled back"
            } else {
                "wave rollback refused"
            },
        )?;
        mstate.wave_outcomes.push(DagWorkerOutcome {
            task_id: tid.clone(),
            wave_index: wave_idx,
            status: if rb_ok {
                DagWorkerStatus::RolledBack
            } else {
                DagWorkerStatus::RollbackRefused
            },
            owned_files: w.task.owned_files.iter().cloned().collect(),
            delivery_status: if rb_ok {
                DeliveryStatus::RolledBack
            } else {
                DeliveryStatus::Blocked
            },
            merge_status: if rb_ok {
                MergeStatus::RolledBack
            } else {
                MergeStatus::Applied
            },
            patch_path: Some(rp.display().to_string()),
            diagnostic: info.worker_diag.map(str::to_owned),
            settled: settled_amt,
        });
    }
    Ok(())
}

fn preserve_rollback_patches(
    wctx: &WaveContext<'_>,
    mstate: &WaveMergeState,
    ctx: &DagRunCtx<'_>,
    state: &mut DagRunState,
) {
    let wave_idx = wctx.wave_idx;
    for (idx, branch, _) in &mstate.applied {
        let tid = &wctx.ready[*idx].task.task_id;
        let rp = ctx
            .patch_dir
            .join(format!("w{wave_idx}-{tid}.rollback.patch"));
        let _ = preserve_patch(ctx.repo_dir, &wctx.wave_start_head, branch, &rp);
        state.artifacts.push(rp.display().to_string());
    }
}
