//! Free-pool-only multi-family concurrent racing (`race: 1..=3`) for writer dispatches.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::PoolError;
use crate::config::CostTier;
use crate::daemon::jobs_api::store_and_truncate;
use crate::scheduler::{DispatchBudgetSpec, DispatchReceipt, WriterDispatchRequest, wall_now_ms};
use crate::worktree::{IsolatedWorktree, WorktreeChangeReport};

use super::super::DaemonState;
use super::super::mcp::tool_job_status;
use super::dispatch_queue::{
    build_async_dispatch_response, finish_cancelled, finish_failed, make_job_title,
    new_queued_daemon_job,
};
use super::{apply_receipt_completion, receipt_usage_json};

pub(super) const MAX_RACE_COUNT: usize = 3;

#[derive(Debug, Clone)]
pub(super) struct RaceTarget {
    pub(super) slot_id: String,
    #[allow(dead_code)]
    pub(super) family: String,
    pub(super) exclude_slots: Vec<String>,
}

pub(super) fn validate_race_args(
    race: usize,
    requested_tier: CostTier,
    role: &str,
    slot_id: Option<&str>,
) -> Result<(), String> {
    if !(1..=MAX_RACE_COUNT).contains(&race) {
        return Err(format!(
            "invalid race: expected integer in 1..={MAX_RACE_COUNT}"
        ));
    }
    if race > 1 {
        if requested_tier != CostTier::FreePool {
            return Err("race > 1 is strictly restricted to maxCostTier=free_pool".into());
        }
        if role != "writer" {
            return Err("race > 1 is only supported for role=writer".into());
        }
        if slot_id.is_some() {
            return Err("race > 1 cannot be combined with pinned slotId".into());
        }
    }
    Ok(())
}

pub(super) fn select_race_targets(
    state: &DaemonState,
    race: usize,
    family_filter: Option<&str>,
    exclude_slots: &[String],
    exclude_families: &[String],
) -> Vec<RaceTarget> {
    let now_ms = wall_now_ms();
    let Ok(pool) = state.scheduler().status(now_ms) else {
        return Vec::new();
    };
    let mut all_writer_ids = Vec::new();
    let mut candidates: Vec<(String, String)> = Vec::new();
    for ep in &pool.endpoints {
        if !ep.writer_capable {
            continue;
        }
        all_writer_ids.push(ep.id.clone());
        let ok_ready = ep.cost_tier == CostTier::FreePool
            && ep.eligible_under_policy
            && ep.cooldown_until_ms <= now_ms
            && ep.circuit_state != "open"
            && ep.in_flight < ep.max_concurrency
            && !exclude_slots.iter().any(|s| s == &ep.id)
            && !exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&ep.family))
            && family_filter.is_none_or(|f| f.eq_ignore_ascii_case(&ep.family));
        if ok_ready {
            candidates.push((ep.id.clone(), ep.family.clone()));
        }
    }
    for acc in &pool.cli_accounts {
        if !acc.writer_capable {
            continue;
        }
        let sid = format!("cli:{}", acc.account);
        all_writer_ids.push(sid.clone());
        let ok_ready = acc.enabled
            && matches!(acc.driver_state, "ready" | "conserve" | "unprobed")
            && acc.in_flight < acc.max_concurrency
            && !exclude_slots.iter().any(|s| s == &sid)
            && !exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case("cli"))
            && family_filter.is_none_or(|f| f.eq_ignore_ascii_case("cli"));
        if ok_ready {
            candidates.push((sid, "cli".to_string()));
        }
    }

    let mut chosen: Vec<(String, String)> = Vec::new();
    let mut used_families = BTreeSet::new();
    let mut used_slots = BTreeSet::new();
    for (sid, fam) in &candidates {
        if chosen.len() >= race {
            break;
        }
        if used_families.insert(fam.to_ascii_lowercase()) && used_slots.insert(sid.clone()) {
            chosen.push((sid.clone(), fam.clone()));
        }
    }
    for (sid, fam) in &candidates {
        if chosen.len() >= race {
            break;
        }
        if used_slots.insert(sid.clone()) {
            chosen.push((sid.clone(), fam.clone()));
        }
    }
    chosen
        .into_iter()
        .map(|(slot_id, family)| {
            let mut leg_excl = exclude_slots.to_vec();
            for id in &all_writer_ids {
                if id != &slot_id && !leg_excl.iter().any(|e| e == id) {
                    leg_excl.push(id.clone());
                }
            }
            RaceTarget {
                slot_id,
                family,
                exclude_slots: leg_excl,
            }
        })
        .collect()
}

pub(super) struct RaceLaunchCtx {
    pub(super) parent_job_id: String,
    pub(super) base_req: WriterDispatchRequest,
    pub(super) repo_root: PathBuf,
    pub(super) keep_worktree: bool,
    pub(super) overlay_uncommitted: bool,
    pub(super) targets: Vec<RaceTarget>,
    pub(super) is_async: bool,
    pub(super) context_pack_bytes: Option<usize>,
}

struct LegResult {
    leg_job_id: String,
    slot_id: String,
    outcome: Result<(DispatchReceipt, WorktreeChangeReport, IsolatedWorktree), String>,
}

type WinnerTuple = (
    String,
    String,
    DispatchReceipt,
    WorktreeChangeReport,
    IsolatedWorktree,
);

pub(super) fn run_race_dispatch(
    state: &Arc<DaemonState>,
    ctx: RaceLaunchCtx,
) -> Result<Value, String> {
    let enqueued_at_ms = wall_now_ms();
    let title = make_job_title(&ctx.base_req.prompt);
    let parent_cancel = Arc::new(AtomicBool::new(false));
    let parent_id = ctx.parent_job_id.clone();
    let is_async = ctx.is_async;
    let race_count = ctx.targets.len();
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&ctx.repo_root, &ctx.base_req.owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
        let mut job = new_queued_daemon_job(
            parent_id.clone(),
            "writer",
            title,
            enqueued_at_ms,
            Arc::clone(&parent_cancel),
            Some((ctx.repo_root.clone(), ctx.base_req.owned_files.clone())),
        );
        job.status = "running";
        job.started_at_ms = Some(enqueued_at_ms);
        job.stage = "racing".to_string();
        job.last_event = Some(format!("并发竞速 {race_count} 槽"));
        jobs.insert(job);
    }

    let state_bg = Arc::clone(state);
    let run = move || execute_race_coordinator(state_bg, ctx, parent_cancel);
    if is_async {
        thread::spawn(run);
        let mut resp = build_async_dispatch_response(&parent_id, ("running", None));
        if let Some(obj) = resp.as_object_mut() {
            obj.insert("raceCount".into(), json!(race_count));
        }
        Ok(resp)
    } else {
        run();
        tool_job_status(&json!({"jobId": parent_id}), state)
    }
}

fn spawn_race_legs(
    state: &Arc<DaemonState>,
    ctx: &RaceLaunchCtx,
) -> (
    Vec<(String, Arc<AtomicBool>)>,
    mpsc::Receiver<LegResult>,
    Vec<thread::JoinHandle<()>>,
) {
    let mut leg_cancels = Vec::with_capacity(ctx.targets.len());
    let (tx, rx) = mpsc::channel::<LegResult>();
    let mut handles = Vec::with_capacity(ctx.targets.len());
    for (idx, target) in ctx.targets.iter().enumerate() {
        let leg_id = format!("{}_r{}", ctx.parent_job_id, idx + 1);
        let leg_cancel = Arc::new(AtomicBool::new(false));
        leg_cancels.push((leg_id.clone(), Arc::clone(&leg_cancel)));
        let mut leg_req = ctx.base_req.clone();
        leg_req.request_id = leg_id.clone();
        leg_req.exclude_slots = target.exclude_slots.clone();
        leg_req.budget = Some(DispatchBudgetSpec::logical_default(&leg_id));
        leg_req.logical_task_id = Some(format!("ltask_{leg_id}"));
        let state_leg = Arc::clone(state);
        let repo_root = ctx.repo_root.clone();
        let slot_id = target.slot_id.clone();
        let overlay = ctx.overlay_uncommitted;
        let tx_leg = tx.clone();
        handles.push(thread::spawn(move || {
            let outcome =
                run_single_race_leg(&state_leg, &leg_req, &repo_root, overlay, &leg_cancel);
            let _ = tx_leg.send(LegResult {
                leg_job_id: leg_id,
                slot_id,
                outcome,
            });
        }));
    }
    (leg_cancels, rx, handles)
}

fn execute_race_coordinator(
    state: Arc<DaemonState>,
    ctx: RaceLaunchCtx,
    parent_cancel: Arc<AtomicBool>,
) {
    let race_count = ctx.targets.len();
    let (leg_cancels, rx, handles) = spawn_race_legs(&state, &ctx);
    let mut winner: Option<WinnerTuple> = None;
    let mut cancelled_ids: Vec<String> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    let mut received = 0usize;

    while received < race_count {
        if parent_cancel.load(Ordering::Acquire) {
            for (_, flag) in &leg_cancels {
                flag.store(true, Ordering::Release);
            }
        }
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(res) => {
                received += 1;
                match res.outcome {
                    Ok((receipt, report, mut wt))
                        if winner.is_none()
                            && !parent_cancel.load(Ordering::Acquire)
                            && receipt.verify_passed != Some(false) =>
                    {
                        for (lid, flag) in &leg_cancels {
                            if lid != &res.leg_job_id {
                                flag.store(true, Ordering::Release);
                                cancelled_ids.push(lid.clone());
                            }
                        }
                        if ctx.keep_worktree {
                            let _ = wt.mark_retained_completed();
                        } else {
                            wt.cleanup();
                        }
                        winner = Some((res.leg_job_id, res.slot_id, receipt, report, wt));
                    }
                    Ok((_, _, wt)) => {
                        wt.cleanup();
                        if winner.is_some() && !cancelled_ids.contains(&res.leg_job_id) {
                            cancelled_ids.push(res.leg_job_id);
                        }
                    }
                    Err(e) => errors.push(format!("{}: {e}", res.slot_id)),
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    for h in handles {
        let _ = h.join();
    }
    if parent_cancel.load(Ordering::Acquire) {
        if let Some((_, _, _, _, wt)) = winner {
            wt.cleanup();
        }
        finish_cancelled(&state, &ctx.parent_job_id);
    } else if let Some((win_id, win_slot, receipt, report, _)) = winner {
        record_race_winner(
            &state,
            &ctx.parent_job_id,
            &win_id,
            &win_slot,
            race_count,
            &cancelled_ids,
            receipt,
            report,
            ctx.context_pack_bytes,
        );
    } else {
        finish_failed(
            &state,
            &ctx.parent_job_id,
            format!(
                "all {race_count} race leg(s) failed: {}",
                errors.join(" | ")
            ),
        );
    }
}

fn run_single_race_leg(
    state: &Arc<DaemonState>,
    req: &WriterDispatchRequest,
    repo_root: &PathBuf,
    overlay_uncommitted: bool,
    cancel: &AtomicBool,
) -> Result<(DispatchReceipt, WorktreeChangeReport, IsolatedWorktree), String> {
    let sched = state.scheduler();
    let now_ms = wall_now_ms();
    let permits = sched
        .try_reserve_writer_permit(req, now_ms)
        .map_err(|e| format!("slot busy/unavailable: {e:?}"))?;
    let budget = req.budget.as_ref().expect("race leg budget");
    let wt_t0 = Instant::now();
    let mut wt = IsolatedWorktree::create_for_attempt_with_overlay(
        repo_root,
        &state.worktree_dir,
        &req.owned_files,
        req.logical_task_id
            .as_deref()
            .unwrap_or(&budget.logical_task_id),
        &req.request_id,
        Some(&budget.run_id),
        None,
        None,
        now_ms,
        overlay_uncommitted,
    )
    .map_err(|e| e.to_string())?;
    if cancel.load(Ordering::Acquire) {
        wt.cleanup();
        return Err(PoolError::Cancelled.to_string());
    }
    if let Err(e) = wt.assert_clean_fresh() {
        wt.cleanup();
        return Err(e.to_string());
    }
    let _ = wt.set_stamp_task_id(budget.task_id.clone());
    let worktree_ms = wt_t0.elapsed().as_millis() as u64;
    let _ = wt.mark_dispatched(None);

    let receipt = match sched.dispatch_writer_with_permits_and_observer(
        req,
        wt.worktree_path(),
        wt.base_head(),
        worktree_ms,
        permits,
        0,
        cancel,
        None,
    ) {
        Ok(r) => r,
        Err(e) => {
            wt.cleanup();
            return Err(e.to_string());
        }
    };
    if cancel.load(Ordering::Acquire) {
        wt.cleanup();
        return Err(PoolError::Cancelled.to_string());
    }
    match wt.inspect_changes(&req.owned_files) {
        Ok(rep) => Ok((receipt, rep, wt)),
        Err(e) => {
            wt.cleanup();
            Err(e.to_string())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn record_race_winner(
    state: &DaemonState,
    parent_job_id: &str,
    winner_job_id: &str,
    winner_slot_id: &str,
    race_count: usize,
    cancelled_job_ids: &[String],
    receipt: DispatchReceipt,
    report: WorktreeChangeReport,
    context_pack_bytes: Option<usize>,
) {
    let usage = receipt_usage_json(&receipt);
    let (full_text, total_utf16, truncated, handle) = store_and_truncate(
        &state.outputs,
        receipt.text.clone(),
        state.inline_utf16_limit,
    );
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let Some(job) = jobs.map.get_mut(parent_job_id) else {
        return;
    };
    apply_receipt_completion(job, &receipt, now);
    job.worktree_path = Some(PathBuf::from(&report.worktree_path));
    let mut obj = json!({
        "ok": true,
        "role": "writer",
        "runId": receipt.run_id,
        "logicalTaskId": receipt.logical_task_id,
        "attemptId": receipt.attempt_id,
        "reservationId": receipt.reservation_id,
        "slotId": receipt.slot_id,
        "winnerSlotId": winner_slot_id,
        "winnerJobId": winner_job_id,
        "cancelledJobIds": cancelled_job_ids,
        "raceCount": race_count,
        "family": receipt.family,
        "model": receipt.model,
        "costTier": receipt.cost_tier.as_str(),
        "finishReason": receipt.finish_reason,
        "usage": usage,
        "latencyMs": receipt.latency_ms,
        "redactionHits": receipt.redaction_hits,
        "routingReason": receipt.routing_reason,
        "fullText": full_text,
        "fullTextChars": total_utf16,
        "fullTextTruncated": truncated,
        "output": { "handle": handle, "totalChars": total_utf16 },
        "worktree": report,
    });
    if let Some(t) = receipt.writer_turns {
        obj["writerTurns"] = json!(t);
    }
    if let Some(vp) = receipt.verify_passed {
        obj["verifyPassed"] = json!(vp);
    }
    if let Some(bytes) = context_pack_bytes {
        obj["contextPackBytes"] = json!(bytes);
    }
    job.result = Some(obj);
    state.job_events.notify_all();
}
