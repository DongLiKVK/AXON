//! Free-pool-only multi-family concurrent racing (`race: 1..=3`) for writer dispatches.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::daemon::jobs_api::store_and_truncate;
use axon_pool_scheduler::scheduler::{
    DispatchBudgetSpec, DispatchReceipt, WriterDispatchRequest, wall_now_ms,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::config::CostTier;
use axon_pool_worktree::worktree::{IsolatedWorktree, WorktreeChangeReport};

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
    allow_paid_race: bool,
    role: &str,
    slot_id: Option<&str>,
) -> Result<(), String> {
    if !(1..=MAX_RACE_COUNT).contains(&race) {
        return Err(format!(
            "invalid race: expected integer in 1..={MAX_RACE_COUNT}"
        ));
    }
    if race > 1 {
        if !allow_paid_race && requested_tier != CostTier::FreePool {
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
    max_cost_tier: CostTier,
    family_filter: Option<&str>,
    exclude_slots: &[String],
    exclude_families: &[String],
) -> Vec<RaceTarget> {
    let now_ms = wall_now_ms();
    let Ok(pool) = state.scheduler().status(now_ms) else {
        return Vec::new();
    };
    let sched = state.scheduler();
    let cfg = sched.config();
    let speed_first = cfg.policy.routing_objective == axon_router::RoutingObjective::SpeedFirst;
    let ep_ranks: std::collections::BTreeMap<&str, i32> = cfg
        .endpoints
        .iter()
        .map(|e| (e.id.as_str(), e.rank))
        .collect();
    let cli_ranks: std::collections::BTreeMap<&str, i32> = cfg
        .cli_accounts
        .iter()
        .map(|a| (a.account.as_str(), a.rank))
        .collect();
    let mut all_writer_ids = Vec::new();
    let mut candidates: Vec<(bool, u64, i32, String, String)> = Vec::new();
    for ep in &pool.endpoints {
        if !ep.writer_capable {
            continue;
        }
        all_writer_ids.push(ep.id.clone());
        let ok_ready = ep.cost_tier <= max_cost_tier
            && ep.eligible_under_policy
            && ep.cooldown_until_ms <= now_ms
            && ep.circuit_state != "open"
            && !ep.profile.as_ref().is_some_and(|p| p.capability_demoted)
            && ep.in_flight < ep.max_concurrency
            && !exclude_slots.iter().any(|s| s == &ep.id)
            && !exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&ep.family))
            && family_filter.is_none_or(|f| f.eq_ignore_ascii_case(&ep.family));
        if ok_ready {
            let p95 = ep
                .profile
                .as_ref()
                .and_then(|p| p.latency_p95_ms)
                .unwrap_or(60_000);
            let rank = ep_ranks.get(ep.id.as_str()).copied().unwrap_or(0);
            candidates.push((false, p95, rank, ep.id.clone(), ep.family.clone()));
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
            let p95 = acc
                .profile
                .as_ref()
                .and_then(|p| p.latency_p95_ms)
                .unwrap_or(180_000);
            let rank = cli_ranks.get(acc.account.as_str()).copied().unwrap_or(0);
            candidates.push((true, p95, rank, sid, "cli".to_string()));
        }
    }
    if speed_first {
        candidates.sort_by_key(|c| (c.0, c.1, c.2));
    }

    let mut chosen: Vec<(String, String)> = Vec::new();
    let mut used_families = BTreeSet::new();
    let mut used_slots = BTreeSet::new();
    for (_, _, _, sid, fam) in &candidates {
        if chosen.len() >= race {
            break;
        }
        if used_families.insert(fam.to_ascii_lowercase()) && used_slots.insert(sid.clone()) {
            chosen.push((sid.clone(), fam.clone()));
        }
    }
    for (_, _, _, sid, fam) in &candidates {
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

type SpawnedRaceLegs = (
    Vec<(String, Arc<AtomicBool>)>,
    mpsc::Receiver<LegResult>,
    Vec<thread::JoinHandle<()>>,
);

fn spawn_race_legs(state: &Arc<DaemonState>, ctx: &RaceLaunchCtx) -> SpawnedRaceLegs {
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
            &errors,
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
    repo_root: &Path,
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
    let mut wt = state
        .worktree_pool
        .acquire_or_create(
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
    failed_leg_errors: &[String],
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
    if !failed_leg_errors.is_empty() {
        obj["failedLegErrors"] = json!(failed_leg_errors);
    }
    job.result = Some(obj);
    state.job_events.notify_all();
}

pub(super) const DEFAULT_ADAPTIVE_HEDGE_AFTER_MS: u64 = 90_000;

pub(super) fn resolve_effective_hedge_ms(
    explicit: Option<u64>,
    requested_tier: CostTier,
    policy_default_hedge_ms: Option<u64>,
    race: usize,
    slot_id: Option<&str>,
) -> Option<u64> {
    if race > 1 || slot_id.is_some() {
        return None;
    }
    match explicit {
        Some(0) => None,
        Some(ms) => Some(ms),
        None => match policy_default_hedge_ms {
            Some(0) => None,
            Some(ms) => Some(ms),
            None if requested_tier == CostTier::FreePool => Some(DEFAULT_ADAPTIVE_HEDGE_AFTER_MS),
            None => None,
        },
    }
}

pub(super) struct HedgeLaunchCtx {
    pub(super) parent_job_id: String,
    pub(super) base_req: WriterDispatchRequest,
    pub(super) repo_root: PathBuf,
    pub(super) keep_worktree: bool,
    pub(super) keep_failed_worktree: Option<bool>,
    pub(super) overlay_uncommitted: bool,
    pub(super) retry_meta: super::super::retry::WriterRetryMeta,
    pub(super) hedge_after_ms: u64,
    pub(super) is_async: bool,
    pub(super) context_pack_bytes: Option<usize>,
}

#[derive(Default)]
struct HedgePrimaryProgress {
    running_since: Option<Instant>,
    slot_id: Option<String>,
    family: Option<String>,
    stage: String,
    worktree_path: Option<PathBuf>,
}

fn select_hedge_target(
    state: &DaemonState,
    max_cost_tier: CostTier,
    primary_slot: Option<&str>,
    primary_family: Option<&str>,
    family_filter: Option<&str>,
    exclude_slots: &[String],
    exclude_families: &[String],
) -> Option<RaceTarget> {
    let now_ms = wall_now_ms();
    let pool = state.scheduler().status(now_ms).ok()?;
    let mut all_writer_ids = Vec::new();
    let speed_first = state.scheduler().config().policy.routing_objective
        == axon_router::RoutingObjective::SpeedFirst;
    let mut candidates = Vec::new();
    let allowed = |slot: &str, family: &str| {
        primary_slot != Some(slot)
            && !exclude_slots.iter().any(|s| s == slot)
            && !exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case(family))
            && family_filter.is_none_or(|f| f.eq_ignore_ascii_case(family))
    };
    let same_family = |family: &str| primary_family.is_some_and(|f| f.eq_ignore_ascii_case(family));
    for ep in pool.endpoints.iter().filter(|ep| ep.writer_capable) {
        all_writer_ids.push(ep.id.clone());
        if ep.cost_tier <= max_cost_tier
            && ep.eligible_under_policy
            && ep.cooldown_until_ms <= now_ms
            && ep.circuit_state != "open"
            && !ep.profile.as_ref().is_some_and(|p| p.capability_demoted)
            && ep.in_flight < ep.max_concurrency
            && allowed(&ep.id, &ep.family)
        {
            let p95 = ep.profile.as_ref().and_then(|p| p.latency_p95_ms);
            candidates.push((
                same_family(&ep.family),
                ep.cost_tier,
                p95.unwrap_or(60_000),
                false,
                ep.id.clone(),
                ep.family.clone(),
            ));
        }
    }
    for acc in pool.cli_accounts.iter().filter(|acc| acc.writer_capable) {
        let slot = format!("cli:{}", acc.account);
        all_writer_ids.push(slot.clone());
        if acc.enabled
            && matches!(acc.driver_state, "ready" | "conserve" | "unprobed")
            && acc.in_flight < acc.max_concurrency
            && allowed(&slot, "cli")
        {
            let p95 = acc.profile.as_ref().and_then(|p| p.latency_p95_ms);
            candidates.push((
                same_family("cli"),
                CostTier::FreePool,
                p95.unwrap_or(180_000),
                true,
                slot,
                "cli".to_string(),
            ));
        }
    }
    if speed_first {
        candidates.sort_by_key(|c| (c.0, c.3, c.2, c.1));
    } else {
        candidates.sort_by_key(|c| (c.0, c.1, c.2, c.3));
    }
    let (_, _, _, _, slot_id, family) = candidates.into_iter().next()?;
    let mut exclude_slots = exclude_slots.to_vec();
    for id in all_writer_ids {
        if id != slot_id && !exclude_slots.contains(&id) {
            exclude_slots.push(id);
        }
    }
    Some(RaceTarget {
        slot_id,
        family,
        exclude_slots,
    })
}

fn has_early_worktree_edits(wt_path: &std::path::Path) -> bool {
    axon_store::worktree_git::git_text(wt_path, &["status", "--porcelain"])
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
}

#[allow(clippy::large_enum_variant)]
enum HedgeLegOutcome {
    WonOrOk((DispatchReceipt, WorktreeChangeReport, IsolatedWorktree)),
    Failed(String, Option<IsolatedWorktree>),
    AbortedAlreadyFinalized,
}

struct HedgeLegResult {
    leg_job_id: String,
    slot_id: String,
    is_hedge: bool,
    queue_wait_ms: u64,
    outcome: HedgeLegOutcome,
}

pub(super) fn run_hedged_writer_dispatch(
    state: &Arc<DaemonState>,
    ctx: HedgeLaunchCtx,
) -> Result<Value, String> {
    let parent_id = ctx.parent_job_id.clone();
    let parent_cancel = Arc::new(AtomicBool::new(false));
    let title = make_job_title(&ctx.base_req.prompt);
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&ctx.repo_root, &ctx.base_req.owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
        let mut job = new_queued_daemon_job(
            parent_id.clone(),
            "writer",
            title,
            wall_now_ms(),
            Arc::clone(&parent_cancel),
            Some((ctx.repo_root.clone(), ctx.base_req.owned_files.clone())),
        );
        job.retry_meta = Some(Box::new(ctx.retry_meta.clone()));
        jobs.insert(job);
    }
    let state_bg = Arc::clone(state);
    if ctx.is_async {
        let (tx, rx) = mpsc::sync_channel::<super::super::AdmissionOutcome>(1);
        thread::spawn(move || execute_hedged_writer(state_bg, ctx, parent_cancel, Some(tx)));
        let admission = rx.recv().map_err(|e| e.to_string())??;
        Ok(build_async_dispatch_response(&parent_id, admission))
    } else {
        execute_hedged_writer(state_bg, ctx, parent_cancel, None);
        tool_job_status(&json!({"jobId": parent_id}), state)
    }
}

fn hedge_observer(
    state: &Arc<DaemonState>,
    parent_id: &str,
    progress: Arc<Mutex<HedgePrimaryProgress>>,
) -> axon_pool_scheduler::scheduler::DispatchLiveCallback {
    use axon_pool_scheduler::scheduler::DispatchLiveEvent;
    let live = super::dispatch_queue::make_live_observer(state, parent_id);
    Arc::new(move |event| {
        let mut p = progress.lock().unwrap_or_else(|e| e.into_inner());
        match &event {
            DispatchLiveEvent::SlotSelected {
                slot_id, family, ..
            } => {
                p.slot_id = Some(slot_id.clone());
                p.family = Some(family.clone());
                p.running_since = Some(Instant::now());
            }
            DispatchLiveEvent::Stage { stage, .. } => p.stage = stage.to_string(),
            DispatchLiveEvent::Progress(ev) => {
                if let Some(stage) = ev.stage.as_ref().or(ev.step_state.as_ref()) {
                    p.stage.clone_from(stage);
                }
            }
            DispatchLiveEvent::PrefillHeartbeat { .. } => p.stage = "prefill".to_string(),
        }
        drop(p);
        live(event);
    })
}

fn run_primary_hedge_leg(
    state: &Arc<DaemonState>,
    ctx: &HedgeLaunchCtx,
    primary_cancel: &AtomicBool,
    progress: &Arc<Mutex<HedgePrimaryProgress>>,
    admission_tx: Option<super::super::AdmissionSender>,
    tx: mpsc::Sender<HedgeLegResult>,
) {
    let parent_id = ctx.parent_job_id.clone();
    let req = &ctx.base_req;
    let sched = state.scheduler();
    let enqueued_at_ms = state
        .jobs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .map
        .get(&parent_id)
        .map_or_else(wall_now_ms, |job| job.enqueued_at_ms);
    let admission = super::dispatch_queue::acquire_queued_permit(
        state,
        &sched,
        &super::dispatch_queue::QueueAdmissionCtx {
            job_id: &parent_id,
            role: "writer",
            pinned_slot: req.slot_id.as_deref(),
            enqueued_at_ms,
            cancel_flag: primary_cancel,
            admission_tx: &admission_tx,
        },
        |now| sched.try_reserve_writer_permit(req, now),
        |now| sched.has_free_http_writer(req, now),
    );
    let Ok(Some((permits, queue_wait_ms))) = admission else {
        let _ = tx.send(HedgeLegResult {
            leg_job_id: parent_id,
            slot_id: String::new(),
            is_hedge: false,
            queue_wait_ms: 0,
            outcome: HedgeLegOutcome::AbortedAlreadyFinalized,
        });
        return;
    };
    let start = Instant::now();
    let outcome = execute_primary_with_worktree(state, ctx, primary_cancel, progress, |wt| {
        let observer = hedge_observer(state, &parent_id, Arc::clone(progress));
        sched
            .dispatch_writer_with_permits_and_observer(
                req,
                wt.worktree_path(),
                wt.base_head(),
                start.elapsed().as_millis() as u64,
                permits,
                queue_wait_ms,
                primary_cancel,
                Some(observer),
            )
            .map_err(|e| e.to_string())
    });
    let mut p = progress.lock().unwrap_or_else(|e| e.into_inner());
    p.stage = "completed".into();
    let _ = tx.send(HedgeLegResult {
        leg_job_id: parent_id,
        slot_id: p.slot_id.clone().unwrap_or_default(),
        is_hedge: false,
        queue_wait_ms,
        outcome,
    });
}

fn execute_primary_with_worktree(
    state: &DaemonState,
    ctx: &HedgeLaunchCtx,
    primary_cancel: &AtomicBool,
    progress: &Mutex<HedgePrimaryProgress>,
    dispatch: impl FnOnce(&IsolatedWorktree) -> Result<DispatchReceipt, String>,
) -> HedgeLegOutcome {
    let req = &ctx.base_req;
    let Some(budget) = req.budget.as_ref() else {
        return HedgeLegOutcome::Failed("missing writer budget".into(), None);
    };
    let mut wt = match state.worktree_pool.acquire_or_create(
        &ctx.repo_root,
        &state.worktree_dir,
        &req.owned_files,
        req.logical_task_id
            .as_deref()
            .unwrap_or(&budget.logical_task_id),
        &req.request_id,
        Some(&budget.run_id),
        None,
        None,
        wall_now_ms(),
        ctx.overlay_uncommitted,
    ) {
        Ok(wt) => wt,
        Err(e) => return HedgeLegOutcome::Failed(e.to_string(), None),
    };
    let path = wt.worktree_path().to_path_buf();
    progress
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .worktree_path = Some(path.clone());
    if let Some(job) = state
        .jobs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .map
        .get_mut(&ctx.parent_job_id)
    {
        job.worktree_path = Some(path);
    }
    let result = (|| {
        wt.assert_clean_fresh().map_err(|e| e.to_string())?;
        let _ = wt.set_stamp_task_id(budget.task_id.clone());
        let _ = wt.mark_dispatched(None);
        if primary_cancel.load(Ordering::Acquire) {
            return Err(PoolError::Cancelled.to_string());
        }
        let receipt = dispatch(&wt)?;
        progress.lock().unwrap_or_else(|e| e.into_inner()).stage = "inspecting_changes".into();
        let report = wt
            .inspect_changes(&req.owned_files)
            .map_err(|e| e.to_string())?;
        Ok((receipt, report))
    })();
    match result {
        Ok((receipt, report)) => HedgeLegOutcome::WonOrOk((receipt, report, wt)),
        Err(e) if primary_cancel.load(Ordering::Acquire) => {
            wt.cleanup();
            HedgeLegOutcome::Failed(e, None)
        }
        Err(e) => HedgeLegOutcome::Failed(e, Some(wt)),
    }
}

fn pending_hedge_target(
    state: &DaemonState,
    ctx: &HedgeLaunchCtx,
    progress: &Mutex<HedgePrimaryProgress>,
) -> Option<RaceTarget> {
    let p = progress.lock().unwrap_or_else(|e| e.into_inner());
    let too_late = |stage: &str| matches!(stage, "verifying" | "inspecting_changes" | "completed");
    if p.running_since?.elapsed() < Duration::from_millis(ctx.hedge_after_ms) || too_late(&p.stage)
    {
        return None;
    }
    let slot = p.slot_id.clone()?;
    let (family, path) = (p.family.clone(), p.worktree_path.clone());
    drop(p);
    if path.as_deref().is_some_and(has_early_worktree_edits) {
        return None;
    }
    let req = &ctx.base_req;
    let target = select_hedge_target(
        state,
        req.max_cost_tier,
        Some(slot.as_str()),
        family.as_deref(),
        req.family.as_deref(),
        &req.exclude_slots,
        &req.exclude_families,
    )?;
    let p = progress.lock().unwrap_or_else(|e| e.into_inner());
    (!too_late(&p.stage) && p.slot_id == Some(slot)).then_some(target)
}

fn run_secondary_hedge_leg(
    state: &Arc<DaemonState>,
    ctx: &HedgeLaunchCtx,
    target: RaceTarget,
    cancel: &AtomicBool,
    tx: mpsc::Sender<HedgeLegResult>,
) {
    let mut req = ctx.base_req.clone();
    req.request_id = format!("{}_h1", ctx.parent_job_id);
    req.exclude_slots = target.exclude_slots;
    req.budget = Some(DispatchBudgetSpec::logical_default(&req.request_id));
    req.logical_task_id = Some(format!("ltask_{}", req.request_id));
    let leg = LegResult {
        outcome: run_single_race_leg(state, &req, &ctx.repo_root, ctx.overlay_uncommitted, cancel),
        leg_job_id: req.request_id,
        slot_id: target.slot_id,
    };
    let _ = tx.send(HedgeLegResult {
        leg_job_id: leg.leg_job_id,
        slot_id: leg.slot_id,
        is_hedge: true,
        queue_wait_ms: 0,
        outcome: leg.outcome.map_or_else(
            |e| HedgeLegOutcome::Failed(e, None),
            HedgeLegOutcome::WonOrOk,
        ),
    });
}

#[derive(Default)]
struct HedgeResults {
    winner: Option<WinnerTuple>,
    primary_failed_wt: Option<(IsolatedWorktree, String)>,
    hedge_slot_id: Option<String>,
    primary_queue_wait_ms: u64,
    primary_aborted: bool,
    cancelled_ids: Vec<String>,
    errors: Vec<String>,
}

impl HedgeResults {
    fn accept(
        &mut self,
        res: HedgeLegResult,
        ctx: &HedgeLaunchCtx,
        cancelled: bool,
        primary_cancel: &AtomicBool,
        hedge_cancel: &AtomicBool,
    ) {
        if !res.is_hedge {
            self.primary_queue_wait_ms = res.queue_wait_ms;
        }
        match res.outcome {
            HedgeLegOutcome::WonOrOk((receipt, report, mut wt))
                if !cancelled && self.winner.is_none() && receipt.verify_passed != Some(false) =>
            {
                let other_id = if res.is_hedge {
                    primary_cancel.store(true, Ordering::Release);
                    ctx.parent_job_id.clone()
                } else {
                    hedge_cancel.store(true, Ordering::Release);
                    format!("{}_h1", ctx.parent_job_id)
                };
                if self.hedge_slot_id.is_some() && !self.cancelled_ids.contains(&other_id) {
                    self.cancelled_ids.push(other_id);
                }
                if ctx.keep_worktree {
                    let _ = wt.mark_retained_completed();
                } else {
                    wt.cleanup();
                }
                if let Some((wt, _)) = self.primary_failed_wt.take() {
                    wt.cleanup();
                }
                self.winner = Some((res.leg_job_id, receipt.slot_id.clone(), receipt, report, wt));
            }
            HedgeLegOutcome::WonOrOk((receipt, _, wt)) => {
                wt.cleanup();
                if receipt.verify_passed == Some(false) {
                    self.errors
                        .push(format!("{}: verification failed", receipt.slot_id));
                }
                if !self.cancelled_ids.contains(&res.leg_job_id) {
                    self.cancelled_ids.push(res.leg_job_id);
                }
            }
            HedgeLegOutcome::Failed(e, wt_opt) => {
                self.errors.push(format!("{}: {e}", res.slot_id));
                if !res.is_hedge && !cancelled && self.winner.is_none() {
                    self.primary_failed_wt = wt_opt.map(|w| (w, e));
                } else if let Some(wt) = wt_opt {
                    wt.cleanup();
                }
            }
            HedgeLegOutcome::AbortedAlreadyFinalized => self.primary_aborted = true,
        }
    }
}

fn execute_hedged_writer(
    state: Arc<DaemonState>,
    ctx: HedgeLaunchCtx,
    parent_cancel: Arc<AtomicBool>,
    admission_tx: Option<super::super::AdmissionSender>,
) {
    let primary_cancel = AtomicBool::new(parent_cancel.load(Ordering::Acquire));
    let hedge_cancel = AtomicBool::new(false);
    let progress = Arc::new(Mutex::new(HedgePrimaryProgress::default()));
    let mut results = HedgeResults::default();
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        let primary_tx = tx.clone();
        let mut handles = vec![scope.spawn(|| {
            run_primary_hedge_leg(
                &state,
                &ctx,
                &primary_cancel,
                &progress,
                admission_tx,
                primary_tx,
            );
        })];
        let mut launched = 1;
        let mut received = 0;
        while received < launched {
            if parent_cancel.load(Ordering::Acquire) {
                primary_cancel.store(true, Ordering::Release);
                hedge_cancel.store(true, Ordering::Release);
            }
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(res) => {
                    received += 1;
                    results.accept(
                        res,
                        &ctx,
                        parent_cancel.load(Ordering::Acquire),
                        &primary_cancel,
                        &hedge_cancel,
                    );
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // The coordinator holds a sender for the optional second leg.
                    if handles.iter().all(|h| h.is_finished()) {
                        for res in rx.try_iter() {
                            results.accept(
                                res,
                                &ctx,
                                parent_cancel.load(Ordering::Acquire),
                                &primary_cancel,
                                &hedge_cancel,
                            );
                        }
                        break;
                    }
                    if results.hedge_slot_id.is_none()
                        && !parent_cancel.load(Ordering::Acquire)
                        && let Some(target) = pending_hedge_target(&state, &ctx, &progress)
                        && !parent_cancel.load(Ordering::Acquire)
                    {
                        results.hedge_slot_id = Some(target.slot_id.clone());
                        launched = 2;
                        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(job) = jobs.map.get_mut(&ctx.parent_job_id) {
                            job.last_event =
                                Some(format!("尾延迟对冲已派发 -> {}", target.slot_id));
                        }
                        drop(jobs);
                        let hedge_tx = tx.clone();
                        handles.push(scope.spawn(|| {
                            run_secondary_hedge_leg(&state, &ctx, target, &hedge_cancel, hedge_tx);
                        }));
                    }
                }
            }
        }
        for handle in handles {
            if handle.join().is_err() {
                results.errors.push("writer leg panicked".into());
            }
        }
    });
    if parent_cancel.load(Ordering::Acquire) {
        if let Some((_, _, _, _, wt)) = results.winner {
            wt.cleanup();
        }
        if let Some((wt, _)) = results.primary_failed_wt.take() {
            wt.cleanup();
        }
        finish_cancelled(&state, &ctx.parent_job_id);
    } else if let Some(winner) = results.winner.take() {
        if let Some((wt, _)) = results.primary_failed_wt.take() {
            wt.cleanup();
        }
        record_hedge_winner(&state, &ctx, winner, &results);
    } else if !results.primary_aborted {
        if let Some((mut wt, err_msg)) = results.primary_failed_wt.take() {
            super::handle_writer_failure(
                &state,
                &ctx.parent_job_id,
                &mut wt,
                ctx.keep_failed_worktree,
                err_msg,
            );
        } else {
            finish_failed(&state, &ctx.parent_job_id, results.errors.join(" | "));
        }
    }
}

fn record_hedge_winner(
    state: &DaemonState,
    ctx: &HedgeLaunchCtx,
    (win_id, win_slot, receipt, report, _): WinnerTuple,
    results: &HedgeResults,
) {
    let hedge_spawned = results.hedge_slot_id.is_some();
    let is_hedge = win_id != ctx.parent_job_id;
    let usage = receipt_usage_json(&receipt);
    let (full_text, total_utf16, truncated, handle) = store_and_truncate(
        &state.outputs,
        receipt.text.clone(),
        state.inline_utf16_limit,
    );
    let mut obj = json!({
        "ok": true,
        "role": "writer",
        "hedged": hedge_spawned,
        "hedgeTriggered": hedge_spawned,
        "hedgeSlotId": results.hedge_slot_id,
        "winnerSlotId": win_slot,
        "winnerLeg": if is_hedge { "hedge" } else { "primary" },
        "winnerJobId": win_id,
        "cancelledJobIds": results.cancelled_ids,
        "queueWaitMs": results.primary_queue_wait_ms,
        "worktree": report,
        "runId": receipt.run_id,
        "logicalTaskId": receipt.logical_task_id,
        "attemptId": receipt.attempt_id,
        "reservationId": receipt.reservation_id,
        "slotId": receipt.slot_id,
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
    });
    if let Some(t) = receipt.writer_turns {
        obj["writerTurns"] = json!(t);
    }
    if let Some(vp) = receipt.verify_passed {
        obj["verifyPassed"] = json!(vp);
    }
    if let Some(bytes) = ctx.context_pack_bytes {
        obj["contextPackBytes"] = json!(bytes);
    }
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(&ctx.parent_job_id) {
        apply_receipt_completion(job, &receipt, wall_now_ms());
        job.worktree_path = Some(PathBuf::from(&report.worktree_path));
        job.result = Some(obj);
        state.job_events.notify_all();
    }
}
