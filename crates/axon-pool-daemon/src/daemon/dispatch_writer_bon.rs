//! Daemon coordinator for bounded parallel `writer` Best-of-N (`bestOfN: 2..=3`).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;

use serde_json::{Value, json};

use crate::daemon::jobs_api::store_and_truncate;
use axon_pool_scheduler::scheduler::{WriterDispatchRequest, wall_now_ms};

use super::super::DaemonState;
use super::super::mcp::tool_job_status;
use super::dispatch_queue::{
    build_async_dispatch_response, finish_cancelled, finish_failed, make_job_title,
    new_queued_daemon_job,
};
use super::{apply_receipt_completion, receipt_usage_json};

pub(super) struct WriterBonLaunchCtx {
    pub(super) job_id: String,
    pub(super) writer_req: WriterDispatchRequest,
    pub(super) repo_root: PathBuf,
    pub(super) keep_worktree: bool,
    pub(super) overlay_uncommitted: bool,
    pub(super) is_async: bool,
    pub(super) context_pack_bytes: Option<usize>,
}

pub(super) fn maybe_dispatch_writer_bon(
    state: &Arc<DaemonState>,
    job_id: &str,
    writer_req: &WriterDispatchRequest,
    cfg: &super::dispatch_params::WriterTaskConfig,
    is_async: bool,
    context_pack_bytes: Option<usize>,
) -> Option<Result<Value, String>> {
    if cfg.best_of_n <= 1 {
        return None;
    }
    Some(run_writer_bon_dispatch(
        state,
        WriterBonLaunchCtx {
            job_id: job_id.to_string(),
            writer_req: writer_req.clone(),
            repo_root: cfg.repo_root.clone(),
            keep_worktree: cfg.keep_worktree,
            overlay_uncommitted: cfg.overlay_uncommitted,
            is_async,
            context_pack_bytes,
        },
    ))
}

pub(super) fn run_writer_bon_dispatch(
    state: &Arc<DaemonState>,
    ctx: WriterBonLaunchCtx,
) -> Result<Value, String> {
    let enqueued_at_ms = wall_now_ms();
    let title = make_job_title(&ctx.writer_req.prompt);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let job_id = ctx.job_id.clone();
    let req_n = ctx.writer_req.best_of_n;
    let is_async = ctx.is_async;

    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&ctx.repo_root, &ctx.writer_req.owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
        let mut job = new_queued_daemon_job(
            job_id.clone(),
            "writer",
            title,
            enqueued_at_ms,
            Arc::clone(&cancel_flag),
            Some((ctx.repo_root.clone(), ctx.writer_req.owned_files.clone())),
        );
        job.status = "running";
        job.started_at_ms = Some(enqueued_at_ms);
        job.stage = "best_of_n".to_string();
        job.last_event = Some(format!("并行 Best-of-{req_n} 候选验证中"));
        jobs.insert(job);
    }

    let state_bg = Arc::clone(state);
    let run = move || execute_writer_bon_job(&state_bg, ctx, &cancel_flag);
    if is_async {
        thread::spawn(run);
        let mut resp = build_async_dispatch_response(&job_id, ("running", None));
        if let Some(obj) = resp.as_object_mut() {
            obj.insert("bestOfNRequested".into(), json!(req_n));
        }
        Ok(resp)
    } else {
        run();
        tool_job_status(&json!({"jobId": job_id}), state)
    }
}

fn execute_writer_bon_job(
    state: &DaemonState,
    ctx: WriterBonLaunchCtx,
    cancel_flag: &AtomicBool,
) {
    let sched = state.scheduler();
    let res = sched.dispatch_writer_best_of_n(
        &ctx.writer_req,
        &ctx.repo_root,
        &state.worktree_dir,
        ctx.overlay_uncommitted,
        cancel_flag,
    );
    match res {
        Ok(bon) => {
            if cancel_flag.load(std::sync::atomic::Ordering::Acquire) {
                if let Some(wt) = bon.winner_worktree {
                    wt.cleanup();
                }
                finish_cancelled(state, &ctx.job_id);
                return;
            }
            if let (Some(receipt), Some(report), Some(mut wt)) =
                (bon.winner_receipt, bon.winner_report, bon.winner_worktree)
            {
                if ctx.keep_worktree {
                    let _ = wt.mark_retained_completed();
                } else {
                    wt.cleanup();
                }
                let usage = receipt_usage_json(&receipt);
                let (full_text, total_utf16, truncated, handle) = store_and_truncate(
                    &state.outputs,
                    receipt.text.clone(),
                    state.inline_utf16_limit,
                );
                let now = wall_now_ms();
                let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                let Some(job) = jobs.map.get_mut(&ctx.job_id) else {
                    return;
                };
                apply_receipt_completion(job, &receipt, now);
                if ctx.keep_worktree {
                    job.worktree_path = Some(PathBuf::from(&report.worktree_path));
                }
                let mut obj = json!({
                    "ok": true,
                    "role": "writer",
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
                    "worktree": report,
                    "bestOfNRequested": bon.plan.requested_n,
                    "bestOfNEffective": bon.plan.effective_n,
                    "bestOfNReason": bon.plan.reason,
                    "bestOfNAttempts": bon.attempts,
                    "bonStrategy": ctx.writer_req.bon_strategy.as_str(),
                });
                if let Some(ref pair) = bon.bon_pair {
                    obj["bonPair"] = json!(pair);
                }
                if let Some(vp) = receipt.verify_passed {
                    obj["verifyPassed"] = json!(vp);
                }
                if let Some(b) = ctx.context_pack_bytes {
                    obj["contextPackBytes"] = json!(b);
                }
                job.result = Some(obj);
            } else {
                let errs: Vec<&str> = bon
                    .attempts
                    .iter()
                    .filter_map(|a| a.error.as_deref())
                    .collect();
                finish_failed(
                    state,
                    &ctx.job_id,
                    format!(
                        "bestOfN ({}/{}) had no verified winner: {}",
                        bon.plan.effective_n,
                        bon.plan.requested_n,
                        errs.join(" | ")
                    ),
                );
            }
        }
        Err(e) => finish_failed(state, &ctx.job_id, e.to_string()),
    }
}
