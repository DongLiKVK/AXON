use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Instant;

use serde_json::{Value, json};
use uuid::Uuid;

use crate::PoolError;
use crate::config::CostTier;
use crate::scheduler::{
    DispatchBudgetSpec, DispatchReceipt, DispatchRequest, WriterDispatchRequest, wall_now_ms,
};
use crate::worktree::{IsolatedWorktree, WorktreeChangeReport, validate_owned_files};

use super::jobs_api::store_and_truncate;
use super::mcp::tool_job_status;
use super::{AdmissionOutcome, AdmissionSender, DaemonJob, DaemonState};

#[path = "dispatch_queue.rs"]
mod dispatch_queue;

use dispatch_queue::{
    QueueAdmissionCtx, acquire_queued_permit, build_async_dispatch_response, finish_failed,
    make_job_title, make_live_observer, new_queued_daemon_job, set_job_stage,
};
pub(in crate::daemon) use dispatch_queue::{
    compute_activity_state, finish_cancelled, queue_position, remove_from_queue, stage_label_zh,
};

struct CommonDispatchArgs {
    prompt: String,
    role: String,
    requested_tier: CostTier,
    model: Option<String>,
    family: Option<String>,
    slot_id: Option<String>,
    max_tokens: Option<u32>,
    min_output_tokens: Option<u32>,
    allow_truncated: bool,
    timeout_ms: Option<u64>,
    exclude_slots: Vec<String>,
    exclude_models: Vec<String>,
    exclude_families: Vec<String>,
    is_async: bool,
    job_id: String,
}

struct WriterTaskConfig {
    repo_root: PathBuf,
    owned_files: Vec<String>,
    keep_worktree: bool,
    verify_command: Option<String>,
    max_turns: Option<usize>,
    overlay_uncommitted: bool,
}

struct WriterRunCtx {
    writer_req: WriterDispatchRequest,
    repo_root: PathBuf,
    keep_worktree: bool,
    enqueued_at_ms: u64,
    cancel: Arc<AtomicBool>,
    overlay_uncommitted: bool,
}

enum WriterPrepAbort {
    Cancelled(Option<Box<IsolatedWorktree>>),
    Failed(Option<Box<IsolatedWorktree>>, String),
}

pub(super) fn tool_dispatch_arc(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
    let common = parse_common_dispatch_args(args, state)?;
    match common.role.as_str() {
        "readonly" => dispatch_readonly(common, state),
        "writer" => dispatch_writer(args, common, state),
        other => Err(format!("unsupported role `{other}`")),
    }
}

fn parse_string_array(args: &Value, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn parse_timeout_ms(args: &Value) -> Result<Option<u64>, String> {
    match args.get("timeoutMs") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_u64() {
            Some(ms) if ms >= 50 => Ok(Some(ms.min(600_000))),
            _ => Err("invalid timeoutMs: expected integer >= 50".into()),
        },
    }
}

fn parse_common_dispatch_args(
    args: &Value,
    state: &DaemonState,
) -> Result<CommonDispatchArgs, String> {
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing non-empty prompt".to_string())?
        .to_string();
    let role = args
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("readonly")
        .to_ascii_lowercase();
    let tier_str = args
        .get("maxCostTier")
        .and_then(Value::as_str)
        .unwrap_or("free_pool");
    let requested_tier =
        CostTier::parse(tier_str).ok_or_else(|| format!("invalid maxCostTier `{tier_str}`"))?;
    let sched_policy_tier = state.scheduler().config().policy.max_cost_tier;
    if requested_tier > sched_policy_tier {
        return Err(format!(
            "requested maxCostTier `{}` exceeds policy ceiling `{}`",
            requested_tier.as_str(),
            sched_policy_tier.as_str()
        ));
    }
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_string);
    let family = args
        .get("family")
        .and_then(Value::as_str)
        .map(str::to_string);
    let slot_id = args
        .get("slotId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let max_tokens = args
        .get("maxTokens")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v >= 1);
    let min_output_tokens = args
        .get("minOutputTokens")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v >= 1);
    let allow_truncated = args
        .get("allowTruncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let timeout_ms = parse_timeout_ms(args)?;
    let is_async = args.get("async").and_then(Value::as_bool).unwrap_or(true);
    let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]);

    Ok(CommonDispatchArgs {
        prompt,
        role,
        requested_tier,
        model,
        family,
        slot_id,
        max_tokens,
        min_output_tokens,
        allow_truncated,
        timeout_ms,
        exclude_slots: parse_string_array(args, "excludeSlots"),
        exclude_models: parse_string_array(args, "excludeModels"),
        exclude_families: parse_string_array(args, "excludeFamilies"),
        is_async,
        job_id,
    })
}

fn parse_writer_task_config(args: &Value, state: &DaemonState) -> Result<WriterTaskConfig, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let isolation = args
        .get("isolation")
        .and_then(Value::as_str)
        .unwrap_or("worktree");
    if isolation != "worktree" {
        return Err("writer tasks require isolation=worktree".into());
    }
    let workspace_raw = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "writer tasks require workspaceKey".to_string())?;
    let repo_root = Path::new(workspace_raw)
        .canonicalize()
        .map_err(|_| "cannot resolve workspaceKey".to_string())?;
    let owned_raw: Vec<String> = args
        .get("ownedFiles")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let owned_files = validate_owned_files(&owned_raw).map_err(|e| e.to_string())?;
    let keep_worktree = args
        .get("keepWorktree")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let verify_command = args
        .get("verifyCommand")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref vcmd) = verify_command {
        let decision = axon_security::l0_command::check_shell_command(vcmd);
        if !decision.allowed {
            return Err(format!(
                "verifyCommand blocked by L0 command guard ({:?}): {}",
                decision.rule_id,
                decision.reason.unwrap_or_default()
            ));
        }
    }
    let max_turns = args
        .get("maxTurns")
        .and_then(Value::as_u64)
        .and_then(|v| usize::try_from(v).ok());
    if let Some(n) = max_turns
        && !(1..=32).contains(&n)
    {
        return Err("maxTurns must be in 1..=32".into());
    }
    let overlay_uncommitted = args
        .get("overlayUncommitted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if overlay_uncommitted {
        crate::file_budget::validate_referee_protection(&owned_files).map_err(|e| e.to_string())?;
    }

    Ok(WriterTaskConfig {
        repo_root,
        owned_files,
        keep_worktree,
        verify_command,
        max_turns,
        overlay_uncommitted,
    })
}

fn apply_receipt_completion(job: &mut DaemonJob, receipt: &DispatchReceipt, now: u64) {
    job.finished_at_ms = Some(now);
    job.stage_changed_at_ms = now;
    job.last_activity_at_ms = now;
    job.status = "completed";
    job.stage = "completed".to_string();
    job.slot_id = Some(receipt.slot_id.clone());
    job.family = Some(receipt.family.clone());
    job.model = Some(receipt.model.clone());
    job.cost_tier = Some(receipt.cost_tier.as_str().to_string());
    job.last_event = Some("已完成".into());
}

fn receipt_usage_json(receipt: &DispatchReceipt) -> Value {
    json!({
        "promptTokens": receipt.usage.prompt_tokens,
        "cachedPromptTokens": receipt.usage.cached_tokens,
        "completionTokens": receipt.usage.completion_tokens,
        "totalTokens": receipt.usage.total_tokens,
        "usageKnown": receipt.usage.usage_known,
        "costKnown": matches!(receipt.usage.cost, axon_provider::CostVisibility::Known { .. }),
    })
}

fn run_sync_or_async<F>(
    state: &Arc<DaemonState>,
    job_id: &str,
    is_async: bool,
    admission_rx: Option<mpsc::Receiver<AdmissionOutcome>>,
    run: F,
) -> Result<Value, String>
where
    F: FnOnce() -> Result<(), String> + Send + 'static,
{
    if is_async {
        thread::spawn(move || {
            let _ = run();
        });
        let admission = admission_rx
            .expect("async admission channel")
            .recv()
            .map_err(|_| "dispatch worker exited before admission".to_string())??;
        Ok(build_async_dispatch_response(job_id, admission))
    } else {
        run()?;
        tool_job_status(&json!({"jobId": job_id}), state)
    }
}

fn dispatch_readonly(
    common: CommonDispatchArgs,
    state: &Arc<DaemonState>,
) -> Result<Value, String> {
    let enqueued_at_ms = wall_now_ms();
    let title = make_job_title(&common.prompt);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let job_id = common.job_id;
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.insert(new_queued_daemon_job(
            job_id.clone(),
            "readonly",
            title,
            enqueued_at_ms,
            Arc::clone(&cancel_flag),
            None,
        ));
    }

    let mut req = DispatchRequest::simple(common.prompt, common.requested_tier);
    req.request_id = job_id.clone();
    req.model = common.model;
    req.family = common.family;
    req.slot_id = common.slot_id;
    req.max_tokens = common.max_tokens;
    req.min_output_tokens = common.min_output_tokens;
    req.allow_truncated = common.allow_truncated;
    req.timeout_ms = common.timeout_ms;
    req.exclude_slots = common.exclude_slots;
    req.exclude_models = common.exclude_models;
    req.exclude_families = common.exclude_families;
    req.logical_task_id = Some(format!("ltask_{job_id}"));
    req.task_profile_key = Some(axon_router::TASK_PROFILE_READONLY.to_string());
    req.budget = Some(DispatchBudgetSpec::logical_default(&job_id));

    let (admission_tx, admission_rx) = if common.is_async {
        let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };

    let state_bg = Arc::clone(state);
    let run = move || -> Result<(), String> {
        execute_readonly_job(&state_bg, &req, enqueued_at_ms, &cancel_flag, &admission_tx)
    };

    run_sync_or_async(state, &job_id, common.is_async, admission_rx, run)
}

fn execute_readonly_job(
    state: &Arc<DaemonState>,
    req: &DispatchRequest,
    enqueued_at_ms: u64,
    cancel: &AtomicBool,
    admission_tx: &Option<AdmissionSender>,
) -> Result<(), String> {
    let sched = state.scheduler();
    let job_id = req.request_id.as_str();
    let ctx = QueueAdmissionCtx {
        job_id,
        role: "readonly",
        enqueued_at_ms,
        cancel_flag: cancel,
        admission_tx,
    };
    let Some((permit, queue_wait_ms)) = acquire_queued_permit(
        state,
        &sched,
        &ctx,
        |now_ms| sched.try_reserve_readonly_permit(req, now_ms),
        |now_ms| sched.has_free_openai_readonly(req, now_ms),
    )?
    else {
        return Ok(());
    };
    let observer = make_live_observer(state, job_id);
    let outcome = sched.dispatch_readonly_with_permit_and_observer(
        req,
        permit,
        queue_wait_ms,
        cancel,
        Some(observer),
    );
    if matches!(outcome, Err(PoolError::Cancelled)) || cancel.load(Ordering::Acquire) {
        finish_cancelled(state, job_id);
        return Ok(());
    }
    record_readonly_outcome(state, job_id, queue_wait_ms, outcome);
    Ok(())
}

fn record_readonly_outcome(
    state: &DaemonState,
    job_id: &str,
    queue_wait_ms: u64,
    outcome: Result<DispatchReceipt, PoolError>,
) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let Some(job) = jobs.map.get_mut(job_id) else {
        return;
    };
    match outcome {
        Ok(receipt) => {
            let usage = receipt_usage_json(&receipt);
            apply_receipt_completion(job, &receipt, now);
            let (full_text, total_utf16, truncated, handle) =
                store_and_truncate(&state.outputs, receipt.text, state.inline_utf16_limit);
            job.result = Some(json!({
                "ok": true,
                "role": "readonly",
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
                "queueWaitMs": queue_wait_ms,
                "prefixHash": receipt.prefix_hash,
                "prefixBytes": receipt.prefix_bytes,
                "redactionHits": receipt.redaction_hits,
                "routingReason": receipt.routing_reason,
                "fullText": full_text,
                "fullTextChars": total_utf16,
                "fullTextTruncated": truncated,
                "output": {
                    "handle": handle,
                    "totalChars": total_utf16,
                }
            }));
        }
        Err(e) => {
            job.finished_at_ms = Some(now);
            job.stage_changed_at_ms = now;
            job.last_activity_at_ms = now;
            job.status = "failed";
            job.stage = "failed".to_string();
            job.last_event = Some("执行失败".into());
            job.error = Some(e.to_string());
        }
    }
    state.job_events.notify_all();
}

fn dispatch_writer(
    args: &Value,
    common: CommonDispatchArgs,
    state: &Arc<DaemonState>,
) -> Result<Value, String> {
    let cfg = parse_writer_task_config(args, state)?;
    let enqueued_at_ms = wall_now_ms();
    let title = make_job_title(&common.prompt);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let job_id = common.job_id;
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&cfg.repo_root, &cfg.owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
        jobs.insert(new_queued_daemon_job(
            job_id.clone(),
            "writer",
            title,
            enqueued_at_ms,
            Arc::clone(&cancel_flag),
            Some((cfg.repo_root.clone(), cfg.owned_files.clone())),
        ));
    }

    let budget_spec = DispatchBudgetSpec::logical_default(&job_id);
    let logical_task_id = budget_spec.logical_task_id.clone();
    let task_profile = axon_router::infer_writer_task_profile_key(&cfg.owned_files);
    let writer_req = WriterDispatchRequest {
        request_id: job_id.clone(),
        prompt: common.prompt,
        owned_files: cfg.owned_files,
        max_cost_tier: common.requested_tier,
        model: common.model,
        family: common.family,
        max_tokens: common.max_tokens,
        min_output_tokens: common.min_output_tokens,
        exclude_slots: common.exclude_slots,
        exclude_models: common.exclude_models,
        exclude_families: common.exclude_families,
        timeout_ms: common.timeout_ms,
        verify_command: cfg.verify_command,
        verify_timeout_ms: None,
        cargo_target_dir: None,
        max_turns: cfg.max_turns,
        logical_task_id: Some(logical_task_id),
        budget: Some(budget_spec),
        task_profile_key: Some(task_profile.to_string()),
    };

    let (admission_tx, admission_rx) = if common.is_async {
        let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };

    let state_bg = Arc::clone(state);
    let run_ctx = WriterRunCtx {
        writer_req,
        repo_root: cfg.repo_root,
        keep_worktree: cfg.keep_worktree,
        enqueued_at_ms,
        cancel: cancel_flag,
        overlay_uncommitted: cfg.overlay_uncommitted,
    };
    let run =
        move || -> Result<(), String> { execute_writer_job(&state_bg, run_ctx, &admission_tx) };

    run_sync_or_async(state, &job_id, common.is_async, admission_rx, run)
}

fn prepare_writer_worktree(
    state: &DaemonState,
    ctx: &WriterRunCtx,
) -> Result<(IsolatedWorktree, u64), WriterPrepAbort> {
    let job_id = ctx.writer_req.request_id.as_str();
    if ctx.cancel.load(Ordering::Acquire) {
        return Err(WriterPrepAbort::Cancelled(None));
    }
    set_job_stage(state, job_id, "creating_worktree", Some("创建隔离工作树"));
    let budget_spec = ctx
        .writer_req
        .budget
        .as_ref()
        .expect("writer request budget spec");
    let logical_task_id = ctx
        .writer_req
        .logical_task_id
        .as_deref()
        .unwrap_or(budget_spec.logical_task_id.as_str());
    let wt_t0 = Instant::now();
    let mut wt = IsolatedWorktree::create_for_attempt_with_overlay(
        &ctx.repo_root,
        &state.worktree_dir,
        &ctx.writer_req.owned_files,
        logical_task_id,
        job_id,
        Some(budget_spec.run_id.as_str()),
        None,
        None,
        wall_now_ms(),
        ctx.overlay_uncommitted,
    )
    .map_err(|e| WriterPrepAbort::Failed(None, e.to_string()))?;
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(job) = jobs.map.get_mut(job_id) {
            job.worktree_path = Some(wt.worktree_path().to_path_buf());
        }
    }
    if ctx.cancel.load(Ordering::Acquire) {
        return Err(WriterPrepAbort::Cancelled(Some(Box::new(wt))));
    }
    if let Err(e) = wt.assert_clean_fresh() {
        return Err(WriterPrepAbort::Failed(Some(Box::new(wt)), e.to_string()));
    }
    let _ = wt.set_stamp_task_id(budget_spec.task_id.clone());
    let worktree_ms = wt_t0.elapsed().as_millis() as u64;
    let _ = wt.mark_dispatched(None);
    Ok((wt, worktree_ms))
}

fn abort_writer_prep(state: &DaemonState, job_id: &str, abort: WriterPrepAbort) {
    match abort {
        WriterPrepAbort::Cancelled(wt) => {
            if let Some(w) = wt {
                w.cleanup();
            }
            finish_cancelled(state, job_id);
        }
        WriterPrepAbort::Failed(wt, err) => {
            if let Some(w) = wt {
                w.cleanup();
            }
            finish_failed(state, job_id, err);
        }
    }
}

fn execute_writer_job(
    state: &Arc<DaemonState>,
    ctx: WriterRunCtx,
    admission_tx: &Option<AdmissionSender>,
) -> Result<(), String> {
    let sched = state.scheduler();
    let job_id = ctx.writer_req.request_id.as_str();
    let admit_ctx = QueueAdmissionCtx {
        job_id,
        role: "writer",
        enqueued_at_ms: ctx.enqueued_at_ms,
        cancel_flag: &ctx.cancel,
        admission_tx,
    };
    let Some((permits, queue_wait_ms)) = acquire_queued_permit(
        state,
        &sched,
        &admit_ctx,
        |now_ms| sched.try_reserve_writer_permit(&ctx.writer_req, now_ms),
        |now_ms| sched.has_free_http_writer(&ctx.writer_req, now_ms),
    )?
    else {
        return Ok(());
    };
    let (mut wt, worktree_ms) = match prepare_writer_worktree(state, &ctx) {
        Ok(v) => v,
        Err(abort) => {
            drop(permits);
            abort_writer_prep(state, job_id, abort);
            return Ok(());
        }
    };
    let observer = make_live_observer(state, job_id);
    let call = sched.dispatch_writer_with_permits_and_observer(
        &ctx.writer_req,
        wt.worktree_path(),
        wt.base_head(),
        worktree_ms,
        permits,
        queue_wait_ms,
        &ctx.cancel,
        Some(observer),
    );
    let receipt = match call {
        Ok(_) if ctx.cancel.load(Ordering::Acquire) => {
            wt.cleanup();
            finish_cancelled(state, job_id);
            return Ok(());
        }
        Ok(r) => r,
        Err(PoolError::Cancelled) => {
            wt.cleanup();
            finish_cancelled(state, job_id);
            return Ok(());
        }
        Err(e) => {
            wt.cleanup();
            if ctx.cancel.load(Ordering::Acquire) {
                finish_cancelled(state, job_id);
            } else {
                finish_failed(state, job_id, e.to_string());
            }
            return Ok(());
        }
    };
    set_job_stage(state, job_id, "inspecting_changes", Some("核查工作树改动"));
    let report = match wt.inspect_changes(&ctx.writer_req.owned_files) {
        Ok(rep) => rep,
        Err(e) => {
            wt.cleanup();
            finish_failed(state, job_id, e.to_string());
            return Ok(());
        }
    };
    if ctx.keep_worktree {
        let _ = wt.mark_retained_completed();
    } else {
        wt.cleanup();
    }
    record_writer_completion(state, job_id, queue_wait_ms, receipt, report);
    Ok(())
}

fn record_writer_completion(
    state: &DaemonState,
    job_id: &str,
    queue_wait_ms: u64,
    receipt: DispatchReceipt,
    report: WorktreeChangeReport,
) {
    let usage = receipt_usage_json(&receipt);
    let (full_text, total_utf16, truncated, handle) = store_and_truncate(
        &state.outputs,
        receipt.text.clone(),
        state.inline_utf16_limit,
    );
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let Some(job) = jobs.map.get_mut(job_id) else {
        return;
    };
    apply_receipt_completion(job, &receipt, now);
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
        "queueWaitMs": queue_wait_ms,
        "redactionHits": receipt.redaction_hits,
        "routingReason": receipt.routing_reason,
        "fullText": full_text,
        "fullTextChars": total_utf16,
        "fullTextTruncated": truncated,
        "output": {
            "handle": handle,
            "totalChars": total_utf16,
        },
        "worktree": report,
    });
    if let Some(t) = receipt.writer_turns {
        obj["writerTurns"] = json!(t);
    }
    if let Some(vp) = receipt.verify_passed {
        obj["verifyPassed"] = json!(vp);
    }
    job.result = Some(obj);
    state.job_events.notify_all();
}

#[cfg(test)]
mod tests {
    use super::parse_timeout_ms;
    use serde_json::json;

    #[test]
    fn parse_timeout_ms_omitted_or_null_is_none() {
        assert_eq!(parse_timeout_ms(&json!({})).unwrap(), None);
        assert_eq!(parse_timeout_ms(&json!({"timeoutMs": null})).unwrap(), None);
    }

    #[test]
    fn parse_timeout_ms_valid_and_clamped() {
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 50})).unwrap(),
            Some(50)
        );
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 180_000})).unwrap(),
            Some(180_000)
        );
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 999_999})).unwrap(),
            Some(600_000)
        );
    }

    #[test]
    fn parse_timeout_ms_rejects_invalid_values() {
        for invalid in [
            json!(0),
            json!(49),
            json!(-1),
            json!(-500),
            json!("180000"),
            json!(100.5),
        ] {
            let err = parse_timeout_ms(&json!({"timeoutMs": invalid})).unwrap_err();
            assert_eq!(err, "invalid timeoutMs: expected integer >= 50");
        }
    }
}
