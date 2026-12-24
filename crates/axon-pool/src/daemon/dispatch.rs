use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uuid::Uuid;

use crate::PoolError;
use crate::config::CostTier;
use crate::scheduler::{
    AdmissionCheck, DispatchBudgetSpec, DispatchLiveCallback, DispatchLiveEvent, DispatchRequest,
    PoolScheduler, WriterDispatchRequest, wall_now_ms,
};
use crate::worktree::{IsolatedWorktree, validate_owned_files};

use super::jobs_api::store_and_truncate;
use super::mcp::tool_job_status;
use super::{
    AdmissionOutcome, AdmissionSender, DaemonJob, DaemonState, MAX_TITLE_CHARS, QueuedEntry,
};

pub(super) fn tool_dispatch_arc(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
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
    let str_vec = |key: &str| -> Vec<String> {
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
    };
    let exclude_slots = str_vec("excludeSlots");
    let exclude_models = str_vec("excludeModels");
    let exclude_families = str_vec("excludeFamilies");
    let is_async = args.get("async").and_then(Value::as_bool).unwrap_or(true);
    let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]);

    match role.as_str() {
        "readonly" => {
            let enqueued_at_ms = wall_now_ms();
            let title = make_job_title(&prompt);
            let cancel_flag = Arc::new(AtomicBool::new(false));
            {
                let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                jobs.insert(DaemonJob {
                    job_id: job_id.clone(),
                    role: "readonly",
                    title,
                    status: "queued",
                    stage: "queued".to_string(),
                    slot_id: None,
                    slot_display_name: None,
                    family: None,
                    model: None,
                    cost_tier: None,
                    backend_kind: None,
                    result: None,
                    error: None,
                    workspace_root: None,
                    owned_files: Vec::new(),
                    worktree_path: None,
                    enqueued_at_ms,
                    started_at_ms: None,
                    queue_wait_ms: 0,
                    finished_at_ms: None,
                    stage_changed_at_ms: enqueued_at_ms,
                    last_activity_at_ms: enqueued_at_ms,
                    tool_calls: 0,
                    last_tool_name: None,
                    stream_bytes: 0,
                    heartbeat_count: 0,
                    last_event: None,
                    cancel_flag: Arc::clone(&cancel_flag),
                    cancel_requested_at_ms: None,
                });
            }
            let mut req = DispatchRequest::simple(prompt, requested_tier);
            req.request_id = job_id.clone();
            req.model = model;
            req.family = family;
            req.max_tokens = max_tokens;
            req.min_output_tokens = min_output_tokens;
            req.allow_truncated = allow_truncated;
            req.exclude_slots = exclude_slots;
            req.exclude_models = exclude_models;
            req.exclude_families = exclude_families;
            req.logical_task_id = Some(format!("ltask_{job_id}"));
            req.task_profile_key = Some(axon_router::TASK_PROFILE_READONLY.to_string());
            req.budget = Some(DispatchBudgetSpec::logical_default(&job_id));

            let (admission_tx, admission_rx) = if is_async {
                let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };

            let run = {
                let state_bg = Arc::clone(state);
                let job_id_bg = job_id.clone();
                let cancel_bg = Arc::clone(&cancel_flag);
                move || -> Result<(), String> {
                    let sched = state_bg.scheduler();
                    let Some((permit, queue_wait_ms)) = acquire_queued_permit(
                        &state_bg,
                        &sched,
                        &job_id_bg,
                        "readonly",
                        enqueued_at_ms,
                        &cancel_bg,
                        &admission_tx,
                        |now_ms| sched.try_reserve_readonly_permit(&req, now_ms),
                        |now_ms| sched.has_free_openai_readonly(&req, now_ms),
                    )?
                    else {
                        return Ok(());
                    };
                    let observer = make_live_observer(&state_bg, &job_id_bg);
                    let outcome = sched.dispatch_readonly_with_permit_and_observer(
                        &req,
                        permit,
                        queue_wait_ms,
                        &cancel_bg,
                        Some(observer),
                    );
                    if matches!(outcome, Err(PoolError::Cancelled))
                        || cancel_bg.load(Ordering::Acquire)
                    {
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    let now = wall_now_ms();
                    let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                    let Some(job) = jobs.map.get_mut(&job_id_bg) else {
                        return Ok(());
                    };
                    job.finished_at_ms = Some(now);
                    job.stage_changed_at_ms = now;
                    job.last_activity_at_ms = now;
                    match outcome {
                        Ok(receipt) => {
                            let (full_text, total_utf16, truncated, handle) = store_and_truncate(
                                &state_bg.outputs,
                                receipt.text,
                                state_bg.inline_utf16_limit,
                            );
                            job.status = "completed";
                            job.stage = "completed".to_string();
                            job.slot_id = Some(receipt.slot_id.clone());
                            job.family = Some(receipt.family.clone());
                            job.model = Some(receipt.model.clone());
                            job.cost_tier = Some(receipt.cost_tier.as_str().to_string());
                            job.last_event = Some("已完成".into());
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
                                "usage": {
                                    "promptTokens": receipt.usage.prompt_tokens,
                                    "cachedPromptTokens": receipt.usage.cached_tokens,
                                    "completionTokens": receipt.usage.completion_tokens,
                                    "totalTokens": receipt.usage.total_tokens,
                                    "usageKnown": receipt.usage.usage_known,
                                    "costKnown": matches!(receipt.usage.cost, axon_provider::CostVisibility::Known { .. }),
                                },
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
                            job.status = "failed";
                            job.stage = "failed".to_string();
                            job.last_event = Some("执行失败".into());
                            job.error = Some(e.to_string());
                        }
                    }
                    state_bg.job_events.notify_all();
                    Ok(())
                }
            };

            if is_async {
                thread::spawn(move || {
                    let _ = run();
                });
                let admission = admission_rx
                    .expect("async admission channel")
                    .recv()
                    .map_err(|_| "dispatch worker exited before admission".to_string())??;
                Ok(build_async_dispatch_response(&job_id, admission))
            } else {
                run()?;
                tool_job_status(&json!({"jobId": job_id}), state)
            }
        }
        "writer" => {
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

            let enqueued_at_ms = wall_now_ms();
            let title = make_job_title(&prompt);
            let cancel_flag = Arc::new(AtomicBool::new(false));
            {
                let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                if jobs.has_active_overlap(&repo_root, &owned_files) {
                    return Err("ownedFiles overlap with an active writer job".into());
                }
                jobs.insert(DaemonJob {
                    job_id: job_id.clone(),
                    role: "writer",
                    title,
                    status: "queued",
                    stage: "queued".to_string(),
                    slot_id: None,
                    slot_display_name: None,
                    family: None,
                    model: None,
                    cost_tier: None,
                    backend_kind: None,
                    result: None,
                    error: None,
                    workspace_root: Some(repo_root.clone()),
                    owned_files: owned_files.clone(),
                    worktree_path: None,
                    enqueued_at_ms,
                    started_at_ms: None,
                    queue_wait_ms: 0,
                    finished_at_ms: None,
                    stage_changed_at_ms: enqueued_at_ms,
                    last_activity_at_ms: enqueued_at_ms,
                    tool_calls: 0,
                    last_tool_name: None,
                    stream_bytes: 0,
                    heartbeat_count: 0,
                    last_event: None,
                    cancel_flag: Arc::clone(&cancel_flag),
                    cancel_requested_at_ms: None,
                });
            }

            let budget_spec = DispatchBudgetSpec::logical_default(&job_id);
            let logical_task_id = budget_spec.logical_task_id.clone();
            let task_profile = axon_router::infer_writer_task_profile_key(&owned_files);
            let writer_req = WriterDispatchRequest {
                request_id: job_id.clone(),
                prompt,
                owned_files,
                max_cost_tier: requested_tier,
                model,
                family,
                max_tokens,
                min_output_tokens,
                exclude_slots,
                exclude_models,
                exclude_families,
                timeout_ms: None,
                verify_command,
                max_turns,
                logical_task_id: Some(logical_task_id),
                budget: Some(budget_spec),
                task_profile_key: Some(task_profile.to_string()),
            };

            let (admission_tx, admission_rx) = if is_async {
                let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };

            let run = {
                let state_bg = Arc::clone(state);
                let job_id_bg = job_id.clone();
                let cancel_bg = Arc::clone(&cancel_flag);
                move || -> Result<(), String> {
                    let sched = state_bg.scheduler();
                    let Some((permits, queue_wait_ms)) = acquire_queued_permit(
                        &state_bg,
                        &sched,
                        &job_id_bg,
                        "writer",
                        enqueued_at_ms,
                        &cancel_bg,
                        &admission_tx,
                        |now_ms| sched.try_reserve_writer_permit(&writer_req, now_ms),
                        |now_ms| sched.has_free_http_writer(&writer_req, now_ms),
                    )?
                    else {
                        return Ok(());
                    };
                    if cancel_bg.load(Ordering::Acquire) {
                        drop(permits);
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    set_job_stage(
                        &state_bg,
                        &job_id_bg,
                        "creating_worktree",
                        Some("创建隔离工作树"),
                    );
                    let budget_spec = writer_req
                        .budget
                        .as_ref()
                        .expect("writer request budget spec");
                    let logical_task_id = writer_req
                        .logical_task_id
                        .as_deref()
                        .unwrap_or(budget_spec.logical_task_id.as_str());
                    let wt_t0 = Instant::now();
                    let mut wt = match IsolatedWorktree::create_for_attempt(
                        &repo_root,
                        &state_bg.worktree_dir,
                        &writer_req.owned_files,
                        logical_task_id,
                        &job_id_bg,
                        Some(budget_spec.run_id.as_str()),
                        None,
                        None,
                        wall_now_ms(),
                    ) {
                        Ok(w) => w,
                        Err(e) => {
                            drop(permits);
                            finish_failed(&state_bg, &job_id_bg, e.to_string());
                            return Ok(());
                        }
                    };
                    {
                        let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(job) = jobs.map.get_mut(&job_id_bg) {
                            job.worktree_path = Some(wt.worktree_path().to_path_buf());
                        }
                    }
                    if cancel_bg.load(Ordering::Acquire) {
                        drop(permits);
                        wt.cleanup();
                        finish_cancelled(&state_bg, &job_id_bg);
                        return Ok(());
                    }
                    if let Err(e) = wt.assert_clean_fresh() {
                        drop(permits);
                        wt.cleanup();
                        finish_failed(&state_bg, &job_id_bg, e.to_string());
                        return Ok(());
                    }
                    let _ = wt.set_stamp_task_id(budget_spec.task_id.clone());
                    let worktree_ms = wt_t0.elapsed().as_millis() as u64;
                    let _ = wt.mark_dispatched(None);
                    let observer = make_live_observer(&state_bg, &job_id_bg);
                    let call = sched.dispatch_writer_with_permits_and_observer(
                        &writer_req,
                        wt.worktree_path(),
                        wt.base_head(),
                        worktree_ms,
                        permits,
                        queue_wait_ms,
                        &cancel_bg,
                        Some(observer),
                    );
                    let receipt = match call {
                        Ok(r) => {
                            if cancel_bg.load(Ordering::Acquire) {
                                wt.cleanup();
                                finish_cancelled(&state_bg, &job_id_bg);
                                return Ok(());
                            }
                            r
                        }
                        Err(PoolError::Cancelled) => {
                            wt.cleanup();
                            finish_cancelled(&state_bg, &job_id_bg);
                            return Ok(());
                        }
                        Err(e) => {
                            wt.cleanup();
                            if cancel_bg.load(Ordering::Acquire) {
                                finish_cancelled(&state_bg, &job_id_bg);
                            } else {
                                finish_failed(&state_bg, &job_id_bg, e.to_string());
                            }
                            return Ok(());
                        }
                    };
                    set_job_stage(
                        &state_bg,
                        &job_id_bg,
                        "inspecting_changes",
                        Some("核查工作树改动"),
                    );
                    let report = match wt.inspect_changes(&writer_req.owned_files) {
                        Ok(rep) => rep,
                        Err(e) => {
                            wt.cleanup();
                            finish_failed(&state_bg, &job_id_bg, e.to_string());
                            return Ok(());
                        }
                    };
                    if keep_worktree {
                        let _ = wt.mark_retained_completed();
                    } else {
                        wt.cleanup();
                    }
                    let (full_text, total_utf16, truncated, handle) = store_and_truncate(
                        &state_bg.outputs,
                        receipt.text,
                        state_bg.inline_utf16_limit,
                    );
                    let now = wall_now_ms();
                    let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(job) = jobs.map.get_mut(&job_id_bg) {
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
                            "usage": {
                                "promptTokens": receipt.usage.prompt_tokens,
                                "cachedPromptTokens": receipt.usage.cached_tokens,
                                "completionTokens": receipt.usage.completion_tokens,
                                "totalTokens": receipt.usage.total_tokens,
                                "usageKnown": receipt.usage.usage_known,
                                "costKnown": matches!(receipt.usage.cost, axon_provider::CostVisibility::Known { .. }),
                            },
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
                        state_bg.job_events.notify_all();
                    }
                    Ok(())
                }
            };

            if is_async {
                thread::spawn(move || {
                    let _ = run();
                });
                let admission = admission_rx
                    .expect("async admission channel")
                    .recv()
                    .map_err(|_| "dispatch worker exited before admission".to_string())??;
                Ok(build_async_dispatch_response(&job_id, admission))
            } else {
                run()?;
                tool_job_status(&json!({"jobId": job_id}), state)
            }
        }
        other => Err(format!("unsupported role `{other}`")),
    }
}
fn is_queue_turn(
    queue: &VecDeque<QueuedEntry>,
    job_id: &str,
    role: &'static str,
    role_fast_lane_free: bool,
) -> bool {
    if role_fast_lane_free && matches!(role, "readonly" | "writer") {
        queue
            .iter()
            .find(|e| e.role == role)
            .is_some_and(|e| e.job_id == job_id)
    } else {
        queue.front().is_some_and(|e| e.job_id == job_id)
    }
}

pub(super) fn remove_from_queue(state: &DaemonState, job_id: &str) {
    let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    queue.retain(|e| e.job_id != job_id);
}

pub(super) fn queue_position(state: &DaemonState, job_id: &str) -> Option<usize> {
    let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
    queue
        .iter()
        .position(|e| e.job_id == job_id)
        .map(|idx| idx + 1)
}

fn mark_job_running(state: &DaemonState, job_id: &str, queue_wait_ms: u64) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id)
        && job.status == "queued"
        && !job.cancel_flag.load(Ordering::Acquire)
    {
        job.status = "running";
        job.started_at_ms = Some(now);
        job.queue_wait_ms = queue_wait_ms;
        job.stage = "probing_slots".to_string();
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("已获准执行".into());
    }
}

fn remove_job(state: &DaemonState, job_id: &str) {
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    jobs.map.remove(job_id);
    jobs.order.retain(|id| id != job_id);
    state.job_events.notify_all();
}

fn send_admission(tx: &Option<AdmissionSender>, val: AdmissionOutcome) {
    if let Some(sender) = tx {
        let _ = sender.send(val);
    }
}

fn build_async_dispatch_response(
    job_id: &str,
    (initial_status, queue_pos): (&'static str, Option<usize>),
) -> Value {
    let mut resp = json!({
        "ok": true,
        "jobId": job_id,
        "status": initial_status,
    });
    if let Some(pos) = queue_pos {
        resp["queuePosition"] = json!(pos);
    }
    resp
}

#[allow(clippy::too_many_arguments)]
fn acquire_queued_permit<P, R, F>(
    state: &DaemonState,
    sched: &PoolScheduler,
    job_id: &str,
    role: &'static str,
    enqueued_at_ms: u64,
    cancel_flag: &AtomicBool,
    admission_tx: &Option<AdmissionSender>,
    mut try_reserve: R,
    mut has_fast_lane_free: F,
) -> Result<Option<(P, u64)>, String>
where
    R: FnMut(u64) -> Result<P, AdmissionCheck>,
    F: FnMut(u64) -> bool,
{
    let policy = &sched.config().policy;
    let max_queue_depth = policy.max_queue_depth;
    let queue_wait_ms = policy.queue_wait_ms;

    if cancel_flag.load(Ordering::Acquire) {
        finish_cancelled(state, job_id);
        send_admission(admission_tx, Ok(("cancelled", None)));
        return Ok(None);
    }

    {
        let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.is_empty() {
            match try_reserve(enqueued_at_ms) {
                Ok(permit) => {
                    drop(queue);
                    mark_job_running(state, job_id, 0);
                    send_admission(admission_tx, Ok(("running", None)));
                    return Ok(Some((permit, 0)));
                }
                Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                    drop(queue);
                    finish_failed(state, job_id, msg);
                    send_admission(admission_tx, Ok(("failed", None)));
                    return Ok(None);
                }
                Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {}
            }
        }

        if max_queue_depth == 0 || queue_wait_ms == 0 {
            drop(queue);
            remove_job(state, job_id);
            let msg = "all eligible slots are busy (queueing disabled)".to_string();
            send_admission(admission_tx, Err(msg.clone()));
            return Err(msg);
        }
        if queue.len() >= max_queue_depth {
            let len = queue.len();
            drop(queue);
            remove_job(state, job_id);
            let msg = format!("dispatch queue is full ({len}/{max_queue_depth})");
            send_admission(admission_tx, Err(msg.clone()));
            return Err(msg);
        }

        queue.push_back(QueuedEntry {
            job_id: job_id.to_string(),
            role,
            enqueued_at_ms,
        });
        let pos = queue.len();
        drop(queue);
        send_admission(admission_tx, Ok(("queued", Some(pos))));
    }

    let wait_t0 = Instant::now();
    let deadline = wait_t0 + Duration::from_millis(queue_wait_ms);
    loop {
        if state.shutdown.load(Ordering::Acquire) {
            remove_from_queue(state, job_id);
            finish_failed(state, job_id, "daemon shutting down".into());
            sched.notify_all_waiters();
            return Ok(None);
        }
        if cancel_flag.load(Ordering::Acquire) {
            remove_from_queue(state, job_id);
            finish_cancelled(state, job_id);
            sched.notify_all_waiters();
            return Ok(None);
        }
        if Instant::now() >= deadline {
            remove_from_queue(state, job_id);
            finish_failed(
                state,
                job_id,
                format!("queue wait timeout after {queue_wait_ms}ms"),
            );
            sched.notify_all_waiters();
            return Ok(None);
        }

        let epoch = sched.slot_release_epoch();
        let now_ms = wall_now_ms();
        {
            let mut queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
            let fast_lane_free = has_fast_lane_free(now_ms);
            if is_queue_turn(&queue, job_id, role, fast_lane_free) {
                match try_reserve(now_ms) {
                    Ok(permit) => {
                        queue.retain(|e| e.job_id != job_id);
                        drop(queue);
                        let waited = wait_t0.elapsed().as_millis() as u64;
                        mark_job_running(state, job_id, waited);
                        sched.notify_all_waiters();
                        return Ok(Some((permit, waited)));
                    }
                    Err(AdmissionCheck::PermanentUnavailable(msg)) => {
                        queue.retain(|e| e.job_id != job_id);
                        drop(queue);
                        finish_failed(state, job_id, msg);
                        sched.notify_all_waiters();
                        return Ok(None);
                    }
                    Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {}
                }
            }
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            continue;
        }
        let _ = sched.wait_for_slot_release(epoch, rem.min(Duration::from_millis(200)));
    }
}

fn finish_failed(state: &DaemonState, job_id: &str, error: String) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "failed";
        job.stage = "failed".to_string();
        job.error = Some(error);
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("执行失败".into());
    }
    state.job_events.notify_all();
}

pub(super) fn finish_cancelled(state: &DaemonState, job_id: &str) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        job.status = "cancelled";
        job.stage = "cancelled".to_string();
        job.error = Some("cancelled by user".into());
        job.finished_at_ms = Some(now);
        job.stage_changed_at_ms = now;
        job.last_activity_at_ms = now;
        job.last_event = Some("任务已取消".into());
    }
    state.job_events.notify_all();
}

fn make_job_title(prompt: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(prompt);
    let collapsed = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= MAX_TITLE_CHARS {
        collapsed
    } else {
        let mut out: String = collapsed
            .chars()
            .take(MAX_TITLE_CHARS.saturating_sub(1))
            .collect();
        out.push('…');
        out
    }
}

pub(super) fn stage_label_zh(stage: &str) -> &'static str {
    match stage {
        "queued" => "排队中",
        "creating_worktree" => "创建隔离工作树",
        "probing_slots" => "探测可用槽位",
        "models" => "读取模型列表",
        "usage" => "检查账号额度",
        "running_model" | "running" => "模型执行中",
        "thinking" => "思考中",
        "tool" => "调用工具",
        "text" => "生成输出",
        "verifying" => "运行验证命令",
        "quota_after" => "收尾额度采样",
        "inspecting_changes" => "核查工作树改动",
        "cancelling" => "终止中",
        "completed" => "已完成",
        "failed" => "失败",
        "cancelled" => "已取消",
        _ => "执行中",
    }
}

fn set_job_stage(state: &DaemonState, job_id: &str, stage: &str, last_event: Option<&str>) {
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(job) = jobs.map.get_mut(job_id) {
        if job.stage != stage {
            job.stage = stage.to_string();
            job.stage_changed_at_ms = now;
        }
        job.last_activity_at_ms = now;
        if let Some(ev) = last_event {
            job.last_event = Some(ev.to_string());
        }
    }
}

fn make_live_observer(state: &Arc<DaemonState>, job_id: &str) -> DispatchLiveCallback {
    let state_bg = Arc::clone(state);
    let job_id_owned = job_id.to_string();
    Arc::new(move |event: DispatchLiveEvent| {
        let now = wall_now_ms();
        let mut jobs = state_bg.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(&job_id_owned) else {
            return;
        };
        match event {
            DispatchLiveEvent::Stage { stage, detail } => {
                if job.cancel_requested_at_ms.is_none() && job.stage != stage {
                    job.stage = stage.to_string();
                    job.stage_changed_at_ms = now;
                }
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(detail.unwrap_or_else(|| stage_label_zh(stage).to_string()));
            }
            DispatchLiveEvent::SlotSelected {
                slot_id,
                display_name,
                family,
                model,
                cost_tier,
                backend_kind,
            } => {
                job.slot_id = Some(slot_id);
                job.slot_display_name = Some(display_name.clone());
                job.family = Some(family);
                job.model = Some(model.clone());
                job.cost_tier = Some(cost_tier.as_str().to_string());
                job.backend_kind = Some(backend_kind);
                job.last_activity_at_ms = now;
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_event = Some(format!("已分配 {display_name} ({model})"));
            }
            DispatchLiveEvent::Progress(ev) => {
                job.heartbeat_count = job.heartbeat_count.saturating_add(1);
                job.last_activity_at_ms = now;
                if let Some(m) = ev.model.filter(|s| !s.is_empty()) {
                    job.model = Some(m);
                }
                if let Some(tc) = ev.tool_calls {
                    job.tool_calls = job.tool_calls.max(tc);
                }
                if let Some(b) = ev.bytes {
                    job.stream_bytes = job.stream_bytes.max(b);
                }
                if let Some(tn) = ev.tool_name.filter(|s| !s.is_empty()) {
                    job.last_tool_name = Some(tn);
                }
                let next_stage = ev
                    .stage
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or(ev.step_state.as_deref().filter(|s| !s.is_empty()));
                if let Some(st) = next_stage
                    && job.cancel_requested_at_ms.is_none()
                    && job.stage != st
                {
                    job.stage = st.to_string();
                    job.stage_changed_at_ms = now;
                }
                let readable = if next_stage == Some("tool") {
                    match (job.tool_calls > 0, job.last_tool_name.as_deref()) {
                        (true, Some(tool)) => format!("调用工具 #{} · {tool}", job.tool_calls),
                        (false, Some(tool)) => format!("调用工具 {tool}"),
                        (true, None) => format!("调用工具 #{}", job.tool_calls),
                        (false, None) => stage_label_zh("tool").to_string(),
                    }
                } else if let Some(st) = next_stage {
                    stage_label_zh(st).to_string()
                } else if ev.bytes.is_some() {
                    format!("已接收 {} B", job.stream_bytes)
                } else {
                    "收到执行心跳".to_string()
                };
                job.last_event = Some(readable);
            }
        }
    })
}

pub(super) fn compute_activity_state(
    status: &str,
    role: &str,
    cancel_requested: bool,
    heartbeat_count: u64,
    touched_recently: bool,
    elapsed_ms: u64,
    idle_ms: u64,
) -> &'static str {
    if cancel_requested || status == "cancelling" {
        return "cancelling";
    }
    if status == "queued" {
        return "queued";
    }
    if status != "running" {
        return "working";
    }
    if touched_recently || (heartbeat_count > 0 && idle_ms <= 30_000) {
        return "active";
    }
    if elapsed_ms <= 15_000 {
        return "starting";
    }
    let stall_threshold_ms = if role == "writer" { 180_000 } else { 120_000 };
    if idle_ms >= stall_threshold_ms {
        return "possibly_stalled";
    }
    "working"
}
