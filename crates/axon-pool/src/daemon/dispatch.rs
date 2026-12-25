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
#[path = "dispatch_race.rs"]
mod dispatch_race;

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
    hedge_after_ms: Option<u64>,
    exclude_slots: Vec<String>,
    exclude_models: Vec<String>,
    exclude_families: Vec<String>,
    workspace_root: Option<PathBuf>,
    context_symbols: Vec<String>,
    context_budget_bytes: usize,
    race: usize,
    is_async: bool,
    job_id: String,
    swarm_id: Option<String>,
    parent_job_id: Option<String>,
}

struct WriterTaskConfig {
    repo_root: PathBuf,
    owned_files: Vec<String>,
    reference_files: Vec<String>,
    keep_worktree: bool,
    keep_failed_worktree: Option<bool>,
    verify_command: Option<String>,
    max_turns: Option<usize>,
    overlay_uncommitted: bool,
}

struct WriterRunCtx {
    writer_req: WriterDispatchRequest,
    repo_root: PathBuf,
    keep_worktree: bool,
    keep_failed_worktree: Option<bool>,
    retry_from_worktree: Option<PathBuf>,
    context_pack_bytes: Option<usize>,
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

fn parse_hedge_after_ms(args: &Value) -> Result<Option<u64>, String> {
    match args.get("hedgeAfterMs") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_u64() {
            Some(0) => Ok(Some(0)),
            Some(ms) if (50..=300_000).contains(&ms) => Ok(Some(ms)),
            _ => Err("invalid hedgeAfterMs: expected 0 or integer in 50..=300000".into()),
        },
    }
}

fn parse_swarm_links(
    args: &Value,
    state: &DaemonState,
) -> Result<(Option<String>, Option<String>), String> {
    let swarm_id = args
        .get("swarmId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let parent_job_id = args
        .get("parentJobId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref sid) = swarm_id
        && state.swarms.is_retired(sid)
    {
        return Err(format!("swarm `{sid}` is retired; refusing orphan wakeup"));
    }
    Ok((swarm_id, parent_job_id))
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
    let sched = state.scheduler();
    let policy = &sched.config().policy;
    let requested_tier = match args.get("maxCostTier").and_then(Value::as_str) {
        Some(tier_str) => {
            CostTier::parse(tier_str).ok_or_else(|| format!("invalid maxCostTier `{tier_str}`"))?
        }
        None => policy.effective_default_cost_tier(),
    };
    let sched_policy_tier = policy.max_cost_tier;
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
    let hedge_after_ms = parse_hedge_after_ms(args)?;
    let workspace_root = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .and_then(|s| Path::new(s).canonicalize().ok());
    let mut context_symbols = parse_string_array(args, "contextSymbols");
    context_symbols.truncate(32);
    let context_budget_bytes = args
        .get("contextBudgetBytes")
        .and_then(Value::as_u64)
        .map_or(crate::context_pack::DEFAULT_CONTEXT_BUDGET_BYTES, |v| {
            crate::context_pack::clamp_context_budget_bytes(v as usize)
        });
    let race = match args.get("race") {
        None | Some(Value::Null) => 1usize,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| "invalid race: expected integer in 1..=3".to_string())?,
    };
    dispatch_race::validate_race_args(
        race,
        requested_tier,
        state.scheduler().config().policy.allow_paid_race,
        &role,
        slot_id.as_deref(),
    )?;
    let (swarm_id, parent_job_id) = parse_swarm_links(args, state)?;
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
        hedge_after_ms,
        exclude_slots: parse_string_array(args, "excludeSlots"),
        exclude_models: parse_string_array(args, "excludeModels"),
        exclude_families: parse_string_array(args, "excludeFamilies"),
        workspace_root,
        context_symbols,
        context_budget_bytes,
        race,
        is_async,
        job_id,
        swarm_id,
        parent_job_id,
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
    let reference_raw = parse_string_array(args, "referenceFiles");
    if reference_raw.len() > 8 {
        return Err("referenceFiles supports at most 8 files".into());
    }
    let reference_files = if reference_raw.is_empty() {
        Vec::new()
    } else {
        validate_owned_files(&reference_raw).map_err(|e| format!("invalid referenceFiles: {e}"))?
    };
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

    let keep_failed_worktree = args.get("keepFailedWorktree").and_then(Value::as_bool);
    Ok(WriterTaskConfig {
        repo_root,
        owned_files,
        reference_files,
        keep_worktree,
        keep_failed_worktree,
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
    job.blocking_state = None;
    job.blocking_reason = None;
    job.last_event = Some("已完成".into());
}

fn usage_report_json(usage: &axon_provider::UsageReport) -> Value {
    json!({
        "promptTokens": usage.prompt_tokens,
        "cachedPromptTokens": usage.cached_tokens,
        "completionTokens": usage.completion_tokens,
        "totalTokens": usage.total_tokens,
        "usageKnown": usage.usage_known,
        "costKnown": matches!(usage.cost, axon_provider::CostVisibility::Known { .. }),
    })
}

fn receipt_usage_json(receipt: &DispatchReceipt) -> Value {
    usage_report_json(&receipt.usage)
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
    if let Some(ref sid) = common.swarm_id {
        let parent_key = common.parent_job_id.as_deref().unwrap_or(job_id.as_str());
        state
            .swarms
            .register_swarm(parent_key, sid, Arc::clone(&cancel_flag))?;
    }
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let mut job = new_queued_daemon_job(
            job_id.clone(),
            "readonly",
            title,
            enqueued_at_ms,
            Arc::clone(&cancel_flag),
            None,
        );
        job.swarm_id = common.swarm_id;
        job.parent_job_id = common.parent_job_id;
        jobs.insert(job);
    }

    let prompt_with_ctx = if !common.context_symbols.is_empty()
        && let Some(ref ws) = common.workspace_root
    {
        let packed = crate::context_pack::resolve_packed_context(
            &state.hooks,
            ws,
            &[],
            &common.context_symbols,
            common.context_budget_bytes,
        );
        crate::context_pack::append_packed_context_to_prompt(&common.prompt, &packed)
    } else {
        common.prompt
    };
    let mut req = DispatchRequest::simple(prompt_with_ctx, common.requested_tier);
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
            let msg = e.to_string();
            job.finished_at_ms = Some(now);
            job.stage_changed_at_ms = now;
            job.last_activity_at_ms = now;
            job.status = "failed";
            job.stage = "failed".to_string();
            if crate::cli_driver::is_blocked_human_error(&msg) {
                job.blocking_state = Some(super::lifecycle::ServerBlockingState::NeedsHuman);
                job.blocking_reason = Some(msg.clone());
            }
            job.last_event = Some("执行失败".into());
            job.error = Some(msg);
        }
    }
    state.job_events.notify_all();
}

fn build_writer_retry_meta(
    common: &CommonDispatchArgs,
    cfg: &WriterTaskConfig,
) -> super::retry::WriterRetryMeta {
    super::retry::WriterRetryMeta {
        prompt: common.prompt.clone(),
        repo_root: cfg.repo_root.clone(),
        owned_files: cfg.owned_files.clone(),
        reference_files: cfg.reference_files.clone(),
        max_cost_tier: common.requested_tier,
        model: common.model.clone(),
        family: common.family.clone(),
        slot_id: common.slot_id.clone(),
        max_tokens: common.max_tokens,
        min_output_tokens: common.min_output_tokens,
        timeout_ms: common.timeout_ms,
        verify_command: cfg.verify_command.clone(),
        max_turns: cfg.max_turns,
        overlay_uncommitted: cfg.overlay_uncommitted,
        keep_worktree: cfg.keep_worktree,
        keep_failed_worktree: cfg.keep_failed_worktree,
        exclude_slots: common.exclude_slots.clone(),
        exclude_models: common.exclude_models.clone(),
        exclude_families: common.exclude_families.clone(),
        context_symbols: common.context_symbols.clone(),
        context_budget_bytes: common.context_budget_bytes,
        failed_worktree_path: None,
        failed_slot_id: None,
        failure_reason: None,
        verify_output: None,
        failed_worktree_expires_ms: None,
    }
}

fn dispatch_writer(
    args: &Value,
    common: CommonDispatchArgs,
    state: &Arc<DaemonState>,
) -> Result<Value, String> {
    super::lifecycle::preflight_mcp_args(
        "axon_dispatch",
        args,
        &state.hardening.restricted_scopes,
    )?;
    super::lifecycle::check_pre_isolation_sandbox_probe(&state.hardening)?;
    let cfg = parse_writer_task_config(args, state)?;
    let retry_meta = build_writer_retry_meta(&common, &cfg);
    let packed = if !common.context_symbols.is_empty() {
        crate::context_pack::resolve_packed_context(
            &state.hooks,
            &cfg.repo_root,
            &cfg.owned_files,
            &common.context_symbols,
            common.context_budget_bytes,
        )
    } else {
        String::new()
    };
    let context_pack_bytes = (!packed.is_empty()).then_some(packed.len());
    let effective_prompt =
        crate::context_pack::append_packed_context_to_prompt(&common.prompt, &packed);
    let job_id = common.job_id.clone();
    let budget_spec = DispatchBudgetSpec::logical_default(&job_id);
    let logical_task_id = budget_spec.logical_task_id.clone();
    let task_profile = axon_router::infer_writer_task_profile_key(&cfg.owned_files);
    let writer_req = WriterDispatchRequest {
        request_id: job_id.clone(),
        prompt: effective_prompt,
        owned_files: cfg.owned_files.clone(),
        reference_files: cfg.reference_files.clone(),
        max_cost_tier: common.requested_tier,
        model: common.model,
        family: common.family.clone(),
        slot_id: common.slot_id,
        max_tokens: common.max_tokens,
        min_output_tokens: common.min_output_tokens,
        exclude_slots: common.exclude_slots.clone(),
        exclude_models: common.exclude_models,
        exclude_families: common.exclude_families.clone(),
        timeout_ms: common.timeout_ms,
        verify_command: cfg.verify_command,
        verify_timeout_ms: None,
        cargo_target_dir: None,
        max_turns: cfg.max_turns,
        logical_task_id: Some(logical_task_id),
        budget: Some(budget_spec),
        task_profile_key: Some(task_profile.to_string()),
    };
    let has_swarm_link = common.swarm_id.is_some() || common.parent_job_id.is_some();
    if common.race > 1 && !has_swarm_link {
        let targets = dispatch_race::select_race_targets(
            state,
            common.race,
            common.requested_tier,
            common.family.as_deref(),
            &common.exclude_slots,
            &common.exclude_families,
        );
        if targets.len() >= 2 {
            return dispatch_race::run_race_dispatch(
                state,
                dispatch_race::RaceLaunchCtx {
                    parent_job_id: job_id,
                    base_req: writer_req,
                    repo_root: cfg.repo_root,
                    keep_worktree: cfg.keep_worktree,
                    overlay_uncommitted: cfg.overlay_uncommitted,
                    targets,
                    is_async: common.is_async,
                    context_pack_bytes,
                },
            );
        }
    }
    if !has_swarm_link
        && let Some(hedge_ms) = dispatch_race::resolve_effective_hedge_ms(
            common.hedge_after_ms,
            common.requested_tier,
            state.scheduler().config().policy.default_hedge_after_ms,
            common.race,
            writer_req.slot_id.as_deref(),
        )
    {
        return dispatch_race::run_hedged_writer_dispatch(
            state,
            dispatch_race::HedgeLaunchCtx {
                parent_job_id: job_id,
                base_req: writer_req,
                repo_root: cfg.repo_root,
                keep_worktree: cfg.keep_worktree,
                keep_failed_worktree: cfg.keep_failed_worktree,
                overlay_uncommitted: cfg.overlay_uncommitted,
                retry_meta,
                hedge_after_ms: hedge_ms,
                is_async: common.is_async,
                context_pack_bytes,
            },
        );
    }
    launch_single_writer(
        state,
        job_id,
        writer_req,
        cfg.repo_root,
        cfg.keep_worktree,
        cfg.keep_failed_worktree,
        cfg.overlay_uncommitted,
        retry_meta,
        None,
        context_pack_bytes,
        (common.swarm_id, common.parent_job_id),
        common.is_async,
    )
}

#[allow(clippy::too_many_arguments)]
fn launch_single_writer(
    state: &Arc<DaemonState>,
    job_id: String,
    writer_req: WriterDispatchRequest,
    repo_root: PathBuf,
    keep_worktree: bool,
    keep_failed_worktree: Option<bool>,
    overlay_uncommitted: bool,
    retry_meta: super::retry::WriterRetryMeta,
    retry_from_worktree: Option<PathBuf>,
    context_pack_bytes: Option<usize>,
    swarm_links: (Option<String>, Option<String>),
    is_async: bool,
) -> Result<Value, String> {
    let enqueued_at_ms = wall_now_ms();
    let title = make_job_title(&retry_meta.prompt);
    let cancel_flag = Arc::new(AtomicBool::new(false));
    if let Some(ref sid) = swarm_links.0 {
        let parent_key = swarm_links.1.as_deref().unwrap_or(job_id.as_str());
        state
            .swarms
            .register_swarm(parent_key, sid, Arc::clone(&cancel_flag))?;
    }
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&repo_root, &writer_req.owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
        let mut job = new_queued_daemon_job(
            job_id.clone(),
            "writer",
            title,
            enqueued_at_ms,
            Arc::clone(&cancel_flag),
            Some((repo_root.clone(), writer_req.owned_files.clone())),
        );
        job.retry_meta = Some(Box::new(retry_meta));
        job.swarm_id = swarm_links.0;
        job.parent_job_id = swarm_links.1;
        jobs.insert(job);
    }
    let (admission_tx, admission_rx) = if is_async {
        let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let state_bg = Arc::clone(state);
    let run_ctx = WriterRunCtx {
        writer_req,
        repo_root,
        keep_worktree,
        keep_failed_worktree,
        retry_from_worktree,
        context_pack_bytes,
        enqueued_at_ms,
        cancel: cancel_flag,
        overlay_uncommitted,
    };
    let run =
        move || -> Result<(), String> { execute_writer_job(&state_bg, run_ctx, &admission_tx) };
    run_sync_or_async(state, &job_id, is_async, admission_rx, run)
}

pub(super) fn dispatch_writer_from_retry(
    state: &Arc<DaemonState>,
    mut meta: super::retry::WriterRetryMeta,
    failed_wt: PathBuf,
    retry_prompt: String,
    _folded_error: String,
    _hint: Option<String>,
    is_async: bool,
) -> Result<Value, String> {
    super::lifecycle::check_pre_isolation_sandbox_probe(&state.hardening)?;
    let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]);
    let budget_spec = DispatchBudgetSpec::logical_default(&job_id);
    let logical_task_id = budget_spec.logical_task_id.clone();
    let task_profile = axon_router::infer_writer_task_profile_key(&meta.owned_files);
    meta.failed_worktree_path = None;
    meta.failed_slot_id = None;
    meta.failure_reason = None;
    meta.verify_output = None;
    meta.failed_worktree_expires_ms = None;
    let writer_req = WriterDispatchRequest {
        request_id: job_id.clone(),
        prompt: retry_prompt,
        owned_files: meta.owned_files.clone(),
        max_cost_tier: meta.max_cost_tier,
        model: meta.model.clone(),
        family: meta.family.clone(),
        slot_id: meta.slot_id.clone(),
        max_tokens: meta.max_tokens,
        min_output_tokens: meta.min_output_tokens,
        exclude_slots: meta.exclude_slots.clone(),
        exclude_models: meta.exclude_models.clone(),
        exclude_families: meta.exclude_families.clone(),
        timeout_ms: meta.timeout_ms,
        verify_command: meta.verify_command.clone(),
        verify_timeout_ms: None,
        cargo_target_dir: None,
        reference_files: meta.reference_files.clone(),
        max_turns: meta.max_turns,
        logical_task_id: Some(logical_task_id),
        budget: Some(budget_spec),
        task_profile_key: Some(task_profile.to_string()),
    };
    let repo_root = meta.repo_root.clone();
    let keep_wt = meta.keep_worktree;
    let keep_failed = meta.keep_failed_worktree;
    let overlay = meta.overlay_uncommitted;
    launch_single_writer(
        state,
        job_id,
        writer_req,
        repo_root,
        keep_wt,
        keep_failed,
        overlay,
        meta,
        Some(failed_wt),
        None,
        (None, None),
        is_async,
    )
}

fn prepare_writer_worktree(
    state: &DaemonState,
    ctx: &WriterRunCtx,
) -> Result<(IsolatedWorktree, u64, Vec<String>), WriterPrepAbort> {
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
    let mut wt = state
        .worktree_pool
        .acquire_or_create(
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
    let seeded_files = if let Some(ref failed_wt) = ctx.retry_from_worktree {
        match crate::retry_support::seed_retry_worktree_from_failed(
            failed_wt,
            &state.worktree_dir,
            wt.worktree_path(),
            &ctx.writer_req.owned_files,
        ) {
            Ok(files) => files,
            Err(e) => return Err(WriterPrepAbort::Failed(Some(Box::new(wt)), e.to_string())),
        }
    } else {
        Vec::new()
    };
    let _ = wt.set_stamp_task_id(budget_spec.task_id.clone());
    let worktree_ms = wt_t0.elapsed().as_millis() as u64;
    let _ = wt.mark_dispatched(None);
    Ok((wt, worktree_ms, seeded_files))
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
    let (mut wt, worktree_ms, seeded_files) = match prepare_writer_worktree(state, &ctx) {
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
            if ctx.cancel.load(Ordering::Acquire) {
                wt.cleanup();
                finish_cancelled(state, job_id);
            } else {
                handle_writer_failure(
                    state,
                    job_id,
                    &mut wt,
                    ctx.keep_failed_worktree,
                    e.to_string(),
                );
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
    record_writer_completion(
        state,
        job_id,
        queue_wait_ms,
        receipt,
        report,
        &seeded_files,
        ctx.context_pack_bytes,
    );
    Ok(())
}

pub(super) fn handle_writer_failure(
    state: &DaemonState,
    job_id: &str,
    wt: &mut IsolatedWorktree,
    keep_failed_opt: Option<bool>,
    err_msg: String,
) {
    let diag = crate::retry_support::read_writer_failure_diag(wt.worktree_path());
    let reason = diag
        .as_ref()
        .map(|d| d.failure_reason.as_str())
        .unwrap_or("writer_error");
    if super::retry::should_retain_failed_worktree(keep_failed_opt, reason) {
        let expires_ms =
            wall_now_ms().saturating_add(crate::retry_support::DEFAULT_FAILED_WORKTREE_TTL_MS);
        let _ = wt.mark_retained_failed(expires_ms);
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(job) = jobs.map.get_mut(job_id) {
            if let Some(ref mut meta) = job.retry_meta {
                meta.failed_worktree_path = Some(wt.worktree_path().to_path_buf());
                meta.failed_slot_id = diag
                    .as_ref()
                    .and_then(|d| d.slot_id.clone())
                    .or_else(|| job.slot_id.clone());
                meta.failure_reason = Some(reason.to_string());
                meta.verify_output = diag.as_ref().and_then(|d| d.verify_output.clone());
                meta.failed_worktree_expires_ms = Some(expires_ms);
            }
            record_failed_writer_result(job, diag.as_ref(), reason, &err_msg);
        }
    } else {
        wt.cleanup();
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(job) = jobs.map.get_mut(job_id) {
            record_failed_writer_result(job, diag.as_ref(), reason, &err_msg);
        }
    }
    finish_failed(state, job_id, err_msg);
}

fn record_failed_writer_result(
    job: &mut DaemonJob,
    diag: Option<&crate::retry_support::WriterFailureDiag>,
    reason: &str,
    err_msg: &str,
) {
    let Some(d) = diag else {
        return;
    };
    if let Some(ref sid) = d.slot_id {
        job.slot_id = Some(sid.clone());
    }
    if let Some(ref m) = d.model {
        job.model = Some(m.clone());
    }
    if d.usage.is_some() || d.slot_id.is_some() || d.model.is_some() {
        let usage = d
            .usage
            .as_ref()
            .map(usage_report_json)
            .unwrap_or(Value::Null);
        job.result = Some(json!({
            "ok": false,
            "role": "writer",
            "slotId": d.slot_id,
            "model": d.model,
            "failureReason": reason,
            "error": err_msg,
            "usage": usage,
        }));
    }
}

#[allow(clippy::too_many_arguments)]
fn record_writer_completion(
    state: &DaemonState,
    job_id: &str,
    queue_wait_ms: u64,
    receipt: DispatchReceipt,
    report: WorktreeChangeReport,
    seeded_files: &[String],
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
    if !seeded_files.is_empty() {
        obj["seededFiles"] = json!(seeded_files);
    }
    if let Some(bytes) = context_pack_bytes {
        obj["contextPackBytes"] = json!(bytes);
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
