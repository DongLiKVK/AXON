use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Instant;

use serde_json::{Value, json};
use uuid::Uuid;

use axon_pool_scheduler::scheduler::{
    DispatchBudgetSpec, DispatchReceipt, DispatchRequest, WriterDispatchRequest, wall_now_ms,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::context_pack;
use axon_pool_worktree::worktree::{IsolatedWorktree, WorktreeChangeReport};

use super::jobs_api::store_and_truncate;
use super::mcp::tool_job_status;
use super::{AdmissionOutcome, AdmissionSender, DaemonJob, DaemonState};

#[path = "dispatch_batch.rs"]
mod dispatch_batch;
#[path = "dispatch_hedge_policy.rs"]
mod dispatch_hedge_policy;
#[path = "dispatch_model_compat.rs"]
mod dispatch_model_compat;
#[path = "dispatch_params.rs"]
mod dispatch_params;
#[path = "dispatch_writer_bon.rs"]
mod dispatch_writer_bon;
#[path = "dispatch_queue.rs"]
mod dispatch_queue;
#[path = "dispatch_race.rs"]
mod dispatch_race;
#[path = "dispatch_verdict_guard.rs"]
mod dispatch_verdict_guard;
#[path = "output_schema.rs"]
mod output_schema;

pub(in crate::daemon) use dispatch_model_compat::normalize_retry_model;
pub(in crate::daemon) use dispatch_verdict_guard::{
    allow_verification_outcome_for_status, is_invalid_state_transition_error,
    should_retain_failed_worktree_for_policy,
};

pub(in crate::daemon) use dispatch_batch::{dispatch_batch_tool_spec, tool_dispatch_batch};
use dispatch_params::{
    CommonDispatchArgs, WriterTaskConfig, parse_common_dispatch_args, parse_writer_task_config,
};
use dispatch_queue::{
    QueueAdmissionCtx, acquire_queued_permit, build_async_dispatch_response, finish_failed,
    make_job_title, make_live_observer, new_queued_daemon_job, set_job_stage,
};
pub(in crate::daemon) use dispatch_queue::{
    compute_activity_state, finish_cancelled, queue_position, remove_from_queue, stage_label_zh,
};

struct ReadonlyExecOptions {
    explorer_workspace: Option<PathBuf>,
    max_turns: Option<usize>,
    output_schema: Option<Value>,
}

struct WriterRunCtx {
    phase_token_limit: Option<u64>,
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
    let is_explorer = common.enable_readonly_tools;
    let warnings = if is_explorer {
        Vec::new()
    } else {
        super::readonly_guard::build_readonly_no_disk_tools_warnings(
            &common.prompt,
            &common.reference_files,
            &common.context_symbols,
        )
    };
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let job_id = common.job_id;
    let mut prompt_with_ctx = if !common.context_symbols.is_empty()
        && let Some(ref ws) = common.workspace_root
    {
        let packed = context_pack::resolve_packed_context(
            &state.hooks,
            ws,
            &[],
            &common.context_symbols,
            common.context_budget_bytes,
        );
        context_pack::append_packed_context_to_prompt(&common.prompt, &packed)
    } else {
        common.prompt
    };
    if !common.reference_files.is_empty()
        && let Some(ref ws) = common.workspace_root
    {
        let (_, ref_max_bytes) = state
            .policy_profile
            .snapshot()
            .profile
            .reference_file_limits();
        let packed_refs =
            context_pack::pack_reference_files(ws, &common.reference_files, ref_max_bytes)?;
        prompt_with_ctx =
            context_pack::append_reference_files_to_prompt(&prompt_with_ctx, &packed_refs);
    }
    if let Some(ref schema) = common.output_schema {
        prompt_with_ctx =
            output_schema::append_output_schema_instructions(&prompt_with_ctx, schema);
    }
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
        job.warnings = warnings.clone();
        jobs.insert(job);
    }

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
    req.task_kind = common.task_kind;
    req.min_capability = common.min_capability;
    req.budget = Some(DispatchBudgetSpec::logical_default(&job_id));

    let opts = ReadonlyExecOptions {
        explorer_workspace: is_explorer.then_some(common.workspace_root).flatten(),
        max_turns: common.max_turns,
        output_schema: common.output_schema,
    };
    let (admission_tx, admission_rx) = if common.is_async {
        let (tx, rx) = mpsc::sync_channel::<AdmissionOutcome>(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };
    let state_bg = Arc::clone(state);
    let run = move || -> Result<(), String> {
        execute_readonly_job(
            &state_bg,
            &req,
            &opts,
            enqueued_at_ms,
            &cancel_flag,
            &admission_tx,
        )
    };

    let mut resp = run_sync_or_async(state, &job_id, common.is_async, admission_rx, run)?;
    super::readonly_guard::attach_warnings(&mut resp, &warnings);
    Ok(resp)
}

type ReadonlyOnceOutcome = Option<(u64, Result<DispatchReceipt, PoolError>)>;

fn run_readonly_once(
    state: &Arc<DaemonState>,
    req: &DispatchRequest,
    opts: &ReadonlyExecOptions,
    enqueued_at_ms: u64,
    cancel: &AtomicBool,
    admission_tx: &Option<AdmissionSender>,
) -> Result<ReadonlyOnceOutcome, String> {
    let sched = state.scheduler();
    let job_id = req.request_id.as_str();
    let ctx = QueueAdmissionCtx {
        job_id,
        role: "readonly",
        pinned_slot: req.slot_id.as_deref(),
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
        return Ok(None);
    };
    let observer = make_live_observer(state, job_id);
    let outcome = if let Some(ref ws) = opts.explorer_workspace {
        sched.dispatch_explorer_with_permit_and_observer(
            req,
            ws,
            opts.max_turns,
            permit,
            queue_wait_ms,
            cancel,
            Some(observer),
        )
    } else {
        sched.dispatch_readonly_with_permit_and_observer(
            req,
            permit,
            queue_wait_ms,
            cancel,
            Some(observer),
        )
    };
    Ok(Some((queue_wait_ms, outcome)))
}

fn build_schema_retry_request(
    base_req: &DispatchRequest,
    failed_slot: &str,
    reason: &str,
    schema: &Value,
) -> DispatchRequest {
    let mut retry = base_req.clone();
    retry.request_id = format!("{}-schema-retry", base_req.request_id);
    retry.budget = Some(DispatchBudgetSpec::logical_default(&retry.request_id));
    if !failed_slot.is_empty()
        && !retry
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(failed_slot))
    {
        retry.exclude_slots.push(failed_slot.to_string());
    }
    let hint = output_schema::schema_retry_hint(reason, schema);
    retry.messages.push(axon_provider::ChatMessage {
        role: "user".into(),
        content: hint,
    });
    retry
}

fn execute_readonly_job(
    state: &Arc<DaemonState>,
    req: &DispatchRequest,
    opts: &ReadonlyExecOptions,
    enqueued_at_ms: u64,
    cancel: &AtomicBool,
    admission_tx: &Option<AdmissionSender>,
) -> Result<(), String> {
    let job_id = req.request_id.as_str();
    let is_explorer = opts.explorer_workspace.is_some();
    let Some((queue_wait_ms, outcome)) =
        run_readonly_once(state, req, opts, enqueued_at_ms, cancel, admission_tx)?
    else {
        return Ok(());
    };
    if matches!(outcome, Err(PoolError::Cancelled)) || cancel.load(Ordering::Acquire) {
        finish_cancelled(state, job_id);
        return Ok(());
    }
    let Some(ref schema) = opts.output_schema else {
        record_readonly_outcome(state, job_id, queue_wait_ms, is_explorer, outcome, None);
        return Ok(());
    };
    let (failed_slot, first_err) = match outcome {
        Ok(receipt) => match output_schema::validate_output_against_schema(&receipt.text, schema) {
            Ok(parsed) => {
                record_readonly_outcome(
                    state,
                    job_id,
                    queue_wait_ms,
                    is_explorer,
                    Ok(receipt),
                    Some((parsed, 0)),
                );
                return Ok(());
            }
            Err(schema_err) => (receipt.slot_id, schema_err),
        },
        Err(PoolError::EmptyOutput { ref slot_id }) => {
            (slot_id.clone(), "empty output".to_string())
        }
        Err(other) => {
            record_readonly_outcome(state, job_id, queue_wait_ms, is_explorer, Err(other), None);
            return Ok(());
        }
    };
    set_job_stage(
        state,
        job_id,
        "probing_slots",
        Some("outputSchema 换槽重投"),
    );
    let retry_req = build_schema_retry_request(req, &failed_slot, &first_err, schema);
    let Some((retry_wait_ms, retry_outcome)) =
        run_readonly_once(state, &retry_req, opts, wall_now_ms(), cancel, &None)?
    else {
        return Ok(());
    };
    if matches!(retry_outcome, Err(PoolError::Cancelled)) || cancel.load(Ordering::Acquire) {
        finish_cancelled(state, job_id);
        return Ok(());
    }
    match retry_outcome {
        Ok(receipt) => match output_schema::validate_output_against_schema(&receipt.text, schema) {
            Ok(parsed) => record_readonly_outcome(
                state,
                job_id,
                queue_wait_ms.saturating_add(retry_wait_ms),
                is_explorer,
                Ok(receipt),
                Some((parsed, 1)),
            ),
            Err(err2) => record_readonly_outcome(
                state,
                job_id,
                queue_wait_ms.saturating_add(retry_wait_ms),
                is_explorer,
                Err(PoolError::InvalidResponse(format!(
                    "outputSchema validation failed after 1 retry (slot `{failed_slot}`: {first_err}; slot `{}`: {err2})",
                    receipt.slot_id
                ))),
                None,
            ),
        },
        Err(err2) => record_readonly_outcome(
            state,
            job_id,
            queue_wait_ms.saturating_add(retry_wait_ms),
            is_explorer,
            Err(PoolError::InvalidResponse(format!(
                "outputSchema retry failed after slot `{failed_slot}` ({first_err}): {err2}"
            ))),
            None,
        ),
    }
    Ok(())
}

fn record_readonly_outcome(
    state: &DaemonState,
    job_id: &str,
    queue_wait_ms: u64,
    is_explorer: bool,
    outcome: Result<DispatchReceipt, PoolError>,
    parsed_output: Option<(Value, u32)>,
) {
    let outcome = outcome.and_then(|receipt| {
        dispatch_verdict_guard::validate_readonly_receipt(&receipt)?;
        Ok(receipt)
    });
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
            let mut res = json!({
                "ok": true,
                "role": "readonly",
                "readonlyDiskTools": is_explorer || axon_pool_transport::cli_driver::CLI_READONLY_HAS_DISK_TOOLS,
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
            });
            if is_explorer {
                res["explorerMode"] = json!(true);
                if let Some(t) = receipt.explorer_turns {
                    res["explorerTurns"] = json!(t);
                }
            }
            if let Some((parsed, retries)) = parsed_output {
                res["parsedOutput"] = parsed;
                res["schemaValidated"] = json!(true);
                res["schemaRetryCount"] = json!(retries);
            }
            super::readonly_guard::attach_warnings(&mut res, &job.warnings);
            job.result = Some(res);
        }
        Err(e) => {
            let msg = e.to_string();
            job.finished_at_ms = Some(now);
            job.stage_changed_at_ms = now;
            job.last_activity_at_ms = now;
            job.status = "failed";
            job.stage = "failed".to_string();
            if axon_pool_transport::cli_driver::is_blocked_human_error(&msg) {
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
        task_kind: common.task_kind.clone(),
        min_capability: common.min_capability,
        failed_worktree_path: None,
        failed_slot_id: None,
        failure_reason: None,
        verify_output: None,
        failed_worktree_expires_ms: None,
        reconciliation_verdict: None,
        operation_id: None,
    }
}

fn build_writer_dispatch_request(
    common: &CommonDispatchArgs,
    cfg: &WriterTaskConfig,
    effective_prompt: String,
) -> WriterDispatchRequest {
    let budget_spec = DispatchBudgetSpec::logical_default(&common.job_id);
    let logical_task_id = budget_spec.logical_task_id.clone();
    let task_profile = axon_router::infer_writer_task_profile_key(&cfg.owned_files);
    WriterDispatchRequest {
        request_id: common.job_id.clone(),
        prompt: effective_prompt,
        owned_files: cfg.owned_files.clone(),
        reference_files: cfg.reference_files.clone(),
        max_cost_tier: common.requested_tier,
        model: common.model.clone(),
        family: common.family.clone(),
        slot_id: common.slot_id.clone(),
        max_tokens: common.max_tokens,
        min_output_tokens: common.min_output_tokens,
        exclude_slots: common.exclude_slots.clone(),
        exclude_models: common.exclude_models.clone(),
        exclude_families: common.exclude_families.clone(),
        timeout_ms: common.timeout_ms,
        verify_command: cfg.verify_command.clone(),
        verify_timeout_ms: None,
        cargo_target_dir: None,
        max_turns: cfg.max_turns,
        logical_task_id: Some(logical_task_id),
        budget: Some(budget_spec),
        task_profile_key: Some(task_profile.to_string()),
        task_kind: common.task_kind.clone(),
        min_capability: common.min_capability,
        best_of_n: cfg.best_of_n,
        bon_strategy: cfg.bon_strategy,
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
    let cfg = parse_writer_task_config(args, &common, state)?;
    let retry_meta = build_writer_retry_meta(&common, &cfg);
    let packed = if !common.context_symbols.is_empty() {
        axon_pool_transport::context_pack::resolve_packed_context(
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
        axon_pool_transport::context_pack::append_packed_context_to_prompt(&common.prompt, &packed);
    let job_id = common.job_id.clone();
    let writer_req = build_writer_dispatch_request(&common, &cfg, effective_prompt);
    let has_swarm_link = common.swarm_id.is_some() || common.parent_job_id.is_some();
    if !has_swarm_link && let Some(res) = dispatch_writer_bon::maybe_dispatch_writer_bon(state, &job_id, &writer_req, &cfg, common.is_async, context_pack_bytes) {
        return res;
    }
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
            state.active_default_hedge_ms(),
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
        args.get("phaseTokenLimit")
            .map(|v| {
                v.as_u64()
                    .filter(|n| *n > 0)
                    .ok_or("invalid phaseTokenLimit")
            })
            .transpose()?,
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
    phase_token_limit: Option<u64>,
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
        phase_token_limit,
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
        task_kind: meta.task_kind.clone(),
        min_capability: meta.min_capability,
        best_of_n: 1,
        bon_strategy: axon_pool_scheduler::WriterBonStrategy::FirstPass,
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
        None,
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
        match axon_pool_worktree::retry_support::seed_retry_worktree_from_failed(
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
        pinned_slot: ctx.writer_req.slot_id.as_deref(),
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
    let call = sched.dispatch_writer_with_phase_limit(
        &ctx.writer_req,
        wt.worktree_path(),
        wt.base_head(),
        worktree_ms,
        permits,
        queue_wait_ms,
        &ctx.cancel,
        Some(observer),
        ctx.phase_token_limit,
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
    let diag = axon_pool_worktree::retry_support::read_writer_failure_diag(wt.worktree_path());
    let reason = diag
        .as_ref()
        .map(|d| d.failure_reason.as_str())
        .unwrap_or("writer_error");
    let is_dirty = dispatch_verdict_guard::is_worktree_dirty(wt.worktree_path());
    let retain_dirty = state
        .policy_profile
        .snapshot()
        .profile
        .retain_dirty_timeout_artifacts;
    if super::retry::should_retain_failed_worktree_with_policy(
        keep_failed_opt,
        reason,
        &err_msg,
        is_dirty,
        retain_dirty,
    ) {
        let now_ms = wall_now_ms();
        let ttl_ms =
            axon_pool_worktree::worktree_artifact_manifest::failed_worktree_retention_ttl_ms(
                is_dirty,
                retain_dirty,
            )
            .unwrap_or(axon_pool_worktree::retry_support::DEFAULT_FAILED_WORKTREE_TTL_MS);
        let expires_ms = now_ms.saturating_add(ttl_ms);
        let _ = wt.mark_retained_failed(expires_ms);
        if is_dirty
            && retain_dirty
            && axon_pool_worktree::worktree_artifact_manifest::read_artifact_manifest(
                wt.worktree_path(),
            )
            .is_none()
        {
            let _ = axon_pool_worktree::worktree_artifact_manifest::apply_failed_worktree_retention(
                wt.worktree_path(),
                job_id,
                diag.as_ref().and_then(|d| d.slot_id.as_deref()),
                wt.base_head(),
                reason,
                true,
                true,
                now_ms,
            );
        }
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
            super::retry::apply_reconcile_diag_to_job(job, diag.as_ref());
        }
    } else {
        wt.cleanup();
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(job) = jobs.map.get_mut(job_id) {
            record_failed_writer_result(job, diag.as_ref(), reason, &err_msg);
            super::retry::apply_reconcile_diag_to_job(job, diag.as_ref());
        }
    }
    finish_failed(state, job_id, err_msg);
}

fn record_failed_writer_result(
    job: &mut DaemonJob,
    diag: Option<&axon_pool_worktree::retry_support::WriterFailureDiag>,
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
    let verdict = dispatch_verdict_guard::classify_writer_receipt(&receipt, &report);
    let now = wall_now_ms();
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let Some(job) = jobs.map.get_mut(job_id) else {
        return;
    };
    apply_receipt_completion(job, &receipt, now);
    if dispatch_verdict_guard::apply_non_completed_writer_verdict(
        job, verdict, &receipt, &report, &usage,
    ) {
        state.job_events.notify_all();
        return;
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
