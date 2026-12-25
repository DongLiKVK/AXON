use std::collections::{HashMap, HashSet};
use std::fs;
#[cfg(windows)]
use std::os::windows::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::PoolError;
use crate::scheduler::wall_now_ms;
use crate::worktree::dos_git_path;

#[cfg(windows)]
use super::CREATE_NO_WINDOW;
use super::client::validate_wait_job_ids;
use super::dispatch::{
    compute_activity_state, finish_cancelled, queue_position, remove_from_queue, stage_label_zh,
};
use super::http_api::check_ui_or_control_auth;
use super::lifecycle::{
    ServerBlockingState, cascade_retire_parent_swarms, handle_job_archive_impl,
};
use super::{DaemonJob, DaemonState, MAX_DIFF_BYTES, OutputStore, SUMMARY_PREVIEW_UTF16};

pub(super) struct JobSnapshot {
    job_id: String,
    role: &'static str,
    status: &'static str,
    stage: String,
    slot_id: Option<String>,
    model: Option<String>,
    enqueued_at_ms: u64,
    started_at_ms: Option<u64>,
    queue_wait_ms: u64,
    last_activity_at_ms: u64,
    tool_calls: u64,
    heartbeat_count: u64,
    last_event: Option<String>,
    cancel_requested_at_ms: Option<u64>,
    result: Option<Value>,
    error: Option<String>,
    retryable: bool,
    failed_worktree_path: Option<String>,
    failed_slot_id: Option<String>,
    blocking_state: Option<ServerBlockingState>,
    blocking_reason: Option<String>,
    archived: bool,
    prefill_elapsed_ms: Option<u64>,
    estimated_context_tokens: Option<u64>,
}

impl JobSnapshot {
    pub(super) fn from_job(job: &DaemonJob) -> Self {
        Self {
            job_id: job.job_id.clone(),
            role: job.role,
            status: job.status,
            stage: job.stage.clone(),
            slot_id: job.slot_id.clone(),
            model: job.model.clone(),
            enqueued_at_ms: job.enqueued_at_ms,
            started_at_ms: job.started_at_ms,
            queue_wait_ms: job.queue_wait_ms,
            last_activity_at_ms: job.last_activity_at_ms,
            tool_calls: job.tool_calls,
            heartbeat_count: job.heartbeat_count,
            last_event: job.last_event.clone(),
            cancel_requested_at_ms: job.cancel_requested_at_ms,
            result: job.result.clone(),
            error: job.error.clone(),
            retryable: job.status == "failed"
                && job
                    .retry_meta
                    .as_ref()
                    .is_some_and(|m| m.failed_worktree_path.is_some()),
            failed_worktree_path: job
                .retry_meta
                .as_ref()
                .and_then(|m| m.failed_worktree_path.as_ref())
                .map(|p| p.display().to_string()),
            failed_slot_id: job
                .retry_meta
                .as_ref()
                .and_then(|m| m.failed_slot_id.clone()),
            blocking_state: job.blocking_state,
            blocking_reason: job.blocking_reason.clone(),
            archived: job.archived,
            prefill_elapsed_ms: job.prefill_elapsed_ms,
            estimated_context_tokens: job.estimated_context_tokens,
        }
    }
}

pub(super) fn snapshot_job_for_json(state: &DaemonState, snap: JobSnapshot) -> Value {
    let mut obj = match snap.status {
        "queued" => {
            let queue_pos = queue_position(state, &snap.job_id);
            let queued_ms = wall_now_ms().saturating_sub(snap.enqueued_at_ms);
            json!({
                "jobId": snap.job_id,
                "status": "queued",
                "queuePosition": queue_pos,
                "queuedMs": queued_ms,
            })
        }
        "running" => {
            let now = wall_now_ms();
            let elapsed_ms = snap
                .started_at_ms
                .map(|s| now.saturating_sub(s))
                .unwrap_or_else(|| now.saturating_sub(snap.enqueued_at_ms));
            let idle_ms = now.saturating_sub(snap.last_activity_at_ms);
            let activity_state = compute_activity_state(
                snap.status,
                snap.role,
                snap.cancel_requested_at_ms.is_some(),
                snap.heartbeat_count,
                false,
                elapsed_ms,
                idle_ms,
            );
            json!({
                "jobId": snap.job_id,
                "role": snap.role,
                "status": "running",
                "stage": snap.stage,
                "activityState": activity_state,
                "slotId": snap.slot_id,
                "model": snap.model,
                "queueWaitMs": snap.queue_wait_ms,
                "elapsedMs": elapsed_ms,
                "idleMs": idle_ms,
                "toolCalls": snap.tool_calls,
                "lastEvent": snap.last_event,
            })
        }
        "completed" => json!({
            "jobId": snap.job_id,
            "status": "completed",
            "result": snap.result.unwrap_or(Value::Null),
        }),
        "cancelled" => json!({
            "jobId": snap.job_id,
            "status": "cancelled",
            "error": snap.error.unwrap_or_else(|| "cancelled by user".into()),
        }),
        _ => {
            let mut obj = json!({
                "jobId": snap.job_id,
                "status": "failed",
                "error": snap.error.unwrap_or_else(|| "job failed".into()),
            });
            if let Some(res) = snap.result {
                obj["result"] = res;
            }
            if snap.retryable {
                obj["retryable"] = json!(true);
                if let Some(p) = snap.failed_worktree_path {
                    obj["failedWorktreePath"] = json!(p);
                }
                if let Some(s) = snap.failed_slot_id {
                    obj["failedSlotId"] = json!(s);
                }
            }
            obj
        }
    };
    obj["blockingState"] = json!(snap.blocking_state);
    obj["blockingReason"] = json!(snap.blocking_reason);
    obj["archived"] = json!(snap.archived);
    obj["prefillElapsedMs"] = json!(snap.prefill_elapsed_ms);
    obj["estimatedContextTokens"] = json!(snap.estimated_context_tokens);
    obj
}

pub(super) fn is_valid_job_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub(super) fn parse_job_subroute<'a>(path: &'a str, suffix: &str) -> Option<&'a str> {
    let rest = path.strip_prefix("/api/jobs/")?.strip_suffix(suffix)?;
    if !rest.contains('/') && is_valid_job_id(rest) {
        Some(rest)
    } else {
        None
    }
}

fn parse_query_u64(req_path: &str, key: &str) -> Option<u64> {
    let (_, query) = req_path.split_once('?')?;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            return v.trim().parse::<u64>().ok();
        }
    }
    None
}

fn has_query_param(req_path: &str, key: &str) -> bool {
    let Some((_, query)) = req_path.split_once('?') else {
        return false;
    };
    query.split('&').filter(|s| !s.is_empty()).any(|pair| {
        let (k, _) = pair.split_once('=').unwrap_or((pair, ""));
        k == key
    })
}

pub(super) struct ListJobItem {
    pub(super) job_id: String,
    pub(super) role: &'static str,
    pub(super) title: String,
    pub(super) status: &'static str,
    pub(super) stage: String,
    pub(super) slot_id: Option<String>,
    pub(super) slot_display_name: Option<String>,
    pub(super) family: Option<String>,
    pub(super) model: Option<String>,
    pub(super) cost_tier: Option<String>,
    pub(super) backend_kind: Option<&'static str>,
    pub(super) result: Option<Value>,
    pub(super) error: Option<String>,
    pub(super) owned_files: Vec<String>,
    pub(super) worktree_path: Option<PathBuf>,
    pub(super) enqueued_at_ms: u64,
    pub(super) started_at_ms: Option<u64>,
    pub(super) queue_wait_ms: u64,
    pub(super) finished_at_ms: Option<u64>,
    pub(super) stage_changed_at_ms: u64,
    pub(super) last_activity_at_ms: u64,
    pub(super) tool_calls: u64,
    pub(super) last_tool_name: Option<String>,
    pub(super) stream_bytes: u64,
    pub(super) heartbeat_count: u64,
    pub(super) last_event: Option<String>,
    pub(super) cancel_requested_at_ms: Option<u64>,
    pub(super) blocking_state: Option<ServerBlockingState>,
    pub(super) blocking_reason: Option<String>,
    pub(super) archived: bool,
    pub(super) prefill_elapsed_ms: Option<u64>,
    pub(super) estimated_context_tokens: Option<u64>,
}

pub(super) fn handle_list_jobs(req_path: &str, state: &DaemonState) -> Result<Value, String> {
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(50)
        .clamp(1, 200) as usize;
    let now_ms = wall_now_ms();

    let queue_positions: HashMap<String, usize> = {
        let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue
            .iter()
            .enumerate()
            .map(|(idx, e)| (e.job_id.clone(), idx + 1))
            .collect()
    };

    let (active_items, recent_items, active_count, running_count, queued_count, total_jobs) = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let mut active = Vec::new();
        let mut recent = Vec::new();
        for job in jobs.map.values() {
            let item = ListJobItem {
                job_id: job.job_id.clone(),
                role: job.role,
                title: job.title.clone(),
                status: job.status,
                stage: job.stage.clone(),
                slot_id: job.slot_id.clone(),
                slot_display_name: job.slot_display_name.clone(),
                family: job.family.clone(),
                model: job.model.clone(),
                cost_tier: job.cost_tier.clone(),
                backend_kind: job.backend_kind,
                result: job.result.clone(),
                error: job.error.clone(),
                owned_files: job.owned_files.clone(),
                worktree_path: job.worktree_path.clone(),
                enqueued_at_ms: job.enqueued_at_ms,
                started_at_ms: job.started_at_ms,
                queue_wait_ms: job.queue_wait_ms,
                finished_at_ms: job.finished_at_ms,
                stage_changed_at_ms: job.stage_changed_at_ms,
                last_activity_at_ms: job.last_activity_at_ms,
                tool_calls: job.tool_calls,
                last_tool_name: job.last_tool_name.clone(),
                stream_bytes: job.stream_bytes,
                heartbeat_count: job.heartbeat_count,
                last_event: job.last_event.clone(),
                cancel_requested_at_ms: job.cancel_requested_at_ms,
                blocking_state: job.blocking_state,
                blocking_reason: job.blocking_reason.clone(),
                archived: job.archived,
                prefill_elapsed_ms: job.prefill_elapsed_ms,
                estimated_context_tokens: job.estimated_context_tokens,
            };
            if matches!(job.status, "running" | "queued") {
                active.push(item);
            } else {
                recent.push(item);
            }
        }
        (
            active,
            recent,
            jobs.active_count(),
            jobs.running_count(),
            jobs.queued_count(),
            jobs.map.len(),
        )
    };

    let mut seen_ids: HashSet<String> =
        HashSet::with_capacity(active_items.len() + recent_items.len());
    for item in &active_items {
        seen_ids.insert(item.job_id.clone());
    }
    for item in &recent_items {
        seen_ids.insert(item.job_id.clone());
    }

    let mut running_items: Vec<ListJobItem> = Vec::new();
    let mut queued_items: Vec<ListJobItem> = Vec::new();
    for item in active_items {
        if item.status == "queued" {
            queued_items.push(item);
        } else {
            running_items.push(item);
        }
    }
    running_items.sort_by(|a, b| {
        b.started_at_ms
            .unwrap_or(b.enqueued_at_ms)
            .cmp(&a.started_at_ms.unwrap_or(a.enqueued_at_ms))
    });
    queued_items.sort_by_key(|item| {
        (
            queue_positions
                .get(&item.job_id)
                .copied()
                .unwrap_or(usize::MAX),
            item.enqueued_at_ms,
        )
    });

    let mut active_json = Vec::with_capacity(running_items.len() + queued_items.len());
    for item in running_items {
        let mut touched_files = Vec::new();
        let mut touched_recently = false;
        let mut last_activity_ms = item.last_activity_at_ms;
        if item.role == "writer"
            && let Some(ref wt) = item.worktree_path
        {
            let started = item.started_at_ms.unwrap_or(item.enqueued_at_ms);
            for rel in &item.owned_files {
                if let Ok(meta) = fs::metadata(wt.join(rel))
                    && let Ok(modified) = meta.modified()
                    && let Ok(dur) = modified.duration_since(UNIX_EPOCH)
                {
                    let mtime_ms = dur.as_millis() as u64;
                    if mtime_ms > started {
                        touched_files.push(rel.clone());
                        if mtime_ms > last_activity_ms {
                            last_activity_ms = mtime_ms;
                        }
                        if now_ms.saturating_sub(mtime_ms) <= 30_000 {
                            touched_recently = true;
                        }
                    }
                }
            }
        }
        let effective_status = if item.cancel_requested_at_ms.is_some() {
            "cancelling"
        } else {
            item.status
        };
        let elapsed_ms = item
            .started_at_ms
            .map(|s| now_ms.saturating_sub(s))
            .unwrap_or_else(|| now_ms.saturating_sub(item.enqueued_at_ms));
        let idle_ms = now_ms.saturating_sub(last_activity_ms);
        let activity_state = compute_activity_state(
            item.status,
            item.role,
            item.cancel_requested_at_ms.is_some(),
            item.heartbeat_count,
            touched_recently,
            elapsed_ms,
            idle_ms,
        );
        active_json.push(super::lifecycle::build_running_job_json(
            &item,
            effective_status,
            activity_state,
            last_activity_ms,
            elapsed_ms,
            idle_ms,
            touched_files,
        ));
    }
    for item in queued_items {
        let queue_pos = queue_positions.get(&item.job_id).copied();
        let queued_ms = now_ms.saturating_sub(item.enqueued_at_ms);
        active_json.push(super::lifecycle::build_queued_job_json(
            &item, queue_pos, queued_ms,
        ));
    }

    let mut recent_entries: Vec<(u64, Value)> = Vec::with_capacity(recent_items.len() + limit);
    for item in recent_items {
        let sort_ts = item.finished_at_ms.unwrap_or(item.enqueued_at_ms);
        let summary_preview = item
            .result
            .as_ref()
            .and_then(|r| r.get("fullText"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .and_then(|txt| slice_utf16(txt, 0, SUMMARY_PREVIEW_UTF16 as u64).ok())
            .map(|(chunk, _, has_more, _)| {
                if has_more {
                    format!("{chunk}…")
                } else {
                    chunk
                }
            });
        let latency_ms = item
            .result
            .as_ref()
            .and_then(|r| r.get("latencyMs"))
            .and_then(Value::as_u64)
            .or_else(|| {
                item.finished_at_ms.map(|fin| {
                    fin.saturating_sub(item.started_at_ms.unwrap_or(item.enqueued_at_ms))
                })
            });
        let worktree_obj = item
            .result
            .as_ref()
            .and_then(|r| r.get("worktree"))
            .cloned();
        let changed_files = worktree_obj
            .as_ref()
            .and_then(|w| w.get("changedFiles"))
            .cloned();
        let untracked_files = worktree_obj
            .as_ref()
            .and_then(|w| w.get("untrackedFiles"))
            .cloned();
        let worktree_path_val = worktree_obj
            .as_ref()
            .and_then(|w| w.get("worktreePath"))
            .cloned()
            .or_else(|| {
                item.worktree_path
                    .as_ref()
                    .map(|p| json!(p.display().to_string()))
            });
        let usage = item.result.as_ref().and_then(|r| r.get("usage")).cloned();
        let routing_reason = item
            .result
            .as_ref()
            .and_then(|r| r.get("routingReason"))
            .cloned();
        let has_output = item
            .result
            .as_ref()
            .and_then(|r| r.get("output"))
            .and_then(|o| o.get("handle"))
            .and_then(Value::as_str)
            .is_some();

        recent_entries.push((
            sort_ts,
            json!({
                "jobId": item.job_id,
                "role": item.role,
                "title": item.title,
                "status": item.status,
                "stage": item.stage,
                "stageLabel": stage_label_zh(&item.stage),
                "slotId": item.slot_id,
                "slotDisplayName": item.slot_display_name,
                "family": item.family,
                "model": item.model,
                "costTier": item.cost_tier,
                "backendKind": item.backend_kind,
                "enqueuedAtMs": item.enqueued_at_ms,
                "startedAtMs": item.started_at_ms,
                "finishedAtMs": item.finished_at_ms,
                "queueWaitMs": item.queue_wait_ms,
                "latencyMs": latency_ms,
                "toolCalls": item.tool_calls,
                "streamBytes": item.stream_bytes,
                "error": item.error,
                "summaryPreview": summary_preview,
                "hasOutput": has_output,
                "usage": usage,
                "routingReason": routing_reason,
                "worktree": worktree_obj,
                "worktreePath": worktree_path_val,
                "changedFiles": changed_files,
                "untrackedFiles": untracked_files,
                "ownedFiles": item.owned_files,
                "blockingState": item.blocking_state,
                "blockingReason": item.blocking_reason,
                "archived": item.archived,
                "prefillElapsedMs": item.prefill_elapsed_ms,
                "estimatedContextTokens": item.estimated_context_tokens,
                "source": "memory",
            }),
        ));
    }

    let sched = state.scheduler();
    if let Ok(rows) = sched.recent_dispatches(limit) {
        for row in rows {
            if seen_ids.contains(&row.request_id) {
                continue;
            }
            seen_ids.insert(row.request_id.clone());
            let sort_ts = row.finished_at_ms.unwrap_or(row.created_at_ms);
            let mapped_status = match row.status.as_str() {
                "ok" | "completed" => "completed",
                "cancelled" => "cancelled",
                "error" | "failed" => "failed",
                other => other,
            };
            let inferred_role = if row.backend_kind.contains("writer")
                || row
                    .task_profile_key
                    .as_deref()
                    .is_some_and(|k| k.starts_with("writer"))
            {
                "writer"
            } else {
                "readonly"
            };
            recent_entries.push((
                sort_ts,
                json!({
                    "jobId": row.request_id,
                    "role": inferred_role,
                    "title": row.request_id,
                    "status": mapped_status,
                    "stage": mapped_status,
                    "stageLabel": stage_label_zh(mapped_status),
                    "slotId": row.slot_id,
                    "family": row.family,
                    "model": row.model,
                    "costTier": row.cost_tier,
                    "backendKind": row.backend_kind,
                    "createdAtMs": row.created_at_ms,
                    "finishedAtMs": row.finished_at_ms,
                    "latencyMs": row.latency_ms,
                    "error": row.failure_reason.or(row.error_code),
                    "routingReason": row.routing_reason,
                    "timings": row.timings,
                    "usage": {
                        "promptTokens": row.prompt_tokens,
                        "cachedPromptTokens": row.cached_prompt_tokens,
                        "completionTokens": row.completion_tokens,
                        "totalTokens": row.total_tokens,
                        "costKnown": row.cost_known,
                    },
                    "source": "ledger",
                }),
            ));
        }
    }

    recent_entries.sort_by_key(|a| std::cmp::Reverse(a.0));
    recent_entries.truncate(limit);
    let recent_json: Vec<Value> = recent_entries.into_iter().map(|(_, v)| v).collect();

    let pool = sched.status(now_ms).map_err(|e| e.to_string())?;
    Ok(json!({
        "ok": true,
        "nowMs": now_ms,
        "daemon": {
            "port": state.bind_addr.port(),
            "pid": std::process::id(),
            "startedAtMs": state.started_at_ms,
            "uptimeMs": now_ms.saturating_sub(state.started_at_ms),
            "writerEnabled": state.writer_enabled,
            "activeJobs": active_count,
            "runningJobs": running_count,
            "queuedJobs": queued_count,
            "maxQueueDepth": sched.config().policy.max_queue_depth,
            "totalJobs": total_jobs,
            "startupReapedWorktrees": state.startup_reaped_worktrees,
        },
        "active": active_json,
        "recent": recent_json,
        "slots": {
            "cliAccounts": pool.cli_accounts,
            "endpoints": pool.endpoints,
            "slotUsage": super::slot_ledger_api::build_slot_usage_payload(req_path, &sched, now_ms),
            "readyForDispatch": pool.ready_for_dispatch,
            "maxGlobalConcurrency": pool.max_global_concurrency,
            "globalInFlight": pool.global_in_flight,
            "maxCostTier": pool.max_cost_tier,
        },
        "hostGuard": pool.host_guard,
        "ledger": pool.ledger,
    }))
}

pub(super) fn handle_job_output(
    job_id: &str,
    req_path: &str,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    let offset = if has_query_param(req_path, "offset") {
        match parse_query_u64(req_path, "offset") {
            Some(v) => v,
            None => {
                return (
                    400,
                    "Bad Request",
                    json!({"ok": false, "error": "invalid offset query parameter"}),
                );
            }
        }
    } else {
        0
    };
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(65_536)
        .clamp(1, 65_536);

    let handle = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get(job_id) else {
            return (
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            );
        };
        job.result
            .as_ref()
            .and_then(|r| r.get("output"))
            .and_then(|o| o.get("handle"))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let Some(handle) = handle else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "job output handle not available"}),
        );
    };
    let text = {
        let outputs = state.outputs.lock().unwrap_or_else(|e| e.into_inner());
        outputs.get(&handle)
    };
    let Some(text) = text else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "output handle not found"}),
        );
    };
    if text.is_empty() && offset == 0 {
        return (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "handle": handle,
                "offset": 0,
                "totalChars": 0,
                "hasMore": false,
                "nextOffset": Value::Null,
                "chunk": "",
            }),
        );
    }
    match slice_utf16(&text, offset, limit) {
        Ok((chunk, total_chars, has_more, next_offset)) => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "handle": handle,
                "offset": offset,
                "totalChars": total_chars,
                "hasMore": has_more,
                "nextOffset": next_offset,
                "chunk": chunk,
            }),
        ),
        Err(e) => (
            400,
            "Bad Request",
            json!({"ok": false, "error": e.to_string()}),
        ),
    }
}

fn run_git_readonly(wt_dir: &str, args: &[&str]) -> Result<String, String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(wt_dir).args(args);
    cmd.stdin(Stdio::null());
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    let out = cmd
        .output()
        .map_err(|e| format!("failed spawning git: {e}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(if err.is_empty() {
            format!("git exited with status {}", out.status)
        } else {
            err
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub(super) fn handle_job_diff(job_id: &str, state: &DaemonState) -> (u16, &'static str, Value) {
    let wt_path = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map.get(job_id).and_then(|j| j.worktree_path.clone())
    };
    let Some(wt_path) = wt_path else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "job has no worktree"}),
        );
    };
    if !wt_path.is_dir() {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "worktree directory no longer exists"}),
        );
    }
    let Ok(canon_wt) = wt_path.canonicalize() else {
        return (
            404,
            "Not Found",
            json!({"ok": false, "error": "cannot resolve worktree directory"}),
        );
    };
    let Ok(canon_base) = state.worktree_dir.canonicalize() else {
        return (
            403,
            "Forbidden",
            json!({"ok": false, "error": "cannot resolve daemon worktree root"}),
        );
    };
    if !canon_wt.starts_with(&canon_base) {
        return (
            403,
            "Forbidden",
            json!({"ok": false, "error": "worktree path escapes daemon worktree root"}),
        );
    }
    let wt_git = match dos_git_path(&canon_wt) {
        Ok(p) => p,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e.to_string()}),
            );
        }
    };

    let stat = match run_git_readonly(&wt_git, &["diff", "--no-ext-diff", "--stat"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_diff = match run_git_readonly(&wt_git, &["diff", "--no-ext-diff"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_changed = match run_git_readonly(&wt_git, &["diff", "--name-only"]) {
        Ok(s) => s,
        Err(e) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": e}),
            );
        }
    };
    let raw_untracked =
        match run_git_readonly(&wt_git, &["ls-files", "--others", "--exclude-standard"]) {
            Ok(s) => s,
            Err(e) => {
                return (
                    500,
                    "Internal Server Error",
                    json!({"ok": false, "error": e}),
                );
            }
        };

    let (diff, truncated) = if raw_diff.len() > MAX_DIFF_BYTES {
        let mut end = MAX_DIFF_BYTES;
        while end > 0 && !raw_diff.is_char_boundary(end) {
            end -= 1;
        }
        (raw_diff[..end].to_string(), true)
    } else {
        (raw_diff, false)
    };
    let changed_files: Vec<String> = raw_changed
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let untracked_files: Vec<String> = raw_untracked
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();

    (
        200,
        "OK",
        json!({
            "ok": true,
            "jobId": job_id,
            "stat": stat,
            "diff": diff,
            "truncated": truncated,
            "changedFiles": changed_files,
            "untrackedFiles": untracked_files,
        }),
    )
}

pub(super) fn handle_job_cancel(
    job_id: &str,
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    if let Err(err) = check_ui_or_control_auth(headers, state) {
        return err;
    }

    let now = wall_now_ms();
    enum CancelTransition {
        Queued,
        Running,
        AlreadyTerminal(&'static str),
    }
    let transition = {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(job_id) else {
            return (
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            );
        };
        match job.status {
            "queued" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("cancelled by user".into());
                CancelTransition::Queued
            }
            "running" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.cancel_requested_at_ms = Some(now);
                job.stage = "cancelling".to_string();
                job.stage_changed_at_ms = now;
                job.last_activity_at_ms = now;
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("cancelled by user".into());
                job.last_event = Some("已请求终止，等待子进程退出".into());
                state.job_events.notify_all();
                CancelTransition::Running
            }
            terminal => CancelTransition::AlreadyTerminal(terminal),
        }
    };

    let retired = cascade_retire_parent_swarms(state, job_id, "parent_cancelled", now);
    match transition {
        CancelTransition::AlreadyTerminal(terminal) => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "cancelled": false,
                "alreadyTerminal": true,
                "status": terminal,
                "retiredSwarms": retired,
            }),
        ),
        CancelTransition::Queued => {
            remove_from_queue(state, job_id);
            finish_cancelled(state, job_id);
            state.scheduler().notify_all_waiters();
            (
                200,
                "OK",
                json!({
                    "ok": true,
                    "jobId": job_id,
                    "cancelled": true,
                    "status": "cancelled",
                    "retiredSwarms": retired,
                }),
            )
        }
        CancelTransition::Running => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": job_id,
                "cancelled": true,
                "status": "cancelling",
                "retiredSwarms": retired,
            }),
        ),
    }
}

pub(super) fn handle_job_archive(
    job_id: &str,
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    handle_job_archive_impl(job_id, headers, state)
}

pub(super) fn handle_wait_jobs(req_path: &str, state: &DaemonState) -> Result<Value, String> {
    let query = req_path.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut ids_param: Option<&str> = None;
    let mut mode_param: Option<&str> = None;
    let mut timeout_param: Option<&str> = None;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "ids" => ids_param = Some(v),
            "mode" => mode_param = Some(v),
            "timeoutMs" => timeout_param = Some(v),
            _ => {}
        }
    }

    let raw_ids_str =
        ids_param.ok_or_else(|| "missing required query parameter `ids`".to_string())?;
    let decoded_ids = raw_ids_str.replace("%2C", ",").replace("%2c", ",");
    let raw_ids: Vec<String> = decoded_ids
        .split(',')
        .map(|part| part.trim().to_string())
        .collect();
    let mode = mode_param.unwrap_or("any");
    let timeout_ms = match timeout_param {
        None => 300_000u64,
        Some(raw) => raw
            .parse::<u64>()
            .map_err(|_| format!("invalid timeoutMs `{raw}`"))?
            .min(600_000),
    };

    wait_for_jobs(state, &raw_ids, mode, timeout_ms)
}

pub(super) fn wait_for_jobs(
    state: &DaemonState,
    raw_ids: &[String],
    mode: &str,
    timeout_ms: u64,
) -> Result<Value, String> {
    let ids = validate_wait_job_ids(raw_ids).map_err(|e| e.to_string())?;
    let mode = match mode {
        "any" => "any",
        "all" => "all",
        other => {
            return Err(format!("invalid mode `{other}` (expected `any` or `all`)"));
        }
    };
    let timeout_ms = timeout_ms.min(600_000);

    let t0 = Instant::now();
    let deadline = t0 + Duration::from_millis(timeout_ms);
    let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let (ready_snaps, pending_snaps, unknown, shutting_down, timed_out) = loop {
        let mut ready_count = 0usize;
        let mut pending_count = 0usize;
        let mut unknown_count = 0usize;
        for id in &ids {
            match jobs.map.get(id) {
                Some(job) if matches!(job.status, "queued" | "running") => pending_count += 1,
                Some(_) => ready_count += 1,
                None => unknown_count += 1,
            }
        }
        let satisfied = if mode == "any" {
            ready_count > 0 || unknown_count > 0 || pending_count == 0
        } else {
            pending_count == 0
        };
        let shutting_down = state.shutdown.load(Ordering::Acquire);
        let now = Instant::now();
        if satisfied || shutting_down || now >= deadline {
            let mut ready = Vec::with_capacity(ready_count);
            let mut pending = Vec::with_capacity(pending_count);
            let mut unknown = Vec::with_capacity(unknown_count);
            for id in &ids {
                match jobs.map.get(id) {
                    Some(job) if matches!(job.status, "queued" | "running") => {
                        pending.push(JobSnapshot::from_job(job));
                    }
                    Some(job) => {
                        ready.push(JobSnapshot::from_job(job));
                    }
                    None => unknown.push(id.clone()),
                }
            }
            let timed_out = !satisfied && !shutting_down && now >= deadline;
            break (ready, pending, unknown, shutting_down, timed_out);
        }
        let slice = (deadline - now).min(Duration::from_millis(250));
        let (g, _) = state
            .job_events
            .wait_timeout(jobs, slice)
            .unwrap_or_else(|e| e.into_inner());
        jobs = g;
    };
    drop(jobs);

    let ready_json: Vec<Value> = ready_snaps
        .into_iter()
        .map(|snap| snapshot_job_for_json(state, snap))
        .collect();
    let pending_json: Vec<Value> = pending_snaps
        .into_iter()
        .map(|snap| snapshot_job_for_json(state, snap))
        .collect();

    Ok(json!({
        "ok": true,
        "mode": mode,
        "timedOut": timed_out,
        "shuttingDown": shutting_down,
        "waitedMs": t0.elapsed().as_millis() as u64,
        "ready": ready_json,
        "pending": pending_json,
        "unknown": unknown,
    }))
}
pub(super) fn store_and_truncate(
    store: &Mutex<OutputStore>,
    text: String,
    inline_utf16_limit: usize,
) -> (String, u64, bool, String) {
    let total_utf16 = text.encode_utf16().count() as u64;
    let (prefix, _, has_more, _) = slice_utf16(&text, 0, inline_utf16_limit as u64)
        .unwrap_or_else(|_| (String::new(), total_utf16, false, None));
    let handle = store.lock().unwrap_or_else(|e| e.into_inner()).put(text);
    (prefix, total_utf16, has_more, handle)
}

/// Slice `text` strictly by UTF-16 code units without ever splitting a surrogate pair.
pub fn slice_utf16(
    text: &str,
    offset: u64,
    limit: u64,
) -> Result<(String, u64, bool, Option<u64>), PoolError> {
    if limit == 0 {
        return Err(PoolError::InvalidRequest("limit must be >= 1".into()));
    }
    let total = text.encode_utf16().count() as u64;
    if total == 0 || offset >= total {
        return Err(PoolError::InvalidRequest(
            "output offset is out of range".into(),
        ));
    }

    let mut utf16_pos = 0u64;
    let mut start_byte: Option<usize> = None;
    let mut end_byte: usize = text.len();
    let mut taken_utf16 = 0u64;

    for (byte_idx, ch) in text.char_indices() {
        let width = ch.len_utf16() as u64;
        if start_byte.is_none() {
            if utf16_pos == offset {
                start_byte = Some(byte_idx);
            } else if utf16_pos + width > offset {
                return Err(PoolError::InvalidRequest(
                    "offset splits a UTF-16 surrogate pair".into(),
                ));
            }
        }
        if start_byte.is_some() {
            if taken_utf16 > 0 && taken_utf16 + width > limit {
                end_byte = byte_idx;
                break;
            }
            taken_utf16 += width;
            end_byte = byte_idx + ch.len_utf8();
        }
        utf16_pos += width;
    }

    let start = start_byte
        .ok_or_else(|| PoolError::InvalidRequest("output offset is out of range".into()))?;
    let chunk = text[start..end_byte].to_string();
    let next = offset + taken_utf16;
    let has_more = next < total;
    Ok((chunk, total, has_more, has_more.then_some(next)))
}
