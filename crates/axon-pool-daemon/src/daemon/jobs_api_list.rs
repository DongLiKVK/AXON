use std::collections::{HashMap, HashSet};
use std::fs;
use std::time::UNIX_EPOCH;

use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::{PoolScheduler, wall_now_ms};

use super::super::dispatch::{compute_activity_state, stage_label_zh};
use super::super::{DaemonJob, DaemonState, SUMMARY_PREVIEW_UTF16};
use super::{ListJobItem, parse_query_u64, slice_utf16};

struct JobListSnapshot {
    queue_positions: HashMap<String, usize>,
    active_items: Vec<ListJobItem>,
    recent_items: Vec<ListJobItem>,
    active_count: usize,
    running_count: usize,
    queued_count: usize,
    total_jobs: usize,
}

impl ListJobItem {
    fn from_job(job: &DaemonJob) -> Self {
        Self {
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
        }
    }
}

fn snapshot_list_jobs(state: &DaemonState) -> JobListSnapshot {
    let queue_positions: HashMap<String, usize> = {
        let queue = state.queue.lock().unwrap_or_else(|e| e.into_inner());
        queue
            .iter()
            .enumerate()
            .map(|(idx, e)| (e.job_id.clone(), idx + 1))
            .collect()
    };

    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let mut active_items = Vec::new();
    let mut recent_items = Vec::new();
    for job in jobs.map.values() {
        let item = ListJobItem::from_job(job);
        if matches!(job.status, "running" | "queued") {
            active_items.push(item);
        } else {
            recent_items.push(item);
        }
    }

    JobListSnapshot {
        queue_positions,
        active_items,
        recent_items,
        active_count: jobs.active_count(),
        running_count: jobs.running_count(),
        queued_count: jobs.queued_count(),
        total_jobs: jobs.map.len(),
    }
}

fn build_running_item_json(item: &ListJobItem, now_ms: u64) -> Value {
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
    super::super::lifecycle::build_running_job_json(
        item,
        effective_status,
        activity_state,
        last_activity_ms,
        elapsed_ms,
        idle_ms,
        touched_files,
    )
}

fn build_active_jobs_json(
    active_items: Vec<ListJobItem>,
    queue_positions: &HashMap<String, usize>,
    now_ms: u64,
) -> Vec<Value> {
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
        active_json.push(build_running_item_json(&item, now_ms));
    }
    for item in queued_items {
        let queue_pos = queue_positions.get(&item.job_id).copied();
        let queued_ms = now_ms.saturating_sub(item.enqueued_at_ms);
        active_json.push(super::super::lifecycle::build_queued_job_json(
            &item, queue_pos, queued_ms,
        ));
    }
    active_json
}

fn build_memory_recent_entry(item: ListJobItem) -> (u64, Value) {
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
            item.finished_at_ms
                .map(|fin| fin.saturating_sub(item.started_at_ms.unwrap_or(item.enqueued_at_ms)))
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

    (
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
    )
}

fn append_ledger_recent_entries(
    sched: &PoolScheduler,
    limit: usize,
    seen_ids: &mut HashSet<String>,
    recent_entries: &mut Vec<(u64, Value)>,
) {
    let Ok(rows) = sched.recent_dispatches(limit) else {
        return;
    };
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

pub(in crate::daemon) fn handle_list_jobs(
    req_path: &str,
    state: &DaemonState,
) -> Result<Value, String> {
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(50)
        .clamp(1, 200) as usize;
    let now_ms = wall_now_ms();

    let snapshot = snapshot_list_jobs(state);
    let mut seen_ids: HashSet<String> =
        HashSet::with_capacity(snapshot.active_items.len() + snapshot.recent_items.len());
    for item in &snapshot.active_items {
        seen_ids.insert(item.job_id.clone());
    }
    for item in &snapshot.recent_items {
        seen_ids.insert(item.job_id.clone());
    }

    let active_json =
        build_active_jobs_json(snapshot.active_items, &snapshot.queue_positions, now_ms);

    let mut recent_entries: Vec<(u64, Value)> =
        Vec::with_capacity(snapshot.recent_items.len() + limit);
    for item in snapshot.recent_items {
        recent_entries.push(build_memory_recent_entry(item));
    }

    let sched = state.scheduler();
    append_ledger_recent_entries(&sched, limit, &mut seen_ids, &mut recent_entries);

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
            "activeJobs": snapshot.active_count,
            "runningJobs": snapshot.running_count,
            "queuedJobs": snapshot.queued_count,
            "maxQueueDepth": sched.config().policy.max_queue_depth,
            "totalJobs": snapshot.total_jobs,
            "startupReapedWorktrees": state.startup_reaped_worktrees,
        },
        "active": active_json,
        "recent": recent_json,
        "slots": {
            "cliAccounts": pool.cli_accounts,
            "endpoints": pool.endpoints,
            "slotUsage": super::super::slot_ledger_api::build_slot_usage_payload(req_path, &sched, now_ms),
            "readyForDispatch": pool.ready_for_dispatch,
            "maxGlobalConcurrency": pool.max_global_concurrency,
            "globalInFlight": pool.global_in_flight,
            "maxCostTier": pool.max_cost_tier,
        },
        "hostGuard": pool.host_guard,
        "ledger": pool.ledger,
    }))
}
