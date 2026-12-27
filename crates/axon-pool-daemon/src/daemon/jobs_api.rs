use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::io::Read;
#[cfg(windows)]
use std::os::windows::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::wall_now_ms;
use axon_pool_transport::PoolError;
use axon_pool_worktree::worktree::dos_git_path;

#[cfg(windows)]
use super::CREATE_NO_WINDOW;
use super::client::validate_wait_job_ids;
use super::dispatch::{
    compute_activity_state, finish_cancelled, queue_position, remove_from_queue,
};
use super::http_api::check_ui_or_control_auth;
use super::lifecycle::{
    ServerBlockingState, cascade_retire_parent_swarms, handle_job_archive_impl,
};
use super::{DaemonJob, DaemonState, MAX_DIFF_BYTES, OutputStore};

#[path = "jobs_api_list.rs"]
mod jobs_api_list;

pub(super) use jobs_api_list::handle_list_jobs;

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

pub(super) fn run_git_readonly(wt_dir: &str, args: &[&str]) -> Result<String, String> {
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

const MAX_UNTRACKED_DIFF_BYTES: u64 = 256 * 1024;

pub(super) struct JobWorktreeDiff {
    pub(super) stat: String,
    pub(super) raw_diff: String,
    pub(super) changed_files: Vec<String>,
    pub(super) untracked_files: Vec<String>,
}

pub(super) struct SingleCancelOutcome {
    pub(super) job_id: String,
    pub(super) cancelled: bool,
    pub(super) already_terminal: bool,
    pub(super) already_cancelling: bool,
    pub(super) status: &'static str,
    pub(super) retired_swarms: Vec<String>,
    pub(super) cascade_cancelled_job_ids: Vec<String>,
}

fn ensure_no_symlink_components(root: &Path, rel: &str) -> Result<(), String> {
    let mut cur = root.to_path_buf();
    for seg in rel.split('/').filter(|s| !s.is_empty()) {
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if axon_pool_worktree::staging::is_symlink_or_reparse(&meta) => {
                return Err(format!("path `{rel}` traverses a symlink or reparse point"));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(err) => return Err(format!("cannot inspect path `{rel}`: {err}")),
        }
    }
    Ok(())
}

fn resolve_job_worktree_dir(
    job_id: &str,
    state: &DaemonState,
) -> Result<PathBuf, (u16, &'static str, Value)> {
    let wt_path = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map.get(job_id).and_then(|j| {
            j.worktree_path.clone().or_else(|| {
                j.retry_meta
                    .as_ref()
                    .and_then(|m| m.failed_worktree_path.clone())
            })
        })
    };
    let Some(wt_path) = wt_path else {
        return Err((
            404,
            "Not Found",
            json!({"ok": false, "error": "job has no worktree"}),
        ));
    };
    if !wt_path.is_dir() {
        return Err((
            404,
            "Not Found",
            json!({"ok": false, "error": "worktree directory no longer exists"}),
        ));
    }
    if let Ok(meta) = fs::symlink_metadata(&wt_path)
        && axon_pool_worktree::staging::is_symlink_or_reparse(&meta)
    {
        return Err((
            403,
            "Forbidden",
            json!({"ok": false, "error": "worktree path is a symlink or reparse point"}),
        ));
    }
    let Ok(canon_wt) = wt_path.canonicalize() else {
        return Err((
            404,
            "Not Found",
            json!({"ok": false, "error": "cannot resolve worktree directory"}),
        ));
    };
    let Ok(canon_base) = state.worktree_dir.canonicalize() else {
        return Err((
            403,
            "Forbidden",
            json!({"ok": false, "error": "cannot resolve daemon worktree root"}),
        ));
    };
    if !canon_wt.starts_with(&canon_base) || canon_wt == canon_base {
        return Err((
            403,
            "Forbidden",
            json!({"ok": false, "error": "worktree path escapes daemon worktree root"}),
        ));
    }
    Ok(canon_wt)
}

fn append_untracked_file_diff(buf: &mut String, canon_wt: &Path, rel: &str) {
    if ensure_no_symlink_components(canon_wt, rel).is_err() {
        return;
    }
    let full = canon_wt.join(rel);
    let Ok(meta) = fs::symlink_metadata(&full) else {
        return;
    };
    if axon_pool_worktree::staging::is_symlink_or_reparse(&meta) || !meta.is_file() {
        return;
    }
    let Ok(file) = fs::File::open(&full) else {
        return;
    };
    let mut bytes = Vec::new();
    if file
        .take(MAX_UNTRACKED_DIFF_BYTES)
        .read_to_end(&mut bytes)
        .is_err()
    {
        return;
    }
    let Ok(text) = String::from_utf8(bytes) else {
        return;
    };
    if !buf.is_empty() && !buf.ends_with('\n') {
        buf.push('\n');
    }
    let lines: Vec<&str> = text.lines().collect();
    let count = lines.len();
    buf.push_str(&format!(
        "diff --git a/{rel} b/{rel}\nnew file mode 100644\n--- /dev/null\n+++ b/{rel}\n@@ -0,0 +1,{count} @@\n"
    ));
    for line in lines {
        buf.push('+');
        buf.push_str(line);
        buf.push('\n');
    }
}

pub(super) fn read_job_worktree_diff(
    job_id: &str,
    file_filter: Option<&str>,
    include_untracked_diff: bool,
    state: &DaemonState,
) -> Result<JobWorktreeDiff, (u16, &'static str, Value)> {
    let canon_wt = resolve_job_worktree_dir(job_id, state)?;
    let wt_git = dos_git_path(&canon_wt).map_err(|e| {
        (
            500,
            "Internal Server Error",
            json!({"ok": false, "error": e.to_string()}),
        )
    })?;
    let git_err = |e: String| {
        (
            500,
            "Internal Server Error",
            json!({"ok": false, "error": e}),
        )
    };

    let stat = run_git_readonly(&wt_git, &["diff", "--no-ext-diff", "--stat"]).map_err(git_err)?;
    let mut raw_diff = match file_filter {
        Some(rel) => run_git_readonly(&wt_git, &["diff", "--no-ext-diff", "--", rel]),
        None => run_git_readonly(&wt_git, &["diff", "--no-ext-diff"]),
    }
    .map_err(git_err)?;
    let raw_changed = run_git_readonly(&wt_git, &["diff", "--name-only"]).map_err(git_err)?;
    let raw_untracked = run_git_readonly(&wt_git, &["ls-files", "--others", "--exclude-standard"])
        .map_err(git_err)?;

    let changed_files = parse_git_file_lines(&raw_changed);
    let untracked_files = parse_git_file_lines(&raw_untracked);
    if include_untracked_diff {
        let filter_vec = file_filter.map(|f| vec![f.to_string()]);
        for rel in &untracked_files {
            if let Some(ref f) = filter_vec
                && !axon_pool_worktree::worktree::is_owned_match(rel, f)
            {
                continue;
            }
            append_untracked_file_diff(&mut raw_diff, &canon_wt, rel);
        }
    }

    Ok(JobWorktreeDiff {
        stat,
        raw_diff,
        changed_files,
        untracked_files,
    })
}

fn truncate_diff_utf8(raw_diff: String) -> (String, bool) {
    if raw_diff.len() > MAX_DIFF_BYTES {
        let mut end = MAX_DIFF_BYTES;
        while end > 0 && !raw_diff.is_char_boundary(end) {
            end -= 1;
        }
        (raw_diff[..end].to_string(), true)
    } else {
        (raw_diff, false)
    }
}

fn parse_git_file_lines(raw: &str) -> Vec<String> {
    raw.lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

pub(super) fn handle_job_diff(job_id: &str, state: &DaemonState) -> (u16, &'static str, Value) {
    let result = match read_job_worktree_diff(job_id, None, false, state) {
        Ok(r) => r,
        Err(err) => return err,
    };
    let (diff, truncated) = truncate_diff_utf8(result.raw_diff);
    (
        200,
        "OK",
        json!({
            "ok": true,
            "jobId": job_id,
            "stat": result.stat,
            "diff": diff,
            "truncated": truncated,
            "changedFiles": result.changed_files,
            "untrackedFiles": result.untracked_files,
        }),
    )
}

pub(super) fn cancel_job_internal(
    job_id: &str,
    state: &DaemonState,
) -> Result<SingleCancelOutcome, (u16, &'static str, Value)> {
    let now = wall_now_ms();
    enum CancelTransition {
        Queued,
        Running { already_cancelling: bool },
        AlreadyTerminal(&'static str),
    }
    let (transition, active_swarm_children) = {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(job_id) else {
            return Err((
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            ));
        };
        let tr = match job.status {
            "queued" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("cancelled by user".into());
                CancelTransition::Queued
            }
            "running" => {
                let already_cancelling = job.cancel_requested_at_ms.is_some();
                job.cancel_flag.store(true, Ordering::Release);
                job.cancel_requested_at_ms = Some(now);
                job.stage = "cancelling".to_string();
                job.stage_changed_at_ms = now;
                job.last_activity_at_ms = now;
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("cancelled by user".into());
                job.last_event = Some("已请求终止，等待子进程退出".into());
                state.job_events.notify_all();
                CancelTransition::Running { already_cancelling }
            }
            terminal => CancelTransition::AlreadyTerminal(terminal),
        };
        let children: Vec<(String, String)> = jobs
            .map
            .values()
            .filter(|c| c.job_id != job_id && matches!(c.status, "queued" | "running"))
            .filter_map(|c| Some((c.job_id.clone(), c.swarm_id.clone()?)))
            .collect();
        (tr, children)
    };

    let retired = cascade_retire_parent_swarms(state, job_id, "parent_cancelled", now);
    let retired_set: BTreeSet<&str> = retired.iter().map(String::as_str).collect();
    let mut cascade_cancelled_job_ids: Vec<String> = active_swarm_children
        .into_iter()
        .filter_map(|(cid, sid)| retired_set.contains(sid.as_str()).then_some(cid))
        .collect();
    cascade_cancelled_job_ids.sort();
    cascade_cancelled_job_ids.dedup();

    match transition {
        CancelTransition::AlreadyTerminal(terminal) => Ok(SingleCancelOutcome {
            job_id: job_id.to_string(),
            cancelled: false,
            already_terminal: true,
            already_cancelling: false,
            status: terminal,
            retired_swarms: retired,
            cascade_cancelled_job_ids,
        }),
        CancelTransition::Queued => {
            remove_from_queue(state, job_id);
            finish_cancelled(state, job_id);
            state.scheduler().notify_all_waiters();
            Ok(SingleCancelOutcome {
                job_id: job_id.to_string(),
                cancelled: true,
                already_terminal: false,
                already_cancelling: false,
                status: "cancelled",
                retired_swarms: retired,
                cascade_cancelled_job_ids,
            })
        }
        CancelTransition::Running { already_cancelling } => Ok(SingleCancelOutcome {
            job_id: job_id.to_string(),
            cancelled: true,
            already_terminal: false,
            already_cancelling,
            status: "cancelling",
            retired_swarms: retired,
            cascade_cancelled_job_ids,
        }),
    }
}

pub(super) fn handle_job_cancel(
    job_id: &str,
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    if let Err(err) = check_ui_or_control_auth(headers, state) {
        return err;
    }
    match cancel_job_internal(job_id, state) {
        Ok(outcome) if outcome.already_terminal => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": outcome.job_id,
                "cancelled": false,
                "alreadyTerminal": true,
                "status": outcome.status,
                "retiredSwarms": outcome.retired_swarms,
            }),
        ),
        Ok(outcome) => (
            200,
            "OK",
            json!({
                "ok": true,
                "jobId": outcome.job_id,
                "cancelled": outcome.cancelled,
                "status": outcome.status,
                "retiredSwarms": outcome.retired_swarms,
            }),
        ),
        Err(err) => err,
    }
}

pub(super) fn cancel_swarm_internal(swarm_id: &str, state: &DaemonState) -> Result<Value, String> {
    let (matched_ids, parent_keys) = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let mut ids = Vec::new();
        let mut parents = BTreeSet::new();
        for job in jobs.map.values() {
            if job.swarm_id.as_deref() == Some(swarm_id) {
                ids.push(job.job_id.clone());
                let p = job.parent_job_id.as_deref().unwrap_or(job.job_id.as_str());
                parents.insert(p.to_string());
            }
        }
        ids.sort();
        (ids, parents)
    };
    if matched_ids.is_empty() {
        if state.swarms.is_retired(swarm_id) {
            return Ok(json!({
                "ok": true,
                "swarmId": swarm_id,
                "cancelled": false,
                "alreadyTerminal": true,
                "cancelledJobIds": [],
                "alreadyTerminalJobIds": [],
                "retiredSwarms": [swarm_id],
                "status": "already_terminal",
            }));
        }
        return Err(format!("unknown swarmId `{swarm_id}`"));
    }

    let mut cancelled_set = BTreeSet::new();
    let mut terminal_set = BTreeSet::new();
    let mut retired_set = BTreeSet::new();
    for jid in matched_ids {
        match cancel_job_internal(&jid, state) {
            Ok(outcome) => {
                if outcome.cancelled && !outcome.already_cancelling {
                    cancelled_set.insert(outcome.job_id);
                } else if outcome.already_terminal {
                    terminal_set.insert(outcome.job_id);
                }
                cancelled_set.extend(outcome.cascade_cancelled_job_ids);
                retired_set.extend(outcome.retired_swarms);
            }
            Err((_, _, err_json)) => {
                let msg = err_json
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("cancel failed");
                return Err(msg.to_string());
            }
        }
    }
    let now = wall_now_ms();
    for parent_key in parent_keys {
        retired_set.extend(cascade_retire_parent_swarms(
            state,
            &parent_key,
            "swarm_cancelled",
            now,
        ));
    }
    terminal_set.retain(|id| !cancelled_set.contains(id));
    let cancelled_job_ids: Vec<String> = cancelled_set.into_iter().collect();
    let already_terminal_job_ids: Vec<String> = terminal_set.into_iter().collect();
    let retired_swarms: Vec<String> = retired_set.into_iter().collect();
    let cancelled = !cancelled_job_ids.is_empty();
    Ok(json!({
        "ok": true,
        "swarmId": swarm_id,
        "cancelled": cancelled,
        "alreadyTerminal": !cancelled,
        "cancelledJobIds": cancelled_job_ids,
        "alreadyTerminalJobIds": already_terminal_job_ids,
        "retiredSwarms": retired_swarms,
        "status": if cancelled { "cancelled" } else { "already_terminal" },
    }))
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
