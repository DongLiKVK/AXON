//! Per-session Stop guard and PostToolUse job-tracking state machine for `axon hook`.
//!
//! Tracks only the current session's own dispatched `jobId`s (and unpolled async dispatches
//! when a host strips `toolResponse`) so active jobs owned by sibling sessions sharing the
//! global daemon never cause false-positive Stop blocks.

use std::path::Path;

use serde_json::{Map, Value};

use super::state_probe::{build_stop_block_reason, load_state, save_state};
use super::{
    EvalConfig, extract_session_id, is_axon_dispatch_call, is_axon_job_status_call,
    is_axon_wait_call, is_child_or_bypassed, is_gated_subagent, lookup_str_arg, response_is_error,
    stop_allow_output, stop_block_output,
};

const TERMINAL_JOB_STATUSES: &[&str] = &[
    "completed",
    "failed",
    "needs_evidence",
    "cancelled",
    "canceled",
    "errored",
    "error",
    "timeout",
    "timed_out",
    "aborted",
    "rejected",
    "done",
    "succeeded",
];

pub(super) fn handle_post_tool_use(
    obj: &Map<String, Value>,
    cfg: &EvalConfig,
    session_id: &str,
    tool_name: &str,
    tool_args: Option<&Value>,
) {
    let Some(state_dir) = cfg.state_dir.as_deref() else {
        return;
    };
    if session_id.is_empty() {
        return;
    }
    if is_axon_dispatch_call(cfg.host, tool_name, tool_args) && !response_is_error(obj) {
        record_dispatch(state_dir, session_id, obj, tool_args, cfg);
    } else if is_axon_job_status_call(cfg.host, tool_name, tool_args) && !response_is_error(obj) {
        record_job_status(state_dir, session_id, obj, tool_args, cfg);
    } else if is_axon_wait_call(cfg.host, tool_name, tool_args) && !response_is_error(obj) {
        record_wait(state_dir, session_id, obj, cfg);
    } else if is_gated_subagent(cfg.host, tool_name, tool_args) {
        let mut state = load_state(state_dir, session_id, cfg.now_ms);
        state.subagent_allowed = state.subagent_allowed.saturating_add(1);
        state.updated_at = cfg.now_ms;
        save_state(
            state_dir,
            session_id,
            &state,
            cfg.now_ms,
            cfg.max_state_files,
        );
    }
}

fn record_dispatch(
    state_dir: &Path,
    session_id: &str,
    obj: &Map<String, Value>,
    tool_args: Option<&Value>,
    cfg: &EvalConfig,
) {
    let mut state = load_state(state_dir, session_id, cfg.now_ms);
    state.axon_dispatches = state.axon_dispatches.saturating_add(1);
    state.last_axon_activity_at = cfg.now_ms;
    state.stop_nudged = false;
    if let Some((resp_job_id, resp_status)) = extract_axon_job_response(obj) {
        let is_terminal = resp_status.as_deref().is_some_and(is_terminal_job_status);
        if let Some(job_id) = resp_job_id {
            if !is_terminal && !state.pending_job_ids.iter().any(|id| id == &job_id) {
                state.pending_job_ids.push(job_id);
            }
        } else if !is_terminal && is_async_dispatch_args(tool_args) {
            state.unpolled_async_dispatches = state.unpolled_async_dispatches.saturating_add(1);
        }
    } else if is_async_dispatch_args(tool_args) {
        state.unpolled_async_dispatches = state.unpolled_async_dispatches.saturating_add(1);
    }
    state.updated_at = cfg.now_ms;
    save_state(
        state_dir,
        session_id,
        &state,
        cfg.now_ms,
        cfg.max_state_files,
    );
}

fn record_job_status(
    state_dir: &Path,
    session_id: &str,
    obj: &Map<String, Value>,
    tool_args: Option<&Value>,
    cfg: &EvalConfig,
) {
    let mut state = load_state(state_dir, session_id, cfg.now_ms);
    state.last_axon_activity_at = cfg.now_ms;
    state.stop_nudged = false;
    let arg_job_id = extract_job_id_arg(tool_args);
    let parsed = extract_axon_job_response(obj);
    let resp_job_id = parsed.as_ref().and_then(|(id, _)| id.clone());
    let resp_status = parsed.and_then(|(_, st)| st);
    if let Some(status) = resp_status {
        if is_terminal_job_status(&status) {
            let before = state.pending_job_ids.len();
            if let Some(ref id) = resp_job_id {
                state.pending_job_ids.retain(|x| x != id);
            }
            if let Some(ref id) = arg_job_id {
                state.pending_job_ids.retain(|x| x != id);
            }
            if state.pending_job_ids.len() == before {
                state.unpolled_async_dispatches = state.unpolled_async_dispatches.saturating_sub(1);
            }
        }
    } else {
        if let Some(ref id) = arg_job_id {
            state.pending_job_ids.retain(|x| x != id);
        }
        if let Some(ref id) = resp_job_id {
            state.pending_job_ids.retain(|x| x != id);
        }
        state.unpolled_async_dispatches = state.unpolled_async_dispatches.saturating_sub(1);
    }
    state.updated_at = cfg.now_ms;
    save_state(
        state_dir,
        session_id,
        &state,
        cfg.now_ms,
        cfg.max_state_files,
    );
}

fn record_wait(state_dir: &Path, session_id: &str, obj: &Map<String, Value>, cfg: &EvalConfig) {
    let mut state = load_state(state_dir, session_id, cfg.now_ms);
    state.last_axon_activity_at = cfg.now_ms;
    state.stop_nudged = false;
    let finished_ids = extract_axon_wait_finished_ids(obj);
    let before = state.pending_job_ids.len();
    for id in &finished_ids {
        state.pending_job_ids.retain(|x| x != id);
    }
    let removed = before.saturating_sub(state.pending_job_ids.len());
    let excess = finished_ids.len().saturating_sub(removed) as u64;
    state.unpolled_async_dispatches = state.unpolled_async_dispatches.saturating_sub(excess);
    state.updated_at = cfg.now_ms;
    save_state(
        state_dir,
        session_id,
        &state,
        cfg.now_ms,
        cfg.max_state_files,
    );
}

pub(super) fn evaluate_stop_event(obj: &Map<String, Value>, cfg: &EvalConfig) -> Value {
    if is_child_or_bypassed(obj, &cfg.env) {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("continuationActive")
        .or_else(|| obj.get("continuation_active"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("stop_hook_active")
        .or_else(|| obj.get("stopHookActive"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return stop_allow_output(cfg.host);
    }
    if let Some(reason) = obj
        .get("terminationReason")
        .or_else(|| obj.get("termination_reason"))
        .and_then(Value::as_str)
        .map(str::trim)
        && !reason.is_empty()
        && reason != "NO_TOOL_CALL"
    {
        return stop_allow_output(cfg.host);
    }
    if obj
        .get("fullyIdle")
        .or_else(|| obj.get("fully_idle"))
        .and_then(Value::as_bool)
        == Some(false)
    {
        return stop_allow_output(cfg.host);
    }
    let Some(state_dir) = cfg.state_dir.as_deref() else {
        return stop_allow_output(cfg.host);
    };
    let session_id = extract_session_id(obj);
    if session_id.is_empty() {
        return stop_allow_output(cfg.host);
    }
    let mut state = load_state(state_dir, &session_id, cfg.now_ms);
    if state.axon_dispatches == 0 || state.stop_nudged {
        return stop_allow_output(cfg.host);
    }
    let tracked_pending =
        (state.pending_job_ids.len() as u64).saturating_add(state.unpolled_async_dispatches);
    if tracked_pending > 0 {
        state.stop_nudged = true;
        state.updated_at = cfg.now_ms;
        save_state(
            state_dir,
            &session_id,
            &state,
            cfg.now_ms,
            cfg.max_state_files,
        );
        return stop_block_output(
            cfg.host,
            build_stop_block_reason(cfg.host, &state, tracked_pending),
        );
    }
    stop_allow_output(cfg.host)
}

fn nested_mcp_args(tool_args: Option<&Value>) -> Option<&Value> {
    if let Some(map) = tool_args.and_then(Value::as_object)
        && let Some(nested) = map.get("Arguments").or_else(|| map.get("arguments"))
        && nested.is_object()
    {
        return Some(nested);
    }
    tool_args
}

fn is_async_dispatch_args(tool_args: Option<&Value>) -> bool {
    nested_mcp_args(tool_args)
        .and_then(Value::as_object)
        .and_then(|m| m.get("async"))
        .and_then(Value::as_bool)
        != Some(false)
}

fn extract_job_id_arg(tool_args: Option<&Value>) -> Option<String> {
    let raw = lookup_str_arg(nested_mcp_args(tool_args), &["jobId", "job_id"]);
    if raw.is_empty() {
        None
    } else {
        Some(raw.to_string())
    }
}

fn is_terminal_job_status(status: &str) -> bool {
    let lower = status.trim().to_ascii_lowercase();
    TERMINAL_JOB_STATUSES.contains(&lower.as_str())
}

fn extract_job_fields_from_map(map: &Map<String, Value>) -> (Option<String>, Option<String>) {
    let job_id = map
        .get("jobId")
        .or_else(|| map.get("job_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let status = map
        .get("status")
        .or_else(|| map.get("state"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    (job_id, status)
}

fn extract_job_from_value(val: &Value, depth: u8) -> Option<(Option<String>, Option<String>)> {
    if depth > 4 {
        return None;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
                return None;
            }
            extract_job_from_value(&serde_json::from_str::<Value>(trimmed).ok()?, depth + 1)
        }
        Value::Array(arr) => arr
            .iter()
            .find_map(|item| extract_job_from_value(item, depth + 1)),
        Value::Object(map) => {
            let (mut job_id, mut status) = extract_job_fields_from_map(map);
            if let Some(job_obj) = map.get("job").and_then(Value::as_object) {
                let (nid, nst) = extract_job_fields_from_map(job_obj);
                if job_id.is_none() {
                    job_id = nid;
                }
                if status.is_none() {
                    status = nst;
                }
            }
            if job_id.is_some() || status.is_some() {
                return Some((job_id, status));
            }
            ["structuredContent", "output", "content", "text", "job"]
                .iter()
                .find_map(|k| {
                    map.get(*k)
                        .and_then(|c| extract_job_from_value(c, depth + 1))
                })
        }
        _ => None,
    }
}

pub(super) fn extract_axon_job_response(
    obj: &Map<String, Value>,
) -> Option<(Option<String>, Option<String>)> {
    ["toolResponse", "tool_response", "toolResult"]
        .iter()
        .find_map(|k| obj.get(*k).and_then(|r| extract_job_from_value(r, 0)))
}

fn push_unique_id(out: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if !trimmed.is_empty() && !out.iter().any(|existing| existing == trimmed) {
        out.push(trimmed.to_string());
    }
}

fn collect_axon_wait_finished_ids(val: &Value, depth: u8, out: &mut Vec<String>) {
    if depth > 4 {
        return;
    }
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
            {
                collect_axon_wait_finished_ids(&parsed, depth + 1, out);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_axon_wait_finished_ids(item, depth + 1, out);
            }
        }
        Value::Object(map) => {
            if let Some(ready) = map.get("ready").and_then(Value::as_array) {
                for entry in ready.iter().filter_map(Value::as_object) {
                    let (job_id, status) = extract_job_fields_from_map(entry);
                    if status.as_deref().is_none_or(is_terminal_job_status)
                        && let Some(id) = job_id
                    {
                        push_unique_id(out, &id);
                    }
                }
            }
            if let Some(unknown) = map.get("unknown").and_then(Value::as_array) {
                for entry in unknown.iter().filter_map(Value::as_str) {
                    push_unique_id(out, entry);
                }
            }
            for key in ["structuredContent", "output", "content", "text"] {
                if let Some(child) = map.get(key) {
                    collect_axon_wait_finished_ids(child, depth + 1, out);
                }
            }
        }
        _ => {}
    }
}

fn extract_axon_wait_finished_ids(obj: &Map<String, Value>) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["toolResponse", "tool_response", "toolResult"] {
        if let Some(raw) = obj.get(key) {
            collect_axon_wait_finished_ids(raw, 0, &mut out);
        }
    }
    out
}
