//! HTTP handlers for per-slot token usage summaries and clickable slot ledger views.

use std::collections::BTreeMap;
use std::net::TcpStream;

use axon_store::StoredDispatchRow;
use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::{PoolScheduler, wall_now_ms};

use super::DaemonState;
use super::dispatch::stage_label_zh;
use super::http_api::{percent_decode_path_segment, send_json_response_with_headers};

const DAY_MS: u64 = 24 * 3_600_000;

/// Extract the percent-encoded `<slotId>` segment from `/api/slots/<slotId>/ledger`.
pub(super) fn parse_slot_ledger_route(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/api/slots/")?.strip_suffix("/ledger")?;
    if rest.is_empty() || rest.contains('/') {
        None
    } else {
        Some(rest)
    }
}

/// Intercept `GET /api/slots/<slotId>/ledger` before the main route match.
pub(super) fn try_handle_slot_ledger_route(
    method: &str,
    route_path: &str,
    req_path: &str,
    stream: &mut TcpStream,
    state: &DaemonState,
) -> bool {
    if method != "GET" {
        return false;
    }
    let Some(raw_slot) = parse_slot_ledger_route(route_path) else {
        return false;
    };
    let (status, reason, body) = handle_slot_ledger(raw_slot, req_path, state);
    send_json_response_with_headers(stream, status, reason, "Cache-Control: no-store\r\n", &body);
    true
}

fn parse_query_str<'a>(req_path: &'a str, key: &str) -> Option<&'a str> {
    let (_, query) = req_path.split_once('?')?;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == key {
            return Some(v.trim());
        }
    }
    None
}

fn parse_query_u64(req_path: &str, key: &str) -> Option<u64> {
    parse_query_str(req_path, key)?.parse::<u64>().ok()
}

/// Build the `slots.slotUsage` map keyed by `slot_id` for `GET /api/jobs`.
pub(super) fn build_slot_usage_payload(
    req_path: &str,
    sched: &PoolScheduler,
    now_ms: u64,
) -> Value {
    let custom_today = parse_query_u64(req_path, "todayStartMs").map(|v| v.min(now_ms));
    let since_today_ms = custom_today.unwrap_or_else(|| now_ms.saturating_sub(DAY_MS));
    let since_7d_ms = if custom_today.is_some() {
        since_today_ms.saturating_sub(6 * DAY_MS)
    } else {
        now_ms.saturating_sub(7 * DAY_MS)
    };
    let windows = sched
        .summarize_slot_usage_windows(since_today_ms, since_7d_ms)
        .unwrap_or_default();
    serde_json::to_value(windows).unwrap_or_else(|_| json!({}))
}

struct SlotMeta {
    display_name: String,
    slot_kind: &'static str,
    model: Option<String>,
    cost_tier: Option<String>,
}

fn resolve_slot_meta(sched: &PoolScheduler, slot_id: &str) -> SlotMeta {
    let cfg = sched.config();
    if let Some(account) = slot_id.strip_prefix("cli:")
        && let Some(acc) = cfg.cli_accounts.iter().find(|a| a.account == account)
    {
        return SlotMeta {
            display_name: acc.display_name.clone(),
            slot_kind: "cli",
            model: (!acc.model.is_empty()).then(|| acc.model.clone()),
            cost_tier: Some("free_pool".to_string()),
        };
    }
    if let Some(ep) = cfg.endpoints.iter().find(|e| e.id == slot_id) {
        return SlotMeta {
            display_name: ep.display_name.clone(),
            slot_kind: "endpoint",
            model: (!ep.model.is_empty()).then(|| ep.model.clone()),
            cost_tier: Some(ep.cost_tier.as_str().to_string()),
        };
    }
    SlotMeta {
        display_name: slot_id.to_string(),
        slot_kind: if slot_id.starts_with("cli:") {
            "cli"
        } else {
            "unknown"
        },
        model: None,
        cost_tier: None,
    }
}

struct JobEnrichment {
    title: String,
    summary_preview: Option<String>,
    has_output: bool,
    tool_calls: u64,
    changed_files: Option<Value>,
}

fn load_job_enrichments(
    state: &DaemonState,
    entries: &[StoredDispatchRow],
) -> BTreeMap<String, JobEnrichment> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let mut map = BTreeMap::new();
    for row in entries {
        let Some(job) = jobs.map.get(&row.request_id) else {
            continue;
        };
        let summary_preview = job
            .result
            .as_ref()
            .and_then(|r| r.get("fullText"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .and_then(|txt| {
                super::jobs_api::slice_utf16(txt, 0, super::SUMMARY_PREVIEW_UTF16 as u64).ok()
            })
            .map(|(chunk, _, has_more, _)| {
                if has_more {
                    format!("{chunk}…")
                } else {
                    chunk
                }
            });
        let has_output = job
            .result
            .as_ref()
            .and_then(|r| r.get("output"))
            .and_then(|o| o.get("handle"))
            .and_then(Value::as_str)
            .is_some();
        let changed_files = job
            .result
            .as_ref()
            .and_then(|r| r.get("worktree"))
            .and_then(|w| w.get("changedFiles"))
            .cloned();
        map.insert(
            row.request_id.clone(),
            JobEnrichment {
                title: job.title.clone(),
                summary_preview,
                has_output,
                tool_calls: job.tool_calls,
                changed_files,
            },
        );
    }
    map
}

fn format_ledger_entry(row: StoredDispatchRow, enrich: Option<&JobEnrichment>) -> Value {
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
    let title = enrich
        .map(|e| e.title.as_str())
        .unwrap_or(row.request_id.as_str());
    let total_tokens =
        row.total_tokens
            .or_else(|| match (row.prompt_tokens, row.completion_tokens) {
                (None, None) => None,
                (p, c) => Some(p.unwrap_or(0).saturating_add(c.unwrap_or(0))),
            });
    json!({
        "jobId": row.request_id,
        "title": title,
        "role": inferred_role,
        "status": mapped_status,
        "stageLabel": stage_label_zh(mapped_status),
        "model": row.model,
        "family": row.family,
        "costTier": row.cost_tier,
        "backendKind": row.backend_kind,
        "createdAtMs": row.created_at_ms,
        "finishedAtMs": row.finished_at_ms,
        "latencyMs": row.latency_ms,
        "error": row.failure_reason.or(row.error_code),
        "routingReason": row.routing_reason,
        "timings": row.timings,
        "summaryPreview": enrich.and_then(|e| e.summary_preview.clone()),
        "hasOutput": enrich.is_some_and(|e| e.has_output),
        "toolCalls": enrich.map(|e| e.tool_calls).unwrap_or(0),
        "changedFiles": enrich.and_then(|e| e.changed_files.clone()),
        "usage": {
            "promptTokens": row.prompt_tokens,
            "cachedPromptTokens": row.cached_prompt_tokens,
            "completionTokens": row.completion_tokens,
            "totalTokens": total_tokens,
            "costKnown": row.cost_known,
        },
    })
}

/// Handle `GET /api/slots/<slotId>/ledger?window=all|7d|today&sinceMs=<ms>&limit=<1..=200>`.
pub(super) fn handle_slot_ledger(
    raw_slot_id: &str,
    req_path: &str,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    let slot_id = match percent_decode_path_segment(raw_slot_id) {
        Ok(id) => id,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let trimmed = slot_id.trim();
    if trimmed.is_empty() || trimmed.contains('/') || trimmed.contains("..") {
        return (
            400,
            "Bad Request",
            json!({"ok": false, "error": "无效的槽位 ID"}),
        );
    }

    let now_ms = wall_now_ms();
    let limit = parse_query_u64(req_path, "limit")
        .unwrap_or(50)
        .clamp(1, 200) as usize;
    let window = match parse_query_str(req_path, "window") {
        Some("today") => "today",
        Some("7d") => "7d",
        _ => "all",
    };
    let since_ms = match parse_query_u64(req_path, "sinceMs") {
        Some(ms) => Some(ms.min(now_ms)),
        None => match window {
            "today" => Some(now_ms.saturating_sub(DAY_MS)),
            "7d" => Some(now_ms.saturating_sub(7 * DAY_MS)),
            _ => None,
        },
    };

    let sched = state.scheduler();
    let meta = resolve_slot_meta(&sched, trimmed);
    let page = match sched.query_slot_ledger(trimmed, since_ms, limit) {
        Ok(p) => p,
        Err(err) => {
            return (
                500,
                "Internal Server Error",
                json!({"ok": false, "error": err.to_string()}),
            );
        }
    };
    let enrich_map = load_job_enrichments(state, &page.entries);
    let entries: Vec<Value> = page
        .entries
        .into_iter()
        .map(|row| {
            let enrich = enrich_map.get(&row.request_id);
            format_ledger_entry(row, enrich)
        })
        .collect();

    (
        200,
        "OK",
        json!({
            "ok": true,
            "slotId": page.slot_id,
            "displayName": meta.display_name,
            "slotKind": meta.slot_kind,
            "model": meta.model,
            "costTier": meta.cost_tier,
            "window": window,
            "summary": page.summary,
            "entries": entries,
        }),
    )
}
