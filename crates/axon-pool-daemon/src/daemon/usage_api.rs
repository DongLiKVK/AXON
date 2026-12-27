//! HTTP handlers for per-call token, cache, latency, and cost usage queries.

use std::collections::{BTreeMap, HashMap};
use std::net::TcpStream;

use axon_security::l0_redact::redact_text_lossless;
use serde_json::{Value, json};

use axon_pool_transport::PoolError;
use axon_pool_transport::ledger::{
    DispatchLogEntry, UsageAggregateBucket, UsageCallsQuery, UsageSummaryFilter,
    canonical_usage_status,
};

use super::super::DaemonState;
use super::{percent_decode_path_segment, send_json_response_with_headers};

const DEFAULT_USAGE_LIMIT: usize = 50;
const MAX_USAGE_LIMIT: u64 = 500;
const NO_STORE_HEADER: &str = "Cache-Control: no-store\r\n";

/// Intercept `GET /api/usage/calls` and `GET /api/usage/summary` before the main route match.
pub(super) fn try_handle_usage_route(
    method: &str,
    route_path: &str,
    req_path: &str,
    stream: &mut TcpStream,
    state: &DaemonState,
) -> bool {
    let handler = match route_path {
        "/api/usage/calls" => handle_usage_calls,
        "/api/usage/summary" => handle_usage_summary,
        _ => return false,
    };
    if method != "GET" {
        send_json_response_with_headers(
            stream,
            405,
            "Method Not Allowed",
            "Allow: GET\r\nCache-Control: no-store\r\n",
            &json!({"ok": false, "error": "method not allowed"}),
        );
        return true;
    }
    let (status, reason, body) = handler(req_path, state);
    send_usage_json(stream, status, reason, &body);
    true
}

fn send_usage_json(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, NO_STORE_HEADER, body);
}

fn redact_str(raw: &str) -> String {
    redact_text_lossless(raw).0
}

fn redact_opt(raw: Option<String>) -> Option<String> {
    raw.map(|s| redact_str(&s))
}

fn parse_query_params(req_path: &str) -> Result<HashMap<String, String>, String> {
    let mut params = HashMap::new();
    let Some((_, query)) = req_path.split_once('?') else {
        return Ok(params);
    };
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let (raw_k, raw_v) = pair.split_once('=').unwrap_or((pair, ""));
        let key_norm = raw_k.replace('+', "%20");
        let val_norm = raw_v.replace('+', "%20");
        let key = percent_decode_path_segment(&key_norm)?;
        let val = percent_decode_path_segment(&val_norm)?;
        params.insert(key, val);
    }
    Ok(params)
}

fn lookup_alias<'a>(
    params: &'a HashMap<String, String>,
    primary: &str,
    alias: &str,
) -> Option<&'a str> {
    let raw = params.get(primary).or_else(|| params.get(alias))?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then_some(trimmed)
}

fn parse_opt_u64(
    params: &HashMap<String, String>,
    primary: &str,
    alias: &str,
) -> Result<Option<u64>, String> {
    let raw = match params.get(primary).or_else(|| params.get(alias)) {
        Some(v) => v.trim(),
        None => return Ok(None),
    };
    if raw.is_empty() {
        return Err(format!("parameter `{primary}` must be a valid integer"));
    }
    raw.parse::<u64>()
        .map(Some)
        .map_err(|_| format!("parameter `{primary}` must be a valid unsigned integer"))
}

fn parse_limit(params: &HashMap<String, String>) -> Result<usize, String> {
    let Some(raw) = params.get("limit") else {
        return Ok(DEFAULT_USAGE_LIMIT);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("parameter `limit` must be between 1 and 500".into());
    }
    let parsed = trimmed
        .parse::<u64>()
        .map_err(|_| "parameter `limit` must be a valid unsigned integer".to_string())?;
    if parsed == 0 {
        return Err("parameter `limit` must be at least 1".into());
    }
    Ok(parsed.min(MAX_USAGE_LIMIT) as usize)
}

fn parse_offset(params: &HashMap<String, String>) -> Result<usize, String> {
    let Some(raw) = params.get("offset") else {
        return Ok(0);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("parameter `offset` must be a valid unsigned integer".into());
    }
    trimmed
        .parse::<usize>()
        .map_err(|_| "parameter `offset` must be a valid unsigned integer".to_string())
}

fn validate_cursor_param(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let (ts_raw, req_id) = trimmed
        .split_once(':')
        .ok_or_else(|| "parameter `cursor` must match `<createdAtMs>:<requestId>`".to_string())?;
    ts_raw
        .parse::<u64>()
        .map_err(|_| "parameter `cursor` timestamp must be an unsigned integer".to_string())?;
    if req_id.is_empty() {
        return Err("parameter `cursor` requestId must not be empty".into());
    }
    Ok(trimmed.to_string())
}

fn validate_time_range(since_ms: Option<u64>, until_ms: Option<u64>) -> Result<(), String> {
    if let (Some(since), Some(until)) = (since_ms, until_ms)
        && since > until
    {
        return Err("parameter `sinceMs` must be <= `untilMs`".into());
    }
    Ok(())
}

fn handle_usage_calls(req_path: &str, state: &DaemonState) -> (u16, &'static str, Value) {
    let params = match parse_query_params(req_path) {
        Ok(p) => p,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let limit = match parse_limit(&params) {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let offset = match parse_offset(&params) {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let cursor = match lookup_alias(&params, "cursor", "cursor") {
        Some(raw) => match validate_cursor_param(raw) {
            Ok(c) => Some(c),
            Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
        },
        None => None,
    };
    let since_ms = match parse_opt_u64(&params, "sinceMs", "since_ms") {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let until_ms = match parse_opt_u64(&params, "untilMs", "until_ms") {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    if let Err(msg) = validate_time_range(since_ms, until_ms) {
        return (400, "Bad Request", json!({"ok": false, "error": msg}));
    }

    let query = UsageCallsQuery {
        limit,
        offset,
        cursor,
        slot_id: lookup_alias(&params, "slotId", "slot_id").map(str::to_string),
        model: lookup_alias(&params, "model", "model").map(str::to_string),
        status: lookup_alias(&params, "status", "status").map(str::to_string),
        since_ms,
        until_ms,
    };

    let sched = state.scheduler();
    let page = {
        let ledger = sched.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.query_usage_calls(&query)
    };
    match page {
        Ok(p) => {
            let calls: Vec<Value> = p.items.into_iter().map(format_usage_call_row).collect();
            (
                200,
                "OK",
                json!({
                    "ok": true,
                    "total": p.total,
                    "limit": p.limit,
                    "offset": p.offset,
                    "hasMore": p.has_more,
                    "nextCursor": redact_opt(p.next_cursor),
                    "filters": {
                        "slotId": redact_opt(query.slot_id),
                        "model": redact_opt(query.model),
                        "status": redact_opt(query.status),
                        "sinceMs": query.since_ms,
                        "untilMs": query.until_ms,
                    },
                    "calls": calls,
                }),
            )
        }
        Err(PoolError::InvalidConfig(msg)) => {
            (400, "Bad Request", json!({"ok": false, "error": msg}))
        }
        Err(err) => (
            500,
            "Internal Server Error",
            json!({"ok": false, "error": redact_str(&err.to_string())}),
        ),
    }
}

fn handle_usage_summary(req_path: &str, state: &DaemonState) -> (u16, &'static str, Value) {
    let params = match parse_query_params(req_path) {
        Ok(p) => p,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let since_ms = match parse_opt_u64(&params, "sinceMs", "since_ms") {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    let until_ms = match parse_opt_u64(&params, "untilMs", "until_ms") {
        Ok(v) => v,
        Err(msg) => return (400, "Bad Request", json!({"ok": false, "error": msg})),
    };
    if let Err(msg) = validate_time_range(since_ms, until_ms) {
        return (400, "Bad Request", json!({"ok": false, "error": msg}));
    }

    let filter = UsageSummaryFilter {
        since_ms,
        until_ms,
        slot_id: lookup_alias(&params, "slotId", "slot_id").map(str::to_string),
    };

    let sched = state.scheduler();
    let report = {
        let ledger = sched.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.query_usage_summary(&filter)
    };
    match report {
        Ok(rep) => (
            200,
            "OK",
            json!({
                "ok": true,
                "filters": {
                    "slotId": redact_opt(filter.slot_id),
                    "sinceMs": filter.since_ms,
                    "untilMs": filter.until_ms,
                },
                "global": sanitize_bucket(rep.global),
                "bySlot": sanitize_bucket_map(rep.by_slot),
                "byModel": sanitize_bucket_map(rep.by_model),
            }),
        ),
        Err(PoolError::InvalidConfig(msg)) => {
            (400, "Bad Request", json!({"ok": false, "error": msg}))
        }
        Err(err) => (
            500,
            "Internal Server Error",
            json!({"ok": false, "error": redact_str(&err.to_string())}),
        ),
    }
}

fn sanitize_bucket(mut bucket: UsageAggregateBucket) -> UsageAggregateBucket {
    let mut sanitized_costs: BTreeMap<String, u64> = BTreeMap::new();
    for (unit, amount) in bucket.known_cost_by_unit {
        let clean_unit = redact_str(&unit);
        let cur = sanitized_costs.get(&clean_unit).copied().unwrap_or(0);
        sanitized_costs.insert(clean_unit, cur.saturating_add(amount));
    }
    bucket.known_cost_by_unit = sanitized_costs;
    bucket
}

fn sanitize_bucket_map(
    map: BTreeMap<String, UsageAggregateBucket>,
) -> BTreeMap<String, UsageAggregateBucket> {
    let mut out = BTreeMap::new();
    for (k, v) in map {
        out.insert(redact_str(&k), sanitize_bucket(v));
    }
    out
}

fn format_usage_call_row(row: DispatchLogEntry) -> Value {
    let normalized_status = canonical_usage_status(&row.status);
    let raw_status = redact_str(&row.status);
    let uncached_prompt_tokens = row
        .prompt_tokens
        .map(|p| p.saturating_sub(row.cached_prompt_tokens.unwrap_or(0)));
    let total_tokens =
        row.total_tokens
            .or_else(|| match (row.prompt_tokens, row.completion_tokens) {
                (None, None) => None,
                (p, c) => Some(p.unwrap_or(0).saturating_add(c.unwrap_or(0))),
            });
    let cache_hit_rate = match (row.prompt_tokens, row.cached_prompt_tokens) {
        (Some(p), Some(c)) if p > 0 => Some((c as f64 / p as f64).clamp(0.0, 1.0)),
        _ => None,
    };
    let cache_hit_rate_pct = cache_hit_rate.map(|r| (r * 10_000.0).round() / 100.0);

    json!({
        "requestId": redact_str(&row.request_id),
        "runId": redact_opt(row.run_id),
        "logicalTaskId": redact_opt(row.logical_task_id),
        "taskId": redact_opt(row.task_id),
        "attemptId": redact_opt(row.attempt_id),
        "slotId": redact_str(&row.slot_id),
        "backendKind": redact_str(&row.backend_kind),
        "family": redact_str(&row.family),
        "model": redact_str(&row.model),
        "costTier": redact_str(&row.cost_tier),
        "status": normalized_status,
        "rawStatus": raw_status,
        "createdAtMs": row.created_at_ms,
        "finishedAtMs": row.finished_at_ms,
        "latencyMs": row.latency_ms,
        "promptTokens": row.prompt_tokens,
        "uncachedPromptTokens": uncached_prompt_tokens,
        "cachedPromptTokens": row.cached_prompt_tokens,
        "completionTokens": row.completion_tokens,
        "totalTokens": total_tokens,
        "cacheHitRate": cache_hit_rate,
        "cacheHitRatePct": cache_hit_rate_pct,
        "costKnown": row.cost_known,
        "costUnit": redact_opt(row.cost_unit),
        "costAmount": row.cost_amount,
        "routingReason": redact_opt(row.routing_reason),
        "finishReason": redact_opt(row.finish_reason),
        "errorCode": redact_opt(row.error_code),
        "failureClass": redact_opt(row.failure_class),
        "failureReason": redact_opt(row.failure_reason),
        "failureSignature": redact_opt(row.failure_signature),
        "verificationOutcome": redact_str(&row.verification_outcome),
        "emptyOutput": row.empty_output,
        "redactionHits": row.redaction_hits,
        "timings": row.timings,
    })
}
