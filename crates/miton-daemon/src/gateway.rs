//! OpenAI-compatible `/v1/models` and `/v1/chat/completions` gateway for Miton.
//!
//! Enforces scoped bearer auth, `X-Synoe-Caller` / `X-Synoe-Job-Id` / `X-Synoe-Cost-Tier` /
//! `X-Synoe-Budget-Cap` / `Idempotency-Key`, honest token usage accounting (`null` when unknown),
//! granular sub-error codes with `slot_id` + `latency_ms`, and `miton.db` dispatch persistence.

use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use axon_pool_transport::PoolError;
use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig};
use axon_pool_transport::http::post_openai_chat_with_prefill_threshold;
use axon_pool_transport::ledger::{DispatchFinish, DispatchStart};
use axon_provider::ChatMessage;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::server::{
    CachedIdempotentResponse, MitonState, check_bearer_header, send_json_response_with_headers,
    send_raw_response,
};
use crate::wall_now_ms;

pub(crate) fn try_handle_gateway_route(
    method: &str,
    route_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &MitonState,
) -> bool {
    let is_models = matches!((method, route_path), ("GET", "/v1/models"));
    let is_chat = matches!((method, route_path), ("POST", "/v1/chat/completions"));
    if !is_models && !is_chat {
        return false;
    }

    if let Some(expected) = state.auth_token.as_deref()
        && !check_bearer_header(headers, expected)
    {
        send_miton_error(
            stream,
            401,
            "Unauthorized",
            "missing or invalid bearer token",
            "authentication_error",
            "miton_auth_401",
            None,
            None,
        );
        return true;
    }

    if is_models {
        handle_list_models(stream, state);
    } else {
        handle_chat_completions(headers, body, stream, state);
    }
    true
}

fn handle_list_models(stream: &mut TcpStream, state: &MitonState) {
    let cfg = state.config();
    let max_tier = cfg.policy.max_cost_tier;
    let created = state.started_at_ms / 1000;
    let health_map = state.load_slot_health().unwrap_or_default();
    let now_ms = wall_now_ms();

    let mut data = Vec::new();
    data.push(json!({
        "id": "auto",
        "object": "model",
        "created": created,
        "owned_by": "miton",
        "x_miton_cost_tier": CostTier::FreePool.as_str(),
    }));

    for ep in &cfg.endpoints {
        if ep.enabled && ep.cost_tier <= max_tier {
            let healthy = health_map
                .get(&ep.id)
                .map(|h| h.cooldown_until_ms <= now_ms && h.consecutive_failures == 0)
                .unwrap_or(true);
            data.push(json!({
                "id": ep.id,
                "object": "model",
                "created": created,
                "owned_by": "miton",
                "x_miton_slot_id": ep.id,
                "x_miton_model": ep.model,
                "x_miton_cost_tier": ep.cost_tier.as_str(),
                "x_miton_healthy": healthy,
            }));
        }
    }

    send_json_response_with_headers(
        stream,
        200,
        "OK",
        "Cache-Control: no-store\r\n",
        &json!({
            "object": "list",
            "data": data,
        }),
    );
}

fn parse_messages(payload: &Value) -> Result<Vec<ChatMessage>, String> {
    let arr = payload
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing required `messages` array".to_string())?;
    if arr.is_empty() {
        return Err("`messages` array must not be empty".to_string());
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let role = item
            .get("role")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "each message must include a non-empty `role` string".to_string())?;
        let content = match item.get("content") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n"),
            _ => return Err("each message must include string `content`".to_string()),
        };
        out.push(ChatMessage {
            role: role.to_string(),
            content,
        });
    }
    Ok(out)
}

fn select_endpoint<'a>(
    cfg: &'a PoolConfig,
    requested_model: &str,
    allowed_tier: CostTier,
    health_map: &std::collections::BTreeMap<String, axon_pool_transport::ledger::SlotHealth>,
    now_ms: u64,
) -> Result<&'a EndpointConfig, (u16, &'static str, String, &'static str, &'static str)> {
    let trimmed = requested_model.trim();
    if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("auto") {
        let matched = cfg
            .endpoints
            .iter()
            .find(|ep| ep.id == trimmed)
            .or_else(|| cfg.endpoints.iter().find(|ep| ep.enabled && ep.model == trimmed));
        let Some(ep) = matched else {
            return Err((
                404,
                "Not Found",
                format!("unknown slot or model `{trimmed}`"),
                "invalid_request_error",
                "miton_slot_not_found",
            ));
        };
        if !ep.enabled {
            return Err((
                404,
                "Not Found",
                format!("slot `{}` is disabled", ep.id),
                "invalid_request_error",
                "miton_slot_disabled",
            ));
        }
        if ep.cost_tier > allowed_tier {
            return Err((
                403,
                "Forbidden",
                format!(
                    "slot `{}` requires cost tier `{}`, exceeds allowed `{}`",
                    ep.id,
                    ep.cost_tier.as_str(),
                    allowed_tier.as_str()
                ),
                "permission_error",
                "miton_tier_forbidden",
            ));
        }
        return Ok(ep);
    }

    let mut candidates: Vec<&EndpointConfig> = cfg
        .endpoints
        .iter()
        .filter(|ep| ep.enabled && ep.cost_tier <= allowed_tier)
        .collect();
    if candidates.is_empty() {
        return Err((
            503,
            "Service Unavailable",
            format!(
                "no enabled slots available within cost tier `{}`",
                allowed_tier.as_str()
            ),
            "server_error",
            "miton_pool_exhausted",
        ));
    }

    candidates.sort_by_key(|ep| {
        let in_cooldown = health_map
            .get(&ep.id)
            .map(|h| h.cooldown_until_ms > now_ms)
            .unwrap_or(false);
        let failures = health_map
            .get(&ep.id)
            .map(|h| h.consecutive_failures)
            .unwrap_or(0);
        (in_cooldown, ep.cost_tier, failures, ep.id.as_str())
    });

    let best = candidates[0];
    let best_cooling = health_map
        .get(&best.id)
        .map(|h| h.cooldown_until_ms > now_ms)
        .unwrap_or(false);
    if best_cooling {
        return Err((
            503,
            "Service Unavailable",
            "all eligible slots are currently in cooldown".to_string(),
            "server_error",
            "miton_pool_exhausted",
        ));
    }
    Ok(best)
}

fn handle_chat_completions(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &MitonState,
) {
    let caller = headers
        .get("x-synoe-caller")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("anonymous")
        .to_string();
    let job_id = headers
        .get("x-synoe-job-id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let idempotency_key = headers
        .get("idempotency-key")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    // 1. Idempotency replay check BEFORE budget deduction or upstream call.
    if let Some(key) = idempotency_key.as_deref()
        && let Some(cached) = state.lookup_idempotency(&caller, key)
    {
        if cached.is_stream {
            send_raw_response(
                stream,
                cached.status,
                "OK",
                "text/event-stream; charset=utf-8",
                "Cache-Control: no-cache\r\nX-Miton-Idempotent-Replay: true\r\n",
                &cached.body,
            );
        } else {
            let mut val: Value =
                serde_json::from_slice(&cached.body).unwrap_or_else(|_| json!({}));
            if let Some(obj) = val.as_object_mut() {
                obj.insert("x_miton_idempotent_replay".to_string(), Value::Bool(true));
            }
            send_json_response_with_headers(
                stream,
                cached.status,
                "OK",
                "Cache-Control: no-store\r\nX-Miton-Idempotent-Replay: true\r\n",
                &val,
            );
        }
        return;
    }

    let payload: Value = match serde_json::from_slice::<Value>(body) {
        Ok(v) if v.is_object() => v,
        _ => {
            send_miton_error(
                stream,
                400,
                "Bad Request",
                "invalid JSON request body",
                "invalid_request_error",
                "miton_invalid_json",
                None,
                None,
            );
            return;
        }
    };

    let messages = match parse_messages(&payload) {
        Ok(m) => m,
        Err(msg) => {
            send_miton_error(
                stream,
                400,
                "Bad Request",
                &msg,
                "invalid_request_error",
                "miton_invalid_messages",
                None,
                None,
            );
            return;
        }
    };

    let is_stream = payload
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let max_tokens = payload
        .get("max_tokens")
        .and_then(Value::as_u64)
        .map(|n| n.min(u64::from(u32::MAX)) as u32);
    let requested_model = payload
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("auto");

    let cfg = state.config();

    // 2. Cost tier gate (`X-Synoe-Cost-Tier` vs policy max).
    let requested_tier = match headers.get("x-synoe-cost-tier") {
        Some(raw) => match CostTier::parse(raw) {
            Some(t) => t,
            None => {
                send_miton_error(
                    stream,
                    400,
                    "Bad Request",
                    &format!("invalid X-Synoe-Cost-Tier `{raw}`"),
                    "invalid_request_error",
                    "miton_invalid_cost_tier",
                    None,
                    None,
                );
                return;
            }
        },
        None => cfg.policy.effective_default_cost_tier(),
    };
    if requested_tier > cfg.policy.max_cost_tier {
        send_miton_error(
            stream,
            403,
            "Forbidden",
            &format!(
                "requested cost tier `{}` exceeds pool policy max `{}`",
                requested_tier.as_str(),
                cfg.policy.max_cost_tier.as_str()
            ),
            "permission_error",
            "miton_tier_forbidden",
            None,
            None,
        );
        return;
    }

    // 3. Budget cap gate (`X-Synoe-Budget-Cap`).
    if let Some(raw_cap) = headers.get("x-synoe-budget-cap") {
        let Ok(cap) = raw_cap.trim().parse::<u64>() else {
            send_miton_error(
                stream,
                400,
                "Bad Request",
                &format!("invalid X-Synoe-Budget-Cap `{raw_cap}`"),
                "invalid_request_error",
                "miton_invalid_budget_cap",
                None,
                None,
            );
            return;
        };
        let spent = state.caller_spend_units(&caller);
        if cap == 0 || spent >= cap {
            send_miton_error(
                stream,
                402,
                "Payment Required",
                &format!(
                    "caller `{caller}` budget cap exceeded (spent={spent}, cap={cap})"
                ),
                "insufficient_quota",
                "miton_budget_exceeded",
                None,
                None,
            );
            return;
        }
    }

    let now_ms = wall_now_ms();
    let health_map = state.load_slot_health().unwrap_or_default();
    let ep = match select_endpoint(&cfg, requested_model, requested_tier, &health_map, now_ms) {
        Ok(ep) => ep.clone(),
        Err((status, reason, msg, err_type, code)) => {
            send_miton_error(stream, status, reason, &msg, err_type, code, None, None);
            return;
        }
    };

    let receipt_id = format!("miton-{}", Uuid::new_v4());
    let start_ms = wall_now_ms();
    let _ = state.record_dispatch_start(&DispatchStart {
        request_id: &receipt_id,
        backend_kind: "http",
        slot_id: &ep.id,
        family: &ep.family,
        model: &ep.model,
        cost_tier: ep.cost_tier.as_str(),
        created_at_ms: start_ms,
        run_id: job_id.as_deref(),
        logical_task_id: job_id.as_deref(),
        task_id: None,
        attempt_id: None,
        reservation_id: idempotency_key.as_deref(),
        prefix_hash: None,
        prefix_bytes: 0,
        redaction_hits: 0,
        redaction_categories: None,
        routing_reason: Some("miton_gateway"),
        routing_snapshot_sha256: None,
        task_profile_key: Some(&caller),
    });

    let api_key = ep.api_key_env.as_deref().and_then(|k| state.secrets.resolve(k));
    let cancel = AtomicBool::new(false);
    let t0 = Instant::now();
    let call_res = post_openai_chat_with_prefill_threshold(
        &ep.base_url,
        api_key.as_deref(),
        &ep.headers,
        &ep.model,
        &messages,
        max_tokens,
        false,
        ep.timeout_ms,
        &cancel,
        10_000,
        5_000,
        None,
    );
    let latency_ms = t0.elapsed().as_millis() as u64;
    let finish_ms = wall_now_ms();

    match call_res {
        Ok(res) => {
            let _ = state.record_slot_ok(&ep.id, finish_ms);
            let usage_known = res.usage.prompt_tokens.is_some()
                || res.usage.completion_tokens.is_some()
                || res.usage.total_tokens.is_some();
            let _ = state.record_dispatch_finish(&DispatchFinish {
                request_id: &receipt_id,
                status: "completed",
                prompt_tokens: res.usage.prompt_tokens,
                completion_tokens: res.usage.completion_tokens,
                total_tokens: res.usage.total_tokens,
                cached_prompt_tokens: None,
                finish_reason: Some(&res.finish_reason),
                cost_known: ep.cost_tier == CostTier::FreePool,
                cost_unit: Some("request_unit"),
                cost_amount: Some(1),
                latency_ms,
                error_code: None,
                finished_at_ms: finish_ms,
                empty_output: res.text.trim().is_empty(),
                failure_class: None,
                failure_reason: None,
                timings: Default::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: Some("miton_gateway"),
                routing_snapshot_sha256: None,
            });
            state.record_caller_spend(&caller, 1);

            let usage_json = if usage_known {
                json!({
                    "prompt_tokens": res.usage.prompt_tokens,
                    "completion_tokens": res.usage.completion_tokens,
                    "total_tokens": res.usage.total_tokens,
                })
            } else {
                Value::Null
            };

            let created = finish_ms / 1000;
            if is_stream {
                let chunk1 = json!({
                    "id": receipt_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": res.model,
                    "choices": [{
                        "index": 0,
                        "delta": { "role": "assistant", "content": res.text },
                        "finish_reason": Value::Null,
                    }],
                });
                let chunk2 = json!({
                    "id": receipt_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": res.model,
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": res.finish_reason,
                    }],
                    "usage": usage_json,
                    "x_miton_receipt_id": receipt_id,
                    "x_miton_slot_id": ep.id,
                    "x_miton_cost_tier": ep.cost_tier.as_str(),
                    "x_miton_latency_ms": latency_ms,
                    "x_miton_caller": caller,
                    "x_miton_usage_known": usage_known,
                    "x_miton_idempotent_replay": false,
                });
                let sse = format!("data: {chunk1}\n\ndata: {chunk2}\n\ndata: [DONE]\n\n");
                if let Some(key) = idempotency_key.as_deref() {
                    state.store_idempotency(
                        &caller,
                        key,
                        CachedIdempotentResponse {
                            status: 200,
                            is_stream: true,
                            body: sse.as_bytes().to_vec(),
                        },
                    );
                }
                send_raw_response(
                    stream,
                    200,
                    "OK",
                    "text/event-stream; charset=utf-8",
                    "Cache-Control: no-cache\r\n",
                    sse.as_bytes(),
                );
            } else {
                let response_json = json!({
                    "id": receipt_id,
                    "object": "chat.completion",
                    "created": created,
                    "model": res.model,
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": res.text,
                        },
                        "finish_reason": res.finish_reason,
                    }],
                    "usage": usage_json,
                    "x_miton_receipt_id": receipt_id,
                    "x_miton_slot_id": ep.id,
                    "x_miton_cost_tier": ep.cost_tier.as_str(),
                    "x_miton_latency_ms": latency_ms,
                    "x_miton_caller": caller,
                    "x_miton_usage_known": usage_known,
                    "x_miton_idempotent_replay": false,
                });
                if let Some(key) = idempotency_key.as_deref()
                    && let Ok(bytes) = serde_json::to_vec(&response_json)
                {
                    state.store_idempotency(
                        &caller,
                        key,
                        CachedIdempotentResponse {
                            status: 200,
                            is_stream: false,
                            body: bytes,
                        },
                    );
                }
                send_json_response_with_headers(
                    stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &response_json,
                );
            }
        }
        Err(err) => {
            let (status, reason, err_type, code, cooldown_ms) = classify_gateway_error(&err);
            let _ = state.record_slot_failure(
                &ep.id,
                code,
                finish_ms.saturating_add(cooldown_ms),
                finish_ms,
            );
            let err_msg = err.to_string();
            let _ = state.record_dispatch_finish(&DispatchFinish {
                request_id: &receipt_id,
                status: "failed",
                prompt_tokens: None,
                completion_tokens: None,
                total_tokens: None,
                cached_prompt_tokens: None,
                finish_reason: None,
                cost_known: false,
                cost_unit: None,
                cost_amount: None,
                latency_ms,
                error_code: Some(code),
                finished_at_ms: finish_ms,
                empty_output: true,
                failure_class: Some(code),
                failure_reason: Some(&err_msg),
                timings: Default::default(),
                redaction_hits: None,
                redaction_categories: None,
                routing_reason: Some("miton_gateway"),
                routing_snapshot_sha256: None,
            });
            send_miton_error(
                stream,
                status,
                reason,
                &err_msg,
                err_type,
                code,
                Some(&ep.id),
                Some(latency_ms),
            );
        }
    }
}

fn classify_gateway_error(
    err: &PoolError,
) -> (u16, &'static str, &'static str, &'static str, u64) {
    match err {
        PoolError::Timeout => (504, "Gateway Timeout", "timeout_error", "miton_timeout", 30_000),
        PoolError::Http { status, .. } => match status {
            Some(401 | 403) => (502, "Bad Gateway", "authentication_error", "miton_auth_403", 120_000),
            Some(429) => (429, "Too Many Requests", "rate_limit_error", "miton_rate_limited", 45_000),
            Some(503) => (503, "Service Unavailable", "server_error", "miton_http_503_unloaded", 30_000),
            Some(408 | 504) => (504, "Gateway Timeout", "timeout_error", "miton_timeout", 30_000),
            _ => (502, "Bad Gateway", "upstream_error", "miton_provider_error", 30_000),
        },
        PoolError::InvalidConfig(_) => {
            (500, "Internal Server Error", "config_error", "miton_invalid_config", 60_000)
        }
        _ => (502, "Bad Gateway", "upstream_error", "miton_provider_error", 30_000),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_miton_error(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    message: &str,
    err_type: &str,
    code: &str,
    slot_id: Option<&str>,
    latency_ms: Option<u64>,
) {
    let mut err_obj = serde_json::Map::new();
    err_obj.insert("message".to_string(), json!(message));
    err_obj.insert("type".to_string(), json!(err_type));
    err_obj.insert("code".to_string(), json!(code));
    if let Some(slot) = slot_id {
        err_obj.insert("x_miton_slot_id".to_string(), json!(slot));
    }
    if let Some(ms) = latency_ms {
        err_obj.insert("x_miton_latency_ms".to_string(), json!(ms));
    }
    send_json_response_with_headers(
        stream,
        status,
        reason,
        "Cache-Control: no-store\r\n",
        &json!({ "error": Value::Object(err_obj) }),
    );
}
