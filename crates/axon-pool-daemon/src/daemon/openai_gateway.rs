//! OpenAI `/v1` compatible loopback HTTP gateway for `axon daemon`.
//!
//! Exposes:
//! - `GET /v1/models`
//! - `POST /v1/chat/completions` (non-streaming JSON and SSE `stream: true`)

use std::collections::HashMap;
use std::net::TcpStream;

use axon_provider::ChatMessage;
use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::{DispatchReceipt, DispatchRequest, wall_now_ms};
use axon_pool_transport::PoolError;
use axon_pool_transport::config::{CostTier, PoolConfig};

use super::DaemonState;
use super::http_api::{check_bearer_header, send_json_response_with_headers, send_raw_response};

pub(super) fn try_handle_openai_route(
    method: &str,
    route_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &DaemonState,
) -> bool {
    let is_models = matches!((method, route_path), ("GET", "/v1/models"));
    let is_chat = matches!((method, route_path), ("POST", "/v1/chat/completions"));
    if !is_models && !is_chat {
        return false;
    }

    if let Some(expected) = state.mcp_token.as_deref()
        && !check_bearer_header(headers, expected)
    {
        send_openai_error(
            stream,
            401,
            "Unauthorized",
            "unauthorized",
            "authentication_error",
            "invalid_credentials",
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

fn handle_list_models(stream: &mut TcpStream, state: &DaemonState) {
    let sched = state.scheduler();
    let cfg = sched.config();
    let max_tier = cfg.policy.max_cost_tier;
    let created = state.started_at_ms / 1000;

    let mut data = Vec::new();
    data.push(json!({
        "id": "auto",
        "object": "model",
        "created": created,
        "owned_by": "axon-pool",
        "x_axon_cost_tier": CostTier::FreePool.as_str(),
    }));

    for ep in &cfg.endpoints {
        if ep.enabled && ep.cost_tier <= max_tier {
            data.push(json!({
                "id": ep.id,
                "object": "model",
                "created": created,
                "owned_by": "axon-pool",
                "x_axon_cost_tier": ep.cost_tier.as_str(),
            }));
        }
    }

    if CostTier::FreePool <= max_tier {
        for acc in &cfg.cli_accounts {
            if acc.enabled {
                data.push(json!({
                    "id": format!("cli:{}", acc.account),
                    "object": "model",
                    "created": created,
                    "owned_by": "axon-pool",
                    "x_axon_cost_tier": CostTier::FreePool.as_str(),
                }));
            }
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

struct ParsedChatRequest {
    req: DispatchRequest,
    is_stream: bool,
}

type OpenAiErrPayload = (u16, &'static str, String, &'static str, &'static str);

fn parse_chat_completion_request(
    headers: &HashMap<String, String>,
    body: &[u8],
    cfg: &PoolConfig,
) -> Result<ParsedChatRequest, OpenAiErrPayload> {
    let payload: Value = serde_json::from_slice(body)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| {
            (
                400,
                "Bad Request",
                "invalid JSON request body".to_string(),
                "invalid_request_error",
                "invalid_json",
            )
        })?;
    let messages = parse_messages(&payload).map_err(|msg| {
        (
            400,
            "Bad Request",
            msg,
            "invalid_request_error",
            "invalid_messages",
        )
    })?;
    let model_raw = payload
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("auto");
    let max_tokens = match payload.get("max_tokens") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|&n| n >= 1)
                .ok_or_else(|| {
                    (
                        400,
                        "Bad Request",
                        "invalid max_tokens: expected positive integer".to_string(),
                        "invalid_request_error",
                        "invalid_max_tokens",
                    )
                })?,
        ),
    };
    let is_stream = payload
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let tier = match headers
        .get("x-axon-cost-tier")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => CostTier::FreePool,
        Some(raw) => CostTier::parse(raw).ok_or_else(|| {
            (
                400,
                "Bad Request",
                format!("invalid x-axon-cost-tier `{raw}`"),
                "invalid_request_error",
                "invalid_cost_tier",
            )
        })?,
    };
    let policy_tier = cfg.policy.max_cost_tier;
    if tier > policy_tier {
        return Err((
            403,
            "Forbidden",
            format!(
                "requested x-axon-cost-tier `{}` exceeds policy ceiling `{}`",
                tier.as_str(),
                policy_tier.as_str()
            ),
            "permission_error",
            "cost_tier_exceeded",
        ));
    }
    let header_slot_id = headers
        .get("x-axon-slot-id")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let mut req = DispatchRequest::simple(String::new(), tier);
    req.messages = messages;
    req.max_cost_tier = tier;
    req.max_tokens = max_tokens;
    req.task_profile_key = Some(axon_router::TASK_PROFILE_READONLY.to_string());
    if let Some(slot_id) = header_slot_id {
        req.slot_id = Some(slot_id);
    } else if matches!(model_raw, "auto" | "axon/auto" | "free") {
        req.slot_id = None;
        req.model = None;
    } else if is_enabled_slot(cfg, model_raw) {
        req.slot_id = Some(model_raw.to_string());
    } else {
        req.model = Some(model_raw.to_string());
    }
    Ok(ParsedChatRequest { req, is_stream })
}

fn handle_chat_completions(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &DaemonState,
) {
    let sched = state.scheduler();
    let parsed = match parse_chat_completion_request(headers, body, sched.config()) {
        Ok(p) => p,
        Err((status, reason, msg, err_type, code)) => {
            send_openai_error(stream, status, reason, &msg, err_type, code);
            return;
        }
    };
    let req_cancel = std::sync::atomic::AtomicBool::new(false);
    match sched.dispatch_readonly(&parsed.req, &req_cancel) {
        Ok(receipt) if parsed.is_stream => send_streaming_completion(stream, &receipt),
        Ok(receipt) => send_non_streaming_completion(stream, &receipt),
        Err(err) => {
            let (status, reason, err_type, code) = map_pool_error(&err);
            send_openai_error(stream, status, reason, &err.to_string(), err_type, code);
        }
    }
}

fn parse_messages(payload: &Value) -> Result<Vec<ChatMessage>, String> {
    let arr = payload
        .get("messages")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing or invalid messages array".to_string())?;
    if arr.is_empty() {
        return Err("messages must not be empty".to_string());
    }

    let mut out = Vec::with_capacity(arr.len());
    for (idx, item) in arr.iter().enumerate() {
        let role = item
            .get("role")
            .and_then(Value::as_str)
            .map(str::trim)
            .ok_or_else(|| format!("messages[{idx}].role must be a string"))?;
        if !matches!(role, "system" | "user" | "assistant" | "tool") {
            return Err(format!("messages[{idx}].role `{role}` is not supported"));
        }

        let content_val = item
            .get("content")
            .ok_or_else(|| format!("messages[{idx}].content is required"))?;
        let content = match content_val {
            Value::String(s) => s.clone(),
            Value::Array(parts) => {
                let mut joined = Vec::new();
                for part in parts {
                    if part.get("type").and_then(Value::as_str) == Some("text")
                        && let Some(text) = part.get("text").and_then(Value::as_str)
                    {
                        joined.push(text);
                    }
                }
                joined.join("\n")
            }
            _ => {
                return Err(format!(
                    "messages[{idx}].content must be a string or array of text parts"
                ));
            }
        };

        out.push(ChatMessage {
            role: role.to_string(),
            content,
        });
    }
    Ok(out)
}

fn is_enabled_slot(cfg: &PoolConfig, candidate: &str) -> bool {
    if cfg
        .endpoints
        .iter()
        .any(|ep| ep.enabled && ep.id == candidate)
    {
        return true;
    }
    if let Some(account) = candidate.strip_prefix("cli:")
        && cfg
            .cli_accounts
            .iter()
            .any(|acc| acc.enabled && acc.account == account)
    {
        return true;
    }
    false
}

fn send_non_streaming_completion(stream: &mut TcpStream, receipt: &DispatchReceipt) {
    let now_sec = wall_now_ms() / 1000;
    let completion_id = format!("chatcmpl-axon-{}", receipt.request_id);
    let extra_headers = format!(
        "Cache-Control: no-store\r\nX-Axon-Slot-Id: {}\r\n",
        sanitize_header_value(&receipt.slot_id)
    );
    let body = json!({
        "id": completion_id,
        "object": "chat.completion",
        "created": now_sec,
        "model": receipt.model,
        "x_axon_slot_id": receipt.slot_id,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": receipt.text,
            },
            "finish_reason": receipt.finish_reason,
        }],
        "usage": {
            "prompt_tokens": receipt.usage.prompt_tokens.unwrap_or(0),
            "completion_tokens": receipt.usage.completion_tokens.unwrap_or(0),
            "total_tokens": receipt.usage.total_tokens.unwrap_or(0),
        },
    });
    send_json_response_with_headers(stream, 200, "OK", &extra_headers, &body);
}

fn send_streaming_completion(stream: &mut TcpStream, receipt: &DispatchReceipt) {
    let now_sec = wall_now_ms() / 1000;
    let completion_id = format!("chatcmpl-axon-{}", receipt.request_id);
    let extra_headers = format!(
        "Cache-Control: no-store\r\nX-Axon-Slot-Id: {}\r\n",
        sanitize_header_value(&receipt.slot_id)
    );

    let frame1 = json!({
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": now_sec,
        "model": receipt.model,
        "choices": [{
            "index": 0,
            "delta": {
                "role": "assistant",
                "content": receipt.text,
            },
            "finish_reason": Value::Null,
        }],
    });
    let frame2 = json!({
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": now_sec,
        "model": receipt.model,
        "choices": [{
            "index": 0,
            "delta": {},
            "finish_reason": receipt.finish_reason,
        }],
        "usage": {
            "prompt_tokens": receipt.usage.prompt_tokens.unwrap_or(0),
            "completion_tokens": receipt.usage.completion_tokens.unwrap_or(0),
            "total_tokens": receipt.usage.total_tokens.unwrap_or(0),
        },
    });

    let payload = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        serde_json::to_string(&frame1).unwrap_or_else(|_| "{}".to_string()),
        serde_json::to_string(&frame2).unwrap_or_else(|_| "{}".to_string()),
    );
    send_raw_response(
        stream,
        200,
        "OK",
        "text/event-stream; charset=utf-8",
        &extra_headers,
        payload.as_bytes(),
    );
}

fn map_pool_error(err: &PoolError) -> (u16, &'static str, &'static str, &'static str) {
    match err {
        PoolError::L0SecretBlocked { .. } => (
            400,
            "Bad Request",
            "invalid_request_error",
            "l0_secret_blocked",
        ),
        PoolError::InvalidRequest(_) => (
            400,
            "Bad Request",
            "invalid_request_error",
            "invalid_request",
        ),
        PoolError::Http {
            status: Some(429), ..
        } => (
            429,
            "Too Many Requests",
            "rate_limit_error",
            "rate_limit_exceeded",
        ),
        PoolError::NoEligibleEndpoint(_)
        | PoolError::Http {
            status: Some(503), ..
        } => (
            503,
            "Service Unavailable",
            "server_error",
            "service_unavailable",
        ),
        PoolError::Http {
            status: Some(s), ..
        } if (400..600).contains(s) => {
            let err_type = if *s < 500 {
                "invalid_request_error"
            } else {
                "server_error"
            };
            (*s, http_reason(*s), err_type, "upstream_http_error")
        }
        _ => (
            500,
            "Internal Server Error",
            "server_error",
            "internal_error",
        ),
    }
}

fn http_reason(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        408 => "Request Timeout",
        409 => "Conflict",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Error",
    }
}

fn sanitize_header_value(raw: &str) -> String {
    raw.chars()
        .filter(|&c| c != '\r' && c != '\n')
        .collect::<String>()
}

fn send_openai_error(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    message: &str,
    err_type: &str,
    code: &str,
) {
    send_json_response_with_headers(
        stream,
        status,
        reason,
        "Cache-Control: no-store\r\n",
        &json!({
            "error": {
                "message": message,
                "type": err_type,
                "code": code,
            }
        }),
    );
}
