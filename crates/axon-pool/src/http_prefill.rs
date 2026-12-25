//! Prefill-aware OpenAI chat completion wrappers extracted from `http.rs` to stay within budget.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use axon_provider::ChatMessage;
use serde_json::json;

use super::{
    EndpointCallResult, PoolError, extract_usage, scan_outbound_texts,
    send_openai_chat_stream_request, send_openai_json_request_with_prefill,
};
use crate::prefill_heartbeat::{
    DEFAULT_PREFILL_REPEAT_MS, DEFAULT_PREFILL_SILENCE_MS, PrefillHeartbeatSample, PrefillTracker,
};

/// Execute an OpenAI-compatible `POST /v1/chat/completions` call with optional SSE streaming
/// and prefill silence heartbeats using the default 10s silence threshold / 5s repeat interval.
#[allow(clippy::too_many_arguments)]
pub fn post_openai_chat_with_stream_and_prefill(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    messages: &[ChatMessage],
    max_tokens: Option<u32>,
    stream: bool,
    timeout_ms: u64,
    cancel: &AtomicBool,
    on_prefill: Option<&dyn Fn(PrefillHeartbeatSample)>,
) -> Result<EndpointCallResult, PoolError> {
    post_openai_chat_with_prefill_threshold(
        base_url,
        api_key,
        extra_headers,
        model,
        messages,
        max_tokens,
        stream,
        timeout_ms,
        cancel,
        DEFAULT_PREFILL_SILENCE_MS,
        DEFAULT_PREFILL_REPEAT_MS,
        on_prefill,
    )
}

/// Execute an OpenAI-compatible `POST /v1/chat/completions` call with configurable prefill
/// silence heartbeat thresholds.
#[allow(clippy::too_many_arguments)]
pub fn post_openai_chat_with_prefill_threshold(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    messages: &[ChatMessage],
    max_tokens: Option<u32>,
    stream: bool,
    timeout_ms: u64,
    cancel: &AtomicBool,
    threshold_ms: u64,
    repeat_ms: u64,
    on_prefill: Option<&dyn Fn(PrefillHeartbeatSample)>,
) -> Result<EndpointCallResult, PoolError> {
    let prompt_bytes: usize = messages.iter().map(|m| m.content.len()).sum();
    let mut prefill_state = on_prefill.map(|cb| {
        (
            PrefillTracker::with_thresholds(prompt_bytes, messages.len(), threshold_ms, repeat_ms),
            cb,
        )
    });
    if stream {
        return send_openai_chat_stream_request(
            base_url,
            api_key,
            extra_headers,
            model,
            messages,
            max_tokens,
            timeout_ms,
            cancel,
            prefill_state.as_mut(),
        );
    }
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    scan_outbound_texts(messages.iter().map(|m| m.content.as_str()), extra_headers)?;

    let mut body_obj = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if let Some(mt) = max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }

    let (parsed_body, latency_ms) = send_openai_json_request_with_prefill(
        base_url,
        api_key,
        extra_headers,
        &body_obj,
        timeout_ms,
        cancel,
        prefill_state.as_mut(),
    )?;

    let choice = parsed_body["choices"]
        .get(0)
        .ok_or_else(|| PoolError::InvalidResponse("missing choices[0]".into()))?;
    let text = choice["message"]["content"]
        .as_str()
        .ok_or_else(|| PoolError::InvalidResponse("missing choices[0].message.content".into()))?
        .to_string();
    let finish_reason = choice["finish_reason"]
        .as_str()
        .unwrap_or("stop")
        .to_string();
    let response_id = parsed_body["id"].as_str().unwrap_or("").to_string();
    let resp_model = parsed_body["model"].as_str().unwrap_or(model).to_string();
    let usage = extract_usage(parsed_body.get("usage"));

    Ok(EndpointCallResult {
        response_id,
        model: resp_model,
        text,
        finish_reason,
        usage,
        latency_ms,
    })
}
