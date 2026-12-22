//! Minimal loopback HTTP/1.1 + OpenAI-compatible SSE client built on `std::net::TcpStream`.
//!
//! Avoids external TLS/HTTP dependencies while giving exact control over timeouts,
//! mid-stream cancellation, chunked transfer decoding, duplicate SSE chunk filtering,
//! and truncated-stream detection.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::types::{
    CostVisibility, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind,
    StreamEvent, UsageReport,
};

/// Execute an OpenAI-compatible `POST /v1/chat/completions` call against an `http://` base URL.
pub fn post_chat_completions(
    base_url: &str,
    api_key: Option<&str>,
    source_kind: ProviderSourceKind,
    req: &ProviderRequest,
    cancel: &AtomicBool,
    on_event: &mut dyn FnMut(&StreamEvent),
) -> Result<ProviderResponse, ProviderError> {
    if cancel.load(Ordering::Acquire) {
        return Err(ProviderError::Cancelled);
    }

    let (host_port, base_path) = parse_http_base_url(base_url)?;
    let full_path = if base_path.is_empty() || base_path == "/" {
        "/v1/chat/completions".to_string()
    } else if base_path.ends_with("/v1") {
        format!("{base_path}/chat/completions")
    } else {
        format!("{}/v1/chat/completions", base_path.trim_end_matches('/'))
    };

    let t0 = Instant::now();
    let deadline = t0 + Duration::from_millis(req.timeout_ms.max(50));

    let mut body_obj = json!({
        "model": req.model,
        "messages": req.messages,
        "stream": req.stream,
        "max_cost_tier": req.max_cost_tier,
    });
    if let Some(mt) = req.max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }
    let body_bytes =
        serde_json::to_vec(&body_obj).map_err(|e| ProviderError::ProtocolError(e.to_string()))?;

    let mut stream = TcpStream::connect(&host_port)
        .map_err(|e| ProviderError::Network(format!("connect {host_port}: {e}")))?;
    let _ = stream.set_nodelay(true);
    let poll_slice = Duration::from_millis(40);
    let _ = stream.set_read_timeout(Some(poll_slice));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(req.timeout_ms.max(50))));

    let mut http_req = format!(
        "POST {full_path} HTTP/1.1\r\n\
         Host: {host_port}\r\n\
         Content-Type: application/json\r\n\
         Accept: {}\r\n\
         Connection: close\r\n\
         Content-Length: {}\r\n",
        if req.stream {
            "text/event-stream, application/json"
        } else {
            "application/json"
        },
        body_bytes.len()
    );
    if let Some(key) = api_key {
        // Never log or include key in errors.
        http_req.push_str(&format!("Authorization: Bearer {key}\r\n"));
    }
    if let Some(idem) = &req.idempotency_key {
        http_req.push_str(&format!("X-Idempotency-Key: {idem}\r\n"));
    }
    http_req.push_str("\r\n");

    let mut wire = http_req.into_bytes();
    wire.extend_from_slice(&body_bytes);
    stream
        .write_all(&wire)
        .and_then(|_| stream.flush())
        .map_err(|e| ProviderError::Network(format!("write failed: {e}")))?;

    let mut reader = BufReader::new(stream);
    let status_line = read_line_with_cancel(&mut reader, deadline, cancel)?;
    let status = parse_status_code(&status_line)?;

    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    let mut content_type = String::new();
    loop {
        let line = read_line_with_cancel(&mut reader, deadline, cancel)?;
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-length" => content_length = val.parse::<usize>().ok(),
                "transfer-encoding" if val.to_ascii_lowercase().contains("chunked") => {
                    is_chunked = true;
                }
                "content-type" => content_type = val.to_ascii_lowercase(),
                _ => {}
            }
        }
    }

    if !(200..300).contains(&status) {
        let err_body = read_body_bytes(&mut reader, content_length, is_chunked, deadline, cancel)?;
        return Err(ProviderError::HttpStatus {
            status,
            body: String::from_utf8_lossy(&err_body).trim().to_string(),
        });
    }

    let is_sse = req.stream && content_type.contains("text/event-stream");
    if is_sse {
        parse_sse_stream(
            &mut reader,
            is_chunked,
            deadline,
            cancel,
            source_kind,
            req,
            t0,
            on_event,
        )
    } else {
        let raw = read_body_bytes(&mut reader, content_length, is_chunked, deadline, cancel)?;
        let resp = parse_json_response(&raw, source_kind, req, t0)?;
        if let Some(ev) = resp.stream_events.last() {
            on_event(ev);
        }
        Ok(resp)
    }
}

fn parse_http_base_url(url: &str) -> Result<(String, String), ProviderError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| ProviderError::ProtocolError("only http:// URLs are supported".into()))?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err(ProviderError::ProtocolError(
            "missing host in base_url".into(),
        ));
    }
    let host_port = if authority.contains(':') {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };
    Ok((host_port, path.to_string()))
}

fn parse_status_code(line: &str) -> Result<u16, ProviderError> {
    let mut parts = line.split_whitespace();
    let _http = parts
        .next()
        .ok_or_else(|| ProviderError::ProtocolError("empty HTTP status line".into()))?;
    let code_str = parts
        .next()
        .ok_or_else(|| ProviderError::ProtocolError(format!("invalid status line: {line}")))?;
    code_str
        .parse::<u16>()
        .map_err(|_| ProviderError::ProtocolError(format!("non-numeric status code: {code_str}")))
}

fn check_deadline_and_cancel(deadline: Instant, cancel: &AtomicBool) -> Result<(), ProviderError> {
    if cancel.load(Ordering::Acquire) {
        return Err(ProviderError::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(ProviderError::Timeout);
    }
    Ok(())
}

fn read_line_with_cancel<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<String, ProviderError> {
    let mut line = String::new();
    loop {
        check_deadline_and_cancel(deadline, cancel)?;
        match reader.read_line(&mut line) {
            Ok(0) => return Ok(line),
            Ok(_) => return Ok(line),
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(ProviderError::Network(format!("read line failed: {e}"))),
        }
    }
}

fn read_exact_with_cancel<R: Read>(
    reader: &mut R,
    len: usize,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, ProviderError> {
    let mut buf = vec![0u8; len];
    let mut pos = 0;
    while pos < len {
        check_deadline_and_cancel(deadline, cancel)?;
        match reader.read(&mut buf[pos..]) {
            Ok(0) => break,
            Ok(n) => pos += n,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(ProviderError::Network(format!("read failed: {e}"))),
        }
    }
    buf.truncate(pos);
    Ok(buf)
}

fn read_body_bytes<R: BufRead>(
    reader: &mut R,
    content_length: Option<usize>,
    is_chunked: bool,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, ProviderError> {
    if is_chunked {
        let mut out = Vec::new();
        loop {
            let size_line = read_line_with_cancel(reader, deadline, cancel)?;
            if size_line.is_empty() {
                break;
            }
            let hex = size_line.trim().split(';').next().unwrap_or("").trim();
            if hex.is_empty() {
                continue;
            }
            let sz = usize::from_str_radix(hex, 16)
                .map_err(|_| ProviderError::ProtocolError(format!("invalid chunk size: {hex}")))?;
            if sz == 0 {
                let _ = read_line_with_cancel(reader, deadline, cancel)?;
                break;
            }
            let chunk = read_exact_with_cancel(reader, sz, deadline, cancel)?;
            if chunk.len() != sz {
                return Err(ProviderError::ProtocolError(
                    "truncated chunked body".into(),
                ));
            }
            out.extend_from_slice(&chunk);
            let _ = read_line_with_cancel(reader, deadline, cancel)?;
        }
        return Ok(out);
    }

    if let Some(len) = content_length {
        return read_exact_with_cancel(reader, len, deadline, cancel);
    }

    let mut out = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        check_deadline_and_cancel(deadline, cancel)?;
        match reader.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&tmp[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(ProviderError::Network(format!("body read failed: {e}"))),
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn parse_sse_stream<R: BufRead>(
    reader: &mut R,
    is_chunked: bool,
    deadline: Instant,
    cancel: &AtomicBool,
    source_kind: ProviderSourceKind,
    req: &ProviderRequest,
    t0: Instant,
    on_event: &mut dyn FnMut(&StreamEvent),
) -> Result<ProviderResponse, ProviderError> {
    let mut text = String::new();
    let mut response_id = String::new();
    let mut model = req.model.clone();
    let mut finish_reason = "stop".to_string();
    let mut usage: Option<UsageReport> = None;
    let mut stream_events = Vec::new();
    let mut seen_chunks: BTreeSet<(String, u64, String)> = BTreeSet::new();
    let mut deduplicated_chunks = 0u32;
    let mut chunks_received = 0u32;
    let mut saw_done = false;
    let mut pending_data = String::new();

    // Decode chunked transfer encoding cleanly into raw bytes so multi-byte UTF-8 sequences
    // split across chunk boundaries are only decoded once a full newline-terminated line arrives.
    let mut raw_buf: Vec<u8> = Vec::new();
    let mut remaining_chunk = 0usize;
    let mut need_chunk_header = is_chunked;

    loop {
        check_deadline_and_cancel(deadline, cancel)?;
        let line = if is_chunked {
            if let Some(pos) = raw_buf.iter().position(|&b| b == b'\n') {
                let bytes: Vec<u8> = raw_buf.drain(..=pos).collect();
                String::from_utf8(bytes).map_err(|e| {
                    ProviderError::ProtocolError(format!("invalid UTF-8 in SSE line: {e}"))
                })?
            } else {
                if need_chunk_header {
                    let hdr = read_line_with_cancel(reader, deadline, cancel)?;
                    if hdr.is_empty() {
                        break;
                    }
                    let hex = hdr.trim().split(';').next().unwrap_or("").trim();
                    if hex.is_empty() {
                        continue;
                    }
                    let sz = usize::from_str_radix(hex, 16).map_err(|_| {
                        ProviderError::ProtocolError(format!("invalid SSE chunk size: {hex}"))
                    })?;
                    if sz == 0 {
                        break;
                    }
                    remaining_chunk = sz;
                    need_chunk_header = false;
                }
                let bytes = read_exact_with_cancel(reader, remaining_chunk, deadline, cancel)?;
                if bytes.is_empty() {
                    break;
                }
                remaining_chunk -= bytes.len();
                if remaining_chunk == 0 {
                    let _ = read_line_with_cancel(reader, deadline, cancel)?;
                    need_chunk_header = true;
                }
                raw_buf.extend_from_slice(&bytes);
                continue;
            }
        } else {
            match read_line_with_cancel(reader, deadline, cancel) {
                Ok(l) if l.is_empty() => break,
                Ok(l) => l,
                Err(ProviderError::Network(msg))
                    if msg.contains("10054")
                        || msg.contains("reset")
                        || msg.contains("broken pipe")
                        || msg.contains("BrokenPipe") =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
        };

        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            if !pending_data.is_empty() {
                let data = std::mem::take(&mut pending_data);
                if data == "[DONE]" {
                    saw_done = true;
                    break;
                }
                process_sse_json(
                    &data,
                    &mut response_id,
                    &mut model,
                    &mut text,
                    &mut finish_reason,
                    &mut usage,
                    &mut seen_chunks,
                    &mut deduplicated_chunks,
                    &mut chunks_received,
                    &mut stream_events,
                    on_event,
                )?;
            }
        } else if let Some(rest) = trimmed.strip_prefix("data:") {
            if !pending_data.is_empty() {
                pending_data.push('\n');
            }
            pending_data.push_str(rest.trim_start());
        }
    }

    // Flush any remaining SSE data line if not terminated by a trailing blank line.
    if !saw_done && !pending_data.is_empty() {
        let data = std::mem::take(&mut pending_data);
        if data == "[DONE]" {
            saw_done = true;
        }
    }

    if !saw_done {
        return Err(ProviderError::StreamTruncated {
            chunks_received,
            partial_text_len: text.len(),
        });
    }

    let final_usage =
        usage.unwrap_or_else(|| UsageReport::unknown("usage omitted by upstream SSE"));
    let done_ev = StreamEvent::Done {
        finish_reason: finish_reason.clone(),
    };
    on_event(&done_ev);
    stream_events.push(done_ev);

    Ok(ProviderResponse {
        request_id: req.request_id.clone(),
        response_id: if response_id.is_empty() {
            format!("resp_{}", req.request_id)
        } else {
            response_id
        },
        model,
        source_kind,
        text,
        finish_reason,
        usage: final_usage,
        latency_ms: t0.elapsed().as_millis() as u64,
        deduplicated_chunks,
        stream_events,
    })
}

#[allow(clippy::too_many_arguments)]
fn process_sse_json(
    data: &str,
    response_id: &mut String,
    model: &mut String,
    text: &mut String,
    finish_reason: &mut String,
    usage: &mut Option<UsageReport>,
    seen_chunks: &mut BTreeSet<(String, u64, String)>,
    deduplicated_chunks: &mut u32,
    chunks_received: &mut u32,
    stream_events: &mut Vec<StreamEvent>,
    on_event: &mut dyn FnMut(&StreamEvent),
) -> Result<(), ProviderError> {
    let val: Value = serde_json::from_str(data)
        .map_err(|e| ProviderError::ProtocolError(format!("invalid SSE JSON `{data}`: {e}")))?;
    if let Some(id) = val.get("id").and_then(Value::as_str)
        && response_id.is_empty()
    {
        *response_id = id.to_string();
    }
    if let Some(m) = val.get("model").and_then(Value::as_str) {
        *model = m.to_string();
    }
    if let Some(u) = parse_usage_object(val.get("usage")) {
        let ev = StreamEvent::Usage(u.clone());
        on_event(&ev);
        stream_events.push(ev);
        *usage = Some(u);
    }
    if let Some(choice) = val
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
    {
        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            *finish_reason = fr.to_string();
        }
        let idx = choice.get("index").and_then(Value::as_u64).unwrap_or(0);
        if let Some(content) = choice
            .get("delta")
            .and_then(|d| d.get("content"))
            .and_then(Value::as_str)
        {
            let chunk_id = val.get("id").and_then(Value::as_str).map(ToOwned::to_owned);
            let dedup_key = (
                chunk_id.clone().unwrap_or_default(),
                idx,
                content.to_string(),
            );
            if !chunk_id.as_deref().unwrap_or("").is_empty() && !seen_chunks.insert(dedup_key) {
                *deduplicated_chunks += 1;
                return Ok(());
            }
            chunks_received_inc(chunks_received);
            text.push_str(content);
            let ev = StreamEvent::Delta {
                chunk_id,
                text: content.to_string(),
            };
            on_event(&ev);
            stream_events.push(ev);
        }
    }
    Ok(())
}

fn chunks_received_inc(counter: &mut u32) {
    *counter = counter.saturating_add(1);
}

fn parse_json_response(
    raw: &[u8],
    source_kind: ProviderSourceKind,
    req: &ProviderRequest,
    t0: Instant,
) -> Result<ProviderResponse, ProviderError> {
    let val: Value = serde_json::from_slice(raw)
        .map_err(|e| ProviderError::ProtocolError(format!("invalid JSON response: {e}")))?;
    let response_id = val
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("resp_unknown")
        .to_string();
    let model = val
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(&req.model)
        .to_string();
    let choice = val
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .ok_or_else(|| ProviderError::ProtocolError("response missing choices[0]".into()))?;
    let text = choice
        .get("message")
        .and_then(|m| m.get("content"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let finish_reason = choice
        .get("finish_reason")
        .and_then(Value::as_str)
        .unwrap_or("stop")
        .to_string();
    let usage = parse_usage_object(val.get("usage"))
        .unwrap_or_else(|| UsageReport::unknown("usage omitted by upstream response"));

    let mut events = Vec::new();
    if usage.usage_known {
        events.push(StreamEvent::Usage(usage.clone()));
    }
    events.push(StreamEvent::Done {
        finish_reason: finish_reason.clone(),
    });

    Ok(ProviderResponse {
        request_id: req.request_id.clone(),
        response_id,
        model,
        source_kind,
        text,
        finish_reason,
        usage,
        latency_ms: t0.elapsed().as_millis() as u64,
        deduplicated_chunks: 0,
        stream_events: events,
    })
}

fn parse_usage_object(opt: Option<&Value>) -> Option<UsageReport> {
    let obj = opt?.as_object()?;
    let prompt_tokens = obj.get("prompt_tokens").and_then(Value::as_u64);
    let completion_tokens = obj.get("completion_tokens").and_then(Value::as_u64);
    let cached_tokens = obj
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| obj.get("cached_tokens").and_then(Value::as_u64));
    let total_tokens = obj.get("total_tokens").and_then(Value::as_u64).or_else(|| {
        match (prompt_tokens, completion_tokens) {
            (Some(p), Some(c)) => p.checked_add(c),
            _ => None,
        }
    });
    let usage_known =
        prompt_tokens.is_some() || completion_tokens.is_some() || total_tokens.is_some();
    let has_cost_unit = obj.contains_key("cost_unit");
    let has_cost_amount = obj.contains_key("cost_amount");
    if !usage_known && !has_cost_unit && !has_cost_amount {
        return None;
    }
    let valid_unit = obj
        .get("cost_unit")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|u| !u.is_empty());
    let valid_amount = obj.get("cost_amount").and_then(Value::as_u64);
    let cost = match (valid_unit, valid_amount) {
        (Some(unit), Some(amount)) => CostVisibility::Known {
            unit: unit.to_string(),
            amount,
        },
        (None, _) if has_cost_unit => CostVisibility::Unknown {
            reason: "upstream reported empty or invalid cost_unit".into(),
        },
        (_, None) if has_cost_amount => CostVisibility::Unknown {
            reason: "upstream reported invalid or non-integer cost_amount".into(),
        },
        _ => CostVisibility::Unknown {
            reason: "upstream reported tokens without billing cost".into(),
        },
    };
    Some(UsageReport {
        prompt_tokens,
        completion_tokens,
        cached_tokens,
        total_tokens,
        usage_known,
        cost,
    })
}
