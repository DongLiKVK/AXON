//! HTTP/TLS connection setup (with pre-write handshake retry) and SSE streaming support.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_provider::{ChatMessage, UsageReport};
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, StreamOwned};
use serde_json::{Value, json};

use super::{
    EndpointCallResult, MAX_RESPONSE_BYTES, PoolError, build_tls_config, check_deadline,
    extract_usage, parse_endpoint_url, parse_status_code, read_chunked, read_exact_with_deadline,
    read_line_bounded, read_line_bounded_with_prefill, read_to_eof_bounded, scan_outbound_texts,
};

use crate::http_connect_policy::{
    ProxyRoute, connect_any_addr_with_policy, connect_to_proxy, current_connect_policy,
    open_proxy_connect_tunnel, resolve_proxy_route,
};
const HANDSHAKE_BACKOFF_MS: [u64; 2] = [300, 800];
const MIN_RETRY_REMAINING: Duration = Duration::from_secs(2);

#[cfg(test)]
pub(super) fn connect_any_addr(
    addrs: &[SocketAddr],
    host_label: &str,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<TcpStream, PoolError> {
    let policy = current_connect_policy();
    connect_any_addr_with_policy(addrs, host_label, &policy, deadline, cancel)
}

#[cfg(test)]
pub(super) fn open_connected_transport(
    addrs: &[SocketAddr],
    host_label: &str,
    tls: bool,
    host_unbracketed: &str,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Transport, PoolError> {
    let port = addrs
        .first()
        .map(SocketAddr::port)
        .unwrap_or(if tls { 443 } else { 80 });
    open_connected_transport_with_route(
        addrs,
        port,
        host_label,
        tls,
        host_unbracketed,
        &ProxyRoute::Direct,
        deadline,
        cancel,
    )
}

pub(super) enum Transport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Transport {
    pub(super) fn set_read_timeout(&self, dur: Option<Duration>) {
        match self {
            Self::Plain(s) => {
                let _ = s.set_read_timeout(dur);
            }
            Self::Tls(s) => {
                let _ = s.sock.set_read_timeout(dur);
            }
        }
    }
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

pub(super) fn write_http_request(
    transport: &mut Transport,
    req: &str,
    body: &[u8],
) -> Result<(), PoolError> {
    transport
        .write_all(req.as_bytes())
        .and_then(|()| {
            if body.is_empty() {
                Ok(())
            } else {
                transport.write_all(body)
            }
        })
        .and_then(|()| transport.flush())
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("request write failed: {e}"),
        })?;
    transport.set_read_timeout(Some(Duration::from_millis(50)));
    Ok(())
}

fn is_transient_prewrite_pool_error(err: &PoolError) -> bool {
    match err {
        PoolError::Timeout => true,
        PoolError::Http {
            status: None,
            message,
        }
        | PoolError::Tls(message) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("unexpected eof")
                || lower.contains("unexpectedeof")
                || lower.contains("connection reset")
                || lower.contains("connection aborted")
                || lower.contains("broken pipe")
                || lower.contains("timed out")
                || lower.contains("peer closed")
                || lower.contains("os error 10054")
                || lower.contains("os error 10053")
                || lower.contains("os error 10060")
        }
        _ => false,
    }
}

fn complete_tls_handshake(
    tcp: &mut TcpStream,
    host_unbracketed: &str,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<ClientConnection, PoolError> {
    let server_name = ServerName::try_from(host_unbracketed.to_string())
        .map_err(|_| PoolError::Tls("invalid TLS server name".into()))?;
    let mut conn = ClientConnection::new(build_tls_config()?, server_name)
        .map_err(|e| PoolError::Tls(format!("TLS init failed: {e}")))?;

    let _ = tcp.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = tcp.set_write_timeout(Some(Duration::from_millis(500)));

    while conn.is_handshaking() {
        check_deadline(deadline, cancel)?;
        match conn.complete_io(tcp) {
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                let kind = e.kind();
                let msg = format!("TLS handshake failed ({kind:?}): {e}");
                return Err(PoolError::Tls(msg));
            }
        }
    }

    let rem = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1));
    let _ = tcp.set_read_timeout(Some(rem));
    let _ = tcp.set_write_timeout(Some(rem));
    Ok(conn)
}

pub(super) fn request_target_for_route(
    tls: bool,
    host_header: &str,
    path: &str,
    route: &ProxyRoute,
) -> String {
    if !tls && matches!(route, ProxyRoute::Proxy(_)) {
        format!("http://{host_header}{path}")
    } else {
        path.to_string()
    }
}

pub(super) fn resolve_target_proxy_route(
    tls: bool,
    host_unbracketed: &str,
    port: u16,
) -> Result<ProxyRoute, PoolError> {
    let policy = current_connect_policy();
    resolve_proxy_route(tls, host_unbracketed, port, &policy).map_err(PoolError::InvalidConfig)
}

fn connect_transport_once(
    addrs: &[SocketAddr],
    port: u16,
    host_label: &str,
    tls: bool,
    host_unbracketed: &str,
    route: &ProxyRoute,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Transport, PoolError> {
    let policy = current_connect_policy();
    let mut tcp = match route {
        ProxyRoute::Direct => {
            connect_any_addr_with_policy(addrs, host_label, &policy, deadline, cancel)?
        }
        ProxyRoute::Proxy(proxy) if tls => {
            open_proxy_connect_tunnel(proxy, host_unbracketed, port, &policy, deadline, cancel)?
        }
        ProxyRoute::Proxy(proxy) => connect_to_proxy(proxy, &policy, deadline, cancel)?,
    };
    let _ = tcp.set_nodelay(true);
    let rem = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1));
    let _ = tcp.set_read_timeout(Some(rem));
    let _ = tcp.set_write_timeout(Some(rem));
    if tls {
        let conn = complete_tls_handshake(&mut tcp, host_unbracketed, deadline, cancel)?;
        Ok(Transport::Tls(Box::new(StreamOwned::new(conn, tcp))))
    } else {
        Ok(Transport::Plain(tcp))
    }
}

/// Connect TCP (directly or through configured proxy) and complete any TLS handshake before a
/// single HTTP request byte is written.
///
/// Retries up to 2 extra times (3 attempts total) with 300ms / 800ms backoff ONLY on transient
/// pre-write errors while `!cancel` and remaining deadline > 2s. Never called after request write.
#[allow(clippy::too_many_arguments)]
pub(super) fn open_connected_transport_with_route(
    addrs: &[SocketAddr],
    port: u16,
    host_label: &str,
    tls: bool,
    host_unbracketed: &str,
    route: &ProxyRoute,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Transport, PoolError> {
    let mut attempt = 0usize;
    loop {
        check_deadline(deadline, cancel)?;
        let res = connect_transport_once(
            addrs,
            port,
            host_label,
            tls,
            host_unbracketed,
            route,
            deadline,
            cancel,
        );

        match res {
            Ok(transport) => return Ok(transport),
            Err(err) => {
                let can_retry = attempt < HANDSHAKE_BACKOFF_MS.len()
                    && !cancel.load(Ordering::Acquire)
                    && deadline.saturating_duration_since(Instant::now()) > MIN_RETRY_REMAINING
                    && is_transient_prewrite_pool_error(&err);
                if !can_retry {
                    return Err(err);
                }
                let delay = Duration::from_millis(HANDSHAKE_BACKOFF_MS[attempt]);
                let sleep_end = Instant::now() + delay;
                while Instant::now() < sleep_end {
                    check_deadline(deadline, cancel)?;
                    let step = sleep_end
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(50));
                    if !step.is_zero() {
                        thread::sleep(step);
                    }
                }
                attempt += 1;
            }
        }
    }
}

struct SseAccumulator {
    fallback_model: String,
    response_id: String,
    model: String,
    text: String,
    finish_reason: Option<String>,
    usage: UsageReport,
    parsed_events: usize,
    done: bool,
}

impl SseAccumulator {
    fn new(fallback_model: &str) -> Self {
        Self {
            fallback_model: fallback_model.to_string(),
            response_id: String::new(),
            model: fallback_model.to_string(),
            text: String::new(),
            finish_reason: None,
            usage: UsageReport::unknown("sse_usage_omitted"),
            parsed_events: 0,
            done: false,
        }
    }

    fn process_line(&mut self, raw_line: &str) -> Result<bool, PoolError> {
        let line = raw_line.trim_end_matches(&['\r', '\n'][..]);
        if line.is_empty() || line.starts_with(':') {
            return Ok(false);
        }
        let Some(rest) = line.strip_prefix("data:") else {
            return Ok(false);
        };
        let payload = rest.trim();
        if payload.is_empty() {
            return Ok(false);
        }
        if payload == "[DONE]" {
            self.done = true;
            return Ok(true);
        }
        let val: Value = serde_json::from_str(payload)
            .map_err(|e| PoolError::InvalidResponse(format!("invalid SSE JSON chunk: {e}")))?;
        if !val["error"].is_null() {
            let msg = val["error"]["message"]
                .as_str()
                .unwrap_or("provider returned SSE error object");
            return Err(PoolError::Http {
                status: None,
                message: msg.chars().take(240).collect(),
            });
        }
        self.parsed_events += 1;
        if let Some(id) = val["id"].as_str()
            && !id.is_empty()
        {
            self.response_id = id.to_string();
        }
        if let Some(m) = val["model"].as_str()
            && !m.is_empty()
        {
            self.model = m.to_string();
        }
        if !val["usage"].is_null() {
            self.usage = extract_usage(Some(&val["usage"]));
        }
        if let Some(choice) = val["choices"].get(0) {
            if let Some(content) = choice["delta"]["content"].as_str()
                && !content.is_empty()
            {
                self.text.push_str(content);
            }
            if let Some(fr) = choice["finish_reason"].as_str()
                && !fr.is_empty()
            {
                self.finish_reason = Some(fr.to_string());
            }
        }
        Ok(false)
    }

    fn into_result(self, latency_ms: u64) -> Result<EndpointCallResult, PoolError> {
        if self.parsed_events == 0 && !self.done {
            return Err(PoolError::InvalidResponse(
                "SSE stream ended without any data events".into(),
            ));
        }
        if !self.done && self.finish_reason.is_none() {
            return Err(PoolError::InvalidResponse(
                "SSE stream truncated before [DONE] or finish_reason".into(),
            ));
        }
        let model = if self.model.is_empty() {
            self.fallback_model
        } else {
            self.model
        };
        Ok(EndpointCallResult {
            response_id: self.response_id,
            model,
            text: self.text,
            finish_reason: self.finish_reason.unwrap_or_else(|| "stop".to_string()),
            usage: self.usage,
            latency_ms,
        })
    }
}

fn drain_sse_buffer(
    buf: &mut Vec<u8>,
    acc: &mut SseAccumulator,
    flush_tail: bool,
) -> Result<bool, PoolError> {
    while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
        let line_bytes: Vec<u8> = buf.drain(..=pos).collect();
        let line = String::from_utf8_lossy(&line_bytes);
        if acc.process_line(&line)? {
            return Ok(true);
        }
    }
    if flush_tail && !buf.is_empty() {
        let line_bytes = std::mem::take(buf);
        let line = String::from_utf8_lossy(&line_bytes);
        if acc.process_line(&line)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn read_sse_chunked<R: BufRead>(
    reader: &mut R,
    acc: &mut SseAccumulator,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(), PoolError> {
    let mut pending = Vec::new();
    let mut total_bytes = 0usize;
    loop {
        let header = match read_line_bounded(reader, deadline, cancel) {
            Ok(h) => h,
            Err(PoolError::Http { message, .. })
                if (acc.done || acc.finish_reason.is_some())
                    && message.to_ascii_lowercase().contains("unexpected") =>
            {
                break;
            }
            Err(e) => return Err(e),
        };
        if header.is_empty() {
            break;
        }
        let size_str = header.trim().split(';').next().unwrap_or("");
        if size_str.is_empty() {
            continue;
        }
        let chunk_len = usize::from_str_radix(size_str, 16)
            .map_err(|_| PoolError::InvalidResponse(format!("invalid chunk size {size_str:?}")))?;
        if chunk_len == 0 {
            let _ = read_line_bounded(reader, deadline, cancel);
            break;
        }
        total_bytes = total_bytes.saturating_add(chunk_len);
        if total_bytes > MAX_RESPONSE_BYTES {
            return Err(PoolError::InvalidResponse(
                "chunked SSE response exceeds 8 MiB limit".into(),
            ));
        }
        let chunk = match read_exact_with_deadline(reader, chunk_len, deadline, cancel) {
            Ok(c) => c,
            Err(PoolError::Http { message, .. })
                if (acc.done || acc.finish_reason.is_some())
                    && message.to_ascii_lowercase().contains("unexpected") =>
            {
                break;
            }
            Err(e) => return Err(e),
        };
        pending.extend_from_slice(&chunk);
        if drain_sse_buffer(&mut pending, acc, false)? {
            return Ok(());
        }
        let _ = read_exact_with_deadline(reader, 2, deadline, cancel)?;
    }
    let _ = drain_sse_buffer(&mut pending, acc, true)?;
    Ok(())
}

fn read_sse_plain<R: BufRead>(
    reader: &mut R,
    acc: &mut SseAccumulator,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(), PoolError> {
    let mut total_bytes = 0usize;
    loop {
        let line = match read_line_bounded(reader, deadline, cancel) {
            Ok(l) => l,
            Err(PoolError::Http { message, .. })
                if (acc.done || acc.finish_reason.is_some())
                    && message.to_ascii_lowercase().contains("unexpected") =>
            {
                break;
            }
            Err(e) => return Err(e),
        };
        if line.is_empty() {
            break;
        }
        total_bytes = total_bytes.saturating_add(line.len());
        if total_bytes > MAX_RESPONSE_BYTES {
            return Err(PoolError::InvalidResponse(
                "SSE response exceeds 8 MiB limit".into(),
            ));
        }
        if acc.process_line(&line)? {
            break;
        }
    }
    Ok(())
}

fn build_sse_http_request(
    path: &str,
    host_header: &str,
    body_len: usize,
    extra_headers: &BTreeMap<String, String>,
    api_key: Option<&str>,
) -> String {
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_header}\r\nContent-Type: application/json\r\nAccept: text/event-stream, application/json\r\nConnection: close\r\nContent-Length: {body_len}\r\n"
    );
    for (k, v) in extra_headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "content-type" | "content-length" | "connection" | "authorization" | "accept"
        ) {
            continue;
        }
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(key) = api_key {
        req.push_str(&format!("Authorization: Bearer {key}\r\n"));
    }
    req.push_str("\r\n");
    req
}

pub(super) fn read_json_response_headers<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(Option<usize>, bool, Option<u64>, bool), PoolError> {
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    let mut retry_after_ms: Option<u64> = None;
    let mut server_wants_close = false;
    loop {
        let line = read_line_bounded(reader, deadline, cancel)?;
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            if key == "content-length" {
                content_length = val.parse::<usize>().ok();
            } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
                is_chunked = true;
            } else if key == "retry-after" {
                retry_after_ms = crate::retry_after::parse_retry_after_ms(
                    val,
                    crate::retry_after::wall_now_ms(),
                );
            } else if key == "connection" && val.to_ascii_lowercase().contains("close") {
                server_wants_close = true;
            }
        }
    }
    Ok((
        content_length,
        is_chunked,
        retry_after_ms,
        server_wants_close,
    ))
}

fn read_sse_response_headers<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<(Option<usize>, bool, String, Option<u64>), PoolError> {
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    let mut content_type = String::new();
    let mut retry_after_ms: Option<u64> = None;
    loop {
        let line = read_line_bounded(reader, deadline, cancel)?;
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            if key == "content-length" {
                content_length = val.parse::<usize>().ok();
            } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
                is_chunked = true;
            } else if key == "content-type" {
                content_type = val.to_ascii_lowercase();
            } else if key == "retry-after" {
                retry_after_ms = crate::retry_after::parse_retry_after_ms(
                    val,
                    crate::retry_after::wall_now_ms(),
                );
            }
        }
    }
    Ok((content_length, is_chunked, content_type, retry_after_ms))
}

fn parse_non_stream_json_response(
    status: u16,
    raw_body: &[u8],
    model: &str,
    latency_ms: u64,
    retry_after_ms: Option<u64>,
) -> Result<EndpointCallResult, PoolError> {
    if !(200..300).contains(&status) {
        let excerpt = String::from_utf8_lossy(&raw_body[..raw_body.len().min(240)]).to_string();
        return Err(PoolError::Http {
            status: Some(status),
            message: crate::retry_after::format_http_error_with_retry_after(
                &excerpt,
                retry_after_ms,
            ),
        });
    }
    let parsed_body: Value = serde_json::from_slice(raw_body)
        .map_err(|e| PoolError::InvalidResponse(format!("invalid JSON body: {e}")))?;
    if !parsed_body["error"].is_null() {
        return Err(PoolError::Http {
            status: Some(status),
            message: "provider returned error object".into(),
        });
    }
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
    Ok(EndpointCallResult {
        response_id: parsed_body["id"].as_str().unwrap_or("").to_string(),
        model: parsed_body["model"].as_str().unwrap_or(model).to_string(),
        text,
        finish_reason,
        usage: extract_usage(parsed_body.get("usage")),
        latency_ms,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn send_openai_chat_stream_request(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    messages: &[ChatMessage],
    max_tokens: Option<u32>,
    timeout_ms: u64,
    cancel: &AtomicBool,
    prefill: Option<&mut (
        crate::prefill_heartbeat::PrefillTracker,
        &dyn Fn(crate::prefill_heartbeat::PrefillHeartbeatSample),
    )>,
) -> Result<EndpointCallResult, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    scan_outbound_texts(messages.iter().map(|m| m.content.as_str()), extra_headers)?;

    let mut body_obj = json!({
        "model": model,
        "messages": messages,
        "stream": true,
        "stream_options": { "include_usage": true },
    });
    if let Some(mt) = max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }

    let parsed = parse_endpoint_url(base_url).map_err(PoolError::InvalidConfig)?;
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_millis(timeout_ms.max(50));
    let body_bytes = serde_json::to_vec(&body_obj)?;
    let host_unbracketed = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let route = resolve_target_proxy_route(parsed.tls, &host_unbracketed, parsed.port)?;
    let addrs: Vec<SocketAddr> = match route {
        ProxyRoute::Direct => (host_unbracketed.as_str(), parsed.port)
            .to_socket_addrs()
            .map_err(|e| PoolError::Http {
                status: None,
                message: format!("resolve {}: {}", parsed.host_header(), e),
            })?
            .collect(),
        ProxyRoute::Proxy(_) => Vec::new(),
    };
    let mut transport = open_connected_transport_with_route(
        &addrs,
        parsed.port,
        &parsed.host_header(),
        parsed.tls,
        &host_unbracketed,
        &route,
        deadline,
        cancel,
    )?;

    let req_target = request_target_for_route(
        parsed.tls,
        &parsed.host_header(),
        &parsed.chat_completions_path(),
        &route,
    );
    let req = build_sse_http_request(
        &req_target,
        &parsed.host_header(),
        body_bytes.len(),
        extra_headers,
        api_key,
    );
    write_http_request(&mut transport, &req, &body_bytes)?;

    let mut reader = BufReader::new(transport);
    let status_line = read_line_bounded_with_prefill(&mut reader, deadline, cancel, prefill)?;
    let status = parse_status_code(&status_line)?;
    let (content_length, is_chunked, content_type, retry_after_ms) =
        read_sse_response_headers(&mut reader, deadline, cancel)?;

    if (200..300).contains(&status) && content_type.contains("text/event-stream") {
        let mut acc = SseAccumulator::new(model);
        if is_chunked {
            read_sse_chunked(&mut reader, &mut acc, deadline, cancel)?;
        } else {
            read_sse_plain(&mut reader, &mut acc, deadline, cancel)?;
        }
        return acc.into_result(t0.elapsed().as_millis() as u64);
    }

    let raw_body = if is_chunked {
        read_chunked(&mut reader, deadline, cancel)?
    } else if let Some(len) = content_length {
        if len > MAX_RESPONSE_BYTES {
            return Err(PoolError::InvalidResponse(
                "response exceeds 8 MiB limit".into(),
            ));
        }
        read_exact_with_deadline(&mut reader, len, deadline, cancel)?
    } else {
        read_to_eof_bounded(&mut reader, deadline, cancel)?
    };
    parse_non_stream_json_response(
        status,
        &raw_body,
        model,
        t0.elapsed().as_millis() as u64,
        retry_after_ms,
    )
}
