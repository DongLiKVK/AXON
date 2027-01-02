//! Loopback RPC and pinned direct model transport without redirects or retries.
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uuid::Uuid;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn call(port: u16, name: &str, args: Value) -> Result<Value, String> {
    let auth = match std::env::var("AXON_MCP_TOKEN") {
        Ok(tok) if !tok.is_empty() => {
            if tok.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return Err("AXON_MCP_TOKEN contains control characters".into());
            }
            Some(format!("Authorization: Bearer {tok}\r\n"))
        }
        Ok(_) | Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err("AXON_MCP_TOKEN is not valid UTF-8".into()),
    };

    let id = Uuid::new_v4().to_string();
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": name, "arguments": args }
    }))
    .map_err(|e| format!("serialize request: {e}"))?;

    let resp = post(port, "/mcp", auth, &body)?;
    if resp["jsonrpc"] != "2.0" || resp.get("id").and_then(Value::as_str) != Some(id.as_str()) {
        return Err("response id mismatch".into());
    }
    if resp.get("error").is_some_and(|e| !e.is_null()) {
        return Err("JSON-RPC error response".into());
    }
    let result = resp
        .get("result")
        .ok_or_else(|| "missing result".to_string())?;
    if result.get("isError").and_then(Value::as_bool) == Some(true) {
        return Err("tool returned isError".into());
    }
    let text = result["content"][0]
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing result.content[0].text".to_string())?;
    let data: Value = serde_json::from_str(text).map_err(|_| "invalid pool receipt")?;
    if data["ok"] != true {
        return Err("pool rejected request or returned an invalid receipt".into());
    }
    Ok(data)
}

// The native pool speaks the local model protocol directly. It never receives
// the bridge token, and never retries through the legacy service.
#[allow(dead_code)]
pub(super) fn complete(port: u16, model: &str, prompt: &str) -> Result<Value, String> {
    complete_with_options(port, model, prompt, None, None)
}

pub(super) fn complete_with_options(
    port: u16,
    model: &str,
    prompt: &str,
    max_tokens: Option<u64>,
    idempotency_key: Option<&str>,
) -> Result<Value, String> {
    let l0 = axon_security::l0_redact::scan_outbound_text(
        prompt,
        axon_security::l0_redact::OutboundSecretPolicy::Block,
    );
    if !l0.is_clean() {
        return Err(format!(
            "outbound prompt blocked by L0 secret guard ({} hit(s): {})",
            l0.hits,
            l0.categories_csv()
        ));
    }
    let mut payload = json!({
        "model":model, "stream":false,
        "messages":[{"role":"user","content":prompt}]
    });
    if let Some(cap) = max_tokens.filter(|n| *n > 0) {
        payload["max_tokens"] = json!(cap);
    }
    let body = serde_json::to_vec(&payload).map_err(|_| "invalid model request")?;
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let data = match super::planner_fault::execute_checked_http_post(
        addr,
        "/v1/chat/completions",
        None,
        idempotency_key,
        &body,
        IO_TIMEOUT,
        60_000,
        || {},
    ) {
        Ok(data) => data,
        Err(diag) => {
            let usage = if diag.usage_state == super::planner_fault::UsageState::ZeroConfirmed {
                json!({
                    "promptTokens": 0,
                    "completionTokens": 0,
                    "totalTokens": 0,
                    "usageKnown": true,
                    "costKnown": false
                })
            } else {
                json!({ "usageKnown": false, "costKnown": false })
            };
            return Ok(json!({
                "status": "failed",
                "error": diag.summary,
                "fault": diag,
                "usage": usage,
            }));
        }
    };
    let usage = completion_usage(&data);
    let mut result = if data.get("model").is_some_and(|m| m.as_str() != Some(model)) {
        json!({"status":"failed","modelMismatch":true,"error":"native response model mismatch"})
    } else {
        match completion_text(&data) {
            Ok(ok) => ok,
            Err(reason) => {
                let sample = super::phase_budget::usage_sample_from_value(&usage);
                let (_, is_complete) = super::phase_budget::evaluate_usage_sample(&sample);
                let usage_state = if is_complete {
                    super::planner_fault::UsageState::Known
                } else {
                    super::planner_fault::UsageState::Unknown
                };
                let diag = super::planner_fault::classify_invalid_response(&reason, usage_state);
                json!({"status":"failed","error":reason,"fault":diag})
            }
        }
    };
    result["usage"] = usage;
    Ok(result)
}

pub(super) fn completion_text(data: &Value) -> Result<Value, String> {
    let choice = &data["choices"][0];
    let message = &choice["message"];
    if !data["error"].is_null()
        || choice["finish_reason"] != "stop"
        || (!message["role"].is_null() && message["role"] != "assistant")
        || (!message["tool_calls"].is_null()
            && !message["tool_calls"].as_array().is_some_and(Vec::is_empty))
        || !message["function_call"].is_null()
        || !message["refusal"].is_null()
    {
        return Err("Local model did not return a complete text response.".into());
    }
    let text = choice["message"]["content"]
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 65536)
        .ok_or("Expected 1 to 65536 bytes of model output.")?;
    Ok(json!({"output":text, "usage": completion_usage(data)}))
}

fn completion_usage(data: &Value) -> Value {
    let usage = &data["usage"];
    let prompt = usage["prompt_tokens"].as_u64();
    let cached = usage["prompt_tokens_details"]["cached_tokens"]
        .as_u64()
        .or_else(|| usage["promptTokensDetails"]["cachedTokens"].as_u64())
        .or_else(|| usage["cached_tokens"].as_u64())
        .or_else(|| usage["cachedPromptTokens"].as_u64())
        .or_else(|| usage["cachedTokens"].as_u64());
    let completion = usage["completion_tokens"].as_u64();
    let total = usage["total_tokens"].as_u64();
    let explicit_known = usage["usageKnown"]
        .as_bool()
        .or_else(|| usage["usage_known"].as_bool());
    let explicit_complete = usage["usageComplete"]
        .as_bool()
        .or_else(|| usage["usage_complete"].as_bool());
    let has_counts = total.is_some() || (prompt.is_some() && completion.is_some());
    let known = if explicit_known == Some(false) || explicit_complete == Some(false) {
        false
    } else {
        explicit_known.or(explicit_complete).unwrap_or(has_counts)
    };
    let mut out = json!({
        "promptTokens": prompt,
        "cachedPromptTokens": cached,
        "completionTokens": completion,
        "totalTokens": total,
        "usageKnown": known,
        "costKnown": false
    });
    if let Some(complete) = explicit_complete {
        out["usageComplete"] = json!(complete);
    }
    out
}

// A per-read socket timeout alone lets a slow trickle pin a slot indefinitely.
struct Response {
    stream: TcpStream,
    deadline: Instant,
}

impl Read for Response {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        self.stream.set_read_timeout(Some(remaining))?;
        self.stream.read(buf)
    }
}

fn post(port: u16, path: &str, auth: Option<String>, body: &[u8]) -> Result<Value, String> {
    post_bounded(port, path, auth, body, None)
}

pub(super) fn post_bounded(
    port: u16,
    path: &str,
    auth: Option<String>,
    body: &[u8],
    bound: Option<Duration>,
) -> Result<Value, String> {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    exchange(addr, path, auth, body, bound, || {})
}

// Only trusted host inventory can construct a direct route. Do not pass the pool
// token or read proxy settings. No redirects, DNS, failover or automatic retries.
pub(super) fn local_model(
    addr: SocketAddr,
    path: &str,
    body: &[u8],
    timeout: Duration,
    on_sent: impl FnOnce(),
) -> Result<Value, String> {
    if !matches!(
        (path, body.is_empty()),
        ("/api/tags" | "/api/ps", true) | ("/api/chat", false)
    ) {
        return Err("invalid direct request".into());
    }
    exchange(addr, path, None, body, Some(timeout), on_sent)
        .map_err(|_| "LAN request unavailable or invalid".into())
}

fn exchange(
    addr: SocketAddr,
    path: &str,
    auth: Option<String>,
    body: &[u8],
    bound: Option<Duration>,
    on_sent: impl FnOnce(),
) -> Result<Value, String> {
    let timeout = bound.unwrap_or(IO_TIMEOUT);
    let deadline = Instant::now() + timeout;
    let mut stream =
        TcpStream::connect_timeout(&addr, timeout).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_write_timeout(Some(bound.map_or(IO_TIMEOUT, |_| {
            deadline.saturating_duration_since(Instant::now())
        })))
        .map_err(|e| format!("set write timeout: {e}"))?;

    if stream.peer_addr().ok() != Some(addr) {
        return Err("transport peer mismatch".into());
    }
    let method = if body.is_empty() { "GET" } else { "POST" };
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(header) = auth {
        req.push_str(&header);
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .and_then(|()| stream.write_all(body))
        .map_err(|e| format!("write request: {e}"))?;

    // The OS accepted the full request on the checked peer. It may still
    // disconnect without a trustworthy response or consumption receipt.
    on_sent();
    let response = Response {
        stream,
        deadline: bound.map_or_else(|| Instant::now() + IO_TIMEOUT, |_| deadline),
    };
    let mut reader = BufReader::new(response).take(MAX_HEADER_BYTES as u64);
    let mut status_line = String::new();
    let mut header_bytes = reader
        .read_line(&mut status_line)
        .map_err(|e| format!("read status: {e}"))?;
    if header_bytes == 0
        || (!status_line.starts_with("HTTP/1.1 200 ") && !status_line.starts_with("HTTP/1.0 200 "))
    {
        return Err("unexpected HTTP status".into());
    }

    let mut content_length = None;
    let mut chunked = false;
    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .map_err(|e| format!("read header: {e}"))?;
        header_bytes += n;
        if n == 0 || header_bytes > MAX_HEADER_BYTES {
            return Err("invalid or oversized response headers".into());
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
        let Some((k, v)) = line.split_once(':') else {
            return Err("invalid header".into());
        };
        if k.trim().eq_ignore_ascii_case("transfer-encoding") {
            if chunked || !v.trim().eq_ignore_ascii_case("chunked") {
                return Err("unsupported encoding".into());
            }
            chunked = true;
        } else if k.trim().eq_ignore_ascii_case("content-length") {
            let len: usize = v
                .trim()
                .parse()
                .map_err(|_| "invalid Content-Length".to_string())?;
            if content_length.replace(len).is_some() {
                return Err("duplicate Content-Length".into());
            }
        }
    }

    let mut reader = reader.into_inner();
    let resp_body = match (chunked, content_length) {
        (true, None) => read_chunks(&mut reader)?,
        (false, Some(len)) if len <= MAX_BODY_BYTES => {
            let mut body = vec![0u8; len];
            reader
                .read_exact(&mut body)
                .map_err(|_| "truncated pool response")?;
            body
        }
        _ => return Err("unsupported response framing or body exceeds 4 MiB".into()),
    };

    let resp: Value = serde_json::from_slice(&resp_body).map_err(|_| "invalid pool response")?;
    Ok(resp)
}

fn read_chunks(mut reader: impl BufRead) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    for _ in 0..4096 {
        let mut header = String::new();
        reader
            .by_ref()
            .take(128)
            .read_line(&mut header)
            .map_err(|_| "invalid chunk header")?;
        let size = header
            .strip_suffix("\r\n")
            .ok_or("invalid chunk delimiter")?;
        let len = usize::from_str_radix(size.split(';').next().unwrap_or(""), 16)
            .map_err(|_| "invalid chunk length")?;
        if len > MAX_BODY_BYTES - body.len() {
            return Err("response body exceeds 4 MiB".into());
        }
        let start = body.len();
        body.resize(start + len, 0);
        let mut delimiter = [0; 2];
        reader
            .read_exact(&mut body[start..])
            .and_then(|_| reader.read_exact(&mut delimiter))
            .map_err(|_| "truncated chunk")?;
        if delimiter != *b"\r\n" {
            return Err("invalid chunk boundary".into());
        }
        if len == 0 {
            return Ok(body);
        }
    }
    Err("too many chunks".into())
}

#[cfg(test)]
mod tests {
    use super::{completion_text, read_chunks};
    use serde_json::json;

    #[test]
    fn local_model_returns_only_a_complete_text_receipt() {
        let good = json!({"choices":[{"finish_reason":"stop","message":{
            "content":"answer","role":"assistant","tool_calls":[]}}],
            "usage":{"total_tokens":21}});
        let result = completion_text(&good).unwrap();
        assert_eq!(result["usage"]["totalTokens"], 21);
        assert_eq!(result["usage"]["costKnown"], false);
        for (path, bad) in [
            ("/choices/0/finish_reason", json!("length")),
            ("/choices/0/message/role", json!("user")),
            ("/choices/0/message/content", json!("  ")),
            ("/choices/0/message/content", json!("a".repeat(65537))),
            ("/choices/0/message/tool_calls", json!([{}])),
            (
                "/choices/0/message",
                json!({"content":"x","function_call":{}}),
            ),
            (
                "/choices/0/message",
                json!({"content":"x","refusal":"denied"}),
            ),
        ] {
            let mut data = good.clone();
            *data.pointer_mut(path).unwrap() = bad;
            assert!(completion_text(&data).is_err(), "{path}");
        }
    }
    #[test]
    fn chunk_framing_is_bounded_and_requires_completion() {
        assert_eq!(
            read_chunks(&b"1\r\na\r\n2\r\nbc\r\n0\r\n\r\n"[..]).unwrap(),
            b"abc"
        );
        for bad in [
            "1\r\na\r\n",
            "2\r\na",
            "0\r\n",
            "400001\r\n",
            "1\r\naXY0\r\n\r\n",
        ] {
            assert!(read_chunks(bad.as_bytes()).is_err());
        }
    }
}
