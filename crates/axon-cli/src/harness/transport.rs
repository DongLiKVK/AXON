//! Private Axon loopback RPC. No arbitrary URL, redirects or replay of a failed dispatch.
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
pub(super) fn complete(port: u16, model: &str, prompt: &str) -> Result<Value, String> {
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
    let body = serde_json::to_vec(&json!({
        "model":model, "stream":false,
        "messages":[{"role":"user","content":prompt}]
    }))
    .map_err(|_| "invalid model request")?;
    let data = post(port, "/v1/chat/completions", None, &body)?;
    completion_text(&data)
}

fn completion_text(data: &Value) -> Result<Value, String> {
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
    let usage = &data["usage"];
    Ok(json!({"output":text, "usage":{
        "promptTokens":usage["prompt_tokens"].as_u64(),
        "completionTokens":usage["completion_tokens"].as_u64(),
        "totalTokens":usage["total_tokens"].as_u64(),
        "costKnown":false
    }}))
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
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = TcpStream::connect_timeout(&addr, IO_TIMEOUT)
        .map_err(|e| format!("connect 127.0.0.1:{port}: {e}"))?;
    stream
        .set_write_timeout(Some(IO_TIMEOUT))
        .map_err(|e| format!("set write timeout: {e}"))?;

    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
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

    let response = Response {
        stream,
        deadline: Instant::now() + IO_TIMEOUT,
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
