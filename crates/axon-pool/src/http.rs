//! Synchronous HTTP/1.1 + HTTPS (`rustls` + `ring` + `webpki-root-certs`) OpenAI-compatible client.
//!
//! No `unsafe`, no `tokio`/`hyper`, no credential logging in errors.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axon_provider::{ChatMessage, CostVisibility, UsageReport};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde_json::{Value, json};

use crate::PoolError;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_HEADER_LINE_BYTES: usize = 16 * 1024;

/// Parsed `http://` or `https://` endpoint base URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedUrl {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub path: String,
}

impl ParsedUrl {
    pub fn host_header(&self) -> String {
        let default_port = if self.tls { 443 } else { 80 };
        if self.port == default_port {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn chat_completions_path(&self) -> String {
        let trimmed = self.path.trim_end_matches('/');
        if trimmed.is_empty() {
            "/v1/chat/completions".to_string()
        } else if trimmed.ends_with("/chat/completions") {
            trimmed.to_string()
        } else if trimmed.ends_with("/v1") {
            format!("{trimmed}/chat/completions")
        } else {
            format!("{trimmed}/v1/chat/completions")
        }
    }
}

/// Strict parser accepting only `http://` or `https://` without embedded userinfo, query, or fragment.
pub fn parse_endpoint_url(raw: &str) -> Result<ParsedUrl, String> {
    let url = raw.trim();
    let (tls, rest) = if let Some(s) = url.strip_prefix("https://") {
        (true, s)
    } else if let Some(s) = url.strip_prefix("http://") {
        (false, s)
    } else {
        return Err("URL must start with http:// or https://".into());
    };
    if url.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err("URL must not contain whitespace or control characters".into());
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err("URL is missing host".into());
    }
    if authority.contains('@') {
        return Err("URL must not contain embedded userinfo credentials".into());
    }
    if authority.contains('?') || authority.contains('#') || path.contains('#') {
        return Err("URL must not contain fragments or authority query strings".into());
    }
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = if authority.starts_with('[') {
        let Some(end) = authority.find(']') else {
            return Err("unterminated IPv6 host literal".into());
        };
        let host = &authority[..=end];
        let after = &authority[end + 1..];
        let port = if after.is_empty() {
            default_port
        } else if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>().map_err(|_| "invalid port".to_string())?
        } else {
            return Err("invalid characters after IPv6 literal".into());
        };
        (host.to_string(), port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        if h.contains(':') {
            return Err("IPv6 literals must be bracketed".into());
        }
        let port = p.parse::<u16>().map_err(|_| "invalid port".to_string())?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };
    if host.is_empty() || host == "[]" {
        return Err("URL host must not be empty".into());
    }
    if port == 0 {
        return Err("URL port must be non-zero".into());
    }
    Ok(ParsedUrl {
        tls,
        host,
        port,
        path: path.to_string(),
    })
}

/// Build a shared `rustls::ClientConfig` backed by `ring` and `webpki-root-certs`.
pub fn build_tls_config() -> Result<Arc<ClientConfig>, PoolError> {
    static TLS_CONFIG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    let cached = TLS_CONFIG.get_or_init(|| {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Arc::new(cfg))
    });
    cached.clone().map_err(PoolError::Tls)
}

/// Outcome of a single OpenAI-compatible HTTP/HTTPS call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointCallResult {
    pub response_id: String,
    pub model: String,
    pub text: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub latency_ms: u64,
}

enum Transport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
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

/// Execute a non-streaming OpenAI-compatible `POST /v1/chat/completions` call.
#[allow(clippy::too_many_arguments)]
pub fn post_openai_chat(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    messages: &[ChatMessage],
    max_tokens: Option<u32>,
    timeout_ms: u64,
    cancel: &AtomicBool,
) -> Result<EndpointCallResult, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    // Defense-in-depth L0 secret scan before opening socket or writing request bytes.
    let mut hit_count = 0usize;
    let mut cats = Vec::new();
    for msg in messages {
        let scan = axon_security::l0_redact::scan_outbound_text(
            &msg.content,
            axon_security::l0_redact::OutboundSecretPolicy::Block,
        );
        if scan.hits > 0 {
            hit_count += scan.hits;
            for c in scan.categories {
                let s = c.to_string();
                if !cats.contains(&s) {
                    cats.push(s);
                }
            }
        }
    }
    for (k, v) in extra_headers {
        let scan = axon_security::l0_redact::scan_outbound_text(
            &format!("{k}: {v}"),
            axon_security::l0_redact::OutboundSecretPolicy::Block,
        );
        if scan.hits > 0 {
            hit_count += scan.hits;
            for c in scan.categories {
                let s = c.to_string();
                if !cats.contains(&s) {
                    cats.push(s);
                }
            }
        }
    }
    if hit_count > 0 {
        cats.sort();
        return Err(PoolError::L0SecretBlocked {
            hit_count,
            categories: cats,
        });
    }
    let parsed = parse_endpoint_url(base_url).map_err(PoolError::InvalidConfig)?;
    let t0 = Instant::now();
    let timeout = Duration::from_millis(timeout_ms.max(50));
    let deadline = t0 + timeout;

    let mut body_obj = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if let Some(mt) = max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }
    let body_bytes = serde_json::to_vec(&body_obj)?;

    let host_unbracketed = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let addr = (host_unbracketed.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("resolve {}: {}", parsed.host_header(), e),
        })?
        .next()
        .ok_or_else(|| PoolError::Http {
            status: None,
            message: format!("no address resolved for {}", parsed.host_header()),
        })?;
    let tcp = TcpStream::connect_timeout(&addr, timeout).map_err(|e| {
        if e.kind() == ErrorKind::TimedOut {
            PoolError::Timeout
        } else {
            PoolError::Http {
                status: None,
                message: format!("connect {}: {}", parsed.host_header(), e),
            }
        }
    })?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = tcp.set_write_timeout(Some(timeout));

    let mut transport = if parsed.tls {
        let tls_cfg = build_tls_config()?;
        let server_name = ServerName::try_from(host_unbracketed)
            .map_err(|_| PoolError::Tls("invalid TLS server name".into()))?;
        let conn = ClientConnection::new(tls_cfg, server_name)
            .map_err(|e| PoolError::Tls(format!("TLS init failed: {e}")))?;
        Transport::Tls(Box::new(StreamOwned::new(conn, tcp)))
    } else {
        Transport::Plain(tcp)
    };

    let mut req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nConnection: close\r\nContent-Length: {}\r\n",
        parsed.chat_completions_path(),
        parsed.host_header(),
        body_bytes.len(),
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
        // Never log or include `key` in any error message.
        req.push_str(&format!("Authorization: Bearer {key}\r\n"));
    }
    req.push_str("\r\n");

    transport
        .write_all(req.as_bytes())
        .and_then(|()| transport.write_all(&body_bytes))
        .and_then(|()| transport.flush())
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("request write failed: {e}"),
        })?;

    let mut reader = BufReader::new(transport);
    let status_line = read_line_bounded(&mut reader, deadline, cancel)?;
    let status = parse_status_code(&status_line)?;

    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    loop {
        let line = read_line_bounded(&mut reader, deadline, cancel)?;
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
            }
        }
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

    if !(200..300).contains(&status) {
        let excerpt = String::from_utf8_lossy(&raw_body[..raw_body.len().min(240)]).to_string();
        return Err(PoolError::Http {
            status: Some(status),
            message: excerpt,
        });
    }

    let parsed_body: Value = serde_json::from_slice(&raw_body)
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
    let response_id = parsed_body["id"].as_str().unwrap_or("").to_string();
    let resp_model = parsed_body["model"].as_str().unwrap_or(model).to_string();
    let usage = extract_usage(parsed_body.get("usage"));

    Ok(EndpointCallResult {
        response_id,
        model: resp_model,
        text,
        finish_reason,
        usage,
        latency_ms: t0.elapsed().as_millis() as u64,
    })
}

pub fn extract_usage(val: Option<&Value>) -> UsageReport {
    let Some(u) = val.and_then(Value::as_object) else {
        return UsageReport::unknown("upstream omitted usage");
    };
    let cached_tokens = u
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| u.get("prompt_cache_hit_tokens").and_then(Value::as_u64))
        .or_else(|| u.get("cache_read_input_tokens").and_then(Value::as_u64));
    let prompt_tokens = u.get("prompt_tokens").and_then(Value::as_u64).or_else(|| {
        let miss = u.get("prompt_cache_miss_tokens").and_then(Value::as_u64)?;
        let hit = cached_tokens?;
        Some(miss.saturating_add(hit))
    });
    let completion_tokens = u.get("completion_tokens").and_then(Value::as_u64);
    let total_tokens = u.get("total_tokens").and_then(Value::as_u64);
    let usage_known = prompt_tokens.is_some()
        || completion_tokens.is_some()
        || cached_tokens.is_some()
        || total_tokens.is_some();
    let cost = match (
        u.get("cost_unit")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        u.get("cost_amount").and_then(Value::as_u64),
    ) {
        (Some(unit), Some(amount)) => CostVisibility::Known {
            unit: unit.to_string(),
            amount,
        },
        _ => CostVisibility::Unknown {
            reason: "upstream did not supply verified billing cost".into(),
        },
    };
    UsageReport {
        prompt_tokens,
        completion_tokens,
        cached_tokens,
        total_tokens,
        usage_known,
        cost,
    }
}

fn parse_status_code(line: &str) -> Result<u16, PoolError> {
    let mut parts = line.split_whitespace();
    let _http = parts
        .next()
        .ok_or_else(|| PoolError::InvalidResponse("empty HTTP status line".into()))?;
    parts
        .next()
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| PoolError::InvalidResponse(format!("invalid HTTP status line: {line:?}")))
}

fn check_deadline(deadline: Instant, cancel: &AtomicBool) -> Result<(), PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(PoolError::Timeout);
    }
    Ok(())
}

fn read_line_bounded<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<String, PoolError> {
    let mut out = Vec::new();
    loop {
        check_deadline(deadline, cancel)?;
        match reader.fill_buf() {
            Ok(buf) => {
                if buf.is_empty() {
                    break;
                }
                if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let take = pos + 1;
                    if out.len() + take > MAX_HEADER_LINE_BYTES {
                        return Err(PoolError::InvalidResponse(
                            "HTTP header line too large".into(),
                        ));
                    }
                    out.extend_from_slice(&buf[..take]);
                    reader.consume(take);
                    break;
                }
                let n = buf.len();
                if out.len() + n > MAX_HEADER_LINE_BYTES {
                    return Err(PoolError::InvalidResponse(
                        "HTTP header line too large".into(),
                    ));
                }
                out.extend_from_slice(buf);
                reader.consume(n);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("read failed: {e}"),
                });
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

fn read_exact_with_deadline<R: Read>(
    reader: &mut R,
    len: usize,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = vec![0u8; len];
    let mut offset = 0usize;
    while offset < len {
        check_deadline(deadline, cancel)?;
        match reader.read(&mut out[offset..]) {
            Ok(0) => {
                return Err(PoolError::InvalidResponse(
                    "unexpected EOF before Content-Length".into(),
                ));
            }
            Ok(n) => offset += n,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("body read failed: {e}"),
                });
            }
        }
    }
    Ok(out)
}

fn read_to_eof_bounded<R: Read>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        check_deadline(deadline, cancel)?;
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                if out.len() + n > MAX_RESPONSE_BYTES {
                    return Err(PoolError::InvalidResponse(
                        "response exceeds 8 MiB limit".into(),
                    ));
                }
                out.extend_from_slice(&chunk[..n]);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => {
                return Err(PoolError::Http {
                    status: None,
                    message: format!("body read failed: {e}"),
                });
            }
        }
    }
    Ok(out)
}

fn read_chunked<R: BufRead>(
    reader: &mut R,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, PoolError> {
    let mut out = Vec::new();
    loop {
        let header = read_line_bounded(reader, deadline, cancel)?;
        let size_str = header.trim().split(';').next().unwrap_or("");
        let chunk_len = usize::from_str_radix(size_str, 16)
            .map_err(|_| PoolError::InvalidResponse(format!("invalid chunk size {size_str:?}")))?;
        if chunk_len == 0 {
            let _ = read_line_bounded(reader, deadline, cancel)?;
            break;
        }
        if out.len() + chunk_len > MAX_RESPONSE_BYTES {
            return Err(PoolError::InvalidResponse(
                "chunked response exceeds 8 MiB limit".into(),
            ));
        }
        let chunk = read_exact_with_deadline(reader, chunk_len, deadline, cancel)?;
        out.extend_from_slice(&chunk);
        let crlf = read_exact_with_deadline(reader, 2, deadline, cancel)?;
        if crlf != b"\r\n" {
            return Err(PoolError::InvalidResponse(
                "invalid chunk terminator".into(),
            ));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_config_initializes_with_webpki_roots() {
        assert!(build_tls_config().is_ok());
    }

    #[test]
    fn parses_http_https_and_ipv6_urls() {
        let p = parse_endpoint_url("https://api.example.com/v1").unwrap();
        assert!(p.tls);
        assert_eq!(p.port, 443);
        assert_eq!(p.chat_completions_path(), "/v1/chat/completions");

        let p2 = parse_endpoint_url("http://[::1]:8080/api").unwrap();
        assert!(!p2.tls);
        assert_eq!(p2.host, "[::1]");
        assert_eq!(p2.port, 8080);
        assert_eq!(p2.chat_completions_path(), "/api/v1/chat/completions");

        assert!(parse_endpoint_url("ftp://example.com").is_err());
        assert!(parse_endpoint_url("https://user:pass@example.com").is_err());
    }

    #[test]
    fn extract_usage_supports_openai_deepseek_anthropic_and_preserves_unknowns() {
        let omitted = extract_usage(None);
        assert!(!omitted.usage_known);
        assert_eq!(omitted.prompt_tokens, None);
        assert_eq!(omitted.cached_tokens, None);
        assert_eq!(omitted.completion_tokens, None);

        // OpenAI style
        let openai = json!({
            "prompt_tokens": 120,
            "completion_tokens": 30,
            "total_tokens": 150,
            "prompt_tokens_details": { "cached_tokens": 80 }
        });
        let u_oai = extract_usage(Some(&openai));
        assert!(u_oai.usage_known);
        assert_eq!(u_oai.prompt_tokens, Some(120));
        assert_eq!(u_oai.cached_tokens, Some(80));
        assert_eq!(u_oai.completion_tokens, Some(30));
        assert_eq!(u_oai.total_tokens, Some(150));

        // DeepSeek style with prompt_tokens omitted -> derived from hit + miss
        let ds_derived = json!({
            "prompt_cache_hit_tokens": 64,
            "prompt_cache_miss_tokens": 36,
            "completion_tokens": 12
        });
        let u_ds = extract_usage(Some(&ds_derived));
        assert!(u_ds.usage_known);
        assert_eq!(u_ds.prompt_tokens, Some(100));
        assert_eq!(u_ds.cached_tokens, Some(64));
        assert_eq!(u_ds.completion_tokens, Some(12));
        assert_eq!(u_ds.total_tokens, None);

        // DeepSeek explicit prompt_tokens takes precedence over miss+hit derivation
        let ds_explicit = json!({
            "prompt_tokens": 105,
            "prompt_cache_hit_tokens": 60,
            "prompt_cache_miss_tokens": 30
        });
        let u_ds_exp = extract_usage(Some(&ds_explicit));
        assert_eq!(u_ds_exp.prompt_tokens, Some(105));
        assert_eq!(u_ds_exp.cached_tokens, Some(60));

        // Anthropic-compatible gateway style
        let anth = json!({
            "prompt_tokens": 200,
            "cache_read_input_tokens": 150,
            "completion_tokens": 50
        });
        let u_anth = extract_usage(Some(&anth));
        assert_eq!(u_anth.prompt_tokens, Some(200));
        assert_eq!(u_anth.cached_tokens, Some(150));
        assert_eq!(u_anth.completion_tokens, Some(50));

        // Priority: prompt_tokens_details.cached_tokens beats DeepSeek & Anthropic fields
        let mixed = json!({
            "prompt_tokens": 100,
            "prompt_tokens_details": { "cached_tokens": 40 },
            "prompt_cache_hit_tokens": 50,
            "cache_read_input_tokens": 60
        });
        assert_eq!(extract_usage(Some(&mixed)).cached_tokens, Some(40));

        // Partial/missing fields must never coerce unknowns to 0
        let miss_only = json!({ "prompt_cache_miss_tokens": 25 });
        let u_miss = extract_usage(Some(&miss_only));
        assert!(!u_miss.usage_known);
        assert_eq!(u_miss.prompt_tokens, None);
        assert_eq!(u_miss.cached_tokens, None);

        let hit_only = json!({ "prompt_cache_hit_tokens": 10 });
        let u_hit = extract_usage(Some(&hit_only));
        assert!(u_hit.usage_known);
        assert_eq!(u_hit.prompt_tokens, None);
        assert_eq!(u_hit.cached_tokens, Some(10));
        assert_eq!(u_hit.completion_tokens, None);
    }
}
