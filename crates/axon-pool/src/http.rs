//! Synchronous HTTP/1.1 + HTTPS (`rustls` + `ring` + `webpki-root-certs`) OpenAI-compatible client.
//!
//! No `unsafe`, no `tokio`/`hyper`, no credential logging in errors.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axon_provider::{ChatMessage, CostVisibility, UsageReport};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde::{Deserialize, Serialize};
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
        } else if has_version_or_compat_suffix(trimmed) {
            format!("{trimmed}/chat/completions")
        } else {
            format!("{trimmed}/v1/chat/completions")
        }
    }

    pub fn models_candidate_paths(&self) -> Vec<String> {
        let trimmed = self.path.trim_end_matches('/');
        if trimmed.is_empty() {
            vec!["/v1/models".to_string(), "/models".to_string()]
        } else if trimmed.ends_with("/models") {
            vec![trimmed.to_string()]
        } else if let Some(prefix) = trimmed.strip_suffix("/chat/completions") {
            let p = prefix.trim_end_matches('/');
            if p.is_empty() {
                vec!["/v1/models".to_string(), "/models".to_string()]
            } else {
                vec![format!("{p}/models")]
            }
        } else if has_version_or_compat_suffix(trimmed) {
            vec![format!("{trimmed}/models")]
        } else {
            vec![format!("{trimmed}/v1/models"), format!("{trimmed}/models")]
        }
    }
}

fn has_version_or_compat_suffix(trimmed: &str) -> bool {
    trimmed.ends_with("/v1")
        || trimmed.ends_with("/v2")
        || trimmed.ends_with("/v3")
        || trimmed.ends_with("/v4")
        || trimmed.ends_with("/openai")
        || trimmed.contains("/v1beta")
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

/// Outcome of an OpenAI-compatible `GET /v1/models` discovery call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsListResult {
    pub models: Vec<String>,
    pub fetched_path: String,
    pub latency_ms: u64,
}

/// Fetch available model IDs from an OpenAI-compatible `/v1/models` endpoint.
pub fn fetch_openai_models(
    base_url: &str,
    api_key: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    allow_private_network: bool,
    timeout_ms: u64,
    cancel: &AtomicBool,
) -> Result<ModelsListResult, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    crate::config::validate_endpoint_url(base_url, allow_private_network)
        .map_err(PoolError::InvalidConfig)?;
    let parsed = parse_endpoint_url(base_url).map_err(PoolError::InvalidConfig)?;
    let candidates = parsed.models_candidate_paths();
    let is_google_compat = parsed
        .host
        .eq_ignore_ascii_case("generativelanguage.googleapis.com");
    let explicit_loopback = crate::config::is_loopback_host(base_url);

    let t0 = Instant::now();
    let timeout = Duration::from_millis(timeout_ms.max(50));
    let deadline = t0 + timeout;

    let mut last_err: Option<PoolError> = None;
    for (idx, path) in candidates.iter().enumerate() {
        let has_next = idx + 1 < candidates.len();
        match send_openai_get_json_request(
            &parsed,
            path,
            api_key,
            extra_headers,
            explicit_loopback,
            allow_private_network,
            deadline,
            cancel,
        ) {
            Ok(body) => {
                let models = extract_model_ids(&body, is_google_compat)?;
                return Ok(ModelsListResult {
                    models,
                    fetched_path: path.clone(),
                    latency_ms: t0.elapsed().as_millis() as u64,
                });
            }
            Err(PoolError::Http {
                status: Some(404), ..
            }) if has_next => {
                last_err = Some(PoolError::Http {
                    status: Some(404),
                    message: format!("404 on {path}"),
                });
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| PoolError::InvalidResponse("no /models path succeeded".into())))
}

#[allow(clippy::too_many_arguments)]
fn send_openai_get_json_request(
    parsed: &ParsedUrl,
    request_path: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    explicit_loopback: bool,
    allow_private_network: bool,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<Value, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let host_unbracketed = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let resolved: Vec<SocketAddr> = (host_unbracketed.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("resolve {}: {}", parsed.host_header(), e),
        })?
        .collect();

    let mut safe_addrs = Vec::with_capacity(resolved.len());
    for addr in resolved {
        let ip = addr.ip();
        if crate::config::is_metadata_ip(ip) {
            return Err(PoolError::InvalidConfig(format!(
                "resolved cloud metadata IP `{ip}` is blocked"
            )));
        }
        if !explicit_loopback
            && !allow_private_network
            && (ip.is_loopback() || crate::config::is_non_public_ip(ip))
        {
            return Err(PoolError::InvalidConfig(format!(
                "domain resolved to private/loopback IP `{ip}` (enable allowPrivateNetwork if intentional)"
            )));
        }
        safe_addrs.push(addr);
    }

    let tcp = connect_any_addr(&safe_addrs, &parsed.host_header(), deadline, cancel)?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = tcp.set_write_timeout(Some(
        deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1)),
    ));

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
        "GET {request_path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n",
        parsed.host_header(),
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
    if let Some(key) = key_opt {
        req.push_str(&format!("Authorization: Bearer {key}\r\n"));
    }
    req.push_str("\r\n");

    transport
        .write_all(req.as_bytes())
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
        let err_msg = parsed_body["error"]["message"]
            .as_str()
            .or_else(|| parsed_body["error"].as_str())
            .unwrap_or("provider returned error object");
        return Err(PoolError::Http {
            status: Some(status),
            message: err_msg.chars().take(200).collect(),
        });
    }
    Ok(parsed_body)
}

fn extract_model_ids(
    body: &Value,
    strip_google_models_prefix: bool,
) -> Result<Vec<String>, PoolError> {
    let items = body
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| body.get("models").and_then(Value::as_array))
        .or_else(|| body.as_array())
        .ok_or_else(|| {
            PoolError::InvalidResponse(
                "response does not contain a `data` or `models` array".into(),
            )
        })?;

    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(items.len().min(2000));
    for item in items {
        let raw_id = item
            .as_str()
            .or_else(|| item.get("id").and_then(Value::as_str))
            .or_else(|| item.get("name").and_then(Value::as_str));
        let Some(raw) = raw_id.map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let normalized = if strip_google_models_prefix {
            raw.strip_prefix("models/").unwrap_or(raw)
        } else {
            raw
        };
        if !normalized.is_empty() && normalized.len() <= 256 && seen.insert(normalized.to_string())
        {
            out.push(normalized.to_string());
            if out.len() >= 2000 {
                break;
            }
        }
    }
    out.sort_by(|a, b| {
        a.to_ascii_lowercase()
            .cmp(&b.to_ascii_lowercase())
            .then_with(|| a.cmp(b))
    });
    Ok(out)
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

fn default_tool_type() -> String {
    "function".to_string()
}

/// Function name and JSON-encoded arguments invoked by a model tool call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolFunctionCall {
    pub name: String,
    pub arguments: String,
}

/// OpenAI-compatible assistant tool call entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    #[serde(rename = "type", default = "default_tool_type")]
    pub kind: String,
    pub function: ToolFunctionCall,
}

/// Multi-turn OpenAI-compatible chat message supporting tool calls and tool results.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolChatMessage {
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

impl ToolChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: "system".to_string(),
            content: Some(content.into()),
            tool_calls: None,
            tool_call_id: None,
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: "user".to_string(),
            content: Some(content.into()),
            tool_calls: None,
            tool_call_id: None,
        }
    }

    pub fn assistant(content: Option<String>, tool_calls: Option<Vec<ToolCall>>) -> Self {
        Self {
            role: "assistant".to_string(),
            content,
            tool_calls,
            tool_call_id: None,
        }
    }

    pub fn tool_result(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: "tool".to_string(),
            content: Some(content.into()),
            tool_calls: None,
            tool_call_id: Some(tool_call_id.into()),
        }
    }
}

/// Outcome of a single OpenAI-compatible tool-calling chat completion turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallResult {
    pub response_id: String,
    pub model: String,
    pub content: Option<String>,
    pub tool_calls: Vec<ToolCall>,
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

fn scan_outbound_texts<'a>(
    texts: impl IntoIterator<Item = &'a str>,
    extra_headers: &BTreeMap<String, String>,
) -> Result<(), PoolError> {
    let mut hit_count = 0usize;
    let mut categories = Vec::new();
    for text in texts {
        let scan = axon_security::l0_redact::scan_outbound_text(
            text,
            axon_security::l0_redact::OutboundSecretPolicy::Block,
        );
        if scan.hits > 0 {
            hit_count += scan.hits;
            for c in scan.categories {
                let s = c.to_string();
                if !categories.contains(&s) {
                    categories.push(s);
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
                if !categories.contains(&s) {
                    categories.push(s);
                }
            }
        }
    }
    if hit_count > 0 {
        categories.sort();
        return Err(PoolError::L0SecretBlocked {
            hit_count,
            categories,
        });
    }
    Ok(())
}

fn connect_any_addr(
    addrs: &[SocketAddr],
    host_label: &str,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<TcpStream, PoolError> {
    if addrs.is_empty() {
        return Err(PoolError::Http {
            status: None,
            message: format!("no address resolved for {host_label}"),
        });
    }
    let mut last_err: Option<std::io::Error> = None;
    for (idx, addr) in addrs.iter().enumerate() {
        if cancel.load(Ordering::Acquire) {
            return Err(PoolError::Cancelled);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(PoolError::Timeout);
        }
        let left = (addrs.len() - idx) as u32;
        let attempt_timeout = if left > 1 {
            (remaining / left).max(Duration::from_millis(1))
        } else {
            remaining
        };
        match TcpStream::connect_timeout(addr, attempt_timeout) {
            Ok(stream) => return Ok(stream),
            Err(e) => {
                last_err = Some(e);
            }
        }
    }
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let err = last_err.expect("addrs is non-empty");
    if err.kind() == ErrorKind::TimedOut || Instant::now() >= deadline {
        Err(PoolError::Timeout)
    } else {
        Err(PoolError::Http {
            status: None,
            message: format!("connect {host_label}: {err}"),
        })
    }
}

fn send_openai_json_request(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    body_obj: &Value,
    timeout_ms: u64,
    cancel: &AtomicBool,
) -> Result<(Value, u64), PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let parsed = parse_endpoint_url(base_url).map_err(PoolError::InvalidConfig)?;
    let t0 = Instant::now();
    let timeout = Duration::from_millis(timeout_ms.max(50));
    let deadline = t0 + timeout;

    let body_bytes = serde_json::to_vec(body_obj)?;

    let host_unbracketed = parsed
        .host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let addrs: Vec<SocketAddr> = (host_unbracketed.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("resolve {}: {}", parsed.host_header(), e),
        })?
        .collect();
    let tcp = connect_any_addr(&addrs, &parsed.host_header(), deadline, cancel)?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = tcp.set_write_timeout(Some(
        deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1)),
    ));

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
    if let Some(key) = key_opt {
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
    Ok((parsed_body, t0.elapsed().as_millis() as u64))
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
    scan_outbound_texts(messages.iter().map(|m| m.content.as_str()), extra_headers)?;

    let mut body_obj = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if let Some(mt) = max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }

    let (parsed_body, latency_ms) = send_openai_json_request(
        base_url,
        api_key,
        extra_headers,
        &body_obj,
        timeout_ms,
        cancel,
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

fn parse_tool_calls(msg_val: &Value) -> Result<Vec<ToolCall>, PoolError> {
    let Some(raw_calls) = msg_val.get("tool_calls") else {
        return Ok(Vec::new());
    };
    if raw_calls.is_null() {
        return Ok(Vec::new());
    }
    let Some(arr) = raw_calls.as_array() else {
        return Err(PoolError::InvalidResponse(
            "choices[0].message.tool_calls must be an array".into(),
        ));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            return Err(PoolError::InvalidResponse(
                "tool_call entry must be an object".into(),
            ));
        };
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PoolError::InvalidResponse("tool_call missing non-empty id".into()))?
            .to_string();
        let kind = match obj.get("type") {
            None | Some(Value::Null) => default_tool_type(),
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            _ => {
                return Err(PoolError::InvalidResponse(
                    "tool_call has invalid type".into(),
                ));
            }
        };
        let func = obj
            .get("function")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                PoolError::InvalidResponse("tool_call missing function object".into())
            })?;
        let name = func
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                PoolError::InvalidResponse("tool_call.function missing non-empty name".into())
            })?
            .to_string();
        let arguments = match func.get("arguments") {
            Some(Value::String(s)) => s.clone(),
            None | Some(Value::Null) => "{}".to_string(),
            Some(other) => serde_json::to_string(other)?,
        };
        out.push(ToolCall {
            id,
            kind,
            function: ToolFunctionCall { name, arguments },
        });
    }
    Ok(out)
}

/// Execute a non-streaming OpenAI-compatible `POST /v1/chat/completions` call with tool support.
#[allow(clippy::too_many_arguments)]
pub fn post_openai_chat_with_tools(
    base_url: &str,
    key_opt: Option<&str>,
    extra_headers: &BTreeMap<String, String>,
    model: &str,
    messages: &[ToolChatMessage],
    tools: &[Value],
    max_tokens: Option<u32>,
    timeout_ms: u64,
    cancel: &AtomicBool,
) -> Result<ToolCallResult, PoolError> {
    if cancel.load(Ordering::Acquire) {
        return Err(PoolError::Cancelled);
    }
    let mut texts: Vec<&str> = Vec::new();
    for msg in messages {
        if let Some(content) = msg.content.as_deref() {
            texts.push(content);
        }
        if let Some(tcs) = &msg.tool_calls {
            for tc in tcs {
                texts.push(tc.function.name.as_str());
                texts.push(tc.function.arguments.as_str());
            }
        }
    }
    scan_outbound_texts(texts, extra_headers)?;

    let mut body_obj = json!({
        "model": model,
        "messages": messages,
        "stream": false,
    });
    if !tools.is_empty() {
        body_obj["tools"] = json!(tools);
        body_obj["tool_choice"] = json!("auto");
    }
    if let Some(mt) = max_tokens {
        body_obj["max_tokens"] = json!(mt);
    }

    let (parsed_body, latency_ms) = send_openai_json_request(
        base_url,
        key_opt,
        extra_headers,
        &body_obj,
        timeout_ms,
        cancel,
    )?;

    let choice = parsed_body["choices"]
        .get(0)
        .ok_or_else(|| PoolError::InvalidResponse("missing choices[0]".into()))?;
    let msg_val = &choice["message"];
    let content = msg_val
        .get("content")
        .and_then(Value::as_str)
        .map(str::to_string);
    let tool_calls = parse_tool_calls(msg_val)?;
    if content.is_none() && tool_calls.is_empty() {
        return Err(PoolError::InvalidResponse(
            "missing choices[0].message.content and tool_calls".into(),
        ));
    }
    let finish_reason = choice["finish_reason"]
        .as_str()
        .unwrap_or("stop")
        .to_string();
    let response_id = parsed_body["id"].as_str().unwrap_or("").to_string();
    let resp_model = parsed_body["model"].as_str().unwrap_or(model).to_string();
    let usage = extract_usage(parsed_body.get("usage"));

    Ok(ToolCallResult {
        response_id,
        model: resp_model,
        content,
        tool_calls,
        finish_reason,
        usage,
        latency_ms,
    })
}

fn add_opt_u64(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.saturating_add(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

/// Accumulate token usage and billing cost across multi-turn tool-calling steps.
pub fn accumulate_usage(acc: &mut UsageReport, step: &UsageReport, is_first: bool) {
    if is_first {
        *acc = step.clone();
        return;
    }
    acc.prompt_tokens = add_opt_u64(acc.prompt_tokens, step.prompt_tokens);
    acc.completion_tokens = add_opt_u64(acc.completion_tokens, step.completion_tokens);
    acc.cached_tokens = add_opt_u64(acc.cached_tokens, step.cached_tokens);
    acc.total_tokens = add_opt_u64(acc.total_tokens, step.total_tokens);
    acc.usage_known |= step.usage_known;
    let next_cost = match (&acc.cost, &step.cost) {
        (
            CostVisibility::Known {
                unit: acc_unit,
                amount: acc_amount,
            },
            CostVisibility::Known {
                unit: step_unit,
                amount: step_amount,
            },
        ) if acc_unit == step_unit => Some(CostVisibility::Known {
            unit: acc_unit.clone(),
            amount: acc_amount.saturating_add(*step_amount),
        }),
        (CostVisibility::Known { .. }, _) => Some(CostVisibility::Unknown {
            reason: "partial or mismatched billing cost across tool-calling turns".into(),
        }),
        (CostVisibility::Unknown { .. }, _) => None,
    };
    if let Some(cost) = next_cost {
        acc.cost = cost;
    }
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

    #[test]
    fn tool_chat_message_serde_omits_none_fields_and_serializes_tool_result() {
        let assistant_call = ToolChatMessage::assistant(
            None,
            Some(vec![ToolCall {
                id: "call_1".into(),
                kind: default_tool_type(),
                function: ToolFunctionCall {
                    name: "read_file".into(),
                    arguments: r#"{"path":"src/lib.rs"}"#.into(),
                },
            }]),
        );
        let assistant_val = serde_json::to_value(&assistant_call).unwrap();
        let assistant_obj = assistant_val.as_object().unwrap();
        assert_eq!(assistant_obj.get("role"), Some(&json!("assistant")));
        assert!(!assistant_obj.contains_key("content"));
        assert!(!assistant_obj.contains_key("tool_call_id"));
        assert_eq!(assistant_obj["tool_calls"][0]["type"], json!("function"));
        assert_eq!(assistant_obj["tool_calls"][0]["id"], json!("call_1"));

        let tool_res = ToolChatMessage::tool_result("call_1", "file contents");
        let tool_val = serde_json::to_value(&tool_res).unwrap();
        let tool_obj = tool_val.as_object().unwrap();
        assert_eq!(tool_obj.get("role"), Some(&json!("tool")));
        assert_eq!(tool_obj.get("tool_call_id"), Some(&json!("call_1")));
        assert_eq!(tool_obj.get("content"), Some(&json!("file contents")));
        assert!(!tool_obj.contains_key("tool_calls"));

        let sys = ToolChatMessage::system("be concise");
        assert_eq!(sys.role, "system");
        assert_eq!(sys.content.as_deref(), Some("be concise"));
        let usr = ToolChatMessage::user("hello");
        assert_eq!(usr.role, "user");
        assert_eq!(usr.content.as_deref(), Some("hello"));
    }

    #[test]
    fn parse_tool_calls_handles_null_content_string_object_and_null_arguments() {
        let msg = json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [
                {
                    "id": "call_str",
                    "type": "function",
                    "function": {
                        "name": "search",
                        "arguments": "{\"q\":\"axon\"}"
                    }
                },
                {
                    "id": "call_obj",
                    "function": {
                        "name": "read",
                        "arguments": { "path": "Cargo.toml" }
                    }
                },
                {
                    "id": "call_null",
                    "type": "function",
                    "function": {
                        "name": "ping",
                        "arguments": null
                    }
                }
            ]
        });
        assert!(msg.get("content").and_then(Value::as_str).is_none());
        let calls = parse_tool_calls(&msg).unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].id, "call_str");
        assert_eq!(calls[0].kind, "function");
        assert_eq!(calls[0].function.name, "search");
        assert_eq!(calls[0].function.arguments, "{\"q\":\"axon\"}");

        assert_eq!(calls[1].id, "call_obj");
        assert_eq!(calls[1].kind, "function");
        assert_eq!(calls[1].function.name, "read");
        assert_eq!(
            serde_json::from_str::<Value>(&calls[1].function.arguments).unwrap(),
            json!({ "path": "Cargo.toml" })
        );

        assert_eq!(calls[2].id, "call_null");
        assert_eq!(calls[2].function.name, "ping");
        assert_eq!(calls[2].function.arguments, "{}");

        assert!(
            parse_tool_calls(&json!({ "content": "hi" }))
                .unwrap()
                .is_empty()
        );
        assert!(
            parse_tool_calls(&json!({ "content": "hi", "tool_calls": null }))
                .unwrap()
                .is_empty()
        );
        assert!(parse_tool_calls(&json!({ "tool_calls": "not-an-array" })).is_err());
        assert!(
            parse_tool_calls(&json!({
                "tool_calls": [{ "id": "", "function": { "name": "f", "arguments": "{}" } }]
            }))
            .is_err()
        );
    }

    #[test]
    fn accumulate_usage_handles_known_unknown_and_mismatched_costs_and_preserves_none() {
        let known_usd = |prompt: Option<u64>, completion: Option<u64>, amount: u64| UsageReport {
            prompt_tokens: prompt,
            completion_tokens: completion,
            cached_tokens: None,
            total_tokens: None,
            usage_known: prompt.is_some() || completion.is_some(),
            cost: CostVisibility::Known {
                unit: "micro_usd".into(),
                amount,
            },
        };
        let unknown_cost = |prompt: Option<u64>, completion: Option<u64>| UsageReport {
            prompt_tokens: prompt,
            completion_tokens: completion,
            cached_tokens: None,
            total_tokens: None,
            usage_known: prompt.is_some() || completion.is_some(),
            cost: CostVisibility::Unknown {
                reason: "omitted".into(),
            },
        };

        // Known + Known (same unit) + None+None preservation
        let mut acc = UsageReport::unknown("init");
        accumulate_usage(&mut acc, &known_usd(Some(100), None, 25), true);
        accumulate_usage(&mut acc, &known_usd(Some(50), Some(20), 15), false);
        assert!(acc.usage_known);
        assert_eq!(acc.prompt_tokens, Some(150));
        assert_eq!(acc.completion_tokens, Some(20));
        assert_eq!(acc.cached_tokens, None);
        assert_eq!(acc.total_tokens, None);
        assert_eq!(
            acc.cost,
            CostVisibility::Known {
                unit: "micro_usd".into(),
                amount: 40,
            }
        );

        // Known + Unknown -> Unknown
        let mut acc_ku = UsageReport::unknown("init");
        accumulate_usage(&mut acc_ku, &known_usd(Some(10), Some(5), 100), true);
        accumulate_usage(&mut acc_ku, &unknown_cost(Some(10), Some(5)), false);
        assert!(matches!(acc_ku.cost, CostVisibility::Unknown { .. }));

        // Unknown + Known -> Unknown
        let mut acc_uk = UsageReport::unknown("init");
        accumulate_usage(&mut acc_uk, &unknown_cost(None, None), true);
        accumulate_usage(&mut acc_uk, &known_usd(None, None, 100), false);
        assert!(!acc_uk.usage_known);
        assert_eq!(acc_uk.prompt_tokens, None);
        assert_eq!(acc_uk.completion_tokens, None);
        assert!(matches!(acc_uk.cost, CostVisibility::Unknown { .. }));

        // Known + Known (different unit) -> Unknown
        let mut acc_diff = UsageReport::unknown("init");
        accumulate_usage(&mut acc_diff, &known_usd(Some(10), Some(5), 100), true);
        let known_cny = UsageReport {
            prompt_tokens: Some(10),
            completion_tokens: Some(5),
            cached_tokens: None,
            total_tokens: None,
            usage_known: true,
            cost: CostVisibility::Known {
                unit: "micro_cny".into(),
                amount: 50,
            },
        };
        accumulate_usage(&mut acc_diff, &known_cny, false);
        assert!(matches!(acc_diff.cost, CostVisibility::Unknown { .. }));
    }

    #[test]
    fn connect_any_addr_falls_back_past_unreachable_addr_and_checks_cancel() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let good_addr = listener.local_addr().unwrap();

        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_addr = closed.local_addr().unwrap();
        drop(closed);

        let stream = connect_any_addr(
            &[dead_addr, good_addr],
            "localhost:test",
            Instant::now() + Duration::from_secs(5),
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(stream.peer_addr().unwrap(), good_addr);

        let empty_err = connect_any_addr(
            &[],
            "localhost:test",
            Instant::now() + Duration::from_secs(5),
            &AtomicBool::new(false),
        )
        .unwrap_err();
        assert!(matches!(empty_err, PoolError::Http { status: None, .. }));

        let cancel_err = connect_any_addr(
            &[good_addr],
            "localhost:test",
            Instant::now() + Duration::from_secs(5),
            &AtomicBool::new(true),
        )
        .unwrap_err();
        assert!(matches!(cancel_err, PoolError::Cancelled));
    }

    #[test]
    fn models_candidate_paths_cover_common_relay_layouts() {
        assert_eq!(
            parse_endpoint_url("https://relay.example.com")
                .unwrap()
                .models_candidate_paths(),
            vec!["/v1/models", "/models"]
        );
        assert_eq!(
            parse_endpoint_url("https://relay.example.com/v1")
                .unwrap()
                .models_candidate_paths(),
            vec!["/v1/models"]
        );
        assert_eq!(
            parse_endpoint_url("https://relay.example.com/api")
                .unwrap()
                .models_candidate_paths(),
            vec!["/api/v1/models", "/api/models"]
        );
        assert_eq!(
            parse_endpoint_url("https://relay.example.com/v1/chat/completions")
                .unwrap()
                .models_candidate_paths(),
            vec!["/v1/models"]
        );
        assert_eq!(
            parse_endpoint_url("https://relay.example.com/v1/models")
                .unwrap()
                .models_candidate_paths(),
            vec!["/v1/models"]
        );
        assert_eq!(
            parse_endpoint_url("https://generativelanguage.googleapis.com/v1beta/openai")
                .unwrap()
                .models_candidate_paths(),
            vec!["/v1beta/openai/models"]
        );
    }

    #[test]
    fn extract_model_ids_parses_dedups_sorts_and_strips_google_prefix() {
        let openai = json!({
            "object": "list",
            "data": [
                { "id": "Zeta-1" },
                { "id": "alpha-2" },
                { "id": "alpha-2" },
                { "id": "  " }
            ]
        });
        assert_eq!(
            extract_model_ids(&openai, false).unwrap(),
            vec!["alpha-2", "Zeta-1"]
        );

        let google = json!({
            "models": [
                { "name": "models/gemini-2.5-pro" },
                "models/gemini-2.5-flash"
            ]
        });
        assert_eq!(
            extract_model_ids(&google, true).unwrap(),
            vec!["gemini-2.5-flash", "gemini-2.5-pro"]
        );

        let array = json!(["m-b", "m-a"]);
        assert_eq!(
            extract_model_ids(&array, false).unwrap(),
            vec!["m-a", "m-b"]
        );
        assert!(extract_model_ids(&json!({"ok": true}), false).is_err());
    }
}
