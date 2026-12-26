//! Multi-host setup inspection and live loopback HTTP MCP handshake self-check.

use std::env;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Value, json};

const MANAGED_START_MARKER: &str = "<!-- AXON:SETUP:MANAGED:BEGIN v1 -->";
const DEFAULT_MCP_URL: &str = "http://127.0.0.1:4771/mcp";
const CORE_MCP_TOOLS: &[&str] = &["axon_status", "axon_dispatch"];

/// Diagnostic summary for one supported host integration config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HostMcpCheck {
    pub host: String,
    pub config_path: String,
    pub config_present: bool,
    pub config_valid: bool,
    pub managed_rules_present: bool,
    pub detail: String,
}

/// Outcome of a live 4-step JSON-RPC 2.0 HTTP MCP handshake probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpHandshakeProbe {
    pub target: String,
    pub ok: bool,
    pub initialize_ok: bool,
    pub ping_ok: bool,
    pub tools_list_ok: bool,
    pub protocol_version: Option<String>,
    pub server_name: Option<String>,
    pub tool_count: usize,
    pub missing_core_tools: Vec<String>,
    pub latency_ms: u64,
    pub error: Option<String>,
}

/// Aggregate report emitted by `axon inspect --mcp-check`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MultiHostInspectReport {
    pub schema_version: u32,
    pub ok: bool,
    pub hosts: Vec<HostMcpCheck>,
    pub mcp_handshake: Option<McpHandshakeProbe>,
}

fn parse_loopback_http_url(raw: &str) -> Result<(String, u16, String), String> {
    let url = raw.trim();
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| "MCP handshake URL must use http:// loopback".to_string())?;
    if rest.contains('@') || rest.contains('#') {
        return Err("MCP handshake URL must not contain userinfo or fragments".to_string());
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/mcp"),
    };
    let (host, port) = if authority.starts_with('[') {
        let end = authority
            .find(']')
            .ok_or_else(|| "unterminated IPv6 host".to_string())?;
        let h = &authority[1..end];
        let after = &authority[end + 1..];
        let p = after
            .strip_prefix(':')
            .ok_or_else(|| "loopback MCP URL must specify port".to_string())?
            .parse::<u16>()
            .map_err(|_| "invalid port".to_string())?;
        (h.to_string(), p)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| "invalid port".to_string())?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };
    let is_loopback =
        host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1";
    if !is_loopback {
        return Err(format!("refusing non-loopback MCP handshake host `{host}`"));
    }
    if port == 0 {
        return Err("port must be non-zero".to_string());
    }
    Ok((host, port, path.to_string()))
}

fn decode_chunked(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < raw.len() {
        let Some(rel_end) = raw[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Err("incomplete chunked size line".into());
        };
        let size_line = std::str::from_utf8(&raw[pos..pos + rel_end])
            .map_err(|_| "non-UTF-8 chunk size".to_string())?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| format!("invalid chunk size `{size_hex}`"))?;
        pos += rel_end + 2;
        if size == 0 {
            return Ok(out);
        }
        if pos + size > raw.len() {
            return Err("truncated chunk body".into());
        }
        out.extend_from_slice(&raw[pos..pos + size]);
        pos += size;
        if raw.get(pos..pos + 2) == Some(b"\r\n") {
            pos += 2;
        }
    }
    Ok(out)
}

fn post_jsonrpc(
    host: &str,
    port: u16,
    path: &str,
    token: Option<&str>,
    body: &Value,
    timeout: Duration,
) -> Result<(u16, Vec<u8>), String> {
    let host_label = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let addrs: Vec<SocketAddr> = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {host_label}: {e}"))?
        .collect();
    let addr = addrs
        .first()
        .ok_or_else(|| format!("no address resolved for {host_label}"))?;
    let mut stream = TcpStream::connect_timeout(addr, timeout)
        .map_err(|e| format!("connect {host_label}: {e}"))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let payload = serde_json::to_vec(body).map_err(|e| e.to_string())?;

    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_label}\r\nContent-Type: application/json\r\nAccept: application/json\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if let Some(tok) = token.filter(|s| !s.trim().is_empty()) {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .and_then(|()| stream.write_all(&payload))
        .and_then(|()| stream.flush())
        .map_err(|e| format!("write HTTP request: {e}"))?;

    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                if buf.len() + n > 4 * 1024 * 1024 {
                    return Err("MCP response exceeded 4 MiB".into());
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("read HTTP response: {e}")),
        }
    }
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response (missing header separator)".to_string())?;
    let head =
        std::str::from_utf8(&buf[..split]).map_err(|_| "non-UTF-8 HTTP headers".to_string())?;
    let status_line = head.lines().next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("invalid HTTP status line: {status_line}"))?;
    let is_chunked = head.lines().any(|l| {
        let lower = l.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let raw_body = &buf[split + 4..];
    let body_bytes = if is_chunked {
        decode_chunked(raw_body)?
    } else {
        raw_body.to_vec()
    };
    Ok((status, body_bytes))
}

fn sanitize_err(raw: &str, token: Option<&str>) -> String {
    let mut msg = crate::inspect::redact_secrets(raw);
    if let Some(tok) = token.filter(|s| !s.is_empty()) {
        msg = msg.replace(tok, "[REDACTED]");
    }
    msg
}

fn step_initialize(
    host: &str,
    port: u16,
    path: &str,
    token: Option<&str>,
    timeout: Duration,
    probe: &mut McpHandshakeProbe,
) -> Result<(), String> {
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": { "name": "axon-inspect", "version": env!("CARGO_PKG_VERSION") }
        }
    });
    match post_jsonrpc(host, port, path, token, &init_req, timeout) {
        Ok((200..=299, bytes)) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) if v.get("result").is_some_and(Value::is_object) => {
                let res = &v["result"];
                probe.initialize_ok = true;
                probe.protocol_version = res
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                probe.server_name = res
                    .get("serverInfo")
                    .and_then(|s| s.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                Ok(())
            }
            Ok(v) => Err(format!("initialize returned unexpected payload: {v}")),
            Err(e) => Err(format!("initialize JSON parse: {e}")),
        },
        Ok((status, _)) => Err(format!("initialize failed with HTTP {status}")),
        Err(e) => Err(e),
    }
}

fn step_ping(
    host: &str,
    port: u16,
    path: &str,
    token: Option<&str>,
    timeout: Duration,
    probe: &mut McpHandshakeProbe,
) {
    let ping_req = json!({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}});
    match post_jsonrpc(host, port, path, token, &ping_req, timeout) {
        Ok((200..=299, bytes)) => {
            probe.ping_ok = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .is_some_and(|v| v.get("result").is_some_and(Value::is_object));
            if !probe.ping_ok {
                probe.error = Some("ping did not return a JSON-RPC result object".into());
            }
        }
        Ok((status, _)) => probe.error = Some(format!("ping failed with HTTP {status}")),
        Err(e) => probe.error = Some(sanitize_err(&e, token)),
    }
}

fn step_tools_list(
    host: &str,
    port: u16,
    path: &str,
    token: Option<&str>,
    timeout: Duration,
    probe: &mut McpHandshakeProbe,
) {
    let list_req = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}});
    match post_jsonrpc(host, port, path, token, &list_req, timeout) {
        Ok((200..=299, bytes)) => match serde_json::from_slice::<Value>(&bytes) {
            Ok(v) => {
                if let Some(tools) = v
                    .get("result")
                    .and_then(|r| r.get("tools"))
                    .and_then(Value::as_array)
                {
                    probe.tools_list_ok = true;
                    probe.tool_count = tools.len();
                    for req_tool in CORE_MCP_TOOLS {
                        let found = tools
                            .iter()
                            .any(|t| t.get("name").and_then(Value::as_str) == Some(*req_tool));
                        if !found {
                            probe.missing_core_tools.push((*req_tool).to_string());
                        }
                    }
                } else {
                    probe.error = Some("tools/list missing result.tools array".into());
                }
            }
            Err(e) => {
                probe.error = Some(sanitize_err(&format!("tools/list JSON parse: {e}"), token));
            }
        },
        Ok((status, _)) => probe.error = Some(format!("tools/list failed with HTTP {status}")),
        Err(e) => probe.error = Some(sanitize_err(&e, token)),
    }
}

/// Probe a loopback HTTP MCP endpoint with `initialize` -> `notifications/initialized` -> `ping` -> `tools/list`.
pub fn probe_http_mcp_handshake(
    url: &str,
    token: Option<&str>,
    timeout_ms: u64,
) -> McpHandshakeProbe {
    let t0 = Instant::now();
    let timeout = Duration::from_millis(timeout_ms.clamp(100, 15_000));
    let mut probe = McpHandshakeProbe {
        target: sanitize_err(url, token),
        ok: false,
        initialize_ok: false,
        ping_ok: false,
        tools_list_ok: false,
        protocol_version: None,
        server_name: None,
        tool_count: 0,
        missing_core_tools: Vec::new(),
        latency_ms: 0,
        error: None,
    };

    let (host, port, path) = match parse_loopback_http_url(url) {
        Ok(parsed) => parsed,
        Err(err) => {
            probe.error = Some(sanitize_err(&err, token));
            probe.latency_ms = t0.elapsed().as_millis() as u64;
            return probe;
        }
    };

    if let Err(err) = step_initialize(&host, port, &path, token, timeout, &mut probe) {
        probe.error = Some(sanitize_err(&err, token));
        probe.latency_ms = t0.elapsed().as_millis() as u64;
        return probe;
    }

    let notify_req = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized",
        "params": {}
    });
    if let Ok((status, _)) = post_jsonrpc(&host, port, &path, token, &notify_req, timeout)
        && !(200..=299).contains(&status)
    {
        probe.error = Some(format!("notifications/initialized returned HTTP {status}"));
        probe.latency_ms = t0.elapsed().as_millis() as u64;
        return probe;
    }

    step_ping(&host, port, &path, token, timeout, &mut probe);
    step_tools_list(&host, port, &path, token, timeout, &mut probe);

    probe.ok = probe.initialize_ok
        && probe.ping_ok
        && probe.tools_list_ok
        && probe.missing_core_tools.is_empty();
    probe.latency_ms = t0.elapsed().as_millis() as u64;
    probe
}

fn strip_jsonc_for_check(src: &str) -> Result<String, String> {
    let body = src.strip_prefix('\u{feff}').unwrap_or(src);
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
        let ch = bytes[i];
        if in_str {
            if ch == b'\\' && i + 1 < bytes.len() {
                out.push_str(&body[i..i + 2]);
                i += 2;
                continue;
            }
            if ch == b'"' {
                in_str = false;
            }
            let Some(c) = body[i..].chars().next() else {
                break;
            };
            out.push(c);
            i += c.len_utf8();
            continue;
        }
        if ch == b'"' {
            in_str = true;
            out.push('"');
            i += 1;
        } else if ch == b'/' && bytes.get(i + 1) == Some(&b'/') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if ch == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment".into());
            }
        } else {
            let Some(c) = body[i..].chars().next() else {
                break;
            };
            out.push(c);
            i += c.len_utf8();
        }
    }
    Ok(out)
}

fn validate_jsonc_file(path: &Path) -> (bool, bool, String) {
    if !path.is_file() {
        return (false, true, "not configured".into());
    }
    let Ok(raw) = fs::read_to_string(path) else {
        return (true, false, "unreadable config file".into());
    };
    let stripped = match strip_jsonc_for_check(&raw) {
        Ok(s) => s,
        Err(e) => return (true, false, format!("invalid JSONC: {e}")),
    };
    if stripped.trim().is_empty() {
        return (true, true, "empty JSONC file".into());
    }
    match serde_json::from_str::<Value>(&stripped) {
        Ok(Value::Object(_)) => (true, true, "valid JSON/JSONC object".into()),
        Ok(_) => (true, false, "root JSON value is not an object".into()),
        Err(e) => (true, false, format!("invalid JSON: {e}")),
    }
}

fn has_managed_rules(path: &Path) -> bool {
    fs::read_to_string(path)
        .ok()
        .is_some_and(|s| s.contains(MANAGED_START_MARKER))
}

fn resolve_host_dir(env_key: &str, home: &Path, default_sub: &str) -> PathBuf {
    env::var_os(env_key)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(default_sub))
}

/// Inspect all 4 supported host configs and run a live HTTP MCP handshake probe.
pub fn inspect_multi_host_setup(
    mcp_url: Option<&str>,
    token: Option<&str>,
    timeout_ms: u64,
) -> MultiHostInspectReport {
    let home = env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));

    let codex_dir = resolve_host_dir("CODEX_HOME", &home, ".codex");
    let codex_rules = if codex_dir.join("AGENTS.override.md").exists() {
        codex_dir.join("AGENTS.override.md")
    } else {
        codex_dir.join("AGENTS.md")
    };
    let claude_dir = resolve_host_dir("CLAUDE_CONFIG_DIR", &home, ".claude");
    let dsh_dir = resolve_host_dir("DSH_HOME", &home, ".dsh");
    let ag_dir = home.join(".gemini/config/plugins/axon-controller");

    let specs = [
        ("codex", codex_dir.join("hooks.json"), codex_rules),
        (
            "claude",
            claude_dir.join("settings.json"),
            claude_dir.join("CLAUDE.md"),
        ),
        (
            "dsh",
            dsh_dir.join("plugins/axon-hook-bridge/plugin.json"),
            dsh_dir.join("AGENTS.md"),
        ),
        (
            "antigravity",
            ag_dir.join("hooks.json"),
            ag_dir.join("rules/AGENTS.md"),
        ),
    ];

    let mut hosts = Vec::with_capacity(specs.len());
    for (name, cfg_path, rules_path) in specs {
        let (present, valid, detail) = validate_jsonc_file(&cfg_path);
        hosts.push(HostMcpCheck {
            host: name.to_string(),
            config_path: cfg_path.display().to_string(),
            config_present: present,
            config_valid: valid,
            managed_rules_present: has_managed_rules(&rules_path),
            detail,
        });
    }

    let env_token = env::var("AXON_MCP_TOKEN").ok();
    let eff_token = token.or(env_token.as_deref());
    let target_url = mcp_url.unwrap_or(DEFAULT_MCP_URL);
    let handshake = probe_http_mcp_handshake(target_url, eff_token, timeout_ms);
    let all_configs_valid = hosts.iter().all(|h| h.config_valid);
    MultiHostInspectReport {
        schema_version: 1,
        ok: all_configs_valid && handshake.ok,
        hosts,
        mcp_handshake: Some(handshake),
    }
}

/// Render a compact human-readable summary of [`MultiHostInspectReport`].
pub fn render_multi_host_text(report: &MultiHostInspectReport) -> String {
    let mut out = String::new();
    for h in &report.hosts {
        let status = if !h.config_present {
            "absent"
        } else if h.config_valid {
            "ok"
        } else {
            "INVALID"
        };
        let rules = if h.managed_rules_present {
            "managed"
        } else {
            "none"
        };
        out.push_str(&format!(
            "[{}] config={status} rules={rules} ({})\n",
            h.host, h.detail
        ));
    }
    if let Some(ref hs) = report.mcp_handshake {
        let st = if hs.ok { "ok" } else { "FAIL" };
        out.push_str(&format!(
            "[mcp] {st} target={} init={} ping={} tools={} count={} latency={}ms\n",
            hs.target, hs.initialize_ok, hs.ping_ok, hs.tools_list_ok, hs.tool_count, hs.latency_ms
        ));
        if let Some(ref err) = hs.error {
            out.push_str(&format!("[mcp] error: {err}\n"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_loopback_handshake_without_leaking_auth_value() {
        let sentinel = "synth-unit-marker-98765";
        let probe = probe_http_mcp_handshake("http://example.com:4771/mcp", Some(sentinel), 500);
        assert!(!probe.ok);
        let err = probe.error.unwrap_or_default();
        assert!(err.contains("non-loopback"), "{err}");
        assert!(!err.contains(sentinel));
    }

    #[test]
    fn validates_jsonc_commented_config_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cfg = tmp.path().join("settings.json");
        fs::write(&cfg, "{\n // comment\n \"hooks\": {}\n}\n").unwrap();
        let (present, valid, _) = validate_jsonc_file(&cfg);
        assert!(present && valid);

        let bad = tmp.path().join("bad.json");
        fs::write(&bad, "{ /* unclosed").unwrap();
        let (bp, bv, _) = validate_jsonc_file(&bad);
        assert!(bp && !bv);
    }

    #[test]
    fn reports_handshake_failure_on_closed_loopback_port() {
        let probe = probe_http_mcp_handshake("http://127.0.0.1:1/mcp", None, 200);
        assert!(!probe.ok);
        assert!(!probe.initialize_ok);
        assert!(probe.error.is_some());
    }
}
