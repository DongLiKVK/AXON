//! IPv4-first socket ordering, `NO_PROXY` CIDR matching, and credential-safe HTTP/HTTPS proxy routing.

use std::fmt;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{OnceLock, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::PoolError;

/// Built-in loopback and RFC1918 bypass list applied unless explicitly overridden.
pub const DEFAULT_NO_PROXY: &str =
    "127.0.0.1,localhost,::1,192.168.0.0/16,10.0.0.0/8,172.16.0.0/12";

/// Proxy resolution mode configured via `pool.toml`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyMode {
    #[default]
    Env,
    Direct,
}

impl ProxyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::Direct => "direct",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "env" => Some(Self::Env),
            "direct" => Some(Self::Direct),
            _ => None,
        }
    }
}

/// Transport connection policy controlling IP family preference, connect timeout, and proxy usage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectPolicy {
    pub prefer_ipv4: bool,
    pub connect_timeout_ms: Option<u64>,
    pub proxy_mode: ProxyMode,
    pub no_proxy: String,
}

impl Default for ConnectPolicy {
    fn default() -> Self {
        Self {
            prefer_ipv4: true,
            connect_timeout_ms: None,
            proxy_mode: ProxyMode::Env,
            no_proxy: DEFAULT_NO_PROXY.to_string(),
        }
    }
}

impl ConnectPolicy {
    /// Return the configured per-address TCP connect timeout cap, if set.
    pub fn effective_connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout_ms
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis)
    }
}

fn global_connect_policy() -> &'static RwLock<ConnectPolicy> {
    static POLICY: OnceLock<RwLock<ConnectPolicy>> = OnceLock::new();
    POLICY.get_or_init(|| RwLock::new(ConnectPolicy::default()))
}

/// Read the active process-wide default [`ConnectPolicy`].
pub fn current_connect_policy() -> ConnectPolicy {
    global_connect_policy()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Install the process-wide default [`ConnectPolicy`] (called on daemon startup/reload).
pub fn set_default_connect_policy(policy: ConnectPolicy) {
    let mut guard = global_connect_policy()
        .write()
        .unwrap_or_else(|e| e.into_inner());
    *guard = policy;
}

/// Parsed HTTP/HTTPS proxy endpoint whose credentials are redacted from all `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyEndpoint {
    pub tls: bool,
    pub host: String,
    pub port: u16,
    pub auth_header_value: Option<String>,
}

impl fmt::Debug for ProxyEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyEndpoint")
            .field("tls", &self.tls)
            .field("host", &self.host)
            .field("port", &self.port)
            .field(
                "auth_header_value",
                &self.auth_header_value.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl ProxyEndpoint {
    pub fn host_unbracketed(&self) -> &str {
        self.host.trim_start_matches('[').trim_end_matches(']')
    }

    pub fn host_header(&self) -> String {
        let default_port = if self.tls { 443 } else { 80 };
        if self.port == default_port {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Credential-free `scheme://host:port` label safe for diagnostics and logs.
    pub fn redacted_label(&self) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}:{}", self.host, self.port)
    }
}

/// Routing outcome for an outbound connection attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyRoute {
    Direct,
    Proxy(ProxyEndpoint),
}

/// Stably reorder resolved socket addresses so IPv4 entries precede IPv6 when `prefer_ipv4` is set.
///
/// Prevents `localhost` dual-stack connections from stalling on unreachable `::1` before falling
/// back to `127.0.0.1`.
pub fn order_addrs_by_preference(addrs: &[SocketAddr], prefer_ipv4: bool) -> Vec<SocketAddr> {
    if !prefer_ipv4 {
        return addrs.to_vec();
    }
    let mut ordered = Vec::with_capacity(addrs.len());
    ordered.extend(addrs.iter().copied().filter(SocketAddr::is_ipv4));
    ordered.extend(addrs.iter().copied().filter(SocketAddr::is_ipv6));
    ordered
}

/// Return `true` when `(host, port)` matches any comma-separated rule in `no_proxy`.
///
/// Supports `*`, exact IPv4/IPv6 (bracketed or bare), IPv4 CIDR (`a.b.c.d/len`), optional `:port`
/// suffix, exact hostnames, and domain suffixes (`.example.com` or bare `example.com`).
pub fn host_matches_no_proxy(host: &str, port: u16, no_proxy: &str) -> bool {
    let target_host = normalize_host(host);
    if target_host.is_empty() {
        return false;
    }
    let target_ip = target_host.parse::<IpAddr>().ok();
    for raw_entry in no_proxy.split(',') {
        let entry = raw_entry.trim();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return true;
        }
        if let Some((net_ip, prefix)) = parse_ipv4_cidr(entry) {
            if let Some(IpAddr::V4(ip)) = target_ip
                && ipv4_in_cidr(ip, net_ip, prefix)
            {
                return true;
            }
            continue;
        }
        let (rule_host, rule_port) = split_host_and_port(entry);
        if let Some(rp) = rule_port
            && rp != port
        {
            continue;
        }
        let rule_norm = normalize_host(rule_host);
        if rule_norm.is_empty() {
            continue;
        }
        if let (Some(tip), Ok(rip)) = (target_ip, rule_norm.parse::<IpAddr>()) {
            if tip == rip {
                return true;
            }
            continue;
        }
        let suffix = rule_norm.strip_prefix('.').unwrap_or(&rule_norm);
        if target_host == suffix {
            return true;
        }
        if target_host.ends_with(suffix)
            && target_host.len() > suffix.len()
            && target_host.as_bytes()[target_host.len() - suffix.len() - 1] == b'.'
        {
            return true;
        }
    }
    false
}

/// Parse an `http://` or `https://` proxy URL (with optional `user[:pass]@` Basic auth).
pub fn parse_proxy_url(raw: &str) -> Result<ProxyEndpoint, String> {
    let trimmed = raw.trim();
    let (tls, rest) = if let Some(s) = trimmed.strip_prefix("https://") {
        (true, s)
    } else if let Some(s) = trimmed.strip_prefix("http://") {
        (false, s)
    } else {
        return Err("proxy URL must start with http:// or https://".into());
    };
    if trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err("proxy URL must not contain whitespace or control characters".into());
    }
    let authority = rest.split('/').next().unwrap_or("");
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, hp)) => (Some(u), hp),
        None => (None, authority),
    };
    if hostport.is_empty() {
        return Err("proxy URL is missing host".into());
    }
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = parse_proxy_host_port(hostport, default_port)?;
    let auth_header_value = userinfo
        .filter(|u| !u.is_empty())
        .map(|u| format!("Basic {}", base64_encode(u.as_bytes())));
    Ok(ProxyEndpoint {
        tls,
        host,
        port,
        auth_header_value,
    })
}

/// Resolve whether `(target_tls, target_host, target_port)` should connect directly or via proxy,
/// reading proxy variables through the supplied `get_env` lookup (pure and deterministic in tests).
pub fn resolve_proxy_route_from_env(
    target_tls: bool,
    target_host: &str,
    target_port: u16,
    policy: &ConnectPolicy,
    get_env: impl Fn(&str) -> Option<String>,
) -> Result<ProxyRoute, String> {
    if policy.proxy_mode == ProxyMode::Direct {
        return Ok(ProxyRoute::Direct);
    }
    let mut combined_no_proxy = policy.no_proxy.clone();
    for key in ["NO_PROXY", "no_proxy"] {
        if let Some(val) = get_env(key)
            && !val.trim().is_empty()
        {
            if !combined_no_proxy.is_empty() {
                combined_no_proxy.push(',');
            }
            combined_no_proxy.push_str(val.trim());
        }
    }
    if host_matches_no_proxy(target_host, target_port, &combined_no_proxy) {
        return Ok(ProxyRoute::Direct);
    }
    let keys: &[&str] = if target_tls {
        &["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]
    } else {
        &["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]
    };
    for key in keys {
        if let Some(val) = get_env(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return parse_proxy_url(trimmed).map(ProxyRoute::Proxy);
            }
        }
    }
    Ok(ProxyRoute::Direct)
}

/// Resolve proxy route using process environment variables.
pub fn resolve_proxy_route(
    target_tls: bool,
    target_host: &str,
    target_port: u16,
    policy: &ConnectPolicy,
) -> Result<ProxyRoute, String> {
    resolve_proxy_route_from_env(target_tls, target_host, target_port, policy, |k| {
        std::env::var(k).ok()
    })
}

/// Connect to the first reachable address in preference order with per-attempt connect timeout cap.
pub fn connect_any_addr_with_policy(
    addrs: &[SocketAddr],
    host_label: &str,
    policy: &ConnectPolicy,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<TcpStream, PoolError> {
    if addrs.is_empty() {
        return Err(PoolError::Http {
            status: None,
            message: format!("no address resolved for {host_label}"),
        });
    }
    let ordered = order_addrs_by_preference(addrs, policy.prefer_ipv4);
    let cap = policy.effective_connect_timeout();
    let mut last_err: Option<std::io::Error> = None;
    for (idx, addr) in ordered.iter().enumerate() {
        if cancel.load(Ordering::Acquire) {
            return Err(PoolError::Cancelled);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(PoolError::Timeout);
        }
        let left = (ordered.len() - idx) as u32;
        let fair_share = if left > 1 {
            (remaining / left).max(Duration::from_millis(1))
        } else {
            remaining
        };
        let attempt_timeout = match cap {
            Some(c) => fair_share.min(c).max(Duration::from_millis(1)),
            None => fair_share,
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
    let Some(err) = last_err else {
        return Err(PoolError::Http {
            status: None,
            message: format!("connect {host_label}: no address attempted"),
        });
    };
    if err.kind() == ErrorKind::TimedOut || Instant::now() >= deadline {
        Err(PoolError::Timeout)
    } else {
        Err(PoolError::Http {
            status: None,
            message: format!("connect {host_label}: {err}"),
        })
    }
}

/// Establish a plain TCP connection to `proxy` (applying IPv4 preference and connect timeout).
pub(crate) fn connect_to_proxy(
    proxy: &ProxyEndpoint,
    policy: &ConnectPolicy,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<TcpStream, PoolError> {
    if proxy.tls {
        return Err(PoolError::Tls(format!(
            "HTTPS proxy endpoint {} is not supported yet",
            proxy.redacted_label()
        )));
    }
    let addrs: Vec<SocketAddr> = (proxy.host_unbracketed(), proxy.port)
        .to_socket_addrs()
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!("resolve proxy {}: {e}", proxy.redacted_label()),
        })?
        .collect();
    connect_any_addr_with_policy(&addrs, &proxy.redacted_label(), policy, deadline, cancel)
}

/// Establish an HTTP `CONNECT` tunnel through `proxy` to `(target_host, target_port)`.
///
/// Diagnostics never include `proxy.auth_header_value` or raw proxy credentials.
pub(crate) fn open_proxy_connect_tunnel(
    proxy: &ProxyEndpoint,
    target_host: &str,
    target_port: u16,
    policy: &ConnectPolicy,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<TcpStream, PoolError> {
    let mut tcp = connect_to_proxy(proxy, policy, deadline, cancel)?;
    let _ = tcp.set_nodelay(true);
    let rem = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1));
    let _ = tcp.set_read_timeout(Some(rem));
    let _ = tcp.set_write_timeout(Some(rem));

    let formatted_host = if target_host.contains(':') && !target_host.starts_with('[') {
        format!("[{target_host}]")
    } else {
        target_host.to_string()
    };
    let mut req = format!(
        "CONNECT {formatted_host}:{target_port} HTTP/1.1\r\nHost: {formatted_host}:{target_port}\r\nProxy-Connection: keep-alive\r\n"
    );
    if let Some(auth) = &proxy.auth_header_value {
        req.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
    }
    req.push_str("\r\n");
    tcp.write_all(req.as_bytes())
        .and_then(|()| tcp.flush())
        .map_err(|e| PoolError::Http {
            status: None,
            message: format!(
                "proxy CONNECT write via {} failed: {e}",
                proxy.redacted_label()
            ),
        })?;

    let mut reader = BufReader::new(tcp);
    let mut status_line = String::new();
    let n = read_header_line(&mut reader, &mut status_line, deadline, cancel)?;
    if n == 0 {
        return Err(PoolError::Http {
            status: None,
            message: format!(
                "proxy {} closed CONNECT response unexpectedly",
                proxy.redacted_label()
            ),
        });
    }
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            PoolError::InvalidResponse(format!(
                "invalid CONNECT status line from proxy {}",
                proxy.redacted_label()
            ))
        })?;
    loop {
        let mut line = String::new();
        let read = read_header_line(&mut reader, &mut line, deadline, cancel)?;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }
    if !(200..300).contains(&status) {
        return Err(PoolError::Http {
            status: Some(status),
            message: format!(
                "proxy CONNECT via {} failed with status {status}",
                proxy.redacted_label()
            ),
        });
    }
    Ok(reader.into_inner())
}

fn read_header_line<R: Read>(
    reader: &mut BufReader<R>,
    out: &mut String,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<usize, PoolError> {
    loop {
        if cancel.load(Ordering::Acquire) {
            return Err(PoolError::Cancelled);
        }
        if Instant::now() >= deadline {
            return Err(PoolError::Timeout);
        }
        match reader.read_line(out) {
            Ok(n) => {
                if out.len() > 16 * 1024 {
                    return Err(PoolError::InvalidResponse(
                        "proxy CONNECT header line too large".into(),
                    ));
                }
                return Ok(n);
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
                    message: format!("proxy CONNECT read failed: {e}"),
                });
            }
        }
    }
}

fn normalize_host(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase()
}

fn split_host_and_port(entry: &str) -> (&str, Option<u16>) {
    if let Some(rest) = entry.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        let host = &entry[..=end + 1];
        let port = rest[end + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok());
        return (host, port);
    }
    if entry.matches(':').count() == 1
        && let Some((h, p)) = entry.rsplit_once(':')
        && let Ok(port) = p.parse::<u16>()
    {
        return (h, Some(port));
    }
    (entry, None)
}

fn parse_ipv4_cidr(entry: &str) -> Option<(Ipv4Addr, u8)> {
    let (ip_str, prefix_str) = entry.split_once('/')?;
    let ip = ip_str.trim().parse::<Ipv4Addr>().ok()?;
    let prefix = prefix_str.trim().parse::<u8>().ok()?;
    (prefix <= 32).then_some((ip, prefix))
}

fn ipv4_in_cidr(addr: Ipv4Addr, net: Ipv4Addr, prefix: u8) -> bool {
    let mask = if prefix == 0 {
        0u32
    } else {
        !0u32 << (32 - prefix)
    };
    (u32::from(addr) & mask) == (u32::from(net) & mask)
}

fn parse_proxy_host_port(hostport: &str, default_port: u16) -> Result<(String, u16), String> {
    if hostport.starts_with('[') {
        let Some(end) = hostport.find(']') else {
            return Err("unterminated IPv6 proxy host".into());
        };
        let host = hostport[..=end].to_string();
        let after = &hostport[end + 1..];
        let port = if after.is_empty() {
            default_port
        } else if let Some(p) = after.strip_prefix(':') {
            p.parse::<u16>()
                .map_err(|_| "invalid proxy port".to_string())?
        } else {
            return Err("invalid characters after IPv6 proxy host".into());
        };
        Ok((host, port))
    } else if let Some((h, p)) = hostport.rsplit_once(':') {
        if h.contains(':') {
            return Err("IPv6 proxy literals must be bracketed".into());
        }
        let port = p
            .parse::<u16>()
            .map_err(|_| "invalid proxy port".to_string())?;
        Ok((h.to_string(), port))
    } else {
        Ok((hostport.to_string(), default_port))
    }
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
#[path = "http_connect_policy_tests.rs"]
mod tests;
