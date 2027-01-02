//! Standalone Miton compute-pool, routing, budget, and OpenAI-compatible gateway daemon.
//!
//! Phase 1 architecture boundary:
//! - Owns `miton.db` (slot health, dispatch ledger, budget ledger, AECP compute pool tables).
//! - Owns `pool.toml` & `secrets.toml` (provider API keys never leave Miton).
//! - Zero dependency on `axon-pool-worktree`, `axon-sandbox`, `axon-swarm`, or `axon-pool-scheduler`.
//! - Pure `std::net::TcpListener` + OS threads (zero `unsafe`, zero tokio).

pub mod admin;
pub mod gateway;
pub mod probe;
pub mod server;

use std::env;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use probe::{ProbeClassification, ProbeOutcome, probe_endpoint};
pub use server::{MitonHandle, MitonRuntimeMeta, serve_miton, start_miton_server};

pub const DEFAULT_MITON_HOST: &str = "127.0.0.1";
pub const DEFAULT_MITON_PORT: u16 = 4772;

/// Current wall-clock time in milliseconds since UNIX epoch.
pub fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Configuration for starting the standalone `miton` loopback daemon.
#[derive(Debug, Clone)]
pub struct MitonOptions {
    pub host: String,
    pub port: u16,
    pub state_dir: PathBuf,
    pub config_path: PathBuf,
    pub db_path: PathBuf,
    pub secrets_path: PathBuf,
    pub auth_token: Option<String>,
    pub probe_interval_secs: u64,
    pub probe_on_start: bool,
}

impl MitonOptions {
    pub fn default_state_dir() -> PathBuf {
        env::var_os("USERPROFILE")
            .or_else(|| env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".axon-rs")
    }

    pub fn for_state_dir(state_dir: PathBuf, port: u16) -> Self {
        let config_path = state_dir.join("pool.toml");
        let db_path = state_dir.join("miton.db");
        let secrets_path = state_dir.join("secrets.toml");
        Self {
            host: DEFAULT_MITON_HOST.to_string(),
            port,
            state_dir,
            config_path,
            db_path,
            secrets_path,
            auth_token: None,
            probe_interval_secs: 0,
            probe_on_start: false,
        }
    }
}

/// Runtime metadata path at `<state_dir>/miton-<port>.json`.
pub fn runtime_meta_path(state_dir: &Path, port: u16) -> PathBuf {
    state_dir.join(format!("miton-{port}.json"))
}

/// Result of `GET /health` against a running Miton daemon.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MitonHealthResponse {
    pub ok: bool,
    pub service: String,
    pub version: String,
    pub port: u16,
    pub miton_db_path: String,
    pub active_slots: usize,
    pub healthy_slots: usize,
    pub pruned_orphan_slots: usize,
    pub started_at_ms: u64,
}

/// Send a simple loopback HTTP/1.1 request and return `(status_code, body_bytes)`.
pub fn loopback_http_request(
    host: &str,
    port: u16,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
    timeout: Duration,
) -> Result<(u16, Vec<u8>), String> {
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .map_err(|e| format!("invalid loopback address {host}:{port}: {e}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|e| format!("connect {addr} failed: {e}"))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write headers failed: {e}"))?;
    if !body.is_empty() {
        stream
            .write_all(body)
            .map_err(|e| format!("write body failed: {e}"))?;
    }
    let _ = stream.flush();

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response failed: {e}"))?;
    let Some(header_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err("malformed HTTP response (missing header terminator)".to_string());
    };
    let head = String::from_utf8_lossy(&raw[..header_end]);
    let status_line = head.lines().next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("invalid HTTP status line: {status_line}"))?;
    let resp_body = raw[header_end + 4..].to_vec();
    Ok((status, resp_body))
}

/// Query `GET /health` on a running Miton daemon.
pub fn query_miton_health(host: &str, port: u16) -> Result<Value, String> {
    let (status, body) = loopback_http_request(
        host,
        port,
        "GET",
        "/health",
        &[],
        &[],
        Duration::from_secs(3),
    )?;
    if status != 200 {
        return Err(format!("miton /health returned HTTP {status}"));
    }
    serde_json::from_slice(&body).map_err(|e| format!("invalid /health JSON: {e}"))
}

/// Request graceful shutdown via `POST /shutdown`.
pub fn request_miton_shutdown(host: &str, port: u16, control_token: &str) -> Result<(), String> {
    let auth = format!("Bearer {control_token}");
    let (status, _) = loopback_http_request(
        host,
        port,
        "POST",
        "/shutdown",
        &[("Authorization", &auth)],
        b"{}",
        Duration::from_secs(5),
    )?;
    if status != 200 {
        return Err(format!("miton /shutdown returned HTTP {status}"));
    }
    Ok(())
}
