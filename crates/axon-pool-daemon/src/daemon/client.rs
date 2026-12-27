use std::fs;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};

use axon_pool_transport::PoolError;

use super::{DaemonRuntimeMeta, runtime_meta_path};

/// Query `GET /health` on `127.0.0.1:<port>`.
pub fn query_daemon_health(port: u16) -> Result<Value, PoolError> {
    loopback_http_json(port, "GET", "/health", None, None)
}

/// Query `GET /api/status` on `127.0.0.1:<port>`.
pub fn query_daemon_status(port: u16) -> Result<Value, PoolError> {
    loopback_http_json(port, "GET", "/api/status", None, None)
}

/// Validate and deduplicate job IDs for `GET /api/jobs/wait` (1..=32 ASCII `[A-Za-z0-9_-]+` IDs).
pub fn validate_wait_job_ids(job_ids: &[String]) -> Result<Vec<String>, PoolError> {
    let mut unique = Vec::new();
    for raw in job_ids {
        let id = raw.trim();
        if id.is_empty() {
            return Err(PoolError::InvalidRequest("job id must not be empty".into()));
        }
        if !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(PoolError::InvalidRequest(format!(
                "invalid job id `{id}`: only ASCII alphanumeric, `_`, and `-` are allowed"
            )));
        }
        if !unique.iter().any(|existing: &String| existing == id) {
            unique.push(id.to_string());
        }
    }
    if unique.is_empty() {
        return Err(PoolError::InvalidRequest(
            "ids must contain at least 1 job id".into(),
        ));
    }
    if unique.len() > 32 {
        return Err(PoolError::InvalidRequest(format!(
            "ids must contain at most 32 unique job ids (got {})",
            unique.len()
        )));
    }
    Ok(unique)
}

/// Long-poll `GET /api/jobs/wait` on `127.0.0.1:<port>` until any/all tracked jobs reach a terminal state.
pub fn wait_daemon_jobs(
    port: u16,
    job_ids: &[String],
    wait_all: bool,
    timeout_ms: u64,
) -> Result<Value, PoolError> {
    let clean_ids = validate_wait_job_ids(job_ids)?;
    let mode = if wait_all { "all" } else { "any" };
    let clamped = timeout_ms.min(600_000);
    let path = format!(
        "/api/jobs/wait?ids={}&mode={mode}&timeoutMs={clamped}",
        clean_ids.join(",")
    );
    loopback_http_json_with_timeout(
        port,
        "GET",
        &path,
        None,
        None,
        Duration::from_millis(clamped.saturating_add(15_000)),
    )
}

/// Request graceful `POST /shutdown` with an optional drain timeout (`0..=30_000` ms)
/// using the `controlToken` stored in `daemon-<port>.json`.
pub fn request_daemon_shutdown_with_drain(
    port: u16,
    state_dir: &Path,
    drain_ms: u64,
) -> Result<Value, PoolError> {
    let meta_path = runtime_meta_path(state_dir, port);
    let raw = fs::read_to_string(&meta_path)
        .map_err(|e| PoolError::Daemon(format!("cannot read daemon metadata: {e}")))?;
    let meta: DaemonRuntimeMeta = serde_json::from_str(&raw)?;
    loopback_http_json(
        port,
        "POST",
        "/shutdown",
        Some(&meta.control_token),
        Some(&json!({"drainMs": drain_ms.min(30_000)})),
    )
}

/// Request graceful `POST /shutdown` using the `controlToken` stored in `daemon-<port>.json`.
pub fn request_daemon_shutdown(port: u16, state_dir: &Path) -> Result<Value, PoolError> {
    request_daemon_shutdown_with_drain(port, state_dir, 0)
}

fn loopback_http_json(
    port: u16,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: Option<&Value>,
) -> Result<Value, PoolError> {
    loopback_http_json_with_timeout(
        port,
        method,
        path,
        bearer_token,
        body,
        Duration::from_secs(5),
    )
}

fn loopback_http_json_with_timeout(
    port: u16,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: Option<&Value>,
    read_timeout: Duration,
) -> Result<Value, PoolError> {
    let addr = ("127.0.0.1", port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| PoolError::Daemon("failed resolving loopback".into()))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .map_err(|e| PoolError::Daemon(format!("connect 127.0.0.1:{port}: {e}")))?;
    let _ = stream.set_read_timeout(Some(read_timeout));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let body_bytes = match body {
        Some(v) => serde_json::to_vec(v)?,
        None => Vec::new(),
    };
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body_bytes.len()
    );
    if !body_bytes.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(tok) = bearer_token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    if !body_bytes.is_empty() {
        stream.write_all(&body_bytes)?;
    }
    stream.flush()?;

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp)?;
    let Some(split) = resp.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(PoolError::Daemon("invalid HTTP response".into()));
    };
    let status_line = std::str::from_utf8(&resp[..split])
        .unwrap_or("")
        .lines()
        .next()
        .unwrap_or("");
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let parsed: Value = serde_json::from_slice(&resp[split + 4..])?;
    if !(200..300).contains(&code) {
        return Err(PoolError::Daemon(format!(
            "daemon returned HTTP {code}: {}",
            parsed
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("request rejected")
        )));
    }
    Ok(parsed)
}
