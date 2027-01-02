//! Loopback HTTP/1.1 client for delegating compute-pool and OpenAI gateway calls from Axon to Miton.
//!
//! When Axon runs with `--miton-url`, it never holds provider API keys and forwards:
//! - `GET /v1/models` and `POST /v1/chat/completions`
//! - Read-only transition proxies `GET /v1/compute/*` and `GET /api/endpoints`
//!   (annotated with `X-Axon-Deprecated-Proxy: use-miton`).
//!
//! If Miton is unreachable, Axon returns an explicit sanitized `503 miton_unreachable`
//! without crashing or corrupting `axon.db`, and automatically recovers on the next
//! request once Miton restarts.

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use axon_pool_transport::PoolError;
use axon_pool_transport::http::parse_endpoint_url;
use serde_json::json;

use super::http_api::{send_json_response_with_headers, send_raw_response};

const MITON_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const MITON_IO_TIMEOUT: Duration = Duration::from_secs(90);

/// Loopback client bound to a standalone Miton process.
#[derive(Debug, Clone)]
pub(crate) struct MitonClient {
    host: String,
    port: u16,
    bearer_token: Option<String>,
}

/// Raw HTTP response returned by Miton.
#[derive(Debug, Clone)]
pub(crate) struct MitonProxyResponse {
    pub(crate) status: u16,
    pub(crate) reason: String,
    pub(crate) content_type: String,
    pub(crate) idempotent_replay: bool,
    pub(crate) body: Vec<u8>,
}

impl MitonClient {
    pub(crate) fn from_url_and_token_file(
        raw_url: &str,
        token_file: Option<&Path>,
    ) -> Result<Self, PoolError> {
        let parsed = parse_endpoint_url(raw_url)
            .map_err(|e| PoolError::InvalidConfig(format!("invalid --miton-url `{raw_url}`: {e}")))?;
        if parsed.tls {
            return Err(PoolError::InvalidConfig(
                "miton Phase 1 client only supports loopback plaintext transport".to_string(),
            ));
        }
        let host = parsed
            .host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let is_loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .map(|ip| ip.is_loopback())
                .unwrap_or(false);
        if !is_loopback {
            return Err(PoolError::InvalidConfig(format!(
                "--miton-url host `{host}` must be a loopback address"
            )));
        }
        let bearer_token = match token_file {
            Some(path) => {
                let raw = fs::read_to_string(path).map_err(|e| {
                    PoolError::InvalidConfig(format!(
                        "failed reading --miton-token-file {}: {e}",
                        path.display()
                    ))
                })?;
                let trimmed = raw.trim().to_string();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                }
            }
            None => None,
        };
        Ok(Self {
            host,
            port: parsed.port,
            bearer_token,
        })
    }

    pub(crate) fn forward(
        &self,
        method: &str,
        path_and_query: &str,
        incoming_headers: &HashMap<String, String>,
        body: &[u8],
    ) -> Result<MitonProxyResponse, String> {
        let addrs: Vec<SocketAddr> = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|e| format!("resolve miton {}:{}: {e}", self.host, self.port))?
            .collect();
        let Some(addr) = addrs.first().copied() else {
            return Err(format!("no socket address for miton {}:{}", self.host, self.port));
        };
        let mut stream = TcpStream::connect_timeout(&addr, MITON_CONNECT_TIMEOUT)
            .map_err(|e| format!("connect miton {addr} failed: {e}"))?;
        let _ = stream.set_read_timeout(Some(MITON_IO_TIMEOUT));
        let _ = stream.set_write_timeout(Some(MITON_IO_TIMEOUT));
        let _ = stream.set_nodelay(true);

        let mut req = format!(
            "{method} {path_and_query} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\nContent-Length: {}\r\n",
            self.host,
            self.port,
            body.len()
        );
        if let Some(ct) = incoming_headers.get("content-type") {
            req.push_str("Content-Type: ");
            req.push_str(ct);
            req.push_str("\r\n");
        } else if !body.is_empty() {
            req.push_str("Content-Type: application/json\r\n");
        }

        // Attach configured Miton token (preferred) or forward caller Authorization header.
        if let Some(tok) = self.bearer_token.as_deref() {
            req.push_str("Authorization: Bearer ");
            req.push_str(tok);
            req.push_str("\r\n");
        } else if let Some(auth) = incoming_headers.get("authorization") {
            req.push_str("Authorization: ");
            req.push_str(auth);
            req.push_str("\r\n");
        }

        // Forward Synoe governance headers & idempotency key.
        for (hdr_lower, hdr_canon) in [
            ("x-synoe-caller", "X-Synoe-Caller"),
            ("x-synoe-job-id", "X-Synoe-Job-Id"),
            ("x-synoe-cost-tier", "X-Synoe-Cost-Tier"),
            ("x-synoe-budget-cap", "X-Synoe-Budget-Cap"),
            ("idempotency-key", "Idempotency-Key"),
        ] {
            if let Some(val) = incoming_headers.get(hdr_lower) {
                req.push_str(hdr_canon);
                req.push_str(": ");
                req.push_str(val);
                req.push_str("\r\n");
            }
        }
        if !incoming_headers.contains_key("x-synoe-caller") {
            req.push_str("X-Synoe-Caller: axon-daemon\r\n");
        }
        req.push_str("\r\n");

        stream
            .write_all(req.as_bytes())
            .map_err(|e| format!("write miton headers failed: {e}"))?;
        if !body.is_empty() {
            stream
                .write_all(body)
                .map_err(|e| format!("write miton body failed: {e}"))?;
        }
        let _ = stream.flush();

        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .map_err(|e| format!("read miton response failed: {e}"))?;
        let Some(header_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
            return Err("malformed response from miton".to_string());
        };
        let head = String::from_utf8_lossy(&raw[..header_end]);
        let mut lines = head.lines();
        let status_line = lines.next().unwrap_or("");
        let mut parts = status_line.splitn(3, ' ');
        let _proto = parts.next();
        let status: u16 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("invalid miton status line: {status_line}"))?;
        let reason = parts.next().unwrap_or("OK").to_string();

        let mut content_type = "application/json; charset=utf-8".to_string();
        let mut idempotent_replay = false;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let kl = k.trim().to_ascii_lowercase();
                if kl == "content-type" {
                    content_type = v.trim().to_string();
                } else if kl == "x-miton-idempotent-replay"
                    && v.trim().eq_ignore_ascii_case("true")
                {
                    idempotent_replay = true;
                }
            }
        }
        let resp_body = raw[header_end + 4..].to_vec();
        Ok(MitonProxyResponse {
            status,
            reason,
            content_type,
            idempotent_replay,
            body: resp_body,
        })
    }
}

/// Intercept Miton-delegated routes in `axon-pool-daemon` when `--miton-url` is configured.
pub(crate) fn try_handle_miton_proxy(
    method: &str,
    route_path: &str,
    raw_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    client: &MitonClient,
) -> bool {
    let is_openai = matches!(
        (method, route_path),
        ("GET", "/v1/models") | ("POST", "/v1/chat/completions")
    );
    let is_deprecated_readonly = method == "GET"
        && (route_path == "/api/endpoints" || route_path.starts_with("/v1/compute/"));

    if !is_openai && !is_deprecated_readonly {
        return false;
    }

    match client.forward(method, raw_path, headers, body) {
        Ok(resp) => {
            let mut extra = String::from("Cache-Control: no-store\r\n");
            if is_deprecated_readonly {
                extra.push_str("X-Axon-Deprecated-Proxy: use-miton\r\n");
            }
            if resp.idempotent_replay {
                extra.push_str("X-Miton-Idempotent-Replay: true\r\n");
            }
            send_raw_response(
                stream,
                resp.status,
                &resp.reason,
                &resp.content_type,
                &extra,
                &resp.body,
            );
        }
        Err(detail) => {
            send_json_response_with_headers(
                stream,
                503,
                "Service Unavailable",
                "Cache-Control: no-store\r\n",
                &json!({
                    "ok": false,
                    "error": {
                        "message": "miton service unreachable",
                        "type": "server_error",
                        "code": "miton_unreachable",
                        "detail": detail,
                    }
                }),
            );
        }
    }
    true
}
