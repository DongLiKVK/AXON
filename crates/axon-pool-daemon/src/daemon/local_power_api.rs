//! Loopback proxy routes for local LAN GPU cluster power status and actions.
//!
//! Never hardcodes private IPs or node names; gateway origins are derived strictly
//! from configured `EndpointConfig.base_url` entries marked with
//! `allow_private_network = true` and capability `"local-gpu"`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConnection, StreamOwned};
use serde::Deserialize;
use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::wall_now_ms;
use axon_pool_transport::config::{
    EndpointConfig, is_loopback_host, is_metadata_ip, validate_endpoint_url,
};
use axon_pool_transport::http::{ParsedUrl, build_tls_config, parse_endpoint_url};

use super::super::DaemonState;
use super::{
    check_ui_or_control_auth, decode_chunked, percent_decode_path_segment,
    send_json_response_with_headers,
};

const POWER_STATUS_ROUTE: &str = "/api/endpoints/power-status";
const POWER_STATUS_TTL: Duration = Duration::from_secs(2);
const STATUS_TIMEOUT: Duration = Duration::from_millis(2_500);
const ACTION_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_GATEWAY_BODY_BYTES: usize = 256 * 1024;
const MAX_POWER_ACTION_BODY_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct GatewayOrigin {
    tls: bool,
    host: String,
    port: u16,
}

impl GatewayOrigin {
    fn from_parsed(p: &ParsedUrl) -> Self {
        Self {
            tls: p.tls,
            host: p.host.clone(),
            port: p.port,
        }
    }

    fn host_header(&self) -> String {
        let default_port = if self.tls { 443 } else { 80 };
        if self.port == default_port {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

struct CachedStatus {
    fetched_at: Instant,
    checked_at_ms: u64,
    payload: Value,
}

struct GatewayFetchResult {
    result: Result<Value, String>,
    checked_at_ms: u64,
    probe: Option<(u16, String)>,
}

fn status_cache() -> &'static Mutex<HashMap<String, CachedStatus>> {
    static CACHE: OnceLock<Mutex<HashMap<String, CachedStatus>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn clear_status_cache() {
    let mut guard = status_cache().lock().unwrap_or_else(|e| e.into_inner());
    guard.clear();
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PowerActionRequest {
    action: String,
    #[serde(default)]
    force: bool,
}

fn send_no_store_json(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "Cache-Control: no-store\r\n", body);
}

fn has_fresh_query(raw_path: &str) -> bool {
    let Some((_, query)) = raw_path.split_once('?') else {
        return false;
    };
    query.split('&').any(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        k == "fresh" && matches!(v.trim(), "1" | "true" | "yes")
    })
}

fn parse_power_action_endpoint_id(route_path: &str) -> Option<&str> {
    let rest = route_path
        .strip_prefix("/api/endpoints/")?
        .strip_suffix("/power")?;
    if rest.is_empty() || rest.contains('/') {
        None
    } else {
        Some(rest)
    }
}

fn redact_msg(raw: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(raw);
    redacted
}

fn sanitize_gateway_url(base_url: &str) -> Result<GatewayOrigin, String> {
    validate_endpoint_url(base_url, true)?;
    let parsed = parse_endpoint_url(base_url)?;
    Ok(GatewayOrigin::from_parsed(&parsed))
}

fn resolve_safe_addrs(origin: &GatewayOrigin) -> Result<Vec<SocketAddr>, String> {
    let host_unbracketed = origin.host.trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<SocketAddr> = (host_unbracketed, origin.port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {}: {e}", origin.host_header()))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("no address resolved for {}", origin.host_header()));
    }
    let explicit_loopback = is_loopback_host(&format!(
        "{}://{}",
        if origin.tls { "https" } else { "http" },
        origin.host_header()
    ));
    for addr in &addrs {
        let ip = addr.ip();
        if is_metadata_ip(ip) {
            return Err(format!("resolved cloud metadata IP `{ip}` is blocked"));
        }
        let _ = explicit_loopback;
    }
    Ok(addrs)
}

fn connect_gateway_stream(origin: &GatewayOrigin, timeout: Duration) -> Result<TcpStream, String> {
    let addrs = resolve_safe_addrs(origin)?;
    let deadline = Instant::now() + timeout;
    let mut last_err = None;
    for (idx, addr) in addrs.iter().enumerate() {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("gateway connection timed out".to_string());
        }
        let left = (addrs.len() - idx) as u32;
        let step = (rem / left).max(Duration::from_millis(1));
        match TcpStream::connect_timeout(addr, step) {
            Ok(sock) => {
                let _ = sock.set_read_timeout(Some(rem));
                let _ = sock.set_write_timeout(Some(rem));
                let _ = sock.set_nodelay(true);
                return Ok(sock);
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(format!(
        "connect {}: {}",
        origin.host_header(),
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "unreachable".to_string())
    ))
}

fn read_http_response_bounded(
    reader: &mut dyn Read,
    deadline: Instant,
) -> Result<(u16, Value), String> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;

    loop {
        if Instant::now() >= deadline {
            return Err("gateway response timed out".to_string());
        }
        let n = match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("gateway read failed: {e}")),
        };
        if buf.len() + n > MAX_GATEWAY_BODY_BYTES + 16 * 1024 {
            return Err("gateway response exceeded size limit".to_string());
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let h_end = pos + 4;
            let head = std::str::from_utf8(&buf[..pos])
                .map_err(|_| "invalid UTF-8 response headers".to_string())?;
            for line in head.split("\r\n").skip(1) {
                if let Some((k, v)) = line.split_once(':') {
                    let lk = k.trim().to_ascii_lowercase();
                    if lk == "content-length" {
                        content_length = v.trim().parse::<usize>().ok();
                    } else if lk == "transfer-encoding"
                        && v.to_ascii_lowercase().contains("chunked")
                    {
                        is_chunked = true;
                    }
                }
            }
            header_end = Some(h_end);
        }
        if let Some(h_end) = header_end
            && let Some(cl) = content_length
            && buf.len() >= h_end + cl
        {
            break;
        }
    }

    let h_end = header_end.ok_or_else(|| "incomplete HTTP response headers".to_string())?;
    let head = std::str::from_utf8(&buf[..h_end - 4])
        .map_err(|_| "invalid UTF-8 response headers".to_string())?;
    let status_line = head.split("\r\n").next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| "invalid HTTP status line from gateway".to_string())?;
    let raw_body = if is_chunked {
        decode_chunked(&buf[h_end..])?
    } else if let Some(cl) = content_length {
        if buf.len() < h_end + cl {
            return Err("truncated gateway response body".to_string());
        }
        buf[h_end..h_end + cl].to_vec()
    } else {
        buf[h_end..].to_vec()
    };
    if raw_body.len() > MAX_GATEWAY_BODY_BYTES {
        return Err("gateway response body exceeded 256 KiB".to_string());
    }
    let json_val = if raw_body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice::<Value>(&raw_body)
            .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&raw_body).chars().take(512).collect::<String>()}))
    };
    Ok((status, json_val))
}

fn gateway_http_json(
    origin: &GatewayOrigin,
    method: &str,
    path: &str,
    body: Option<&Value>,
    timeout: Duration,
) -> Result<(u16, Value), String> {
    let deadline = Instant::now() + timeout;
    let body_bytes = match body {
        Some(v) => serde_json::to_vec(v).map_err(|e| format!("serialize body: {e}"))?,
        None => Vec::new(),
    };
    let req = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            origin.host_header(),
            body_bytes.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n\r\n",
            origin.host_header()
        )
    };
    let sock = connect_gateway_stream(origin, timeout)?;
    if origin.tls {
        let cfg = build_tls_config().map_err(|e| e.to_string())?;
        let host_unbracketed = origin
            .host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let server_name = ServerName::try_from(host_unbracketed)
            .map_err(|_| "invalid TLS server name".to_string())?;
        let conn = ClientConnection::new(cfg, server_name)
            .map_err(|e| format!("TLS handshake init: {e}"))?;
        let mut tls = StreamOwned::new(conn, sock);
        tls.write_all(req.as_bytes())
            .and_then(|()| tls.write_all(&body_bytes))
            .and_then(|()| tls.flush())
            .map_err(|e| format!("gateway TLS write failed: {e}"))?;
        let rem = deadline.saturating_duration_since(Instant::now());
        let _ = tls.sock.set_read_timeout(Some(rem));
        read_http_response_bounded(&mut tls, deadline)
    } else {
        let mut plain = sock;
        plain
            .write_all(req.as_bytes())
            .and_then(|()| plain.write_all(&body_bytes))
            .and_then(|()| plain.flush())
            .map_err(|e| format!("gateway write failed: {e}"))?;
        let rem = deadline.saturating_duration_since(Instant::now());
        let _ = plain.set_read_timeout(Some(rem));
        read_http_response_bounded(&mut plain, deadline)
    }
}

fn fetch_gateway_status_cached(origin: &GatewayOrigin, force_fresh: bool) -> GatewayFetchResult {
    let key = format!(
        "{}://{}",
        if origin.tls { "https" } else { "http" },
        origin.host_header()
    );
    if !force_fresh {
        let guard = status_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.get(&key)
            && entry.fetched_at.elapsed() < POWER_STATUS_TTL
        {
            return GatewayFetchResult {
                result: Ok(entry.payload.clone()),
                checked_at_ms: entry.checked_at_ms,
                probe: None,
            };
        }
    }
    let checked_at_ms = wall_now_ms();
    match gateway_http_json(origin, "GET", "/cluster/status", None, STATUS_TIMEOUT) {
        Ok((200, payload)) => {
            let raw_body = payload.to_string();
            let mut guard = status_cache().lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                key,
                CachedStatus {
                    fetched_at: Instant::now(),
                    checked_at_ms,
                    payload: payload.clone(),
                },
            );
            GatewayFetchResult {
                result: Ok(payload),
                checked_at_ms,
                probe: Some((200, raw_body)),
            }
        }
        Ok((status, payload)) => {
            let raw_body = payload.to_string();
            let msg = payload
                .get("error")
                .and_then(|e| e.get("message").or(Some(e)))
                .and_then(Value::as_str)
                .unwrap_or("unexpected status from gateway");
            GatewayFetchResult {
                result: Err(redact_msg(&format!("HTTP {status}: {msg}"))),
                checked_at_ms,
                probe: Some((status, raw_body)),
            }
        }
        Err(err) => GatewayFetchResult {
            result: Err(redact_msg(&err)),
            checked_at_ms,
            probe: None,
        },
    }
}

fn derive_pending_action(node_actions: &[Option<String>]) -> Option<&'static str> {
    if node_actions.iter().any(|a| a.as_deref() == Some("reboot")) {
        Some("reboot")
    } else if node_actions
        .iter()
        .any(|a| a.as_deref() == Some("poweroff"))
    {
        Some("poweroff")
    } else if node_actions.iter().any(|a| a.as_deref() == Some("wake")) {
        Some("wake")
    } else {
        None
    }
}

fn summarize_endpoint_power(ep: &EndpointConfig, gateway_res: &Result<Value, String>) -> Value {
    let payload = match gateway_res {
        Ok(v) => v,
        Err(err) => {
            return json!({
                "supported": true,
                "reachable": false,
                "model": ep.model,
                "preferredNodes": [],
                "onlineNodes": [],
                "nodeDetails": [],
                "inFlight": 0,
                "pendingAction": Value::Null,
                "state": "unreachable",
                "error": err,
            });
        }
    };

    let online_map = payload.get("online_nodes").and_then(Value::as_object);
    let global_pending = payload.get("pending_ops").and_then(Value::as_object);
    let pool = payload
        .get("pools")
        .and_then(Value::as_object)
        .and_then(|p| p.get(&ep.model))
        .and_then(Value::as_object);

    let Some(pool) = pool else {
        return json!({
            "supported": true,
            "reachable": true,
            "model": ep.model,
            "preferredNodes": [],
            "onlineNodes": [],
            "nodeDetails": [],
            "inFlight": 0,
            "pendingAction": Value::Null,
            "state": "unknown",
            "error": format!("网关未声明模型 {}", ep.model),
        });
    };

    let preferred: Vec<String> = pool
        .get("preferred")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let pool_pending = pool.get("pending_ops").and_then(Value::as_object);

    let mut online_nodes = Vec::new();
    let mut node_details = Vec::new();
    let mut actions = Vec::new();
    let mut total_in_flight = 0u64;

    for node in &preferred {
        let info = online_map
            .and_then(|m| m.get(node))
            .and_then(Value::as_object);
        let online = info.is_some();
        let in_flight = info
            .and_then(|i| i.get("in_flight"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let gpu = info
            .and_then(|i| i.get("gpu"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let pending_action = pool_pending
            .and_then(|m| m.get(node))
            .or_else(|| global_pending.and_then(|m| m.get(node)))
            .and_then(|op| op.get("action"))
            .and_then(Value::as_str)
            .map(str::to_string);

        if online {
            online_nodes.push(node.clone());
        }
        total_in_flight = total_in_flight.saturating_add(in_flight);
        actions.push(pending_action.clone());
        node_details.push(json!({
            "node": node,
            "online": online,
            "gpu": gpu,
            "inFlight": in_flight,
            "pendingAction": pending_action,
        }));
    }

    let pending_action = derive_pending_action(&actions);
    let state = match pending_action {
        Some("reboot") => "rebooting",
        Some("poweroff") => "powering_off",
        Some("wake") => "waking",
        _ if preferred.is_empty() => "unknown",
        _ if online_nodes.len() == preferred.len() => "online",
        _ if online_nodes.is_empty() => "offline",
        _ => "partial",
    };

    json!({
        "supported": true,
        "reachable": true,
        "model": ep.model,
        "preferredNodes": preferred,
        "onlineNodes": online_nodes,
        "nodeDetails": node_details,
        "inFlight": total_in_flight,
        "pendingAction": pending_action,
        "state": state,
        "error": Value::Null,
    })
}

fn handle_power_status(raw_path: &str, stream: &mut TcpStream, state: &DaemonState) {
    let force_fresh = has_fresh_query(raw_path);
    let sched = state.scheduler();
    let cfg = sched.config();
    let mut origin_results: HashMap<GatewayOrigin, GatewayFetchResult> = HashMap::new();
    let mut checked_at_ms = wall_now_ms();
    let mut endpoints_out = serde_json::Map::new();

    for ep in &cfg.endpoints {
        if !ep.is_local_gpu_power_controllable() {
            continue;
        }
        let summary = match sanitize_gateway_url(&ep.base_url) {
            Ok(origin) => {
                let fetched = origin_results.entry(origin.clone()).or_insert_with(|| {
                    let out = fetch_gateway_status_cached(&origin, force_fresh);
                    checked_at_ms = out.checked_at_ms;
                    out
                });
                if let Some((http_status, ref raw_body)) = fetched.probe {
                    let _ = sched.record_lan_health_probe(
                        &ep.effective_failure_domain_id(),
                        http_status,
                        raw_body,
                        fetched.checked_at_ms,
                    );
                }
                summarize_endpoint_power(ep, &fetched.result)
            }
            Err(err) => summarize_endpoint_power(ep, &Err(redact_msg(&err))),
        };
        endpoints_out.insert(ep.id.clone(), summary);
    }

    send_no_store_json(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "checkedAtMs": checked_at_ms,
            "endpoints": endpoints_out,
        }),
    );
}

fn parse_power_action_request(
    body: &[u8],
) -> Result<(&'static str, &'static str, bool), (u16, &'static str, String)> {
    if body.len() > MAX_POWER_ACTION_BODY_BYTES {
        return Err((
            413,
            "Payload Too Large",
            "request body too large".to_string(),
        ));
    }
    let req: PowerActionRequest = serde_json::from_slice(body)
        .map_err(|_| (400, "Bad Request", "无效的 JSON 请求体".to_string()))?;
    let action = req.action.trim().to_ascii_lowercase();
    let (norm_action, gw_path) = match action.as_str() {
        "wake" => ("wake", "/cluster/wake"),
        "poweroff" => ("poweroff", "/cluster/poweroff"),
        "reboot" => ("reboot", "/cluster/reboot"),
        _ => {
            return Err((
                400,
                "Bad Request",
                "不支持的电源操作，仅支持 wake / poweroff / reboot".to_string(),
            ));
        }
    };
    Ok((norm_action, gw_path, req.force))
}

fn respond_gateway_action_result(
    stream: &mut TcpStream,
    ep: &EndpointConfig,
    action: &str,
    gw_res: Result<(u16, Value), String>,
) {
    match gw_res {
        Ok((status, gw_body)) if (200..300).contains(&status) => {
            send_no_store_json(
                stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "endpointId": ep.id,
                    "model": ep.model,
                    "action": action,
                    "gateway": gw_body,
                }),
            );
        }
        Ok((409, gw_body)) => {
            let msg = gw_body
                .get("error")
                .and_then(|e| e.get("message").or(Some(e)))
                .and_then(Value::as_str)
                .unwrap_or("目标节点存在正在执行的推理请求");
            send_no_store_json(
                stream,
                409,
                "Conflict",
                &json!({
                    "ok": false,
                    "code": "nodes_busy",
                    "error": redact_msg(msg),
                    "busyNodes": gw_body.get("busy_nodes").cloned().unwrap_or(json!([])),
                }),
            );
        }
        Ok((400, gw_body)) => {
            let msg = gw_body
                .get("error")
                .and_then(|e| e.get("message").or(Some(e)))
                .and_then(Value::as_str)
                .unwrap_or("网关拒绝了该电源请求");
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": redact_msg(msg)}),
            );
        }
        Ok((status, gw_body)) => {
            let msg = gw_body
                .get("error")
                .and_then(|e| e.get("message").or(Some(e)))
                .and_then(Value::as_str)
                .unwrap_or("网关电源接口返回异常");
            send_no_store_json(
                stream,
                502,
                "Bad Gateway",
                &json!({"ok": false, "error": redact_msg(&format!("网关 HTTP {status}: {msg}"))}),
            );
        }
        Err(err) => {
            send_no_store_json(
                stream,
                502,
                "Bad Gateway",
                &json!({"ok": false, "error": redact_msg(&format!("无法连接本地 GPU 网关: {err}"))}),
            );
        }
    }
}

fn handle_power_action(
    raw_id: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) {
    if let Err((status, reason, err_body)) = check_ui_or_control_auth(headers, state) {
        send_no_store_json(stream, status, reason, &err_body);
        return;
    }
    let decoded_id = match percent_decode_path_segment(raw_id) {
        Ok(id) => id,
        Err(msg) => {
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            );
            return;
        }
    };
    let (action, gw_path, force) = match parse_power_action_request(body) {
        Ok(v) => v,
        Err((status, reason, msg)) => {
            send_no_store_json(stream, status, reason, &json!({"ok": false, "error": msg}));
            return;
        }
    };

    let sched = state.scheduler();
    let Some(ep) = sched
        .config()
        .endpoints
        .iter()
        .find(|e| e.id.eq_ignore_ascii_case(&decoded_id))
        .cloned()
    else {
        send_no_store_json(
            stream,
            404,
            "Not Found",
            &json!({"ok": false, "error": format!("未找到端点 `{decoded_id}`")}),
        );
        return;
    };
    if !ep.is_local_gpu_power_controllable() {
        send_no_store_json(
            stream,
            400,
            "Bad Request",
            &json!({"ok": false, "error": "该端点不支持本地设备电源控制"}),
        );
        return;
    }
    let origin = match sanitize_gateway_url(&ep.base_url) {
        Ok(o) => o,
        Err(err) => {
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": redact_msg(&err)}),
            );
            return;
        }
    };

    let payload = json!({
        "model": ep.model,
        "async": true,
        "force": force,
    });
    let gw_res = gateway_http_json(&origin, "POST", gw_path, Some(&payload), ACTION_TIMEOUT);
    clear_status_cache();
    respond_gateway_action_result(stream, &ep, action, gw_res);
}

pub(super) fn try_handle_local_power_route(
    method: &str,
    route_path: &str,
    raw_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    if method == "GET" && route_path == POWER_STATUS_ROUTE {
        handle_power_status(raw_path, stream, state);
        return true;
    }
    if method == "POST"
        && let Some(raw_id) = parse_power_action_endpoint_id(route_path)
    {
        handle_power_action(raw_id, headers, body, stream, state);
        return true;
    }
    false
}
