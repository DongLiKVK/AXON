use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value, json};

use crate::ledger::{StoredDispatchVerification, VerificationOutcome};
use crate::scheduler::wall_now_ms;

use super::jobs_api::{
    handle_job_archive, handle_job_cancel, handle_job_diff, handle_job_output, handle_list_jobs,
    handle_wait_jobs, parse_job_subroute,
};
use super::mcp::handle_mcp_request;
use super::slot_ledger_api::try_handle_slot_ledger_route;
use super::{
    DASHBOARD_CSP, DaemonState, IO_TIMEOUT, MAX_BODY_BYTES, MAX_HEADER_BYTES,
    reload_daemon_scheduler,
};

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn try_handle_subrouters(
    req: &HttpRequest,
    route_path: &str,
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    super::mission_http::try_handle_mission_route(&req.method, route_path, stream, state)
        || try_handle_slot_ledger_route(&req.method, route_path, &req.path, stream, state)
        || super::sandbox_api::try_handle_sandbox_route(
            &req.method,
            route_path,
            &req.headers,
            &req.body,
            stream,
            state,
        )
        || super::openai_gateway::try_handle_openai_route(
            &req.method,
            route_path,
            &req.headers,
            &req.body,
            stream,
            state,
        )
}

struct InFlightHttpGuard(Arc<DaemonState>);

impl Drop for InFlightHttpGuard {
    fn drop(&mut self) {
        self.0.in_flight_http.fetch_sub(1, Ordering::AcqRel);
        self.0.drain_cv.notify_all();
    }
}

pub(super) fn handle_connection(mut stream: TcpStream, state: Arc<DaemonState>) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_nodelay(true);
    let req = match read_http_request(&mut stream) {
        Ok(Some(r)) => r,
        Ok(None) => return,
        Err(msg) => {
            send_json_response(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            );
            return;
        }
    };
    let route_path = req.path.split('?').next().unwrap_or(&req.path);
    let _in_flight = (route_path != "/shutdown").then(|| {
        state.in_flight_http.fetch_add(1, Ordering::AcqRel);
        InFlightHttpGuard(Arc::clone(&state))
    });
    if try_handle_subrouters(&req, route_path, &mut stream, &state) {
        return;
    }
    match (req.method.as_str(), route_path) {
        ("GET", "/" | "/dashboard") => {
            let html =
                crate::dashboard::render_dashboard_html(state.bind_addr.port(), &state.ui_token);
            let extra = format!(
                "Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nContent-Security-Policy: {DASHBOARD_CSP}\r\n"
            );
            send_raw_response(
                &mut stream,
                200,
                "OK",
                "text/html; charset=utf-8",
                &extra,
                html.as_bytes(),
            );
        }
        ("GET", "/health") => handle_health(&mut stream, &state),
        ("GET", "/api/status") => handle_api_status(&mut stream, &state),
        ("GET", "/api/endpoints") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let sched = state.scheduler();
            let body = crate::endpoint_admin::list_endpoints_payload(sched.config(), &sched);
            send_json_response_with_headers(
                &mut stream,
                200,
                "OK",
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("POST", "/api/endpoints/models") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let sched = state.scheduler();
            match crate::endpoint_admin::fetch_models_action(
                &req.body,
                sched.config(),
                &sched,
                &state.shutdown,
            ) {
                Ok(body) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &body,
                ),
                Err((status, reason, msg)) => send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("POST", "/api/endpoints") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let _admin = state.admin_lock.lock().unwrap_or_else(|e| e.into_inner());
            let sched = state.scheduler();
            let (next_cfg, id, created) = match crate::endpoint_admin::upsert_endpoint_action(
                &req.body,
                sched.config(),
                &state.secret_store,
            ) {
                Ok(res) => res,
                Err((status, reason, msg)) => {
                    send_json_response_with_headers(
                        &mut stream,
                        status,
                        reason,
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            let max_tier = next_cfg.policy.max_cost_tier.as_str().to_string();
            match reload_daemon_scheduler(&state, next_cfg) {
                Ok(()) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &json!({
                        "ok": true,
                        "id": id,
                        "created": created,
                        "maxCostTier": max_tier,
                    }),
                ),
                Err(msg) => send_json_response_with_headers(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("DELETE", p) if p.starts_with("/api/endpoints/") => {
            if let Err((status, reason, body)) = check_ui_or_control_auth(&req.headers, &state) {
                send_json_response_with_headers(
                    &mut stream,
                    status,
                    reason,
                    "Cache-Control: no-store\r\n",
                    &body,
                );
                return;
            }
            let raw_id = p.strip_prefix("/api/endpoints/").unwrap_or("");
            if raw_id.is_empty() || raw_id.contains('/') {
                send_json_response_with_headers(
                    &mut stream,
                    400,
                    "Bad Request",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": "无效的端点 ID 路径"}),
                );
                return;
            }
            let decoded_id = match percent_decode_path_segment(raw_id) {
                Ok(id) => id,
                Err(msg) => {
                    send_json_response_with_headers(
                        &mut stream,
                        400,
                        "Bad Request",
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            let _admin = state.admin_lock.lock().unwrap_or_else(|e| e.into_inner());
            let sched = state.scheduler();
            let next_cfg = match crate::endpoint_admin::delete_endpoint_action(
                &decoded_id,
                sched.config(),
                &state.secret_store,
            ) {
                Ok(cfg) => cfg,
                Err((status, reason, msg)) => {
                    send_json_response_with_headers(
                        &mut stream,
                        status,
                        reason,
                        "Cache-Control: no-store\r\n",
                        &json!({"ok": false, "error": msg}),
                    );
                    return;
                }
            };
            match reload_daemon_scheduler(&state, next_cfg) {
                Ok(()) => send_json_response_with_headers(
                    &mut stream,
                    200,
                    "OK",
                    "Cache-Control: no-store\r\n",
                    &json!({
                        "ok": true,
                        "deleted": true,
                        "id": decoded_id,
                    }),
                ),
                Err(msg) => send_json_response_with_headers(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    "Cache-Control: no-store\r\n",
                    &json!({"ok": false, "error": msg}),
                ),
            }
        }
        ("GET", "/api/jobs") => match handle_list_jobs(&req.path, &state) {
            Ok(body) => send_json_response_with_headers(
                &mut stream,
                200,
                "OK",
                "Cache-Control: no-store\r\n",
                &body,
            ),
            Err(msg) => send_json_response(
                &mut stream,
                500,
                "Internal Server Error",
                &json!({"ok": false, "error": msg}),
            ),
        },
        ("GET", "/api/jobs/wait") => match handle_wait_jobs(&req.path, &state) {
            Ok(body) => send_json_response(&mut stream, 200, "OK", &body),
            Err(msg) => send_json_response(
                &mut stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": msg}),
            ),
        },
        ("POST", "/api/verify-feedback") => {
            if !check_bearer_header(&req.headers, &state.control_token) {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "invalid control token"}),
                );
                return;
            }
            let body: Value = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(_) => {
                    send_json_response(
                        &mut stream,
                        400,
                        "Bad Request",
                        &json!({"ok": false, "error": "invalid JSON body"}),
                    );
                    return;
                }
            };
            let Some(request_id) = body
                .get("requestId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": "missing non-empty requestId"}),
                );
                return;
            };
            let Some(outcome_raw) = body.get("outcome").and_then(Value::as_str) else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": "missing outcome"}),
                );
                return;
            };
            let Some(parsed) = VerificationOutcome::parse(outcome_raw) else {
                send_json_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "error": format!("invalid outcome `{outcome_raw}`")}),
                );
                return;
            };
            let failure_signature = body.get("failureSignature").and_then(Value::as_str);
            let tests_run = body
                .get("testsRun")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let baseline_tests_run = body
                .get("baselineTestsRun")
                .and_then(Value::as_u64)
                .and_then(|v| u32::try_from(v).ok());
            let verify_ms = body.get("verifyMs").and_then(Value::as_u64);
            let update = StoredDispatchVerification {
                outcome: parsed,
                failure_signature,
                tests_run,
                baseline_tests_run,
                verify_ms,
            };
            match state.scheduler().record_verification(request_id, &update) {
                Ok(updated) => send_json_response(
                    &mut stream,
                    200,
                    "OK",
                    &json!({"ok": true, "updated": updated, "requestId": request_id, "outcome": parsed.as_str()}),
                ),
                Err(e) => send_json_response(
                    &mut stream,
                    500,
                    "Internal Server Error",
                    &json!({"ok": false, "error": e.to_string()}),
                ),
            }
        }
        ("POST", "/shutdown") => handle_shutdown(&req, &mut stream, &state),
        ("GET" | "DELETE", "/mcp") => {
            send_json_response_with_headers(
                &mut stream,
                405,
                "Method Not Allowed",
                "Allow: POST\r\n",
                &json!({"ok": false, "error": "method not allowed"}),
            );
        }
        ("POST", "/mcp") => {
            if let Some(expected) = state.mcp_token.as_deref()
                && !check_bearer_header(&req.headers, expected)
            {
                send_json_response(
                    &mut stream,
                    401,
                    "Unauthorized",
                    &json!({"ok": false, "error": "unauthorized"}),
                );
                return;
            }
            match handle_mcp_request(&req.body, &state) {
                Some(resp) => send_json_response(&mut stream, 200, "OK", &resp),
                None => send_empty_response(&mut stream, 202, "Accepted"),
            }
        }
        ("GET", p) if parse_job_subroute(p, "/output").is_some() => {
            let job_id = parse_job_subroute(p, "/output").unwrap_or("");
            let (status, reason, body) = handle_job_output(job_id, &req.path, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("GET", p) if parse_job_subroute(p, "/diff").is_some() => {
            let job_id = parse_job_subroute(p, "/diff").unwrap_or("");
            let (status, reason, body) = handle_job_diff(job_id, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("POST", p) if parse_job_subroute(p, "/cancel").is_some() => {
            let job_id = parse_job_subroute(p, "/cancel").unwrap_or("");
            let (status, reason, body) = handle_job_cancel(job_id, &req.headers, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        ("POST", p) if parse_job_subroute(p, "/archive").is_some() => {
            let job_id = parse_job_subroute(p, "/archive").unwrap_or("");
            let (status, reason, body) = handle_job_archive(job_id, &req.headers, &state);
            send_json_response_with_headers(
                &mut stream,
                status,
                reason,
                "Cache-Control: no-store\r\n",
                &body,
            );
        }
        _ => {
            send_json_response(
                &mut stream,
                404,
                "Not Found",
                &json!({"ok": false, "error": "route not found"}),
            );
        }
    }
}

fn handle_shutdown(req: &HttpRequest, stream: &mut TcpStream, state: &DaemonState) {
    if !check_bearer_header(&req.headers, &state.control_token) {
        send_json_response(
            stream,
            401,
            "Unauthorized",
            &json!({"ok": false, "error": "invalid control token"}),
        );
        return;
    }
    let drain_ms = serde_json::from_slice::<Value>(&req.body)
        .ok()
        .and_then(|v| v.get("drainMs").and_then(Value::as_u64))
        .unwrap_or(0)
        .min(30_000);
    state.shutdown_drain_ms.store(drain_ms, Ordering::Release);
    state.shutdown.store(true, Ordering::Release);
    drop(state.jobs.lock().unwrap_or_else(|e| e.into_inner()));
    state.job_events.notify_all();
    state.scheduler().notify_all_waiters();
    state.drain_cv.notify_all();
    send_json_response(
        stream,
        200,
        "OK",
        &json!({"ok": true, "stopping": true, "drainMs": drain_ms}),
    );
    // Wake listener.incoming() immediately after sending the response.
    let _ = TcpStream::connect_timeout(&state.bind_addr, Duration::from_secs(1));
}

fn handle_health(stream: &mut TcpStream, state: &DaemonState) {
    send_json_response(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "mode": "rust_daemon",
            "port": state.bind_addr.port(),
            "pid": std::process::id(),
            "writerEnabled": state.writer_enabled,
        }),
    );
}

fn handle_api_status(stream: &mut TcpStream, state: &DaemonState) {
    let sched = state.scheduler();
    let now_ms = wall_now_ms();
    match sched.status(now_ms) {
        Ok(pool) => {
            let (free_ro, free_wr) = sched
                .free_lane_counts(now_ms, state.writer_enabled)
                .unwrap_or((0, 0));
            let healthy_wr = sched
                .healthy_free_writer_idle(now_ms, state.writer_enabled)
                .unwrap_or(0);
            let (active_jobs, running_jobs, queued_jobs, total_jobs) = {
                let j = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
                (
                    j.active_count(),
                    j.running_count(),
                    j.queued_count(),
                    j.map.len(),
                )
            };
            let (active_missions, total_missions) = state.missions.active_and_total_counts();
            send_json_response(
                stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "mode": "rust_daemon",
                    "port": state.bind_addr.port(),
                    "pid": std::process::id(),
                    "dashboardUrl": format!("http://127.0.0.1:{}/", state.bind_addr.port()),
                    "writerEnabled": state.writer_enabled,
                    "activeJobs": active_jobs,
                    "runningJobs": running_jobs,
                    "queuedJobs": queued_jobs,
                    "maxQueueDepth": sched.config().policy.max_queue_depth,
                    "totalJobs": total_jobs,
                    "activeMissions": active_missions,
                    "totalMissions": total_missions,
                    "startupReapedWorktrees": state.startup_reaped_worktrees,
                    "freeReadonlyIdle": free_ro,
                    "freeWriterIdle": free_wr,
                    "healthyFreeWriterIdle": healthy_wr,
                    "pool": pool,
                }),
            );
        }
        Err(e) => send_json_response(
            stream,
            500,
            "Internal Server Error",
            &json!({"ok": false, "error": e.to_string()}),
        ),
    }
}

pub(super) fn check_ui_or_control_auth(
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> Result<(), (u16, &'static str, Value)> {
    if !check_bearer_header(headers, &state.control_token) {
        if !check_ui_token_header(headers, &state.ui_token) {
            return Err((
                401,
                "Unauthorized",
                json!({"ok": false, "error": "invalid or missing UI token"}),
            ));
        }
        if !is_safe_loopback_origin(headers, state.bind_addr.port()) {
            return Err((
                403,
                "Forbidden",
                json!({"ok": false, "error": "cross-origin request rejected"}),
            ));
        }
    }
    Ok(())
}
pub(super) fn percent_decode_path_segment(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("无效的 URL 编码".into());
            }
            let hi = (bytes[i + 1] as char)
                .to_digit(16)
                .ok_or_else(|| "无效的 URL 编码".to_string())?;
            let lo = (bytes[i + 2] as char)
                .to_digit(16)
                .ok_or_else(|| "无效的 URL 编码".to_string())?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "端点 ID 不是有效的 UTF-8".to_string())
}

pub(super) fn check_bearer_header(headers: &HashMap<String, String>, expected_token: &str) -> bool {
    let Some(val) = headers.get("authorization") else {
        return false;
    };
    let Some(tok) = val
        .strip_prefix("Bearer ")
        .or_else(|| val.strip_prefix("bearer "))
    else {
        return false;
    };
    constant_time_eq(tok.trim().as_bytes(), expected_token.as_bytes())
}

fn check_ui_token_header(headers: &HashMap<String, String>, expected: &str) -> bool {
    let Some(val) = headers.get("x-axon-ui-token") else {
        return false;
    };
    constant_time_eq(val.trim().as_bytes(), expected.as_bytes())
}

fn is_safe_loopback_origin(headers: &HashMap<String, String>, port: u16) -> bool {
    if let Some(origin) = headers.get("origin") {
        let trimmed = origin.trim().trim_end_matches('/');
        let allowed_ip = format!("http://127.0.0.1:{port}");
        let allowed_host = format!("http://localhost:{port}");
        if !trimmed.eq_ignore_ascii_case(&allowed_ip)
            && !trimmed.eq_ignore_ascii_case(&allowed_host)
        {
            return false;
        }
    }
    if let Some(sfs) = headers.get("sec-fetch-site") {
        let lower = sfs.trim().to_ascii_lowercase();
        if lower != "same-origin" && lower != "none" {
            return false;
        }
    }
    true
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = (a.len() != b.len()) as u8;
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= x ^ y;
    }
    diff == 0
}
fn read_http_request(stream: &mut TcpStream) -> Result<Option<HttpRequest>, String> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Err("truncated HTTP headers".into());
            }
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                if buf.len() > MAX_HEADER_BYTES {
                    return Err("HTTP headers exceed 32 KiB".into());
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => return Err("failed reading HTTP headers".into()),
        }
    };

    let header_text = std::str::from_utf8(&buf[..header_end - 4])
        .map_err(|_| "HTTP headers are not valid UTF-8".to_string())?;
    let mut lines = header_text.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| "empty request line".to_string())?;
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| "missing HTTP method".to_string())?
        .to_ascii_uppercase();
    let path = parts
        .next()
        .ok_or_else(|| "missing HTTP path".to_string())?
        .to_string();

    let mut headers = HashMap::new();
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        let Some((k, v)) = line.split_once(':') else {
            return Err("malformed HTTP header".into());
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().to_string();
        if key == "content-length" {
            let parsed = val
                .parse::<usize>()
                .map_err(|_| "invalid Content-Length".to_string())?;
            if parsed > MAX_BODY_BYTES {
                return Err("request body exceeds 4 MiB".into());
            }
            content_length = Some(parsed);
        } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
            is_chunked = true;
        }
        headers.insert(key, val);
    }

    let mut body = buf[header_end..].to_vec();
    if is_chunked {
        while !body.windows(5).any(|w| w == b"0\r\n\r\n") {
            let n = stream
                .read(&mut chunk)
                .map_err(|_| "failed reading chunked body".to_string())?;
            if n == 0 {
                return Err("truncated chunked body".into());
            }
            body.extend_from_slice(&chunk[..n]);
            if body.len() > MAX_BODY_BYTES + 8192 {
                return Err("chunked body exceeds limit".into());
            }
        }
        body = decode_chunked(&body)?;
    } else if let Some(len) = content_length {
        while body.len() < len {
            let n = stream
                .read(&mut chunk)
                .map_err(|_| "failed reading request body".to_string())?;
            if n == 0 {
                return Err("truncated request body".into());
            }
            body.extend_from_slice(&chunk[..n]);
        }
        body.truncate(len);
    }

    Ok(Some(HttpRequest {
        method,
        path,
        headers,
        body,
    }))
}

pub(super) fn decode_chunked(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let Some(rel) = raw[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Err("invalid chunk header".into());
        };
        let size_line = std::str::from_utf8(&raw[pos..pos + rel])
            .map_err(|_| "non-UTF-8 chunk header".to_string())?;
        let len = usize::from_str_radix(size_line.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| "invalid chunk size".to_string())?;
        pos += rel + 2;
        if len == 0 {
            return Ok(out);
        }
        if pos + len + 2 > raw.len() {
            return Err("truncated chunk payload".into());
        }
        if out.len() + len > MAX_BODY_BYTES {
            return Err("decoded chunked body exceeds 4 MiB".into());
        }
        out.extend_from_slice(&raw[pos..pos + len]);
        pos += len;
        if &raw[pos..pos + 2] != b"\r\n" {
            return Err("invalid chunk terminator".into());
        }
        pos += 2;
    }
}

fn send_json_response(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "", body);
}

pub(super) fn send_json_response_with_headers(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &str,
    body: &Value,
) {
    let payload = serde_json::to_vec(body).unwrap_or_else(|_| br#"{"ok":false}"#.to_vec());
    send_raw_response(
        stream,
        status,
        reason,
        "application/json",
        extra_headers,
        &payload,
    );
}

pub(super) fn send_raw_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    extra_headers: &str,
    payload: &[u8],
) {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\n{extra_headers}Content-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(payload);
    let _ = stream.flush();
    // Graceful half-close + drain prevents Winsock RST (os error 10054).
    let _ = stream.shutdown(Shutdown::Write);
    let mut drain = [0u8; 256];
    while stream.read(&mut drain).is_ok_and(|n| n > 0) {}
}

fn send_empty_response(stream: &mut TcpStream, status: u16, reason: &str) {
    let header =
        format!("HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Write);
    let mut drain = [0u8; 256];
    while stream.read(&mut drain).is_ok_and(|n| n > 0) {}
}
