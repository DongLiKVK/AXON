//! Loopback HTTP routes for managed Windows LPAC + Job Object workspace execution.
//!
//! - `GET /api/sandbox/probe`
//! - `POST /api/sandbox/exec` (authenticated, concurrency & rate limited)
//! - `POST /api/sandbox/cancel` (authenticated)

use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use axon_pool_scheduler::scheduler::wall_now_ms;

use super::DaemonState;
use super::http_api::{
    check_bearer_header, check_ui_or_control_auth, send_json_response_with_headers,
};

const MAX_SANDBOX_CONCURRENCY: usize = 4;
const SANDBOX_RATE_WINDOW_MS: u64 = 10_000;
const MAX_SANDBOX_REQUESTS_PER_WINDOW: usize = 30;
const NO_STORE: &str = "Cache-Control: no-store\r\n";

struct SandboxInflightGuard<'a> {
    state: &'a DaemonState,
    exec_id: Option<String>,
}

impl Drop for SandboxInflightGuard<'_> {
    fn drop(&mut self) {
        self.state
            .sandbox_exec_inflight
            .fetch_sub(1, Ordering::AcqRel);
        if let Some(id) = self.exec_id.take() {
            let mut cancels = self
                .state
                .sandbox_exec_cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cancels.remove(&id);
        }
    }
}

pub(super) fn try_handle_sandbox_route(
    method: &str,
    route_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &DaemonState,
) -> bool {
    match (method, route_path) {
        ("GET", "/api/sandbox/probe") => {
            handle_sandbox_probe(stream, state);
            true
        }
        ("POST", "/api/sandbox/exec") => {
            handle_sandbox_exec(headers, body, stream, state);
            true
        }
        ("POST", "/api/sandbox/cancel") => {
            handle_sandbox_cancel(headers, body, stream, state);
            true
        }
        _ => false,
    }
}

fn check_sandbox_auth(
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> Result<(), (u16, &'static str, serde_json::Value)> {
    if let Some(expected_mcp) = state.mcp_token.as_deref()
        && check_bearer_header(headers, expected_mcp)
    {
        return Ok(());
    }
    check_ui_or_control_auth(headers, state)
}

fn handle_sandbox_probe(stream: &mut TcpStream, state: &DaemonState) {
    let inflight = state.sandbox_exec_inflight.load(Ordering::Acquire);
    #[cfg(windows)]
    {
        let probe = axon_sandbox::workspace_probe_cached();
        let body = json!({
            "ok": probe.ok,
            "kernel_enforced": probe.kernel_enforced,
            "backend": probe.backend,
            "host_os": probe.host_os,
            "cleanup_state": probe.cleanup_state,
            "probe_duration_ms": probe.probe_duration_ms,
            "reason": probe.reason,
            "cached": probe.cached,
            "limits_default": probe.limits_default,
            "inflight": inflight,
            "max_concurrency": MAX_SANDBOX_CONCURRENCY,
        });
        send_json_response_with_headers(stream, 200, "OK", NO_STORE, &body);
    }
    #[cfg(not(windows))]
    {
        let body = json!({
            "ok": false,
            "kernel_enforced": false,
            "backend": "unsupported",
            "host_os": std::env::consts::OS,
            "cleanup_state": "unknown: unsupported host OS",
            "probe_duration_ms": 0,
            "reason": "UnsupportedOnHost: LPAC + Job Object sandbox requires Windows",
            "cached": false,
            "limits_default": {
                "active_processes": 32,
                "memory_mib": 1024,
                "cpu_percent": 50
            },
            "inflight": inflight,
            "max_concurrency": MAX_SANDBOX_CONCURRENCY,
        });
        send_json_response_with_headers(stream, 200, "OK", NO_STORE, &body);
    }
}

fn acquire_rate_and_concurrency_slot(
    state: &DaemonState,
    exec_id: Option<&str>,
) -> Result<Arc<AtomicBool>, (u16, &'static str, &'static str)> {
    let now = wall_now_ms();
    {
        let mut window = state
            .sandbox_rate_window
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while let Some(&ts) = window.front() {
            if now.saturating_sub(ts) > SANDBOX_RATE_WINDOW_MS {
                window.pop_front();
            } else {
                break;
            }
        }
        if window.len() >= MAX_SANDBOX_REQUESTS_PER_WINDOW {
            return Err((
                429,
                "Too Many Requests",
                "sandbox exec rate limit exceeded (max 30 per 10s)",
            ));
        }
        window.push_back(now);
    }
    loop {
        let cur = state.sandbox_exec_inflight.load(Ordering::Acquire);
        if cur >= MAX_SANDBOX_CONCURRENCY {
            return Err((
                429,
                "Too Many Requests",
                "sandbox exec concurrency limit reached (max 4)",
            ));
        }
        if state
            .sandbox_exec_inflight
            .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break;
        }
    }
    let cancel_flag = Arc::new(AtomicBool::new(false));
    if let Some(id) = exec_id {
        let mut cancels = state
            .sandbox_exec_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cancels.insert(id.to_string(), Arc::clone(&cancel_flag));
    }
    Ok(cancel_flag)
}

#[derive(Debug, Deserialize)]
struct CancelRequest {
    exec_id: String,
}

fn handle_sandbox_cancel(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &DaemonState,
) {
    if let Err((status, reason, payload)) = check_sandbox_auth(headers, state) {
        send_json_response_with_headers(stream, status, reason, NO_STORE, &payload);
        return;
    }
    let req = match serde_json::from_slice::<CancelRequest>(body) {
        Ok(r) if !r.exec_id.trim().is_empty() => r,
        _ => {
            send_json_response_with_headers(
                stream,
                400,
                "Bad Request",
                NO_STORE,
                &json!({"ok": false, "error": "expected JSON with non-empty exec_id"}),
            );
            return;
        }
    };
    let found = {
        let cancels = state
            .sandbox_exec_cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(flag) = cancels.get(req.exec_id.trim()) {
            flag.store(true, Ordering::Release);
            true
        } else {
            false
        }
    };
    send_json_response_with_headers(
        stream,
        200,
        "OK",
        NO_STORE,
        &json!({"ok": true, "exec_id": req.exec_id.trim(), "cancelled": found}),
    );
}

#[cfg(windows)]
#[derive(Debug, Deserialize)]
struct SandboxExecHttpRequest {
    #[serde(default)]
    exec_id: Option<String>,
    #[serde(flatten)]
    spec: axon_sandbox::WorkspaceExecSpec,
}

fn handle_sandbox_exec(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &DaemonState,
) {
    if let Err((status, reason, payload)) = check_sandbox_auth(headers, state) {
        send_json_response_with_headers(stream, status, reason, NO_STORE, &payload);
        return;
    }
    #[cfg(not(windows))]
    {
        let _ = body;
        send_json_response_with_headers(
            stream,
            501,
            "Not Implemented",
            NO_STORE,
            &json!({
                "ok": false,
                "error_kind": "unsupported_on_host",
                "error": "UnsupportedOnHost: LPAC + Job Object sandbox requires Windows",
            }),
        );
    }
    #[cfg(windows)]
    {
        let parsed: SandboxExecHttpRequest = match serde_json::from_slice(body) {
            Ok(req) => req,
            Err(err) => {
                send_json_response_with_headers(
                    stream,
                    400,
                    "Bad Request",
                    NO_STORE,
                    &json!({"ok": false, "error": format!("invalid sandbox exec spec: {err}")}),
                );
                return;
            }
        };
        let exec_id = parsed
            .exec_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let cancel_flag = match acquire_rate_and_concurrency_slot(state, exec_id.as_deref()) {
            Ok(flag) => flag,
            Err((status, reason, msg)) => {
                send_json_response_with_headers(
                    stream,
                    status,
                    reason,
                    NO_STORE,
                    &json!({"ok": false, "error": msg}),
                );
                return;
            }
        };
        let _guard = SandboxInflightGuard { state, exec_id };
        let socket_timeout = Duration::from_millis(
            parsed
                .spec
                .timeout_ms
                .clamp(100, 120_000)
                .saturating_add(15_000),
        );
        let _ = stream.set_write_timeout(Some(socket_timeout));
        match axon_sandbox::execute_workspace_command(&parsed.spec, Some(&cancel_flag)) {
            Ok(result) => {
                let value = serde_json::to_value(&result).unwrap_or_else(
                    |_| json!({"ok": false, "error": "failed to serialize sandbox exec result"}),
                );
                send_json_response_with_headers(stream, 200, "OK", NO_STORE, &value);
            }
            Err(err) => {
                let (status, reason, kind) = err.http_status();
                send_json_response_with_headers(
                    stream,
                    status,
                    reason,
                    NO_STORE,
                    &json!({
                        "ok": false,
                        "error_kind": kind,
                        "error_code": err.error_code(),
                        "error": err.to_string(),
                    }),
                );
            }
        }
    }
}
