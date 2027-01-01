//! Uniform `/v1/compute/*` HTTP subrouter for AECP V1.0.
//!
//! Strictly isolated under `/v1/compute/*`: returns `false` immediately for all
//! other routes so `/v1/models`, `/v1/chat/completions`, `/api/*`, and `/mcp`
//! remain 100% unchanged.

use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::Arc;

use axon_core::compute::{
    CallerSystem, ComputeError, ComputeJobState, ComputePriority, LeaseState, ResourceState,
    WorkloadKind,
};
use axon_store::compute::ComputeStore;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::DaemonState;
use super::{
    check_bearer_header, check_ui_or_control_auth, percent_decode_path_segment,
    send_json_response_with_headers,
};

#[path = "compute_api_handlers.rs"]
mod handlers;
#[path = "compute_api_test_control.rs"]
mod test_control;
#[path = "compute_api_v101.rs"]
mod v101;

const COMPUTE_PREFIX: &str = "/v1/compute/";
const CONTRACT_VERSION: &str = "v1.0";
const CONTRACT_MINOR: &str = "1.0.1";

#[derive(Debug)]
pub(super) struct ApiErr {
    pub(super) status: u16,
    pub(super) reason: &'static str,
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) retryable: bool,
}

impl ApiErr {
    pub(super) fn new(
        status: u16,
        reason: &'static str,
        code: &'static str,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self { status, reason, code, message: message.into(), retryable }
    }

    pub(super) fn bad_request(msg: impl Into<String>) -> Self {
        Self::new(400, "Bad Request", "invalid_request", msg, false)
    }

    pub(super) fn not_found(code: &'static str, msg: impl Into<String>) -> Self {
        Self::new(404, "Not Found", code, msg, false)
    }

    pub(super) fn conflict(code: &'static str, msg: impl Into<String>) -> Self {
        Self::new(409, "Conflict", code, msg, false)
    }

    pub(super) fn method_not_allowed(allow: &str) -> Self {
        Self::new(405, "Method Not Allowed", "invalid_request", format!("method not allowed; expected {allow}"), false)
    }

    pub(super) fn internal(msg: impl Into<String>) -> Self {
        Self::new(500, "Internal Server Error", "internal_error", msg, true)
    }
}

pub(super) fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        410 => "Gone",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        507 => "Insufficient Storage",
        _ => "Error",
    }
}

impl From<ComputeError> for ApiErr {
    fn from(err: ComputeError) -> Self {
        let status = err.http_status();
        let retryable = err.is_retryable();
        Self { status, reason: status_reason(status), code: err.code(), message: err.to_string(), retryable }
    }
}

pub(super) fn redact_msg(raw: &str) -> String {
    let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(raw);
    redacted
}

pub(super) fn extract_request_id(headers: &HashMap<String, String>) -> String {
    headers
        .get("x-axon-request-id")
        .or_else(|| headers.get("x-request-id"))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("req-{}", &Uuid::new_v4().simple().to_string()[..12]))
}

pub(super) fn send_compute_json(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    request_id: &str,
    body: &Value,
) {
    let extra = format!(
        "Cache-Control: no-store\r\nX-Axon-Compute-Contract: {CONTRACT_VERSION}\r\nX-Axon-Compute-Contract-Minor: {CONTRACT_MINOR}\r\nX-Axon-Request-Id: {request_id}\r\n"
    );
    send_json_response_with_headers(stream, status, reason, &extra, body);
}

pub(super) fn send_compute_err(stream: &mut TcpStream, request_id: &str, err: ApiErr) {
    let body = json!({
        "ok": false,
        "code": err.code,
        "error": redact_msg(&err.message),
        "request_id": request_id,
        "retryable": err.retryable,
    });
    send_compute_json(stream, err.status, err.reason, request_id, &body);
}

pub(super) fn check_admin_auth(headers: &HashMap<String, String>, state: &DaemonState) -> Result<(), ApiErr> {
    check_ui_or_control_auth(headers, state).map_err(|(status, reason, body)| {
        let code = if status == 403 { "permission_denied" } else { "unauthorized" };
        let msg = body.get("error").and_then(Value::as_str).unwrap_or("unauthorized").to_string();
        ApiErr::new(status, reason, code, msg, false)
    })
}

pub(super) fn check_write_auth(headers: &HashMap<String, String>, state: &DaemonState) -> Result<(), ApiErr> {
    if check_ui_or_control_auth(headers, state).is_ok() {
        return Ok(());
    }
    if let Some(mcp_tok) = state.mcp_token.as_deref()
        && check_bearer_header(headers, mcp_tok)
    {
        return Ok(());
    }
    check_admin_auth(headers, state)
}

pub(super) fn parse_query_params(raw_path: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some((_, query)) = raw_path.split_once('?') else { return map };
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(
            percent_decode_path_segment(k).unwrap_or_else(|_| k.to_string()),
            percent_decode_path_segment(v).unwrap_or_else(|_| v.to_string()),
        );
    }
    map
}

pub(super) fn parse_json_body<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiErr> {
    serde_json::from_slice(body).map_err(|e| ApiErr::bad_request(format!("invalid JSON body: {e}")))
}

pub(super) fn parse_json_value(body: &[u8]) -> Result<Value, ApiErr> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(json!({}));
    }
    serde_json::from_slice(body).map_err(|e| ApiErr::bad_request(format!("invalid JSON body: {e}")))
}

pub(super) fn extract_caller_header(headers: &HashMap<String, String>) -> Result<Option<CallerSystem>, ApiErr> {
    let Some(raw) = headers.get("x-axon-caller").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    parse_caller(raw).map(Some)
}

pub(super) fn check_caller_consistency(headers: &HashMap<String, String>, body_caller: CallerSystem) -> Result<(), ApiErr> {
    if let Some(hdr_caller) = extract_caller_header(headers)?
        && hdr_caller != body_caller
    {
        return Err(ApiErr::bad_request(format!(
            "X-Axon-Caller ({hdr_caller}) conflicts with body caller ({body_caller})"
        )));
    }
    Ok(())
}

pub(super) fn extract_idempotency_key(headers: &HashMap<String, String>, body_key: Option<&str>) -> Result<Option<String>, ApiErr> {
    let hdr = headers.get("idempotency-key").map(|s| s.trim()).filter(|s| !s.is_empty());
    let body = body_key.map(str::trim).filter(|s| !s.is_empty());
    match (hdr, body) {
        (Some(h), Some(b)) if h != b => Err(ApiErr::bad_request("Idempotency-Key header conflicts with body idempotency_key")),
        (Some(h), _) => Ok(Some(h.to_string())),
        (None, Some(b)) => Ok(Some(b.to_string())),
        (None, None) => Ok(None),
    }
}

pub(super) fn parse_caller(raw: &str) -> Result<CallerSystem, ApiErr> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "synoe" => Ok(CallerSystem::Synoe),
        "sms" => Ok(CallerSystem::Sms),
        "scm" => Ok(CallerSystem::Scm),
        "axon_internal" | "axon" => Ok(CallerSystem::AxonInternal),
        other => Err(ApiErr::bad_request(format!("invalid caller `{other}`"))),
    }
}

pub(super) fn parse_resource_state(raw: &str) -> Result<ResourceState, ApiErr> {
    raw.trim().parse::<ResourceState>().map_err(|_| ApiErr::bad_request(format!("invalid resource state `{raw}`")))
}

pub(super) fn parse_lease_state(raw: &str) -> Result<LeaseState, ApiErr> {
    let norm = raw.trim().to_ascii_uppercase().replace('-', "_");
    LeaseState::ALL.iter().copied().find(|s| s.as_str() == norm)
        .ok_or_else(|| ApiErr::bad_request(format!("invalid lease state `{raw}`")))
}

pub(super) fn parse_job_state(raw: &str) -> Result<ComputeJobState, ApiErr> {
    let norm = raw.trim().to_ascii_uppercase().replace('-', "_");
    ComputeJobState::ALL.iter().copied().find(|s| s.as_str() == norm)
        .ok_or_else(|| ApiErr::bad_request(format!("invalid job state `{raw}`")))
}

pub(super) fn parse_priority(raw: &str) -> Result<ComputePriority, ApiErr> {
    let norm = raw.trim().to_ascii_uppercase();
    ComputePriority::ALL.iter().copied().find(|p| p.as_str() == norm)
        .ok_or_else(|| ApiErr::bad_request(format!("invalid priority `{raw}`")))
}

pub(super) fn parse_workload(raw: &str) -> Result<WorkloadKind, ApiErr> {
    let norm = raw.trim().to_ascii_lowercase().replace('-', "_");
    WorkloadKind::ALL.iter().copied().find(|w| w.as_str() == norm)
        .ok_or_else(|| ApiErr::bad_request(format!("invalid workload `{raw}`")))
}

pub(super) fn parse_bool_query(raw: &str) -> Result<bool, ApiErr> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        other => Err(ApiErr::bad_request(format!("invalid boolean `{other}`"))),
    }
}

pub(super) fn parse_window_ms(raw: Option<&str>) -> Result<(&'static str, u64), ApiErr> {
    match raw.map(str::trim).unwrap_or("24h") {
        "1h" => Ok(("1h", 3_600_000)),
        "24h" => Ok(("24h", 86_400_000)),
        "7d" => Ok(("7d", 7 * 86_400_000)),
        "30d" => Ok(("30d", 30 * 86_400_000)),
        other => Err(ApiErr::bad_request(format!("invalid history window `{other}`; expected 1h|24h|7d|30d"))),
    }
}

pub(super) fn parse_limit(raw: Option<&str>, default_limit: usize) -> Result<usize, ApiErr> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else { return Ok(default_limit) };
    let n = s.parse::<usize>().map_err(|_| ApiErr::bad_request(format!("invalid limit `{s}`")))?;
    if !(1..=200).contains(&n) {
        return Err(ApiErr::bad_request("limit must be between 1 and 200"));
    }
    Ok(n)
}

pub(super) fn open_ro_store(state: &DaemonState) -> Result<ComputeStore, ApiErr> {
    let path = state.compute_db_path.as_deref()
        .ok_or_else(|| ApiErr::internal("AECP compute database is in-memory and not readable via sidecar handle"))?;
    ComputeStore::open_read_only(path).map_err(ApiErr::from)
}

pub(super) fn open_rw_store(state: &DaemonState) -> Result<ComputeStore, ApiErr> {
    let path = state.compute_db_path.as_deref()
        .ok_or_else(|| ApiErr::internal("AECP compute database is in-memory and not writable via sidecar handle"))?;
    ComputeStore::open(path).map_err(ApiErr::from)
}

fn decode_segment(raw: &str) -> Result<String, ApiErr> {
    if raw.is_empty() || raw.contains('/') {
        return Err(ApiErr::bad_request("invalid path identifier segment"));
    }
    percent_decode_path_segment(raw).map_err(ApiErr::bad_request)
}

fn parse_action_route(rest: &str, prefix: &str, actions: &[(&str, &'static str)]) -> Result<Option<(String, &'static str)>, ApiErr> {
    let Some(tail) = rest.strip_prefix(prefix) else { return Ok(None) };
    for &(suffix, name) in actions {
        if let Some(id) = tail.strip_suffix(suffix) {
            return Ok(Some((decode_segment(id)?, name)));
        }
    }
    Ok(None)
}

pub(super) fn try_handle_compute_route(
    method: &str,
    route_path: &str,
    raw_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    let Some(rest) = route_path.strip_prefix(COMPUTE_PREFIX) else { return false };
    let req_id = extract_request_id(headers);
    let query = parse_query_params(raw_path);
    match dispatch_compute(method, rest, &query, headers, body, state) {
        Ok(res) if res.drop_response => {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
        Ok(res) => send_compute_json(stream, res.status, status_reason(res.status), &req_id, &res.body),
        Err(err) => send_compute_err(stream, &req_id, err),
    }
    true
}

fn plain(res: Result<(u16, Value), ApiErr>) -> Result<v101::V101Result, ApiErr> {
    res.map(|(status, body)| v101::V101Result { status, body, drop_response: false })
}

fn dispatch_compute(
    method: &str,
    rest: &str,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<v101::V101Result, ApiErr> {
    if let Some(test_sub) = rest.strip_prefix("_test/") {
        return plain(test_control::dispatch_test_control(method, test_sub, query, headers, body, state));
    }
    match (method, rest) {
        ("GET", "health") => plain(handlers::handle_health(state)),
        ("GET", "overview") => plain(handlers::handle_overview(state)),
        ("GET", "resources") => plain(handlers::handle_resources(state)),
        ("GET", "nodes") => plain(handlers::handle_list_nodes(query, state)),
        ("GET", "gpus") => plain(handlers::handle_list_gpus(query, state)),
        ("GET", "models") => plain(handlers::handle_list_models(state)),
        ("GET", "capabilities") => plain(handlers::handle_capabilities()),
        ("GET", "leases") => plain(handlers::handle_list_leases(query, state)),
        ("GET", "queue") => plain(handlers::handle_queue(query, state)),
        ("GET", "metrics") => plain(handlers::handle_metrics(state)),
        ("GET", "history") => plain(handlers::handle_history(query, state)),
        ("GET", "policy") => plain(handlers::handle_get_policy(state)),
        ("PUT", "policy") => plain(handlers::handle_put_policy(headers, body, state)),
        ("GET", "advisories/power") => plain(handlers::handle_power_advisories(state)),
        ("GET", "perf/summary") => plain(handlers::handle_perf_summary(query, state)),
        ("POST", "perf/record") => plain(handlers::handle_perf_record(headers, body, state)),
        ("POST", "preview") => plain(handlers::handle_preview(headers, body, state)),
        ("POST", "simulate") => plain(handlers::handle_simulate(body)),
        ("POST", "nodes/register") => plain(handlers::handle_register_node(headers, body, state)),
        ("POST", "leases") => v101::handle_create_lease(headers, body, state),
        ("POST", "jobs") => v101::handle_submit_job(headers, body, state),
        ("GET", r) if r.starts_with("jobs/") && !r[5..].contains('/') => {
            plain(v101::handle_get_job(&decode_segment(&r[5..])?, headers, state))
        }
        _ => dispatch_dynamic(method, rest, headers, body, state),
    }
}

fn dispatch_dynamic(
    method: &str,
    rest: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<v101::V101Result, ApiErr> {
    if let Some((node_id, action)) = parse_action_route(rest, "nodes/", &[("/heartbeat", "heartbeat"), ("/state", "state")])? {
        if method != "POST" { return Err(ApiErr::method_not_allowed("POST")); }
        return plain(match action {
            "heartbeat" => handlers::handle_node_heartbeat(&node_id, headers, body, state),
            _ => handlers::handle_node_state(&node_id, headers, body, state),
        });
    }
    if let Some((gpu_uuid, action)) = parse_action_route(
        rest,
        "gpus/",
        &[("/verify-recover", "recover"), ("/recover", "recover"), ("/state", "state")],
    )? {
        if method != "POST" { return Err(ApiErr::method_not_allowed("POST")); }
        return plain(match action {
            "recover" => v101::handle_gpu_verify_recover(&gpu_uuid, headers, body, state),
            _ => v101::handle_gpu_state(&gpu_uuid, headers, body, state),
        });
    }
    if let Some((lease_id, action)) = parse_action_route(
        rest,
        "leases/",
        &[("/renew", "renew"), ("/heartbeat", "renew"), ("/release", "release"), ("/preempt-ack", "preempt-ack")],
    )? {
        if method != "POST" { return Err(ApiErr::method_not_allowed("POST")); }
        return match action {
            "renew" => v101::handle_renew_lease(&lease_id, headers, body, state),
            "release" => v101::handle_release_or_preempt_ack(&lease_id, false, headers, body, state),
            _ => v101::handle_release_or_preempt_ack(&lease_id, true, headers, body, state),
        };
    }
    if let Some((job_id, action)) = parse_action_route(rest, "jobs/", &[("/receipts", "receipts"), ("/cancel", "cancel"), ("/pause", "pause"), ("/resume", "resume")])? {
        return match (method, action) {
            ("POST", "receipts") => v101::handle_submit_receipt(&job_id, headers, body, state),
            ("GET", "receipts") => plain(v101::handle_list_receipts(&job_id, headers, state)),
            (_, "receipts") => Err(ApiErr::method_not_allowed("GET, POST")),
            ("POST", "cancel") => v101::handle_cancel_job(&job_id, headers, body, state),
            ("POST", act) => plain(handlers::handle_job_action(&job_id, act, headers, body, state)),
            _ => Err(ApiErr::method_not_allowed("POST")),
        };
    }
    Err(ApiErr::not_found("invalid_request", "compute route not found"))
}
