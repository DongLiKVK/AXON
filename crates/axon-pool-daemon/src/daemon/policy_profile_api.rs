//! Auth-guarded hot-reload and atomic rollback endpoints for `PolicyProfile`.

use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Value, json};

use axon_pool_transport::policy_profile::{MAX_POLICY_HISTORY, PolicyProfile, PolicyProfileError};

use super::super::DaemonState;
use super::{check_ui_or_control_auth, send_json_response_with_headers};

const ROUTE_PATH: &str = "/api/policy-profile";
const ROLLBACK_ROUTE_PATH: &str = "/api/policy-profile/rollback";
const MAX_POLICY_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PolicyProfileUpdateRequest {
    profile: PolicyProfile,
    #[serde(default)]
    source_cycle_id: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

fn send_no_store_json(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "Cache-Control: no-store\r\n", body);
}

fn handle_get_policy(stream: &mut TcpStream, state: &DaemonState) {
    let snap = state.policy_profile.snapshot();
    let history_depth = state.policy_profile.history_len();
    send_no_store_json(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "profile": snap.profile,
            "policySha256": snap.policy_sha256,
            "version": snap.version,
            "canRollback": snap.can_rollback,
            "previousPolicySha256": snap.previous_policy_sha256,
            "lastSourceCycleId": snap.last_source_cycle_id,
            "lastReason": snap.last_reason,
            "historyDepth": history_depth,
            "maxHistory": MAX_POLICY_HISTORY,
        }),
    );
}

fn handle_put_policy(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) {
    if let Err((status, reason, err_body)) = check_ui_or_control_auth(headers, state) {
        send_no_store_json(stream, status, reason, &err_body);
        return;
    }
    if body.len() > MAX_POLICY_BODY_BYTES {
        send_no_store_json(
            stream,
            413,
            "Payload Too Large",
            &json!({"ok": false, "code": "payload_too_large", "error": "request body exceeds 64 KiB"}),
        );
        return;
    }
    let req: PolicyProfileUpdateRequest = match serde_json::from_slice(body) {
        Ok(parsed) => parsed,
        Err(err) => {
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({
                    "ok": false,
                    "code": "invalid_policy_profile",
                    "error": format!("invalid policy update payload: {err}"),
                }),
            );
            return;
        }
    };
    match state
        .policy_profile
        .apply_update(req.profile, req.source_cycle_id, req.reason)
    {
        Ok(outcome) => {
            state.job_events.notify_all();
            send_no_store_json(
                stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "previousPolicySha256": outcome.previous_policy_sha256,
                    "active": outcome.active,
                }),
            );
        }
        Err(err) => {
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({
                    "ok": false,
                    "code": err.code(),
                    "error": err.to_string(),
                }),
            );
        }
    }
}

fn handle_rollback_policy(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) {
    if let Err((status, reason, err_body)) = check_ui_or_control_auth(headers, state) {
        send_no_store_json(stream, status, reason, &err_body);
        return;
    }
    if body.len() > MAX_POLICY_BODY_BYTES {
        send_no_store_json(
            stream,
            413,
            "Payload Too Large",
            &json!({"ok": false, "code": "payload_too_large", "error": "request body exceeds 64 KiB"}),
        );
        return;
    }
    if !body.iter().all(u8::is_ascii_whitespace) {
        match serde_json::from_slice::<Value>(body) {
            Ok(Value::Object(_)) => {}
            _ => {
                send_no_store_json(
                    stream,
                    400,
                    "Bad Request",
                    &json!({"ok": false, "code": "invalid_policy_profile", "error": "rollback body must be empty or a JSON object"}),
                );
                return;
            }
        }
    }
    match state.policy_profile.rollback() {
        Ok(outcome) => {
            state.job_events.notify_all();
            send_no_store_json(
                stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "rolledBackFromSha256": outcome.rolled_back_from_sha256,
                    "active": outcome.active,
                }),
            );
        }
        Err(PolicyProfileError::NoPreviousPolicy) => {
            send_no_store_json(
                stream,
                409,
                "Conflict",
                &json!({
                    "ok": false,
                    "code": "no_previous_policy",
                    "error": "no_previous_policy",
                }),
            );
        }
        Err(err) => {
            send_no_store_json(
                stream,
                400,
                "Bad Request",
                &json!({
                    "ok": false,
                    "code": err.code(),
                    "error": err.to_string(),
                }),
            );
        }
    }
}

pub(super) fn try_handle_policy_profile_route(
    method: &str,
    route_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    match route_path {
        ROUTE_PATH => {
            match method {
                "GET" => handle_get_policy(stream, state),
                "PUT" => handle_put_policy(headers, body, stream, state),
                _ => send_json_response_with_headers(
                    stream,
                    405,
                    "Method Not Allowed",
                    "Allow: GET, PUT\r\nCache-Control: no-store\r\n",
                    &json!({"ok": false, "error": "method not allowed"}),
                ),
            }
            true
        }
        ROLLBACK_ROUTE_PATH => {
            match method {
                "POST" => handle_rollback_policy(headers, body, stream, state),
                _ => send_json_response_with_headers(
                    stream,
                    405,
                    "Method Not Allowed",
                    "Allow: POST\r\nCache-Control: no-store\r\n",
                    &json!({"ok": false, "error": "method not allowed"}),
                ),
            }
            true
        }
        _ => false,
    }
}
