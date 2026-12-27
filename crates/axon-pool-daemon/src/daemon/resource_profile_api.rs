//! Read-only query and auth-guarded hot-switch endpoints for `ResourceProfile`.

use std::collections::HashMap;
use std::net::TcpStream;
use std::sync::Arc;

use serde_json::{Value, json};

use axon_pool_transport::host_guard::{HostGuardStatus, ResourceProfile};

use super::super::DaemonState;
use super::{check_ui_or_control_auth, send_json_response_with_headers};

const ROUTE_PATH: &str = "/api/resource-profile";

fn send_no_store_json(stream: &mut TcpStream, status: u16, reason: &str, body: &Value) {
    send_json_response_with_headers(stream, status, reason, "Cache-Control: no-store\r\n", body);
}

fn build_profile_payload(status: &HostGuardStatus, previous: Option<ResourceProfile>) -> Value {
    let mut obj = json!({
        "ok": true,
        "profile": status.resource_profile.as_str(),
        "allowedProfiles": ["light", "balanced", "full"],
        "configuredSlots": {
            "global": status.configured_global_slots,
            "writer": status.configured_writer_slots,
            "cli": status.configured_cli_slots,
        },
        "runnableConcurrency": {
            "global": status.effective_global_concurrency,
            "writer": status.effective_writer_concurrency,
            "cli": status.effective_cli_concurrency,
        },
        "admission": {
            "readonly": status.allow_readonly_admission,
            "heavyWriter": status.allow_heavy_writer_admission,
            "controlPlaneReserved": status.control_plane_reserved,
            "ownedFilesExclusive": true,
            "costTierObservationalOnly": status.cost_tier_is_observational_only,
        },
        "hostGuard": status,
    });
    if let Some(prev) = previous {
        obj["previousProfile"] = json!(prev.as_str());
    }
    obj
}

pub(super) fn try_handle_resource_profile_route(
    method: &str,
    route_path: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &Arc<DaemonState>,
) -> bool {
    if route_path != ROUTE_PATH {
        return false;
    }
    match method {
        "GET" => {
            let status = state.scheduler().host_guard_status();
            send_no_store_json(stream, 200, "OK", &build_profile_payload(&status, None));
        }
        "POST" | "PUT" => {
            if let Err((status, reason, err_body)) = check_ui_or_control_auth(headers, state) {
                send_no_store_json(stream, status, reason, &err_body);
                return true;
            }
            let parsed: Value = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(_) => {
                    send_no_store_json(
                        stream,
                        400,
                        "Bad Request",
                        &json!({"ok": false, "error": "invalid JSON body"}),
                    );
                    return true;
                }
            };
            let raw_profile = parsed
                .get("profile")
                .or_else(|| parsed.get("resourceProfile"))
                .and_then(Value::as_str);
            let Some(profile) = raw_profile.and_then(ResourceProfile::parse) else {
                send_no_store_json(
                    stream,
                    400,
                    "Bad Request",
                    &json!({
                        "ok": false,
                        "error": "invalid profile: expected one of light, balanced, full"
                    }),
                );
                return true;
            };
            let sched = state.scheduler();
            let previous = sched.resource_profile();
            let next_status = sched.set_resource_profile(profile);
            state.job_events.notify_all();
            send_no_store_json(
                stream,
                200,
                "OK",
                &build_profile_payload(&next_status, Some(previous)),
            );
        }
        _ => {
            send_json_response_with_headers(
                stream,
                405,
                "Method Not Allowed",
                "Allow: GET, POST, PUT\r\nCache-Control: no-store\r\n",
                &json!({"ok": false, "error": "method not allowed"}),
            );
        }
    }
    true
}
