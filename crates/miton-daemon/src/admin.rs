//! Administrative, health, probing, usage, and AECP compute-read endpoints for Miton.

use std::collections::HashMap;
use std::net::TcpStream;

use axon_pool_transport::config::{EndpointConfig, save_config};
use serde_json::json;

use crate::probe::probe_endpoint;
use crate::server::{
    MitonState, check_bearer_header, send_json_response, send_json_response_with_headers,
};
use crate::wall_now_ms;

pub(crate) fn handle_health(stream: &mut TcpStream, state: &MitonState) {
    let cfg = state.config();
    let active_slots = cfg.endpoints.iter().filter(|e| e.enabled).count();
    let health_map = state.load_slot_health().unwrap_or_default();
    let now_ms = wall_now_ms();
    let healthy_slots = cfg
        .endpoints
        .iter()
        .filter(|e| {
            e.enabled
                && health_map
                    .get(&e.id)
                    .map(|h| h.cooldown_until_ms <= now_ms && h.consecutive_failures == 0)
                    .unwrap_or(true)
        })
        .count();

    send_json_response(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "service": "miton",
            "version": env!("CARGO_PKG_VERSION"),
            "port": state.port,
            "mitonDbPath": state.db_path.display().to_string(),
            "activeSlots": active_slots,
            "healthySlots": healthy_slots,
            "prunedOrphanSlots": state.pruned_orphan_slots(),
            "startedAtMs": state.started_at_ms,
        }),
    );
}

pub(crate) fn handle_status(stream: &mut TcpStream, state: &MitonState) {
    let cfg = state.config();
    let health_map = state.load_slot_health().unwrap_or_default();
    let summary = state.summary_counts().ok();
    let now_ms = wall_now_ms();

    let slots: Vec<_> = cfg
        .endpoints
        .iter()
        .map(|ep| {
            let health = health_map.get(&ep.id);
            let healthy = health
                .map(|h| h.cooldown_until_ms <= now_ms && h.consecutive_failures == 0)
                .unwrap_or(true);
            json!({
                "id": ep.id,
                "displayName": ep.display_name,
                "enabled": ep.enabled,
                "family": ep.family,
                "model": ep.model,
                "costTier": ep.cost_tier.as_str(),
                "healthy": healthy,
                "consecutiveFailures": health.map(|h| h.consecutive_failures).unwrap_or(0),
                "cooldownUntilMs": health.map(|h| h.cooldown_until_ms).unwrap_or(0),
                "lastErrorCode": health.and_then(|h| h.last_error_code.clone()),
                "lastOkAtMs": health.and_then(|h| h.last_ok_at_ms),
                "lastFailedAtMs": health.and_then(|h| h.last_failed_at_ms),
            })
        })
        .collect();

    send_json_response(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "service": "miton",
            "version": env!("CARGO_PKG_VERSION"),
            "maxCostTier": cfg.policy.max_cost_tier.as_str(),
            "prunedOrphanSlots": state.pruned_orphan_slots(),
            "slotCount": slots.len(),
            "slots": slots,
            "ledgerSummary": summary,
        }),
    );
}

pub(crate) fn handle_list_endpoints(stream: &mut TcpStream, state: &MitonState) {
    let cfg = state.config();
    let health_map = state.load_slot_health().unwrap_or_default();
    let now_ms = wall_now_ms();
    let items: Vec<_> = cfg
        .endpoints
        .iter()
        .map(|ep| {
            let health = health_map.get(&ep.id);
            let healthy = health
                .map(|h| h.cooldown_until_ms <= now_ms && h.consecutive_failures == 0)
                .unwrap_or(true);
            let has_key = ep
                .api_key_env
                .as_deref()
                .map(|k| state.secrets.has_key(k))
                .unwrap_or(false);
            json!({
                "id": ep.id,
                "displayName": ep.display_name,
                "enabled": ep.enabled,
                "family": ep.family,
                "baseUrl": ep.base_url,
                "model": ep.model,
                "costTier": ep.cost_tier.as_str(),
                "apiKeyConfigured": has_key,
                "healthy": healthy,
                "lastErrorCode": health.and_then(|h| h.last_error_code.clone()),
                "cooldownUntilMs": health.map(|h| h.cooldown_until_ms).unwrap_or(0),
            })
        })
        .collect();
    send_json_response(
        stream,
        200,
        "OK",
        &json!({ "ok": true, "endpoints": items }),
    );
}

pub(crate) fn handle_upsert_endpoint(
    headers: &HashMap<String, String>,
    body: &[u8],
    stream: &mut TcpStream,
    state: &MitonState,
) {
    if !authorize_control_or_auth(headers, state) {
        send_json_response(
            stream,
            401,
            "Unauthorized",
            &json!({"ok": false, "error": "unauthorized"}),
        );
        return;
    }
    let ep: EndpointConfig = match serde_json::from_slice(body) {
        Ok(e) => e,
        Err(err) => {
            send_json_response(
                stream,
                400,
                "Bad Request",
                &json!({"ok": false, "error": format!("invalid endpoint JSON: {err}")}),
            );
            return;
        }
    };
    let mut cfg = state.config();
    if let Some(existing) = cfg.endpoints.iter_mut().find(|e| e.id == ep.id) {
        *existing = ep.clone();
    } else {
        cfg.endpoints.push(ep.clone());
    }
    if let Err(err) = save_config(&state.config_path, &cfg) {
        send_json_response(
            stream,
            500,
            "Internal Server Error",
            &json!({"ok": false, "error": format!("failed saving pool.toml: {err}")}),
        );
        return;
    }
    let pruned = state.reload_config_and_prune(cfg);
    send_json_response(
        stream,
        200,
        "OK",
        &json!({"ok": true, "id": ep.id, "prunedOrphanSlots": pruned}),
    );
}

pub(crate) fn handle_delete_endpoint(
    headers: &HashMap<String, String>,
    route_path: &str,
    stream: &mut TcpStream,
    state: &MitonState,
) {
    if !authorize_control_or_auth(headers, state) {
        send_json_response(
            stream,
            401,
            "Unauthorized",
            &json!({"ok": false, "error": "unauthorized"}),
        );
        return;
    }
    let Some(slot_id) = route_path.strip_prefix("/api/endpoints/").filter(|s| !s.is_empty()) else {
        send_json_response(
            stream,
            400,
            "Bad Request",
            &json!({"ok": false, "error": "missing endpoint id"}),
        );
        return;
    };
    let mut cfg = state.config();
    let before = cfg.endpoints.len();
    cfg.endpoints.retain(|e| e.id != slot_id);
    if cfg.endpoints.len() == before {
        send_json_response(
            stream,
            404,
            "Not Found",
            &json!({"ok": false, "error": format!("endpoint `{slot_id}` not found")}),
        );
        return;
    }
    if let Err(err) = save_config(&state.config_path, &cfg) {
        send_json_response(
            stream,
            500,
            "Internal Server Error",
            &json!({"ok": false, "error": format!("failed saving pool.toml: {err}")}),
        );
        return;
    }
    let pruned = state.reload_config_and_prune(cfg);
    send_json_response(
        stream,
        200,
        "OK",
        &json!({"ok": true, "deleted": slot_id, "prunedOrphanSlots": pruned}),
    );
}

pub(crate) fn handle_probe_slot(route_path: &str, stream: &mut TcpStream, state: &MitonState) {
    let Some(rest) = route_path.strip_prefix("/api/slots/") else {
        return;
    };
    let Some(slot_id) = rest.strip_suffix("/probe").filter(|s| !s.is_empty()) else {
        return;
    };
    let cfg = state.config();
    let Some(ep) = cfg.endpoints.iter().find(|e| e.id == slot_id).cloned() else {
        send_json_response(
            stream,
            404,
            "Not Found",
            &json!({"ok": false, "error": format!("slot `{slot_id}` not found")}),
        );
        return;
    };
    let ledger = state.ledger.lock().unwrap_or_else(|e| e.into_inner());
    let outcome = probe_endpoint(&ep, &state.secrets, &ledger, ep.timeout_ms.min(5_000));
    send_json_response(
        stream,
        200,
        "OK",
        &json!({ "ok": true, "probe": outcome }),
    );
}

pub(crate) fn handle_slot_ledger(route_path: &str, stream: &mut TcpStream, state: &MitonState) {
    let Some(rest) = route_path.strip_prefix("/api/slots/") else {
        return;
    };
    let Some(slot_id) = rest.strip_suffix("/ledger").filter(|s| !s.is_empty()) else {
        return;
    };
    let ledger = state.ledger.lock().unwrap_or_else(|e| e.into_inner());
    match ledger.query_slot_ledger(slot_id, None, 50) {
        Ok(page) => send_json_response(stream, 200, "OK", &json!({ "ok": true, "ledger": page })),
        Err(err) => send_json_response(
            stream,
            500,
            "Internal Server Error",
            &json!({ "ok": false, "error": err.to_string() }),
        ),
    }
}

pub(crate) fn handle_usage(stream: &mut TcpStream, state: &MitonState) {
    let now_ms = wall_now_ms();
    let since_today = now_ms.saturating_sub(24 * 60 * 60 * 1_000);
    let since_7d = now_ms.saturating_sub(7 * 24 * 60 * 60 * 1_000);
    let ledger = state.ledger.lock().unwrap_or_else(|e| e.into_inner());
    let summary = ledger.summary_counts().ok();
    let windows = ledger
        .summarize_slot_usage_windows(since_today, since_7d)
        .unwrap_or_default();
    send_json_response(
        stream,
        200,
        "OK",
        &json!({
            "ok": true,
            "summary": summary,
            "slots": windows,
        }),
    );
}

pub(crate) fn try_handle_compute_read_route(
    method: &str,
    route_path: &str,
    stream: &mut TcpStream,
    state: &MitonState,
) -> bool {
    if method != "GET" || !route_path.starts_with("/v1/compute/") {
        return false;
    }
    let compute = state.compute.lock().unwrap_or_else(|e| e.into_inner());
    match route_path {
        "/v1/compute/overview" => {
            let nodes = compute.list_nodes().unwrap_or_default();
            let gpus = compute.list_gpus().unwrap_or_default();
            let models = compute.list_models().unwrap_or_default();
            send_json_response_with_headers(
                stream,
                200,
                "OK",
                "Cache-Control: no-store\r\n",
                &json!({
                    "ok": true,
                    "service": "miton",
                    "nodeCount": nodes.len(),
                    "gpuCount": gpus.len(),
                    "modelCount": models.len(),
                }),
            );
            true
        }
        "/v1/compute/nodes" => {
            let nodes = compute.list_nodes().unwrap_or_default();
            send_json_response(stream, 200, "OK", &json!({ "ok": true, "nodes": nodes }));
            true
        }
        "/v1/compute/gpus" => {
            let gpus = compute.list_gpus().unwrap_or_default();
            send_json_response(stream, 200, "OK", &json!({ "ok": true, "gpus": gpus }));
            true
        }
        "/v1/compute/models" => {
            let models = compute.list_models().unwrap_or_default();
            send_json_response(stream, 200, "OK", &json!({ "ok": true, "models": models }));
            true
        }
        "/v1/compute/policy" => {
            let cfg = state.config();
            send_json_response(
                stream,
                200,
                "OK",
                &json!({
                    "ok": true,
                    "maxCostTier": cfg.policy.max_cost_tier.as_str(),
                    "defaultCostTier": cfg.policy.effective_default_cost_tier().as_str(),
                    "maxGlobalConcurrency": cfg.policy.max_global_concurrency,
                }),
            );
            true
        }
        _ => false,
    }
}

fn authorize_control_or_auth(headers: &HashMap<String, String>, state: &MitonState) -> bool {
    if check_bearer_header(headers, &state.control_token) {
        return true;
    }
    if let Some(tok) = state.auth_token.as_deref() {
        return check_bearer_header(headers, tok);
    }
    true
}
