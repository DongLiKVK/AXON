//! Loopback-only deterministic test-control plane (`/v1/compute/_test/*`), virtual clock,
//! device-state simulator, HTTP barrier, timeline, and fault injector for AECP V1.0.1-R2.
//!
//! Disabled by default; routes return 404 unless the daemon is explicitly launched with
//! `enable_test_control = true` on a loopback host. Every endpoint requires admin auth.

use std::collections::HashMap;

use axon_pool_scheduler::compute::{SimulatedDeviceEntry, parse_verifier_mode};
use serde::Deserialize;
use serde_json::{Value, json};

use super::super::DaemonState;
use super::{ApiErr, check_admin_auth, parse_json_body, parse_json_value, parse_limit};

pub(super) fn check_pre_commit_fault(state: &DaemonState, op: &str) -> Result<(), ApiErr> {
    if !state.compute_test_control_enabled {
        return Ok(());
    }
    for action in ["service_unavailable", "storage_write_failure"] {
        if state.compute_test_control.take_match(action, op) {
            return Err(ApiErr::new(
                503,
                "Service Unavailable",
                "service_unavailable",
                format!("injected {action} fault for {op}"),
                true,
            ));
        }
    }
    Ok(())
}

pub(super) fn should_drop_response_after_commit(state: &DaemonState, op: &str) -> bool {
    state.compute_test_control_enabled
        && state.compute_test_control.take_match("drop_response_after_commit", op)
}

pub(super) fn should_force_device_release_conflict(state: &DaemonState, op: &str) -> bool {
    state.compute_test_control_enabled
        && state.compute_test_control.take_match("device_release_conflict", op)
}

#[derive(Debug, Deserialize)]
struct ClockAdvanceRequest {
    #[serde(default)]
    delta_ms: Option<u64>,
    #[serde(default)]
    set_now_ms: Option<u64>,
    #[serde(default)]
    now_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct PreemptTestRequest {
    lease_id: String,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FencingSeedRequest {
    floor: u64,
}

#[derive(Debug, Deserialize)]
struct FaultTestRequest {
    action: String,
    #[serde(default)]
    op: Option<String>,
    #[serde(default)]
    count: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct DeviceStateRequest {
    #[serde(default)]
    gpu_uuid: Option<String>,
    #[serde(default)]
    occupied: Option<bool>,
    #[serde(default)]
    residual_vram_mib: Option<u64>,
    #[serde(default)]
    conflict: Option<bool>,
    #[serde(default)]
    active_holder_lease_id: Option<String>,
    #[serde(default)]
    conflict_detail: Option<String>,
    #[serde(default)]
    verifier_mode: Option<String>,
    #[serde(default)]
    clear: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct BarrierRequest {
    action: String,
    #[serde(default)]
    scenario: Option<String>,
    #[serde(default)]
    first_winner: Option<String>,
    #[serde(default)]
    job_id: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

fn handle_device_state(body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let req: DeviceStateRequest = parse_json_body(body)?;
    if let Some(ref mode_raw) = req.verifier_mode {
        let mode = parse_verifier_mode(mode_raw).map_err(ApiErr::from)?;
        state.compute.set_verifier_mode(mode);
    }
    if req.clear == Some(true) {
        state.compute.clear_simulated_device_state(req.gpu_uuid.as_deref());
        return Ok((200, json!({
            "ok": true,
            "cleared": true,
            "gpu_uuid": req.gpu_uuid,
            "verifier_mode": state.compute.verifier_mode().as_str(),
        })));
    }
    if let Some(ref uuid) = req.gpu_uuid {
        let entry = SimulatedDeviceEntry {
            occupied: req.occupied.unwrap_or(false) || req.conflict.unwrap_or(false),
            residual_vram_mib: req.residual_vram_mib.unwrap_or(0),
            active_holder_lease_id: req.active_holder_lease_id,
            conflict_detail: req.conflict_detail,
        };
        state.compute.set_simulated_device_state(uuid, entry);
    }
    Ok((200, json!({
        "ok": true,
        "gpu_uuid": req.gpu_uuid,
        "verifier_mode": state.compute.verifier_mode().as_str(),
    })))
}

fn handle_barrier(body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let req: BarrierRequest = parse_json_body(body)?;
    match req.action.trim().to_ascii_lowercase().as_str() {
        "arm" => {
            let scenario = match (req.scenario.as_deref(), req.first_winner.as_deref()) {
                (Some("cancel_before_dispatch"), _) | (_, Some("cancel")) => "cancel_before_dispatch",
                (Some("dispatch_before_cancel"), _) | (_, Some("dispatch")) => "dispatch_before_cancel",
                _ => return Err(ApiErr::bad_request("barrier arm requires scenario=cancel_before_dispatch|dispatch_before_cancel or first_winner=cancel|dispatch")),
            };
            state.compute_barrier.arm(scenario, req.job_id, req.timeout_ms.unwrap_or(3_000));
            Ok((200, json!({ "ok": true, "barrier": state.compute_barrier.status() })))
        }
        "clear" => {
            state.compute_barrier.clear();
            Ok((200, json!({ "ok": true, "barrier": state.compute_barrier.status() })))
        }
        "status" => Ok((200, json!({ "ok": true, "barrier": state.compute_barrier.status() }))),
        other => Err(ApiErr::bad_request(format!("unsupported barrier action `{other}`"))),
    }
}

fn opt_nullable_str(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<Option<String>>, ApiErr> {
    match obj.get(key) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            Ok(Some((!trimmed.is_empty()).then(|| trimmed.to_string())))
        }
        Some(_) => Err(ApiErr::bad_request(format!(
            "field `{key}` must be a string or null"
        ))),
    }
}

fn parse_opt_i64_nonneg(query: &HashMap<String, String>, key: &str) -> Result<Option<i64>, ApiErr> {
    match query.get(key).map(String::as_str).map(str::trim) {
        None | Some("") => Ok(None),
        Some(raw) => {
            let val = raw
                .parse::<i64>()
                .map_err(|_| ApiErr::bad_request(format!("invalid integer query param `{key}`")))?;
            if val < 0 {
                return Err(ApiErr::bad_request(format!(
                    "query param `{key}` must be >= 0"
                )));
            }
            Ok(Some(val))
        }
    }
}

fn parse_opt_usize_pos(query: &HashMap<String, String>, key: &str) -> Result<Option<usize>, ApiErr> {
    match query.get(key).map(String::as_str).map(str::trim) {
        None | Some("") => Ok(None),
        Some(raw) => {
            let val = raw
                .parse::<usize>()
                .map_err(|_| ApiErr::bad_request(format!("invalid integer query param `{key}`")))?;
            if val == 0 {
                return Err(ApiErr::bad_request(format!(
                    "query param `{key}` must be >= 1"
                )));
            }
            Ok(Some(val))
        }
    }
}

fn handle_case_context(body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let val = parse_json_value(body)?;
    let obj = val
        .as_object()
        .ok_or_else(|| ApiErr::bad_request("case-context body must be a JSON object"))?;
    let run_patch = opt_nullable_str(obj, "run_id")?;
    let round_patch = opt_nullable_str(obj, "round_id")?;
    let case_patch = opt_nullable_str(obj, "case_id")?;
    let seed = match obj.get("seed") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| ApiErr::bad_request("field `seed` must be an unsigned integer"))?,
        ),
    };
    let manifest_sha = match obj.get("contract_manifest_sha256") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err(ApiErr::bad_request(
                "field `contract_manifest_sha256` must be a string",
            ));
        }
    };
    let (cur_run, cur_round, cur_case) = state.compute.get_active_context().map_err(ApiErr::from)?;
    let next_run = match run_patch {
        Some(v) => v,
        None => cur_run.or_else(|| Some(state.compute_run_id.clone())),
    };
    let next_round = match round_patch {
        Some(v) => v,
        None => cur_round,
    };
    let next_case = match case_patch {
        Some(v) => v,
        None => cur_case,
    };
    let (persisted_run, persisted_round, persisted_case) = state
        .compute
        .set_active_context(
            next_run.as_deref(),
            next_round.as_deref(),
            next_case.as_deref(),
            state.compute_now_ms(),
        )
        .map_err(ApiErr::from)?;
    let ctx = state.compute_case_context.replace_persisted(
        persisted_run,
        persisted_round,
        persisted_case,
        seed,
        manifest_sha,
    );
    Ok((200, json!({ "ok": true, "context": ctx })))
}

fn handle_events(query: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let after_id = parse_opt_i64_nonneg(query, "after_id")?.unwrap_or(0);
    let limit = parse_opt_usize_pos(query, "limit")?.unwrap_or(500);
    let (event_seq, total_events) = state.compute.timeline_event_stats().map_err(ApiErr::from)?;
    let (events, has_more) = state
        .compute
        .list_timeline_events_page(after_id, Some(limit))
        .map_err(ApiErr::from)?;
    let returned = events.len();
    let page_first_event_id = events.first().map(|e| e.event_id);
    let page_last_event_id = events.last().map(|e| e.event_id);
    let next_after_id = has_more.then_some(page_last_event_id).flatten();
    Ok((200, json!({
        "ok": true,
        "run_id": state.compute_run_id,
        "instance_id": state.compute_instance_id,
        "event_seq": event_seq,
        "total_events": total_events,
        "after_id": after_id,
        "limit": limit,
        "returned": returned,
        "page_first_event_id": page_first_event_id,
        "page_last_event_id": page_last_event_id,
        "has_more": has_more,
        "next_after_id": next_after_id,
        "events": events,
    })))
}

fn handle_ledger(query: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let events_after = parse_opt_i64_nonneg(query, "events_after")?;
    let events_limit = parse_opt_usize_pos(query, "events_limit")?;
    let snap = state
        .compute
        .export_ledger_snapshot_paginated(events_after, events_limit)
        .map_err(ApiErr::from)?;
    let round_override = query.get("round_id").map(|s| s.trim()).filter(|s| !s.is_empty()).map(ToOwned::to_owned);
    let case_override = query.get("case_id").map(|s| s.trim()).filter(|s| !s.is_empty()).map(ToOwned::to_owned);
    let seed_override = query.get("seed").and_then(|s| s.trim().parse::<u64>().ok());
    let snapshot_kind = match query.get("snapshot_kind").map(|s| s.trim()).filter(|s| !s.is_empty()) {
        None | Some("CASE") => "CASE",
        Some("ROUND_END") => "ROUND_END",
        Some("PRE_RESTART") => "PRE_RESTART",
        Some(other) => {
            return Err(ApiErr::bad_request(format!(
                "invalid snapshot_kind `{other}`; expected CASE, ROUND_END, or PRE_RESTART"
            )));
        }
    };
    let meta = state.compute_case_context.next_snapshot_meta(
        &state.compute_instance_id,
        round_override,
        case_override,
        seed_override,
        &snap.timeline_events,
    );
    Ok((200, json!({
        "ok": true,
        "run_id": state.compute_run_id,
        "round_id": meta.round_id,
        "case_id": meta.case_id,
        "instance_id": state.compute_instance_id,
        "seed": meta.seed,
        "snapshot_id": meta.snapshot_id,
        "snapshot_kind": snapshot_kind,
        "event_seq": snap.event_seq,
        "timeline_events_total": snap.timeline_events_total,
        "events_after": snap.events_after.unwrap_or(0),
        "events_limit": snap.events_limit,
        "events_returned": snap.events_returned,
        "page_first_event_id": snap.page_first_event_id,
        "page_last_event_id": snap.page_last_event_id,
        "has_more": snap.has_more,
        "next_after_id": snap.next_after_id,
        "events_truncated": snap.events_truncated,
        "contract_manifest_sha256": meta.contract_manifest_sha256,
        "binary_sha256": meta.binary_sha256,
        "case_event_index": meta.case_event_index,
        "now_ms": state.compute_now_ms(),
        "verifier_mode": state.compute.verifier_mode().as_str(),
        "jobs": snap.jobs,
        "leases": snap.leases,
        "receipts": snap.receipts,
        "receipt_audits": snap.receipt_audits,
        "nodes": snap.nodes,
        "gpus": snap.gpus,
        "queued_requests": snap.queued_requests,
        "resource_claims_count": snap.resource_claims_count,
        "device_verifications": snap.device_verifications,
        "gpu_recoveries": snap.gpu_recoveries,
        "idempotency_count": snap.idempotency_count,
        "idempotency_hit_count": snap.idempotency_hit_count,
        "receipt_accepted_count": snap.receipt_accepted_count,
        "receipt_rejected_count": snap.receipt_rejected_count,
        "vram_reconciliation": snap.vram_reconciliation,
        "timeline_events": snap.timeline_events,
        "transitions": snap.transitions,
        "invariants": snap.invariants,
    })))
}

pub(super) fn dispatch_test_control(
    method: &str,
    subpath: &str,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<(u16, Value), ApiErr> {
    if !state.compute_test_control_enabled {
        return Err(ApiErr::not_found("invalid_request", "compute route not found"));
    }
    check_admin_auth(headers, state)?;
    match (method, subpath) {
        ("POST", "clock/advance") => {
            let req: ClockAdvanceRequest = serde_json::from_value(parse_json_value(body)?)
                .map_err(|e| ApiErr::bad_request(format!("invalid clock advance body: {e}")))?;
            let now_ms = state.compute_test_control.advance(req.delta_ms, req.set_now_ms.or(req.now_ms));
            Ok((200, json!({ "ok": true, "now_ms": now_ms })))
        }
        ("POST", "dispatch-queued") => {
            let participating = state.compute_barrier.enter_dispatch();
            let now_ms = state.compute_now_ms();
            let res = state.compute.dispatch_next_queued(now_ms).map_err(ApiErr::from);
            if participating { state.compute_barrier.finish_dispatch(); }
            let dispatched = res?;
            Ok((200, json!({ "ok": true, "now_ms": now_ms, "dispatched": dispatched })))
        }
        ("POST", "reap") => {
            let now_ms = state.compute_now_ms();
            let report = state.compute.reap_expired_leases(now_ms).map_err(ApiErr::from)?;
            Ok((200, json!({ "ok": true, "now_ms": now_ms, "report": report })))
        }
        ("POST", "preempt") => {
            let req: PreemptTestRequest = parse_json_body(body)?;
            let now_ms = state.compute_now_ms();
            let reason = req.reason.as_deref().unwrap_or("test_preempt");
            let lease = state.compute.request_preempt_for_lease(&req.lease_id, reason, now_ms).map_err(ApiErr::from)?;
            Ok((200, json!({ "ok": true, "now_ms": now_ms, "lease": lease })))
        }
        ("POST", "fencing-seed") => {
            let req: FencingSeedRequest = parse_json_body(body)?;
            let floor = state.compute.set_fencing_token_floor(req.floor, state.compute_now_ms()).map_err(ApiErr::from)?;
            Ok((200, json!({ "ok": true, "fencing_token_floor": floor })))
        }
        ("POST", "fault") => {
            let req: FaultTestRequest = parse_json_body(body)?;
            match req.action.as_str() {
                "drop_response_after_commit" | "service_unavailable" | "storage_write_failure" | "device_release_conflict" | "clear" => {}
                other => return Err(ApiErr::bad_request(format!("unsupported test fault action `{other}`"))),
            }
            state.compute_test_control.set_fault(&req.action, req.op, req.count);
            Ok((200, json!({ "ok": true, "action": req.action })))
        }
        ("POST", "device-state") => handle_device_state(body, state),
        ("POST", "barrier") => handle_barrier(body, state),
        ("POST", "case-context") => handle_case_context(body, state),
        ("GET", "timeline") => {
            let limit = parse_limit(query.get("limit").map(String::as_str), 200)?;
            let events = state.compute.list_timeline_events(limit).map_err(ApiErr::from)?;
            Ok((200, json!({ "ok": true, "instance_id": state.compute_instance_id, "timeline_events": events })))
        }
        ("GET", "events") => handle_events(query, state),
        ("GET", "ledger") => handle_ledger(query, state),
        _ => Err(ApiErr::not_found("invalid_request", "compute test-control route not found")),
    }
}
