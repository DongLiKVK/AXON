//! AECP V1.0.1-R2 HTTP route handlers: single-call jobs, compatible leases, ownership-aware
//! job views, atomic cancel (with C08/C21 barrier), receipts, dual-fenced heartbeat/renew,
//! default-deny release/preempt-ack, and isolated admin-only single-GPU recovery.

use std::collections::HashMap;

use axon_core::compute::{
    CallerSystem, ComputeReceiptRequest, ComputeRequest, LeaseState, WorkerStopEvidence,
    check_raw_receipt_json,
};
use axon_pool_scheduler::compute::{
    CallerAuthContext, ReleaseAckParams, SubmitJobV101Outcome, parse_verifier_mode,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::super::DaemonState;
use super::test_control::{
    check_pre_commit_fault, should_drop_response_after_commit, should_force_device_release_conflict,
};
use super::{
    ApiErr, check_admin_auth, check_caller_consistency, check_write_auth, extract_caller_header,
    extract_idempotency_key, parse_json_body, parse_json_value, parse_resource_state,
};

pub(super) struct V101Result {
    pub(super) status: u16,
    pub(super) body: Value,
    pub(super) drop_response: bool,
}

impl V101Result {
    fn ok(status: u16, body: Value) -> Self {
        Self { status, body, drop_response: false }
    }

    fn maybe_drop(status: u16, body: Value, state: &DaemonState, op: &str) -> Self {
        Self { status, body, drop_response: should_drop_response_after_commit(state, op) }
    }
}

#[derive(Debug, Deserialize)]
struct CancelJobBody {
    #[serde(default)]
    lease_id: Option<String>,
    #[serde(default)]
    generation: Option<u64>,
    #[serde(default)]
    fencing_token: Option<u64>,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LeaseRenewBody {
    #[serde(default)]
    generation: Option<u64>,
    #[serde(default)]
    fencing_token: Option<u64>,
    #[serde(default)]
    extend_ttl_ms: Option<u64>,
    #[serde(default)]
    job_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LeaseReleaseBody {
    #[serde(default)]
    generation: Option<u64>,
    #[serde(default)]
    fencing_token: Option<u64>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    checkpoint_ref: Option<String>,
    #[serde(default)]
    preempt_round: Option<u64>,
    #[serde(default)]
    job_id: Option<String>,
    /// Deprecated audit-only client claim; NEVER authoritative in R2.
    #[serde(default)]
    device_release_verified: Option<bool>,
    #[serde(default)]
    release_evidence: Option<WorkerStopEvidence>,
    #[serde(default)]
    worker_stop_confirmed: Option<bool>,
    #[serde(default)]
    stopped_at_ms: Option<u64>,
    #[serde(default)]
    last_valid_exec_at_ms: Option<u64>,
    #[serde(default)]
    evidence_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GpuRecoverBody {
    verified: bool,
    reason: String,
    #[serde(default)]
    operator: Option<String>,
    #[serde(default)]
    verifier_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GpuStateBody {
    state: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    verified: bool,
}

fn header_project_id(headers: &HashMap<String, String>) -> Option<String> {
    headers.get("x-axon-project-id").map(|s| s.trim()).filter(|s| !s.is_empty()).map(ToOwned::to_owned)
}

fn require_dual_fencing(generation: Option<u64>, fencing_token: Option<u64>) -> Result<(u64, u64), ApiErr> {
    match (generation, fencing_token) {
        (Some(g), Some(t)) if g >= 1 && t >= 1 => Ok((g, t)),
        (None, _) => Err(ApiErr::bad_request("missing required field `generation`")),
        (_, None) => Err(ApiErr::bad_request("missing required field `fencing_token`")),
        _ => Err(ApiErr::bad_request("dual fencing fields `generation` and `fencing_token` must be >= 1")),
    }
}

fn caller_is_owner(
    headers: &HashMap<String, String>,
    state: &DaemonState,
    job_caller: CallerSystem,
    job_project: &str,
) -> Result<bool, ApiErr> {
    if check_admin_auth(headers, state).is_ok() {
        return Ok(true);
    }
    let Some(hdr_caller) = extract_caller_header(headers)? else { return Ok(false) };
    if hdr_caller != job_caller {
        return Ok(false);
    }
    Ok(header_project_id(headers).is_none_or(|p| p == job_project))
}

fn assemble_worker_stop_evidence(req: &LeaseReleaseBody) -> Option<WorkerStopEvidence> {
    if let Some(ev) = req.release_evidence.clone() {
        return Some(ev);
    }
    if req.worker_stop_confirmed.is_some() || req.stopped_at_ms.is_some() || req.evidence_id.is_some() {
        return Some(WorkerStopEvidence {
            worker_stopped: req.worker_stop_confirmed.unwrap_or(false),
            stopped_at_ms: req.stopped_at_ms,
            last_valid_exec_at_ms: req.last_valid_exec_at_ms,
            worker_ack_at_ms: None,
            evidence_id: req.evidence_id.clone(),
            evidence_timestamp_ms: req.stopped_at_ms,
            checkpoint_ref: req.checkpoint_ref.clone(),
            source: Some("http_flat_fields".to_string()),
        });
    }
    None
}

pub(super) fn handle_submit_job(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let mut req: ComputeRequest = parse_json_body(body)?;
    check_caller_consistency(headers, req.caller)?;
    let idem_key = extract_idempotency_key(headers, req.idempotency_key.as_deref())?
        .ok_or_else(|| ApiErr::bad_request("POST /v1/compute/jobs requires Idempotency-Key"))?;
    req.idempotency_key = Some(idem_key);
    check_pre_commit_fault(state, "submit_job")?;
    let auth = CallerAuthContext::default_for(req.caller, &req.project_id);
    match state.compute.submit_job_v101(&req, &auth, state.compute_now_ms()).map_err(ApiErr::from)? {
        SubmitJobV101Outcome::Dispatched { job, lease, preview, replayed } => Ok(V101Result::maybe_drop(
            201,
            json!({ "ok": true, "outcome": "dispatched", "replayed": replayed, "job_id": job.job_id, "job": job, "lease": lease, "preview": preview }),
            state, "submit_job",
        )),
        SubmitJobV101Outcome::Queued { job, preview, replayed } => Ok(V101Result::maybe_drop(
            202,
            json!({ "ok": true, "outcome": "queued", "replayed": replayed, "job_id": job.job_id, "job": job, "lease": Value::Null, "preview": preview }),
            state, "submit_job",
        )),
        SubmitJobV101Outcome::TerminalReplay { job, already_terminal, replayed } => Ok(V101Result::ok(
            200,
            json!({ "ok": true, "outcome": "terminal_replay", "already_terminal": already_terminal, "replayed": replayed, "job_id": job.job_id, "job": job, "lease": Value::Null }),
        )),
    }
}

pub(super) fn handle_create_lease(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let mut req: ComputeRequest = parse_json_body(body)?;
    check_caller_consistency(headers, req.caller)?;
    let idem_key = extract_idempotency_key(headers, req.idempotency_key.as_deref())?
        .ok_or_else(|| ApiErr::bad_request("POST /v1/compute/leases requires Idempotency-Key"))?;
    req.idempotency_key = Some(idem_key);
    check_pre_commit_fault(state, "acquire_lease")?;
    let auth = CallerAuthContext::default_for(req.caller, &req.project_id);
    let (job, lease) = state.compute.acquire_lease_and_job_for_request(&req, &auth, state.compute_now_ms()).map_err(ApiErr::from)?;
    Ok(V101Result::maybe_drop(201, json!({ "ok": true, "job_id": job.job_id, "job": job, "lease": lease }), state, "acquire_lease"))
}

pub(super) fn handle_get_job(job_id: &str, headers: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let job = state.compute.get_job(job_id).map_err(ApiErr::from)?
        .ok_or_else(|| ApiErr::not_found("job_not_found", format!("job not found: {job_id}")))?;
    let is_owner = caller_is_owner(headers, state, job.caller, &job.project_id)?;
    let receipt_count = state.compute.list_job_receipts(job_id).map_err(ApiErr::from)?.len();
    let lease = if is_owner {
        match job.lease_id.as_deref() {
            Some(lid) => state.compute.get_lease(lid).map_err(ApiErr::from)?,
            None => None,
        }
    } else {
        None
    };
    let visibility = if is_owner { "owner" } else { "public_readonly" };
    Ok((200, json!({
        "ok": true, "visibility": visibility, "job": job, "lease": lease,
        "receipt_count": receipt_count, "checkpoint_ref": job.checkpoint_ref, "latest_receipt_id": job.latest_receipt_id,
    })))
}

pub(super) fn handle_cancel_job(job_id: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let req: CancelJobBody = serde_json::from_value(parse_json_value(body)?)
        .map_err(|e| ApiErr::bad_request(format!("invalid cancel body: {e}")))?;
    let is_admin = check_admin_auth(headers, state).is_ok();
    let hdr_caller = extract_caller_header(headers)?;
    let hdr_proj = header_project_id(headers);
    let binding = match (&req.lease_id, req.generation, req.fencing_token) {
        (Some(lid), Some(g), Some(t)) => Some((lid.as_str(), g, t)),
        (None, None, None) => None,
        _ => return Err(ApiErr::bad_request("bound cancel requires all of `lease_id`, `generation`, and `fencing_token`")),
    };
    let reason = req.reason.as_deref().unwrap_or("cancel");
    let participating = state.compute_barrier.enter_cancel(job_id);
    let res = (|| {
        let existing = state.compute.get_job(job_id).map_err(ApiErr::from)?
            .ok_or_else(|| ApiErr::not_found("job_not_found", format!("job not found: {job_id}")))?;
        let caller = hdr_caller.unwrap_or(existing.caller);
        let project_id = hdr_proj.as_deref().unwrap_or(existing.project_id.as_str());
        state.compute.cancel_job(job_id, caller, project_id, is_admin, binding, reason, state.compute_now_ms()).map_err(ApiErr::from)
    })();
    if participating { state.compute_barrier.finish_cancel(); }
    let outcome = res?;
    Ok(V101Result::ok(200, json!({
        "ok": true, "job": outcome.job, "lease": outcome.lease,
        "already_terminal": outcome.already_terminal, "gpu_released": outcome.gpu_released, "release_required": outcome.release_required,
    })))
}

pub(super) fn handle_submit_receipt(job_id: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let raw = parse_json_value(body)?;
    check_raw_receipt_json(&raw).map_err(ApiErr::from)?;
    let mut req: ComputeReceiptRequest = serde_json::from_value(raw)
        .map_err(|e| ApiErr::bad_request(format!("invalid receipt body: {e}")))?;
    if req.job_id != job_id {
        return Err(ApiErr::bad_request(format!("body job_id `{}` conflicts with path job_id `{job_id}`", req.job_id)));
    }
    if req.generation == 0 || req.fencing_token == 0 {
        return Err(ApiErr::bad_request("dual fencing fields must be >= 1"));
    }
    req.idempotency_key = extract_idempotency_key(headers, req.idempotency_key.as_deref())?;
    let existing = state.compute.get_job(job_id).map_err(ApiErr::from)?
        .ok_or_else(|| ApiErr::not_found("job_not_found", format!("job not found: {job_id}")))?;
    let caller = extract_caller_header(headers)?.unwrap_or(existing.caller);
    let hdr_proj = header_project_id(headers);
    let project_id = hdr_proj.as_deref().unwrap_or(existing.project_id.as_str());
    check_pre_commit_fault(state, "submit_receipt")?;
    let (record, replayed) = state.compute.accept_receipt(caller, project_id, &req, state.compute_now_ms()).map_err(ApiErr::from)?;
    let status = if replayed { 200 } else { 201 };
    Ok(V101Result::maybe_drop(status, json!({ "ok": true, "replayed": replayed, "receipt": record }), state, "submit_receipt"))
}

pub(super) fn handle_list_receipts(job_id: &str, headers: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let job = state.compute.get_job(job_id).map_err(ApiErr::from)?
        .ok_or_else(|| ApiErr::not_found("job_not_found", format!("job not found: {job_id}")))?;
    if !caller_is_owner(headers, state, job.caller, &job.project_id)? {
        return Err(ApiErr::new(403, "Forbidden", "permission_denied", "not authorized to read receipts for this job", false));
    }
    let receipts = state.compute.list_job_receipts(job_id).map_err(ApiErr::from)?;
    Ok((200, json!({ "ok": true, "job_id": job_id, "receipts": receipts })))
}

pub(super) fn handle_renew_lease(lease_id: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let req: LeaseRenewBody = parse_json_body(body)?;
    let (generation, fencing_token) = require_dual_fencing(req.generation, req.fencing_token)?;
    let caller = extract_caller_header(headers)?;
    let project_id = header_project_id(headers);
    check_pre_commit_fault(state, "heartbeat")?;
    let lease = state.compute.renew_lease_v101(
        lease_id, caller, project_id.as_deref(), req.job_id.as_deref(),
        generation, fencing_token, req.extend_ttl_ms.unwrap_or(60_000).max(1), state.compute_now_ms(),
    ).map_err(ApiErr::from)?;
    let drain_required = matches!(lease.state, LeaseState::PreemptRequested | LeaseState::Releasing);
    Ok(V101Result::maybe_drop(200, json!({
        "ok": true, "lease": lease, "expires_at_ms": lease.expires_at_ms,
        "drain_required": drain_required, "drain_requested": drain_required,
        "preempt_round": lease.preempt_round, "drain_deadline_ms": lease.drain_deadline_ms, "drain_advisory": lease.drain_advisory,
    }), state, "heartbeat"))
}

pub(super) fn handle_release_or_preempt_ack(
    lease_id: &str,
    is_preempt_ack: bool,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<V101Result, ApiErr> {
    check_write_auth(headers, state)?;
    let req: LeaseReleaseBody = parse_json_body(body)?;
    let (generation, fencing_token) = require_dual_fencing(req.generation, req.fencing_token)?;
    let caller = extract_caller_header(headers)?;
    let project_id = header_project_id(headers);
    let op = if is_preempt_ack { "preempt_ack" } else { "release" };
    check_pre_commit_fault(state, op)?;
    let evidence = assemble_worker_stop_evidence(&req);
    let params = ReleaseAckParams {
        lease_id: lease_id.to_string(),
        caller,
        project_id,
        job_id: req.job_id,
        generation,
        fencing_token,
        is_preempt_ack,
        preempt_round: req.preempt_round,
        checkpoint_ref: req.checkpoint_ref,
        worker_stop_evidence: evidence,
        client_claimed_verified: req.device_release_verified,
        reason: req.reason.unwrap_or_else(|| if is_preempt_ack { "worker_preempt_checkpoint_ack" } else { "worker_release" }.to_string()),
    };
    let force_conflict = should_force_device_release_conflict(state, op);
    let outcome = state.compute.ack_release_r2(params, force_conflict, state.compute_now_ms()).map_err(ApiErr::from)?;
    if outcome.quarantined {
        let msg = outcome.device_verification.as_ref().and_then(|v| v.failure_reason.clone())
            .unwrap_or_else(|| "device release could not be verified; GPU quarantined".to_string());
        return Ok(V101Result::maybe_drop(409, json!({
            "ok": false,
            "code": "quarantine_requires_verification",
            "error": msg,
            "retryable": false,
            "gpu_released": false,
            "quarantined": true,
            "quarantined_gpu_uuids": outcome.quarantined_gpu_uuids,
            "lease": outcome.lease,
            "device_verification": outcome.device_verification,
        }), state, op));
    }
    Ok(V101Result::maybe_drop(200, json!({
        "ok": true,
        "replayed": outcome.replayed,
        "gpu_released": true,
        "quarantined": false,
        "lease": outcome.lease,
        "checkpoint_ref": outcome.lease.checkpoint_ref,
        "device_release_verified": outcome.lease.device_release_verified,
        "worker_stop_confirmed": outcome.lease.worker_stop_confirmed,
        "device_verification": outcome.device_verification,
    }), state, op))
}

pub(super) fn handle_gpu_verify_recover(
    gpu_uuid: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<(u16, Value), ApiErr> {
    check_admin_auth(headers, state)?;
    let req: GpuRecoverBody = parse_json_body(body)?;
    if req.reason.trim().is_empty() {
        return Err(ApiErr::bad_request("missing required non-empty field `reason`"));
    }
    let mode_override = req.verifier_mode.as_deref().map(parse_verifier_mode).transpose().map_err(ApiErr::from)?;
    let (gpu, recovery, verification) = state
        .compute
        .verify_and_recover_gpu(gpu_uuid, req.verified, mode_override, req.operator.as_deref(), &req.reason, state.compute_now_ms())
        .map_err(ApiErr::from)?;
    Ok((200, json!({
        "ok": true,
        "idempotent_noop": recovery.idempotent_noop,
        "gpu": gpu,
        "recovery": recovery,
        "device_verification": verification,
    })))
}

pub(super) fn handle_gpu_state(
    gpu_uuid: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
    state: &DaemonState,
) -> Result<(u16, Value), ApiErr> {
    check_admin_auth(headers, state)?;
    let req: GpuStateBody = parse_json_body(body)?;
    let to = parse_resource_state(&req.state)?;
    let gpu = state.compute.transition_gpu_state(
        gpu_uuid, to, state.compute_now_ms(),
        req.reason.as_deref().unwrap_or("admin_gpu_state_change"),
        req.source.as_deref().unwrap_or("http_api"),
        req.verified,
    ).map_err(ApiErr::from)?;
    Ok((200, json!({ "ok": true, "gpu": gpu })))
}
