//! Route handlers for the AECP V1.0 `/v1/compute/*` HTTP API.

use std::collections::{HashMap, HashSet};

use axon_core::compute::{
    ComputeJobRecord, ComputeJobState, ComputeLease, ComputePriority, ComputeRequest, GpuRecord,
    NodeRecord, PerfObservation, ResourceState, SchedulingMode, ScoringWeights, StorageNetworkView,
    WaitReason, WorkloadCategory, WorkloadKind,
};
use axon_pool_scheduler::compute::{
    BaselineKind, CallerAuthContext, SimulationConfig, run_baseline_comparison, run_simulation,
};
use axon_store::compute::{GpuHeartbeat, JobFilter, NodeHeartbeat};
use serde::Deserialize;
use serde_json::{Value, json};

use super::super::DaemonState;
use super::{
    ApiErr, check_admin_auth, check_caller_consistency, check_write_auth, open_ro_store,
    open_rw_store, parse_bool_query, parse_caller, parse_job_state, parse_json_body,
    parse_json_value, parse_lease_state, parse_limit, parse_priority, parse_resource_state,
    parse_window_ms, parse_workload,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyPatchRequest {
    mode: Option<SchedulingMode>,
    scheduling_mode: Option<SchedulingMode>,
    weights: Option<ScoringWeights>,
    background_enabled: Option<bool>,
    background_compute_enabled: Option<bool>,
    scheduler_paused: Option<bool>,
    idle_sleep_after_secs: Option<u64>,
    preemption_enabled: Option<bool>,
    default_grace_period_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct RegisterNodeEnvelope {
    node: NodeRecord,
    #[serde(default)]
    gpus: Vec<GpuRecord>,
    #[serde(default)]
    storage: Option<StorageNetworkView>,
}

#[derive(Debug, Deserialize)]
struct NodeStateRequest {
    state: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    verified: bool,
}

#[derive(Debug, Deserialize)]
struct SimulateRequest {
    #[serde(default)]
    node_count: Option<usize>,
    #[serde(default)]
    job_count: Option<usize>,
    #[serde(default)]
    seed: Option<u64>,
    #[serde(default)]
    baseline: Option<String>,
    #[serde(default)]
    compare_baselines: bool,
    #[serde(default)]
    include_oversized_probe: Option<bool>,
}

fn to_json_obj(val: impl serde::Serialize) -> Result<serde_json::Map<String, Value>, ApiErr> {
    match serde_json::to_value(val).map_err(|e| ApiErr::internal(e.to_string()))? {
        Value::Object(map) => Ok(map),
        _ => Err(ApiErr::internal("expected JSON object")),
    }
}

fn policy_response(policy: &axon_core::compute::SchedulingPolicy) -> Result<(u16, Value), ApiErr> {
    let mut obj = to_json_obj(policy)?;
    obj.insert("ok".into(), json!(true));
    obj.insert("scheduling_mode".into(), json!(policy.mode));
    obj.insert("background_compute_enabled".into(), json!(policy.background_enabled));
    Ok((200, Value::Object(obj)))
}

fn query_trimmed<'a>(q: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    q.get(key).map(|s| s.trim()).filter(|s| !s.is_empty())
}

pub(super) fn handle_health(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let mut obj = to_json_obj(state.compute.health(state.compute_now_ms()).map_err(ApiErr::from)?)?;
    obj.insert("contract_version".into(), json!("v1.0"));
    obj.insert("protocol_version".into(), json!("v1.0.1"));
    obj.insert("simulated".into(), json!(false));
    Ok((200, Value::Object(obj)))
}

fn classify_workload_str(raw: &str) -> Option<WorkloadCategory> {
    WorkloadKind::ALL.iter().find(|w| w.as_str().eq_ignore_ascii_case(raw)).map(|w| w.category())
}

fn gpu_category_counts(
    gpus: &[GpuRecord],
    leases: &[ComputeLease],
    jobs: &[ComputeJobRecord],
) -> (u32, u32, u32) {
    let job_by_lease: HashMap<&str, &ComputeJobRecord> =
        jobs.iter().filter_map(|j| j.lease_id.as_deref().map(|lid| (lid, j))).collect();
    let (mut train, mut infer, mut sms) = (HashSet::new(), HashSet::new(), HashSet::new());
    for lease in leases.iter().filter(|l| l.state.holds_resources()) {
        if let Some(job) = job_by_lease.get(lease.lease_id.as_str()) {
            let target = match job.workload_type.category() {
                WorkloadCategory::ModelTraining => Some(&mut train),
                WorkloadCategory::AiInference => Some(&mut infer),
                WorkloadCategory::SmsMemory => Some(&mut sms),
                _ => None,
            };
            if let Some(set) = target {
                for uuid in &lease.gpu_uuids { set.insert(uuid.as_str()); }
            }
        }
    }
    for gpu in gpus {
        for raw_wl in &gpu.active_workloads {
            match classify_workload_str(raw_wl) {
                Some(WorkloadCategory::ModelTraining) => { train.insert(gpu.gpu_uuid.as_str()); }
                Some(WorkloadCategory::AiInference) => { infer.insert(gpu.gpu_uuid.as_str()); }
                Some(WorkloadCategory::SmsMemory) => { sms.insert(gpu.gpu_uuid.as_str()); }
                _ => {}
            }
        }
    }
    (train.len() as u32, infer.len() as u32, sms.len() as u32)
}

pub(super) fn handle_overview(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let overview = state.compute.overview(state.compute_now_ms()).map_err(ApiErr::from)?;
    let store = open_ro_store(state)?;
    let (nodes, gpus, leases, jobs) = (
        store.list_nodes().map_err(ApiErr::from)?,
        store.list_gpus().map_err(ApiErr::from)?,
        store.list_leases(None, None).map_err(ApiErr::from)?,
        store.list_jobs(&JobFilter::default()).map_err(ApiErr::from)?,
    );
    let (training_gpus, inference_gpus, sms_gpus) = gpu_category_counts(&gpus, &leases, &jobs);
    let used_vram_mib: u64 = gpus.iter().fold(0, |acc, g| acc.saturating_add(g.vram_used_mib));
    let schedulable_gpus = gpus.iter().filter(|g| g.state.is_schedulable()).count() as u32;
    let reserved_gpus = gpus.iter().filter(|g| g.state == ResourceState::Reserved).count() as u32;
    let reserved_count = leases.iter().filter(|l| l.state.holds_resources()).count() as u32;
    let error_nodes = nodes.iter().filter(|n| matches!(n.state, ResourceState::Error | ResourceState::Quarantined)).count() as u32;
    let powers: Vec<u32> = gpus.iter().filter_map(|g| g.power_draw_watts).collect();
    let total_power_watts: Option<u64> = (!powers.is_empty()).then(|| powers.into_iter().map(u64::from).sum());

    let mut obj = to_json_obj(&overview)?;
    obj.insert("ok".into(), json!(true));
    obj.insert("training_gpus".into(), json!(training_gpus));
    obj.insert("inference_gpus".into(), json!(inference_gpus));
    obj.insert("sms_gpus".into(), json!(sms_gpus));
    obj.insert("total_vram_mib".into(), json!(overview.total_non_contiguous_vram_mib));
    obj.insert("used_vram_mib".into(), json!(used_vram_mib));
    obj.insert("schedulable_gpus".into(), json!(schedulable_gpus));
    obj.insert("reserved_gpus".into(), json!(reserved_gpus));
    obj.insert("reserved_count".into(), json!(reserved_count));
    obj.insert("error_nodes".into(), json!(error_nodes));
    obj.insert("total_power_watts".into(), json!(total_power_watts));
    obj.insert("today_energy_kwh".into(), Value::Null);
    obj.insert("data_source".into(), json!("live"));
    obj.insert("simulated".into(), json!(false));
    Ok((200, Value::Object(obj)))
}

pub(super) fn handle_resources(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let overview = state.compute.overview(state.compute_now_ms()).map_err(ApiErr::from)?;
    let store = open_ro_store(state)?;
    Ok((200, json!({
        "ok": true, "data_source": "live", "simulated": false,
        "max_single_gpu_vram_mib": overview.max_single_gpu_vram_mib,
        "total_non_contiguous_vram_mib": overview.total_non_contiguous_vram_mib,
        "non_contiguous_vram_note": overview.non_contiguous_vram_note,
        "cpu_pool": overview.cpu_pool,
        "nodes": store.list_nodes().map_err(ApiErr::from)?,
        "gpus": store.list_gpus().map_err(ApiErr::from)?,
        "models": store.list_models().map_err(ApiErr::from)?,
    })))
}

pub(super) fn handle_list_nodes(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let state_f = q.get("state").map(|s| parse_resource_state(s)).transpose()?;
    let wl_f = query_trimmed(q, "workload").map(|s| s.to_ascii_lowercase());
    let pc_f = q.get("power_controllable").map(|s| parse_bool_query(s)).transpose()?;
    let limit = parse_limit(q.get("limit").map(String::as_str), 200)?;

    let store = open_ro_store(state)?;
    let gpus = store.list_gpus().map_err(ApiErr::from)?;
    let mut nodes = store.list_nodes().map_err(ApiErr::from)?;
    nodes.retain(|n| {
        if state_f.is_some_and(|st| n.state != st) || pc_f.is_some_and(|pc| n.power_controllable != pc) {
            return false;
        }
        if let Some(ref wf) = wl_f {
            let cap = n.capabilities.iter().any(|c| c.eq_ignore_ascii_case(wf));
            let tag = n.tags.iter().any(|t| t.eq_ignore_ascii_case(wf));
            let gpu = gpus.iter().any(|g| g.node_id == n.node_id && g.active_workloads.iter().any(|w| w.eq_ignore_ascii_case(wf)));
            return cap || tag || gpu;
        }
        true
    });
    let total = nodes.len();
    nodes.truncate(limit);
    Ok((200, json!({"ok": true, "nodes": nodes, "total": total, "has_more": total > limit, "data_source": "live", "simulated": false})))
}

pub(super) fn handle_list_gpus(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let node_f = query_trimmed(q, "node_id");
    let state_f = q.get("state").map(|s| parse_resource_state(s)).transpose()?;
    let limit = parse_limit(q.get("limit").map(String::as_str), 200)?;
    let store = open_ro_store(state)?;
    let (mut gpus, leases, jobs) = (
        store.list_gpus().map_err(ApiErr::from)?,
        store.list_leases(None, None).map_err(ApiErr::from)?,
        store.list_jobs(&JobFilter::default()).map_err(ApiErr::from)?,
    );
    gpus.retain(|g| node_f.is_none_or(|n| g.node_id == n) && state_f.is_none_or(|s| g.state == s));
    let total = gpus.len();
    gpus.truncate(limit);
    let job_by_lease: HashMap<&str, &ComputeJobRecord> =
        jobs.iter().filter_map(|j| j.lease_id.as_deref().map(|lid| (lid, j))).collect();
    let enriched: Vec<Value> = gpus.iter().map(|g| {
        let mut obj = serde_json::to_value(g).ok().and_then(|v| v.as_object().cloned()).unwrap_or_default();
        let active_lease = leases.iter().find(|l| {
            l.state.holds_resources()
                && (l.gpu_uuids.iter().any(|u| u == &g.gpu_uuid)
                    || g.active_leases.iter().any(|id| id == &l.lease_id))
        });
        let job = active_lease.and_then(|l| job_by_lease.get(l.lease_id.as_str()).copied());
        obj.insert("project_id".into(), active_lease.map_or(Value::Null, |l| json!(l.project_id)));
        obj.insert("priority".into(), active_lease.map_or(Value::Null, |l| json!(l.priority)));
        obj.insert("preemptible".into(), active_lease.map_or(Value::Null, |l| json!(l.preemptible)));
        obj.insert("progress_pct".into(), job.and_then(|j| j.progress_pct).map_or(Value::Null, |p| json!(p)));
        obj.insert("eta_secs".into(), job.and_then(|j| j.estimated_remaining_ms).map_or(Value::Null, |ms| json!(ms / 1000)));
        Value::Object(obj)
    }).collect();
    Ok((200, json!({"ok": true, "gpus": enriched, "total": total, "has_more": total > limit, "data_source": "live", "simulated": false})))
}

pub(super) fn handle_list_models(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let models = open_ro_store(state)?.list_models().map_err(ApiErr::from)?;
    let total = models.len();
    Ok((200, json!({"ok": true, "models": models, "total": total, "data_source": "live", "simulated": false})))
}

pub(super) fn handle_capabilities() -> Result<(u16, Value), ApiErr> {
    let workloads: Vec<Value> = WorkloadKind::ALL.iter().map(|w| json!({"kind": w.as_str(), "category": w.category().as_str(), "profile": w.default_profile()})).collect();
    let categories = [WorkloadCategory::AiInference, WorkloadCategory::ModelTraining, WorkloadCategory::SmsMemory, WorkloadCategory::Engineering, WorkloadCategory::Background]
        .iter().map(|c| c.as_str()).collect::<Vec<_>>();
    Ok((200, json!({
        "ok": true, "contract_version": "v1.0", "protocol_version": "v1.0.1", "categories": categories, "workloads": workloads,
        "scheduling_modes": SchedulingMode::ALL.iter().map(|m| m.as_str()).collect::<Vec<_>>(),
        "priorities": ComputePriority::ALL.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
        "resource_states": ResourceState::ALL.iter().map(|s| json!({"state": s.as_str(), "label_zh": s.label_zh()})).collect::<Vec<_>>(),
        "wait_reasons": WaitReason::ALL.iter().map(|w| json!({"reason": w.as_str(), "label_zh": w.label_zh()})).collect::<Vec<_>>(),
        "advisory_power_only": true, "non_contiguous_multi_gpu_vram": true, "distributed_training_supported": false,
    })))
}

pub(super) fn handle_list_leases(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let state_f = q.get("state").map(|s| parse_lease_state(s)).transpose()?;
    let caller_f = q.get("caller").map(|s| parse_caller(s)).transpose()?;
    let node_f = query_trimmed(q, "node_id");
    let proj_f = query_trimmed(q, "project_id");
    let limit = parse_limit(q.get("limit").map(String::as_str), 200)?;
    let mut leases = open_ro_store(state)?.list_leases(state_f, node_f).map_err(ApiErr::from)?;
    leases.retain(|l| caller_f.is_none_or(|c| l.caller == c) && proj_f.is_none_or(|p| l.project_id == p));
    let total = leases.len();
    leases.truncate(limit);
    Ok((200, json!({"ok": true, "leases": leases, "total": total, "has_more": total > limit, "data_source": "live", "simulated": false})))
}

fn job_to_queue_value(job: &ComputeJobRecord, aged: Option<&axon_pool_scheduler::compute::QueuedJobView>) -> Value {
    let mut val = serde_json::to_value(job).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        if let Some(v) = aged {
            obj.insert("base_priority".into(), json!(v.base_priority));
            obj.insert("effective_priority".into(), json!(v.effective_priority));
            obj.insert("waited_ms".into(), json!(v.waited_ms));
            obj.insert("aging_boost".into(), json!(v.aging_boost));
        } else if let Some(started) = job.started_at_ms {
            obj.insert("waited_ms".into(), json!(started.saturating_sub(job.created_at_ms)));
        }
    }
    val
}

pub(super) fn handle_queue(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let proj_f = query_trimmed(q, "project_id");
    let wl_f = q.get("workload").map(|s| parse_workload(s)).transpose()?;
    let prio_f = q.get("priority").map(|s| parse_priority(s)).transpose()?;
    let state_f = match query_trimmed(q, "state") {
        None => None,
        Some(s) if s.eq_ignore_ascii_case("all") => None,
        Some(s) => Some(parse_job_state(s)?),
    };
    let limit = parse_limit(q.get("limit").map(String::as_str), 200)?;

    let mut items: Vec<Value> = if state_f == Some(ComputeJobState::Queued) {
        state.compute.queue(state.compute_now_ms()).map_err(ApiErr::from)?.into_iter()
            .filter(|v| proj_f.is_none_or(|p| v.job.project_id == p) && wl_f.is_none_or(|w| v.job.workload_type == w) && prio_f.is_none_or(|p| v.job.priority == p))
            .map(|v| job_to_queue_value(&v.job, Some(&v)))
            .collect()
    } else {
        let aged_list = if state_f.is_none() { state.compute.queue(state.compute_now_ms()).map_err(ApiErr::from)? } else { Vec::new() };
        let aged_map: HashMap<&str, &axon_pool_scheduler::compute::QueuedJobView> =
            aged_list.iter().map(|v| (v.job.job_id.as_str(), v)).collect();
        let filter = JobFilter { state: state_f, project_id: proj_f.map(ToOwned::to_owned), priority: prio_f, ..JobFilter::default() };
        open_ro_store(state)?.list_jobs(&filter).map_err(ApiErr::from)?.into_iter()
            .filter(|j| wl_f.is_none_or(|w| j.workload_type == w))
            .map(|j| {
                let aged = aged_map.get(j.job_id.as_str()).copied();
                job_to_queue_value(&j, aged)
            }).collect()
    };
    let total = items.len();
    items.truncate(limit);
    Ok((200, json!({"ok": true, "queue": items, "total": total, "has_more": total > limit, "data_source": "live", "simulated": false})))
}

pub(super) fn handle_metrics(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let now_ms = state.compute_now_ms();
    let ov = state.compute.overview(now_ms).map_err(ApiErr::from)?;
    let health = state.compute.health(now_ms).map_err(ApiErr::from)?;
    Ok((200, json!({
        "ok": true, "health_ok": health.ok,
        "total_nodes": ov.total_nodes, "online_nodes": ov.online_nodes,
        "total_gpus": ov.total_gpus, "idle_gpus": ov.idle_gpus,
        "busy_gpus": ov.busy_gpus, "quarantined_gpus": ov.quarantined_gpus,
        "active_leases": ov.active_leases, "queued_jobs": ov.queued_jobs, "running_jobs": ov.running_jobs,
        "active_model_downloads": ov.active_model_downloads,
        "max_concurrent_model_downloads": ov.max_concurrent_model_downloads,
        "stale_node_count": health.stale_node_ids.len(),
        "vram_mismatch_count": health.vram_mismatches.len(),
        "simulated": false,
    })))
}

fn compute_project_shares(h: &axon_pool_scheduler::compute::ClusterHistory, now_ms: u64) -> Vec<Value> {
    let mut by_proj: HashMap<&str, u64> = HashMap::new();
    for l in &h.recent_leases {
        let start = l.created_at_ms.max(h.since_ms);
        let end = l.worker_release_ack_at_ms.unwrap_or_else(|| if l.state.holds_resources() { now_ms } else { l.last_heartbeat_ms });
        let dur = end.saturating_sub(start);
        if dur > 0 { *by_proj.entry(l.project_id.as_str()).or_insert(0) += dur; }
    }
    if by_proj.is_empty() {
        for j in &h.recent_jobs {
            if let Some(started) = j.started_at_ms {
                let start = started.max(h.since_ms);
                let end = j.completed_at_ms.unwrap_or_else(|| j.updated_at_ms.max(now_ms));
                let dur = end.saturating_sub(start);
                if dur > 0 { *by_proj.entry(j.project_id.as_str()).or_insert(0) += dur; }
            }
        }
    }
    let total_ms: u64 = by_proj.values().copied().sum();
    if total_ms == 0 { return Vec::new(); }
    let mut rows: Vec<(&str, u64)> = by_proj.into_iter().collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    rows.into_iter().map(|(pid, ms)| {
        let pct = ((ms as f64 * 100.0) / total_ms as f64 * 10.0).round() / 10.0;
        json!({"project_id": pid, "duration_secs": ms as f64 / 1000.0, "share_pct": pct})
    }).collect()
}

pub(super) fn handle_history(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let (label, window_ms) = parse_window_ms(q.get("window").map(String::as_str))?;
    let now_ms = state.compute_now_ms();
    let h = state.compute.history(window_ms, now_ms).map_err(ApiErr::from)?;
    let gpus = open_ro_store(state)?.list_gpus().map_err(ApiErr::from)?;
    let sample_count = h.transitions.len() + h.recent_jobs.len() + h.recent_leases.len();
    let data_source = if sample_count == 0 { "empty" } else { "live" };

    let wait_samples: Vec<u64> = h.recent_jobs.iter()
        .filter_map(|j| j.started_at_ms.filter(|&s| s >= j.created_at_ms).map(|s| s - j.created_at_ms))
        .collect();
    let avg_wait_ms: Option<f64> = (!wait_samples.is_empty())
        .then(|| wait_samples.iter().map(|&v| v as f64).sum::<f64>() / wait_samples.len() as f64);

    let completed = h.recent_jobs.iter().filter(|j| j.state == ComputeJobState::Completed).count();
    let outcome_total = h.recent_jobs.iter()
        .filter(|j| matches!(j.state, ComputeJobState::Completed | ComputeJobState::Failed | ComputeJobState::UnknownOutcome))
        .count();
    let success_rate_pct: Option<f64> = (outcome_total > 0)
        .then(|| ((completed as f64 * 100.0) / outcome_total as f64 * 10.0).round() / 10.0);

    let model_load_count = h.transitions.iter().filter(|t| t.to_state.eq_ignore_ascii_case("LOADING")).count();
    let eff_samples: Vec<u64> = h.recent_jobs.iter()
        .filter_map(|j| match (j.started_at_ms, j.completed_at_ms) {
            (Some(s), Some(c)) if c >= s => Some(c - s),
            _ => None,
        }).collect();
    let effective_compute_secs: Option<f64> = (!eff_samples.is_empty())
        .then(|| eff_samples.iter().copied().sum::<u64>() as f64 / 1000.0);

    let gpu_utilization: Vec<Value> = gpus.iter().filter_map(|g| {
        g.gpu_utilization_pct.map(|pct| json!({"gpu_id": g.gpu_id, "gpu_uuid": g.gpu_uuid, "node_id": g.node_id, "utilization_pct": pct}))
    }).collect();
    let project_shares = compute_project_shares(&h, now_ms);

    Ok((200, json!({
        "ok": true, "window": label, "window_ms": h.window_ms, "since_ms": h.since_ms,
        "sample_count": sample_count, "data_source": data_source, "simulated": false,
        "avg_wait_ms": avg_wait_ms, "success_rate_pct": success_rate_pct,
        "model_load_count": model_load_count, "model_switch_cost_ms": Value::Null,
        "reclaimed_time_secs": Value::Null, "effective_compute_secs": effective_compute_secs,
        "throughput_tps": Value::Null, "energy_kwh": Value::Null,
        "gpu_utilization": gpu_utilization, "project_shares": project_shares,
        "transitions": h.transitions, "recent_jobs": h.recent_jobs, "recent_leases": h.recent_leases,
    })))
}

pub(super) fn handle_get_policy(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    policy_response(&state.compute.get_policy().map_err(ApiErr::from)?)
}

pub(super) fn handle_put_policy(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_admin_auth(headers, state)?;
    let patch: PolicyPatchRequest = parse_json_body(body)?;
    if let (Some(a), Some(b)) = (patch.mode, patch.scheduling_mode) && a != b {
        return Err(ApiErr::bad_request("mode conflicts with scheduling_mode"));
    }
    if let (Some(a), Some(b)) = (patch.background_enabled, patch.background_compute_enabled) && a != b {
        return Err(ApiErr::bad_request("background_enabled conflicts with background_compute_enabled"));
    }
    let mut policy = state.compute.get_policy().map_err(ApiErr::from)?;
    if let Some(next_mode) = patch.mode.or(patch.scheduling_mode) {
        policy.mode = next_mode;
        if patch.weights.is_none() { policy.weights = ScoringWeights::for_mode(next_mode); }
    }
    if let Some(w) = patch.weights {
        if !w.is_valid() {
            return Err(ApiErr::bad_request(format!("scoring weights must sum to 100, got {}", w.sum())));
        }
        policy.weights = w;
    }
    if let Some(bg) = patch.background_enabled.or(patch.background_compute_enabled) { policy.background_enabled = bg; }
    if let Some(paused) = patch.scheduler_paused { policy.scheduler_paused = paused; }
    if let Some(idle_s) = patch.idle_sleep_after_secs { policy.idle_sleep_after_secs = idle_s; }
    if let Some(preempt) = patch.preemption_enabled { policy.preemption_enabled = preempt; }
    if let Some(grace) = patch.default_grace_period_ms { policy.default_grace_period_ms = grace; }
    state.compute.set_policy(&policy, state.compute_now_ms()).map_err(ApiErr::from)?;
    policy_response(&policy)
}

pub(super) fn handle_power_advisories(state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let advisories = state.compute.power_advisories(state.compute_now_ms()).map_err(ApiErr::from)?;
    Ok((200, json!({"ok": true, "recommended_only": true, "advisories": advisories, "data_source": "live", "simulated": false})))
}

pub(super) fn handle_perf_summary(q: &HashMap<String, String>, state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let node_id = query_trimmed(q, "node_id").ok_or_else(|| ApiErr::bad_request("missing query param `node_id`"))?;
    let gpu_model = query_trimmed(q, "gpu_model").ok_or_else(|| ApiErr::bad_request("missing query param `gpu_model`"))?;
    let workload = parse_workload(q.get("workload").ok_or_else(|| ApiErr::bad_request("missing query param `workload`"))?)?;
    let model_id = query_trimmed(q, "model_id");
    let since_ms = q.get("since_ms").map(|s| s.trim().parse::<u64>().map_err(|_| ApiErr::bad_request("invalid `since_ms`"))).transpose()?.unwrap_or(0);
    let summary = open_ro_store(state)?.summarize_perf(node_id, gpu_model, workload, model_id, since_ms).map_err(ApiErr::from)?;
    let src = if summary.is_some() { "live" } else { "empty" };
    Ok((200, json!({"ok": true, "summary": summary, "data_source": src, "simulated": false})))
}

pub(super) fn handle_perf_record(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_write_auth(headers, state)?;
    let obs: PerfObservation = parse_json_body(body)?;
    state.compute.record_perf(&obs).map_err(ApiErr::from)?;
    Ok((201, json!({"ok": true, "observation_id": obs.observation_id})))
}

pub(super) fn handle_preview(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    let req: ComputeRequest = parse_json_body(body)?;
    check_caller_consistency(headers, req.caller)?;
    let auth = CallerAuthContext::default_for(req.caller, &req.project_id);
    let mut preview = state.compute.preview(&req, &auth, state.compute_now_ms()).map_err(ApiErr::from)?;
    preview.side_effects = false;
    let mut obj = to_json_obj(preview)?;
    obj.insert("ok".into(), json!(true));
    obj.insert("side_effects".into(), json!(false));
    Ok((200, Value::Object(obj)))
}

pub(super) fn handle_simulate(body: &[u8]) -> Result<(u16, Value), ApiErr> {
    let req: SimulateRequest = serde_json::from_value(parse_json_value(body)?)
        .map_err(|e| ApiErr::bad_request(format!("invalid simulate request: {e}")))?;
    let node_count = req.node_count.unwrap_or(7);
    if !matches!(node_count, 7 | 14 | 30) {
        return Err(ApiErr::bad_request("node_count must be one of 7, 14, or 30"));
    }
    let seed = req.seed.unwrap_or(2026_1230);
    let baseline = match req.baseline.as_deref().map(str::trim) {
        None | Some("") => BaselineKind::FHistoryPredictive,
        Some(raw) => BaselineKind::ALL.iter().copied().find(|b| b.as_str().eq_ignore_ascii_case(raw))
            .ok_or_else(|| ApiErr::bad_request(format!("invalid baseline `{raw}`")))?,
    };
    if req.compare_baselines {
        let cmp = run_baseline_comparison(node_count, seed).map_err(ApiErr::from)?;
        return Ok((200, json!({"ok": true, "simulated": true, "data_source": "simulated", "comparison": cmp})));
    }
    let mut cfg = SimulationConfig::for_nodes(node_count, seed);
    cfg.baseline = baseline;
    if let Some(jobs) = req.job_count { cfg.job_count = jobs.clamp(1, 500); }
    if let Some(probe) = req.include_oversized_probe { cfg.include_oversized_probe = probe; }
    let mut obj = to_json_obj(run_simulation(&cfg).map_err(ApiErr::from)?)?;
    obj.insert("ok".into(), json!(true));
    obj.insert("simulated".into(), json!(true));
    obj.insert("data_source".into(), json!("simulated"));
    Ok((200, Value::Object(obj)))
}

pub(super) fn handle_register_node(headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_write_auth(headers, state)?;
    let raw = parse_json_value(body)?;
    let (node, gpus, storage) = if raw.get("node").is_some() {
        let env: RegisterNodeEnvelope = serde_json::from_value(raw)
            .map_err(|e| ApiErr::bad_request(format!("invalid node registration payload: {e}")))?;
        (env.node, env.gpus, env.storage)
    } else {
        (serde_json::from_value(raw).map_err(|e| ApiErr::bad_request(format!("invalid node record: {e}")))?, Vec::new(), None)
    };
    let saved = state.compute.register_node(node).map_err(ApiErr::from)?;
    let mut saved_gpus = Vec::with_capacity(gpus.len());
    for gpu in gpus { saved_gpus.push(state.compute.upsert_gpu(gpu).map_err(ApiErr::from)?); }
    if let Some(view) = storage { state.compute.update_storage_view(view).map_err(ApiErr::from)?; }
    Ok((200, json!({"ok": true, "node": saved, "gpus": saved_gpus})))
}

pub(super) fn handle_node_heartbeat(node_id: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_write_auth(headers, state)?;
    let raw = parse_json_value(body)?;
    let (mut node_val, gpus_val) = if let Some(n) = raw.get("node") {
        (n.clone(), raw.get("gpus").cloned())
    } else {
        let mut flat = raw;
        let g = flat.as_object_mut().and_then(|o| o.remove("gpus"));
        (flat, g)
    };
    let now_ms = state.compute_now_ms();
    if let Some(obj) = node_val.as_object_mut() {
        obj.entry("node_id").or_insert_with(|| json!(node_id));
        obj.entry("timestamp_ms").or_insert_with(|| json!(now_ms));
    }
    let hb: NodeHeartbeat = serde_json::from_value(node_val)
        .map_err(|e| ApiErr::bad_request(format!("invalid node heartbeat: {e}")))?;
    let gpus: Vec<GpuHeartbeat> = gpus_val.map(serde_json::from_value).transpose()
        .map_err(|e| ApiErr::bad_request(format!("invalid gpu heartbeats: {e}")))?.unwrap_or_default();
    if hb.node_id != node_id {
        return Err(ApiErr::bad_request(format!("body node_id `{}` does not match path `{node_id}`", hb.node_id)));
    }
    // Authoritative Axon clock always overrides node wall clock, with skew audit.
    state.compute.record_heartbeat_with_skew_audit(&hb, &gpus, now_ms).map_err(ApiErr::from)?;
    Ok((200, json!({"ok": true, "node_id": node_id, "gpus_updated": gpus.len(), "timestamp_ms": now_ms})))
}

pub(super) fn handle_node_state(node_id: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_admin_auth(headers, state)?;
    let req: NodeStateRequest = parse_json_body(body)?;
    let to = parse_resource_state(&req.state)?;
    let updated = state.compute.transition_node_state(
        node_id, to, state.compute_now_ms(), req.reason.as_deref().unwrap_or("admin_state_change"),
        req.source.as_deref().unwrap_or("http_api"), req.verified,
    ).map_err(ApiErr::from)?;
    Ok((200, json!({"ok": true, "node": updated})))
}

pub(super) fn handle_job_action(job_id: &str, action: &str, headers: &HashMap<String, String>, body: &[u8], state: &DaemonState) -> Result<(u16, Value), ApiErr> {
    check_write_auth(headers, state)?;
    let payload = parse_json_value(body)?;
    let reason = payload.get("reason").and_then(Value::as_str).unwrap_or(action);
    let mut store = open_rw_store(state)?;
    let existing = store.get_job(job_id).map_err(ApiErr::from)?
        .ok_or_else(|| ApiErr::not_found("job_not_found", format!("job not found: {job_id}")))?;
    let target = match action {
        "pause" if matches!(existing.state, ComputeJobState::Running | ComputeJobState::Loading) => ComputeJobState::Paused,
        "pause" => return Err(ApiErr::conflict("invalid_state_transition", format!("cannot pause job in state {}", existing.state))),
        "resume" if existing.state == ComputeJobState::Paused => ComputeJobState::Queued,
        "resume" => return Err(ApiErr::conflict("invalid_state_transition", format!("cannot resume job in state {}", existing.state))),
        _ => return Err(ApiErr::bad_request("unsupported job action")),
    };
    let updated = store.transition_job_state(job_id, target, state.compute_now_ms(), reason, "http_api").map_err(ApiErr::from)?;
    Ok((200, json!({"ok": true, "job": updated})))
}
