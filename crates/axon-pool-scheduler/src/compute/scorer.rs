//! Deterministic 7-dimension candidate filtering, scoring, and SHA-256 decision hashing.

use std::collections::HashMap;

use axon_core::compute::{
    CandidateExplanation, ComputeError, ComputeLease, ComputeRequest, ExcludedCandidate,
    GpuRecord, ModelRecord, NodeRecord, PerfSummary, ResourceState, SchedulingMode,
    SchedulingPolicy, ScoringWeights, StorageNetworkView, WaitReason,
};
use axon_core::sha256_hex;
use serde::Serialize;

/// Read-only snapshot of cluster state supplied to [`score_candidates`].
#[derive(Debug, Clone)]
pub struct ScoringContext<'a> {
    pub nodes: &'a [NodeRecord],
    pub gpus: &'a [GpuRecord],
    pub leases: &'a [ComputeLease],
    pub storage: &'a HashMap<String, StorageNetworkView>,
    pub perf_summaries: &'a HashMap<(String, String), PerfSummary>,
    pub model: Option<&'a ModelRecord>,
    pub policy: &'a SchedulingPolicy,
    pub active_model_downloads: usize,
    pub max_concurrent_model_downloads: usize,
    pub now_ms: u64,
}

/// Pure, deterministic output produced by [`score_candidates`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScoringOutcome {
    pub mode: SchedulingMode,
    pub weights: ScoringWeights,
    pub selected: Option<CandidateExplanation>,
    pub candidates: Vec<CandidateExplanation>,
    pub excluded: Vec<ExcludedCandidate>,
    pub requires_model_load: bool,
    pub estimated_runtime_ms: u64,
    pub estimated_wait_ms: u64,
    pub decision_sha256: String,
}

#[derive(Serialize)]
struct DecisionDigestPayload<'a> {
    request_id: &'a str,
    mode: SchedulingMode,
    weights: ScoringWeights,
    selected_node_id: Option<&'a str>,
    selected_gpu_uuids: &'a [String],
    candidate_scores: Vec<(&'a str, &'a [String], u32)>,
    excluded_reasons: Vec<(&'a str, Option<&'a str>, WaitReason)>,
    requires_model_load: bool,
    estimated_runtime_ms: u64,
}

/// Filters and scores all candidate nodes/GPUs deterministically without side effects.
pub fn score_candidates(
    req: &ComputeRequest,
    ctx: &ScoringContext<'_>,
) -> Result<ScoringOutcome, ComputeError> {
    let mode = req.scheduling.mode_override.unwrap_or(ctx.policy.mode);
    let weights = if let Some(ov) = req.scheduling.mode_override {
        ScoringWeights::for_mode(ov)
    } else if ctx.policy.weights.is_valid() {
        ctx.policy.weights
    } else {
        ScoringWeights::for_mode(mode)
    };

    let mut nodes_sorted: Vec<&NodeRecord> = ctx.nodes.iter().collect();
    nodes_sorted.sort_by(|a, b| a.node_id.cmp(&b.node_id));

    let (mut candidates, mut excluded) = (Vec::new(), Vec::new());
    for node in &nodes_sorted {
        if let Some((reason, detail)) = filter_node(req, node, mode, ctx) {
            excluded.push(ExcludedCandidate { node_id: node.node_id.clone(), gpu_uuid: None, reason, detail });
            continue;
        }
        if req.resources.gpu_count == 0 {
            candidates.push(score_cpu_candidate(req, node, mode, weights, ctx));
        } else {
            score_node_gpus(req, node, mode, weights, ctx, &mut candidates, &mut excluded);
        }
    }
    if candidates.is_empty() && req.resources.gpu_count > 0 && req.resources.allow_cpu_fallback {
        for node in &nodes_sorted {
            if filter_node(req, node, mode, ctx).is_none() {
                let mut cand = score_cpu_candidate(req, node, mode, weights, ctx);
                cand.reasons.push("cpu_fallback".to_string());
                candidates.push(cand);
            }
        }
    }
    candidates.sort_by(|a, b| {
        b.total_score
            .cmp(&a.total_score)
            .then_with(|| a.node_id.cmp(&b.node_id))
            .then_with(|| a.gpu_uuids.cmp(&b.gpu_uuids))
    });

    let selected = candidates.first().cloned();
    let requires_model_load = selected.as_ref().is_some_and(|c| {
        let Some(ref model_id) = req.model_id else { return false };
        !c.gpu_uuids.is_empty()
            && !c.gpu_uuids.iter().all(|u| {
                ctx.gpus.iter().find(|g| g.gpu_uuid == *u).is_some_and(|g| g.has_model_loaded(model_id))
            })
    });
    let estimated_runtime_ms = estimate_runtime_ms(req, selected.as_ref(), requires_model_load, ctx);
    let estimated_wait_ms = if selected.is_none() {
        30_000
    } else if requires_model_load && ctx.active_model_downloads >= ctx.max_concurrent_model_downloads {
        15_000
    } else {
        0
    };
    let payload = DecisionDigestPayload {
        request_id: &req.request_id,
        mode,
        weights,
        selected_node_id: selected.as_ref().map(|s| s.node_id.as_str()),
        selected_gpu_uuids: selected.as_ref().map_or(&[], |s| s.gpu_uuids.as_slice()),
        candidate_scores: candidates.iter().map(|c| (c.node_id.as_str(), c.gpu_uuids.as_slice(), c.total_score)).collect(),
        excluded_reasons: excluded.iter().map(|e| (e.node_id.as_str(), e.gpu_uuid.as_deref(), e.reason)).collect(),
        requires_model_load,
        estimated_runtime_ms,
    };
    let encoded = serde_json::to_vec(&payload).map_err(|e| ComputeError::Internal {
        message: format!("serialize decision digest failed: {e}"),
    })?;
    Ok(ScoringOutcome {
        mode,
        weights,
        selected,
        candidates,
        excluded,
        requires_model_load,
        estimated_runtime_ms,
        estimated_wait_ms,
        decision_sha256: sha256_hex(&encoded),
    })
}

/// Selects the primary actionable wait reason from excluded candidates.
#[must_use]
pub fn primary_wait_reason(excluded: &[ExcludedCandidate]) -> WaitReason {
    const ORDER: [WaitReason; 8] = [
        WaitReason::ModelNotLoaded,
        WaitReason::ResourceReserved,
        WaitReason::InsufficientVram,
        WaitReason::InsufficientStorage,
        WaitReason::NoCompatibleGpu,
        WaitReason::PermissionDenied,
        WaitReason::LowerPriority,
        WaitReason::NodeUnavailable,
    ];
    ORDER
        .into_iter()
        .find(|r| excluded.iter().any(|e| e.reason == *r))
        .unwrap_or(WaitReason::NodeUnavailable)
}

fn filter_node(
    req: &ComputeRequest,
    node: &NodeRecord,
    mode: SchedulingMode,
    ctx: &ScoringContext<'_>,
) -> Option<(WaitReason, String)> {
    if !node.enabled || node.maintenance_mode {
        return Some((WaitReason::NodeUnavailable, format!("disabled={} maintenance={}", !node.enabled, node.maintenance_mode)));
    }
    if !matches!(node.state, ResourceState::Idle | ResourceState::Reserved | ResourceState::Loading | ResourceState::Running) {
        return Some((WaitReason::NodeUnavailable, format!("node state {} not schedulable", node.state)));
    }
    if !req.scheduling.allowed_node_ids.is_empty() && !req.scheduling.allowed_node_ids.iter().any(|id| id == &node.node_id) {
        return Some((WaitReason::NodeUnavailable, "node not in allowed_node_ids".to_string()));
    }
    if req.scheduling.excluded_node_ids.iter().any(|id| id == &node.node_id) {
        return Some((WaitReason::NodeUnavailable, "node in excluded_node_ids".to_string()));
    }
    if mode == SchedulingMode::ManualReservation && req.scheduling.preferred_node_id.as_deref().is_some_and(|p| p != node.node_id) {
        return Some((WaitReason::NodeUnavailable, "manual reservation pinned elsewhere".to_string()));
    }
    if !req.data_scope.allowed_zones.is_empty()
        && !node.tags.iter().any(|t| req.data_scope.allowed_zones.iter().any(|z| t.eq_ignore_ascii_case(z) || *t == format!("zone:{z}")))
    {
        return Some((WaitReason::PermissionDenied, "node outside data_scope.allowed_zones".to_string()));
    }
    if let Some(cap) = req.capabilities.required_capabilities.iter().find(|c| !node.capabilities.iter().any(|nc| nc.eq_ignore_ascii_case(c))) {
        return Some((WaitReason::NoCompatibleGpu, format!("missing capability '{cap}'")));
    }
    if let Some(tag) = req.capabilities.required_tags.iter().find(|t| !node.tags.iter().any(|nt| nt.eq_ignore_ascii_case(t))) {
        return Some((WaitReason::NoCompatibleGpu, format!("missing tag '{tag}'")));
    }
    if node.cpu_cores < req.resources.cpu_cores {
        return Some((WaitReason::NodeUnavailable, format!("CPU cores {} < {}", node.cpu_cores, req.resources.cpu_cores)));
    }
    if node.memory_available_mib < req.resources.memory_mib {
        return Some((WaitReason::NodeUnavailable, format!("host RAM {} < {}", node.memory_available_mib, req.resources.memory_mib)));
    }
    if req.resources.storage_mib > 0
        && let Some(st) = ctx.storage.get(&node.node_id)
        && st.storage_available_mib.unwrap_or(0) < req.resources.storage_mib
    {
        return Some((WaitReason::InsufficientStorage, format!("storage {:?} < {}", st.storage_available_mib, req.resources.storage_mib)));
    }
    None
}

fn filter_gpu(req: &ComputeRequest, gpu: &GpuRecord, ctx: &ScoringContext<'_>) -> Option<(WaitReason, String)> {
    let state_ok = if req.resources.exclusive_gpu {
        gpu.state == ResourceState::Idle
    } else {
        matches!(gpu.state, ResourceState::Idle | ResourceState::Reserved | ResourceState::Loading | ResourceState::Running)
    };
    if !state_ok {
        let r = if matches!(gpu.state, ResourceState::Reserved | ResourceState::Loading | ResourceState::Running) {
            WaitReason::ResourceReserved
        } else {
            WaitReason::NodeUnavailable
        };
        return Some((r, format!("GPU state {} blocks request", gpu.state)));
    }
    if req.resources.exclusive_gpu && !gpu.active_leases.is_empty() {
        return Some((WaitReason::ResourceReserved, format!("exclusive GPU held by {} lease(s)", gpu.active_leases.len())));
    }
    let blocked = ctx.leases.iter().any(|l| {
        let claimed_on_gpu = l.state != axon_core::compute::LeaseState::Revoked
            || gpu.active_leases.iter().any(|id| id == &l.lease_id);
        claimed_on_gpu
            && l.blocks_reallocation(ctx.now_ms)
            && l.gpu_uuids.iter().any(|u| u == &gpu.gpu_uuid)
            && (req.resources.exclusive_gpu || l.reserved_vram_mib >= gpu.vram_available_mib)
    });
    if blocked {
        return Some((WaitReason::ResourceReserved, "GPU blocked by active/unacked lease".to_string()));
    }
    if req.resources.min_vram_mib > gpu.vram_total_mib {
        return Some((WaitReason::InsufficientVram, format!("single-GPU {} < {} MiB", gpu.vram_total_mib, req.resources.min_vram_mib)));
    }
    let free = gpu.vram_unreserved_mib();
    if free < req.resources.min_vram_mib {
        let r = if gpu.reserved_vram_mib > 0 { WaitReason::ResourceReserved } else { WaitReason::InsufficientVram };
        return Some((r, format!("free VRAM {free} < {} MiB", req.resources.min_vram_mib)));
    }
    if let Some(reason) = check_gpu_capabilities(req, gpu, ctx.model) {
        return Some((WaitReason::NoCompatibleGpu, reason));
    }
    if let Some(ref mid) = req.model_id
        && !gpu.has_model_loaded(mid)
        && ctx.active_model_downloads >= ctx.max_concurrent_model_downloads
    {
        return Some((WaitReason::ModelNotLoaded, format!("model {mid} download slots full")));
    }
    None
}

fn check_gpu_capabilities(req: &ComputeRequest, gpu: &GpuRecord, model: Option<&ModelRecord>) -> Option<String> {
    if let Some(p) = req.capabilities.required_precision.iter().find(|p| !gpu.supported_precision.iter().any(|gp| gp.eq_ignore_ascii_case(p))) {
        return Some(format!("missing precision {p}"));
    }
    if let Some(b) = req.capabilities.required_backends.iter().find(|b| !gpu.supported_backends.iter().any(|gb| gb.eq_ignore_ascii_case(b))) {
        return Some(format!("missing backend {b}"));
    }
    if let Some(ref min_cc) = req.capabilities.min_compute_capability
        && parse_cc(&gpu.compute_capability) < parse_cc(min_cc)
    {
        return Some(format!("compute capability {} < {min_cc}", gpu.compute_capability));
    }
    if let Some(m) = model
        && !m.compatible_gpus.is_empty()
        && !m.compatible_gpus.iter().any(|p| gpu.gpu_model.eq_ignore_ascii_case(p) || gpu.gpu_uuid == *p)
    {
        return Some(format!("GPU {} incompatible with {}", gpu.gpu_model, m.model_id));
    }
    None
}

fn parse_cc(cc: &str) -> (u32, u32) {
    let mut parts = cc.trim().split('.');
    (parts.next().and_then(|p| p.parse().ok()).unwrap_or(0), parts.next().and_then(|p| p.parse().ok()).unwrap_or(0))
}

fn score_node_gpus(
    req: &ComputeRequest,
    node: &NodeRecord,
    mode: SchedulingMode,
    weights: ScoringWeights,
    ctx: &ScoringContext<'_>,
    candidates: &mut Vec<CandidateExplanation>,
    excluded: &mut Vec<ExcludedCandidate>,
) {
    let mut node_gpus: Vec<&GpuRecord> = ctx.gpus.iter().filter(|g| g.node_id == node.node_id).collect();
    node_gpus.sort_by(|a, b| a.gpu_uuid.cmp(&b.gpu_uuid));
    if node_gpus.is_empty() {
        excluded.push(ExcludedCandidate { node_id: node.node_id.clone(), gpu_uuid: None, reason: WaitReason::NoCompatibleGpu, detail: "node has no GPUs".to_string() });
        return;
    }
    let mut viable = Vec::new();
    for gpu in node_gpus {
        if let Some((reason, detail)) = filter_gpu(req, gpu, ctx) {
            excluded.push(ExcludedCandidate { node_id: node.node_id.clone(), gpu_uuid: Some(gpu.gpu_uuid.clone()), reason, detail });
        } else {
            viable.push(score_single_gpu(req, node, gpu, mode, weights, ctx));
        }
    }
    let needed = req.resources.gpu_count as usize;
    if needed == 1 {
        candidates.extend(viable);
    } else if viable.len() >= needed {
        viable.sort_by(|a, b| b.total_score.cmp(&a.total_score).then_with(|| a.gpu_uuids.cmp(&b.gpu_uuids)));
        let chosen: Vec<CandidateExplanation> = viable.into_iter().take(needed).collect();
        let avg = |f: fn(&CandidateExplanation) -> u32| chosen.iter().map(f).sum::<u32>() / needed as u32;
        candidates.push(CandidateExplanation {
            node_id: node.node_id.clone(),
            gpu_uuids: chosen.iter().flat_map(|c| c.gpu_uuids.clone()).collect(),
            total_score: avg(|c| c.total_score),
            completion_time_score: avg(|c| c.completion_time_score),
            model_residency_score: avg(|c| c.model_residency_score),
            vram_headroom_score: avg(|c| c.vram_headroom_score),
            historical_perf_score: avg(|c| c.historical_perf_score),
            node_health_score: avg(|c| c.node_health_score),
            energy_cost_score: avg(|c| c.energy_cost_score),
            network_cost_score: avg(|c| c.network_cost_score),
            reasons: vec![format!("multi_gpu_bundle={needed}")],
        });
    } else {
        excluded.push(ExcludedCandidate { node_id: node.node_id.clone(), gpu_uuid: None, reason: WaitReason::ResourceReserved, detail: format!("only {}/{needed} compatible free GPUs", viable.len()) });
    }
}

fn score_single_gpu(
    req: &ComputeRequest,
    node: &NodeRecord,
    gpu: &GpuRecord,
    mode: SchedulingMode,
    weights: ScoringWeights,
    ctx: &ScoringContext<'_>,
) -> CandidateExplanation {
    let mut reasons = Vec::new();
    let warm = req.model_id.as_deref().is_none_or(|mid| gpu.has_model_loaded(mid));
    let model_residency_score = if warm {
        if req.model_id.is_some() { reasons.push("model_resident".to_string()); }
        100
    } else {
        reasons.push("model_cold_load".to_string());
        20
    };
    let perf = ctx.perf_summaries.get(&(node.node_id.clone(), gpu.gpu_model.clone()));
    let historical_perf_score = perf.map_or(55, |p| {
        reasons.push(format!("hist_ewma_ms={}", p.ewma_ms));
        100_u32.saturating_sub(((p.failure_rate_bps + p.oom_rate_bps) / 150).min(90))
    });
    let completion_time_score = compute_completion_score(warm, gpu, perf);
    let headroom = gpu.vram_unreserved_mib().saturating_sub(req.resources.min_vram_mib);
    let vram_headroom_score = headroom
        .saturating_mul(100)
        .checked_div(gpu.vram_total_mib)
        .map_or(0, |pct| pct.min(100) as u32);
    let temp_pen = gpu.temperature_celsius.map_or(0, |t| if t > 82 { 25 } else if t > 75 { 10 } else { 0 });
    let node_health_score = u32::from(gpu.health_score.min(100)).saturating_sub(temp_pen);
    let watts = gpu.power_draw_watts.or(gpu.power_limit_watts).or(node.max_power_watts).unwrap_or(200);
    let energy_cost_score = if mode == SchedulingMode::EnergySaving && !gpu.active_leases.is_empty() {
        reasons.push("energy_consolidation".to_string());
        95
    } else {
        100_u32.saturating_sub(watts / 4).clamp(10, 100)
    };
    let mut network_cost_score = ctx.storage.get(&node.node_id).and_then(|s| s.latency_ms).map_or(75, |lat| 100_u32.saturating_sub(lat.min(90)));
    if req.scheduling.preferred_node_id.as_deref() == Some(node.node_id.as_str()) {
        network_cost_score = 100;
        reasons.push("preferred_node".to_string());
    }
    let total_score = weighted_total(weights, completion_time_score, model_residency_score, vram_headroom_score, historical_perf_score, node_health_score, energy_cost_score, network_cost_score);
    CandidateExplanation {
        node_id: node.node_id.clone(),
        gpu_uuids: vec![gpu.gpu_uuid.clone()],
        total_score,
        completion_time_score,
        model_residency_score,
        vram_headroom_score,
        historical_perf_score,
        node_health_score,
        energy_cost_score,
        network_cost_score,
        reasons,
    }
}

fn score_cpu_candidate(
    req: &ComputeRequest,
    node: &NodeRecord,
    mode: SchedulingMode,
    weights: ScoringWeights,
    ctx: &ScoringContext<'_>,
) -> CandidateExplanation {
    let completion_time_score = (100.0 - node.cpu_usage_pct.unwrap_or(50.0).clamp(0.0, 100.0)).round() as u32;
    let mem_head = node.memory_available_mib.saturating_sub(req.resources.memory_mib);
    let vram_headroom_score = mem_head
        .saturating_mul(100)
        .checked_div(node.memory_total_mib)
        .map_or(50, |pct| pct.min(100) as u32);
    let node_health_score = if node.state == ResourceState::Idle { 95 } else { 80 };
    let energy_cost_score = if mode == SchedulingMode::EnergySaving {
        100_u32.saturating_sub(node.idle_power_watts.unwrap_or(65) / 3).clamp(15, 100)
    } else {
        70
    };
    let mut network_cost_score = ctx.storage.get(&node.node_id).and_then(|s| s.latency_ms).map_or(75, |lat| 100_u32.saturating_sub(lat.min(90)));
    let mut reasons = vec!["cpu_pool".to_string()];
    if req.scheduling.preferred_node_id.as_deref() == Some(node.node_id.as_str()) {
        network_cost_score = 100;
        reasons.push("preferred_node".to_string());
    }
    let total_score = weighted_total(weights, completion_time_score, 100, vram_headroom_score, 60, node_health_score, energy_cost_score, network_cost_score);
    CandidateExplanation {
        node_id: node.node_id.clone(),
        gpu_uuids: Vec::new(),
        total_score,
        completion_time_score,
        model_residency_score: 100,
        vram_headroom_score,
        historical_perf_score: 60,
        node_health_score,
        energy_cost_score,
        network_cost_score,
        reasons,
    }
}

fn compute_completion_score(warm: bool, gpu: &GpuRecord, perf: Option<&PerfSummary>) -> u32 {
    let base: i32 = if warm { 90 } else { 45 };
    let util_pen = i32::from(gpu.gpu_utilization_pct.unwrap_or(0)) / 3;
    let tier = if gpu.gpu_model.contains("3060") { 10 } else { 0 };
    let hist = match perf { Some(p) if p.ewma_ms < 20_000 => 5, Some(p) if p.ewma_ms > 120_000 => -10, _ => 0 };
    (base + tier - util_pen + hist).clamp(0, 100) as u32
}

#[allow(clippy::too_many_arguments)]
fn weighted_total(w: ScoringWeights, c: u32, r: u32, v: u32, h: u32, n: u32, e: u32, net: u32) -> u32 {
    c * u32::from(w.completion_time) + r * u32::from(w.model_residency) + v * u32::from(w.vram_headroom)
        + h * u32::from(w.historical_perf) + n * u32::from(w.node_health) + e * u32::from(w.energy_cost)
        + net * u32::from(w.network_cost)
}

fn estimate_runtime_ms(req: &ComputeRequest, selected: Option<&CandidateExplanation>, cold: bool, ctx: &ScoringContext<'_>) -> u64 {
    let base = selected
        .and_then(|c| {
            let model = c.gpu_uuids.first().and_then(|u| ctx.gpus.iter().find(|g| g.gpu_uuid == *u)).map(|g| g.gpu_model.as_str())?;
            ctx.perf_summaries.get(&(c.node_id.clone(), model.to_string())).map(|p| p.ewma_ms)
        })
        .unwrap_or_else(|| req.workload_type.default_profile().estimated_runtime_secs * 1_000);
    base.saturating_add(if cold { ctx.model.and_then(|m| m.cold_start_ms).unwrap_or(15_000) } else { 0 })
}
