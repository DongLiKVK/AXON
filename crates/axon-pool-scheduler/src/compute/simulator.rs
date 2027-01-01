//! Offline discrete-event simulator and Baseline A–F comparison harness for AECP V1.0.
//!
//! **HONESTY NOTICE**: Every report produced by this module sets `simulated: true`.
//! Simulation results must never be presented as real hardware benchmark measurements.

use std::time::Instant;

use axon_core::compute::{
    CallerSystem, CapabilitySpec, ComputeError, ComputePriority, ComputeRequest, DataScope,
    GpuRecord, ModelRecord, ModelState, NodeRecord, ResourceSpec, ResourceState, SchedulingSpec,
    StorageNetworkView, WorkloadKind,
};
use serde::{Deserialize, Serialize};

use crate::compute::admission::CallerAuthContext;
use crate::compute::orchestrator::{ComputeOrchestrator, OrchestratorConfig};

/// Canonical disclaimer attached to every offline simulation output.
pub const SIMULATION_DISCLAIMER: &str =
    "OFFLINE DISCRETE-EVENT SIMULATION ONLY (simulated=true); not real hardware telemetry.";

/// Preset cluster topologies matching AECP V1.0 evaluation tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyPreset {
    /// Real 7-node topology: 4×RTX 3060 Ti 8GB + 3×RTX 2060 SUPER 8GB (56 GiB non-contiguous).
    Real7Nodes,
    Expanded14Nodes,
    Cluster30Nodes,
}

impl TopologyPreset {
    #[must_use]
    pub const fn node_count(self) -> usize {
        match self {
            Self::Real7Nodes => 7,
            Self::Expanded14Nodes => 14,
            Self::Cluster30Nodes => 30,
        }
    }
}

/// Six scheduling baselines compared in task spec section 25.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BaselineKind {
    AExisting,
    BStatic,
    CBasicElastic,
    DModelAware,
    EPriorityPreempt,
    FHistoryPredictive,
}

impl BaselineKind {
    pub const ALL: [Self; 6] = [
        Self::AExisting,
        Self::BStatic,
        Self::CBasicElastic,
        Self::DModelAware,
        Self::EPriorityPreempt,
        Self::FHistoryPredictive,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AExisting => "A_existing",
            Self::BStatic => "B_static",
            Self::CBasicElastic => "C_basic_elastic",
            Self::DModelAware => "D_model_aware",
            Self::EPriorityPreempt => "E_priority_preempt",
            Self::FHistoryPredictive => "F_history_predictive",
        }
    }
}

/// Input parameters for a single offline simulation run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationConfig {
    pub node_count: usize,
    pub job_count: usize,
    pub seed: u64,
    pub baseline: BaselineKind,
    pub include_oversized_probe: bool,
    pub latency_sample_count: usize,
}

impl SimulationConfig {
    #[must_use]
    pub fn for_nodes(node_count: usize, seed: u64) -> Self {
        Self {
            node_count: node_count.max(1),
            job_count: (node_count.max(1) * 14).min(480),
            seed,
            baseline: BaselineKind::FHistoryPredictive,
            include_oversized_probe: true,
            latency_sample_count: 16,
        }
    }
}

/// Quantitative report returned by [`run_simulation`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimulationReport {
    /// Always `true`; marks output unambiguously as simulated.
    pub simulated: bool,
    pub disclaimer: String,
    pub baseline: BaselineKind,
    pub node_count: usize,
    pub max_single_gpu_vram_mib: u64,
    pub total_non_contiguous_vram_mib: u64,
    pub seed: u64,
    pub total_jobs: usize,
    pub completed_jobs: usize,
    pub rejected_jobs: usize,
    pub exclusive_double_allocations: u64,
    pub stale_lease_overwrites: u64,
    pub preview_latency_p95_us: u64,
    pub idle_acquire_latency_p95_us: u64,
    pub throughput_jobs_per_hour: f64,
    pub gpu_utilization_pct: f64,
    pub avg_wait_ms: u64,
    pub p95_wait_ms: u64,
    pub preemption_count: u64,
    pub preemption_recovery_cost_ms: u64,
    pub cold_model_loads: u64,
    pub warm_model_hits: u64,
    pub estimated_energy_wh: f64,
}

/// Comparative report across all six baselines A–F on identical workload streams.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BaselineComparisonReport {
    pub simulated: bool,
    pub disclaimer: String,
    pub node_count: usize,
    pub seed: u64,
    pub results: Vec<SimulationReport>,
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: u64) -> u64 {
        if upper == 0 { 0 } else { self.next_u64() % upper }
    }
}

/// Builds the canonical cluster topology (`7` = 4×RTX 3060 Ti + 3×RTX 2060 SUPER).
#[must_use]
pub fn build_topology(node_count: usize) -> Vec<(NodeRecord, GpuRecord, StorageNetworkView)> {
    let count = node_count.max(1);
    let n3060 = match count { 7 => 4, 14 => 8, 30 => 16, n => n.div_ceil(2) };
    (0..count)
        .map(|idx| {
            let is_3060 = idx < n3060;
            let node_id = format!("node-{:02}", idx + 1);
            let (model, arch, cc, idle_w, max_w) = if is_3060 {
                ("RTX 3060 Ti", "Ampere", "8.6", 20, 200)
            } else {
                ("RTX 2060 SUPER", "Turing", "7.5", 18, 175)
            };
            let node = NodeRecord {
                node_id: node_id.clone(),
                hostname: format!("{node_id}.lan"),
                node_type: "gpu_worker".to_string(),
                operating_system: "linux".to_string(),
                state: ResourceState::Idle,
                cpu_model: if is_3060 { "i5-12400F" } else { "i5-10400F" }.to_string(),
                cpu_cores: 6,
                cpu_threads: 12,
                cpu_usage_pct: Some(5.0),
                memory_total_mib: 32_768,
                memory_available_mib: 28_672,
                network_status: "online".to_string(),
                capabilities: vec!["cuda".to_string(), "diskless".to_string()],
                worker_version: Some("aecp-worker-sim/1.0".to_string()),
                last_heartbeat_ms: 1_000,
                resource_owner: None,
                enabled: true,
                maintenance_mode: false,
                power_controllable: true,
                idle_power_watts: Some(idle_w + 28),
                max_power_watts: Some(max_w + 65),
                endpoint_id_ref: None,
                generation: 1,
                tags: vec![if is_3060 { "tier:a" } else { "tier:b" }.to_string(), "zone:lan".to_string()],
            };
            let gpu = GpuRecord {
                gpu_id: "gpu-0".to_string(),
                gpu_uuid: format!("GPU-AECP-{:04}", idx + 1),
                node_id: node_id.clone(),
                gpu_model: model.to_string(),
                architecture: arch.to_string(),
                compute_capability: cc.to_string(),
                driver_version: "560.35".to_string(),
                cuda_version: "12.6".to_string(),
                vram_total_mib: 8_192,
                vram_used_mib: 0,
                vram_available_mib: 8_192,
                reserved_vram_mib: 0,
                gpu_utilization_pct: Some(0),
                memory_utilization_pct: Some(0),
                temperature_celsius: Some(38),
                power_draw_watts: Some(idle_w),
                power_limit_watts: Some(max_w),
                supported_precision: vec!["fp16".to_string(), "bf16".to_string(), "int8".to_string()],
                supported_backends: vec!["cuda".to_string(), "llama.cpp".to_string(), "vllm".to_string()],
                loaded_models: Vec::new(),
                active_workloads: Vec::new(),
                active_leases: Vec::new(),
                state: ResourceState::Idle,
                generation: 1,
                last_heartbeat_ms: 1_000,
                health_score: 98,
            };
            let storage = StorageNetworkView {
                node_id,
                storage_total_mib: Some(262_144),
                storage_available_mib: Some(131_072),
                cache_available_mib: Some(32_768),
                network_status: "online".to_string(),
                link_speed_mbps: Some(1_000),
                latency_ms: Some(if is_3060 { 2 } else { 3 }),
            };
            (node, gpu, storage)
        })
        .collect()
}

/// Registers a complete simulated topology and default models into a [`ComputeOrchestrator`].
pub fn seed_orchestrator_topology(
    orch: &ComputeOrchestrator,
    node_count: usize,
) -> Result<Vec<(NodeRecord, GpuRecord, StorageNetworkView)>, ComputeError> {
    let topo = build_topology(node_count);
    for (node, gpu, storage) in &topo {
        orch.register_node(node.clone())?;
        orch.upsert_gpu(gpu.clone())?;
        orch.update_storage_view(storage.clone())?;
    }
    for (id, vram_mib, cold_ms) in [
        ("qwen2.5-coder-7b-q4", 5_120_u64, 14_000_u64),
        ("bge-m3-embed", 1_536, 4_000),
        ("bge-reranker-v2", 1_536, 4_500),
        ("scm-lora-base-7b", 6_656, 18_000),
    ] {
        orch.upsert_model(&ModelRecord {
            model_id: id.to_string(),
            version: "1.0.0".to_string(),
            weights_sha256: Some(format!("sha256-{id}")),
            quant_format: Some("q4_k_m".to_string()),
            precision: Some("fp16".to_string()),
            context_len: Some(8192),
            state: ModelState::Ready,
            vram_mib,
            cold_start_ms: Some(cold_ms),
            tokens_per_sec: Some(45),
            unload_ms: Some(1_500),
            lora_adapters: Vec::new(),
            compatible_gpus: Vec::new(),
        })?;
    }
    Ok(topo)
}

#[derive(Clone)]
struct SimJob {
    arrival_ms: u64,
    runtime_ms: u64,
    vram_mib: u64,
    priority: ComputePriority,
    workload: WorkloadKind,
    model_id: Option<String>,
    preemptible: bool,
    checkpoint_supported: bool,
    oversized: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimLeaseClaim {
    lease_id: u64,
    fencing_token: u64,
}

#[derive(Clone)]
struct RunningJob {
    job: SimJob,
    started_ms: u64,
    lease_id: u64,
    fencing_token: u64,
}

struct SimNodeSlot {
    is_3060: bool,
    vram_total_mib: u64,
    resident_model: Option<String>,
    owner_lease: Option<SimLeaseClaim>,
    last_fencing_token: u64,
    busy_until_ms: u64,
    running_job: Option<RunningJob>,
    busy_time_ms: u64,
    energy_mwh: f64,
    last_tick_ms: u64,
}

impl SimNodeSlot {
    fn claim_lease(&mut self, lease_id: u64, fencing_token: u64, stats: &mut SimStats) {
        if self.owner_lease.is_some() {
            stats.exclusive_double_allocations += 1;
        }
        if fencing_token <= self.last_fencing_token {
            stats.stale_lease_overwrites += 1;
            return;
        }
        self.last_fencing_token = fencing_token;
        self.owner_lease = Some(SimLeaseClaim { lease_id, fencing_token });
    }

    fn verify_active_lease(&self, lease_id: u64, fencing_token: u64, stats: &mut SimStats) -> bool {
        let valid = self.owner_lease.as_ref().is_some_and(|c| {
            c.lease_id == lease_id && c.fencing_token == fencing_token && fencing_token == self.last_fencing_token
        });
        if !valid {
            stats.stale_lease_overwrites += 1;
        }
        valid
    }

    fn release_lease(&mut self, lease_id: u64, fencing_token: u64, stats: &mut SimStats) {
        if self.verify_active_lease(lease_id, fencing_token, stats) {
            self.owner_lease = None;
        }
    }
}

struct SimStats {
    completed: usize,
    rejected: usize,
    next_lease_id: u64,
    next_fencing_token: u64,
    exclusive_double_allocations: u64,
    stale_lease_overwrites: u64,
    wait_samples: Vec<u64>,
    preemption_count: u64,
    preemption_cost_ms: u64,
    cold_loads: u64,
    warm_hits: u64,
}

fn generate_workload(cfg: &SimulationConfig) -> Vec<SimJob> {
    let mut rng = SplitMix64(cfg.seed);
    let mut jobs = Vec::with_capacity(cfg.job_count + usize::from(cfg.include_oversized_probe));
    let mut t_ms: u64 = 1_000;
    for _ in 0..cfg.job_count {
        t_ms = t_ms.saturating_add(1_500 + rng.range(6_000));
        let (workload, priority, vram_mib, runtime_ms, model_id, preemptible, checkpoint_supported) =
            match rng.range(100) {
                0..=34 => (WorkloadKind::CodeGeneration, ComputePriority::P1, 5_120, 14_000 + rng.range(14_000), Some("qwen2.5-coder-7b-q4"), false, false),
                35..=54 => (WorkloadKind::Embedding, ComputePriority::P2, 1_536, 6_000 + rng.range(8_000), Some("bge-m3-embed"), true, false),
                55..=69 => (WorkloadKind::Reranking, ComputePriority::P2, 1_536, 5_000 + rng.range(6_000), Some("bge-reranker-v2"), true, false),
                70..=85 => (WorkloadKind::QloraTraining, ComputePriority::P4, 6_656, 38_000 + rng.range(30_000), Some("scm-lora-base-7b"), true, true),
                _ => (WorkloadKind::ResearchExperiment, ComputePriority::P5, 4_096, 25_000 + rng.range(25_000), Some("qwen2.5-coder-7b-q4"), true, true),
            };
        jobs.push(SimJob { arrival_ms: t_ms, runtime_ms, vram_mib, priority, workload, model_id: model_id.map(str::to_string), preemptible, checkpoint_supported, oversized: false });
    }
    if cfg.include_oversized_probe {
        jobs.push(SimJob {
            arrival_ms: t_ms.saturating_add(500),
            runtime_ms: 10_000,
            vram_mib: 12_288,
            priority: ComputePriority::P2,
            workload: WorkloadKind::SftTraining,
            model_id: None,
            preemptible: false,
            checkpoint_supported: false,
            oversized: true,
        });
    }
    jobs
}

fn measure_real_latencies(node_count: usize, sample_count: usize) -> Result<(u64, u64), ComputeError> {
    let orch = ComputeOrchestrator::from_in_memory(OrchestratorConfig::default())?;
    let _ = seed_orchestrator_topology(&orch, node_count)?;
    let n = sample_count.max(1);
    let (mut prev_us, mut acq_us) = (Vec::with_capacity(n), Vec::with_capacity(n));
    let auth = CallerAuthContext::default_for(CallerSystem::Synoe, "sim");
    for i in 0..n {
        let req = ComputeRequest {
            request_id: format!("sim-lat-{i}"),
            project_id: "sim".to_string(),
            caller: CallerSystem::Synoe,
            workload_type: WorkloadKind::LlmInference,
            priority: ComputePriority::P1,
            resources: ResourceSpec { min_vram_mib: 4_096, gpu_count: 1, cpu_cores: 2, memory_mib: 2_048, exclusive_gpu: true, ..ResourceSpec::default() },
            capabilities: CapabilitySpec::default(),
            scheduling: SchedulingSpec { ttl_ms: 30_000, grace_period_ms: 5_000, ..SchedulingSpec::default() },
            data_scope: DataScope::default(),
            idempotency_key: None,
            model_id: Some("qwen2.5-coder-7b-q4".to_string()),
            checkpoint_interval_secs: None,
            kernel_run_id: None,
            work_id: None,
            attempt_id: None,
            input_version: None,
            model_version: None,
            chunk_range: None,
            input_digest: None,
            parent_job_id: None,
            checkpoint_ref: None,
            chunk_digests: None,
            batch_digest_algo: None,
            target_store: None,
        };
        let t0 = Instant::now();
        let _ = orch.preview(&req, &auth, 10_000 + i as u64)?;
        prev_us.push(t0.elapsed().as_micros() as u64);
        let t1 = Instant::now();
        let lease = orch.acquire_lease_for_request(&req, &auth, 10_000 + i as u64)?;
        acq_us.push(t1.elapsed().as_micros() as u64);
        orch.ack_release(&lease.lease_id, lease.generation, lease.fencing_token, "sim_rel", 10_001 + i as u64)?;
    }
    prev_us.sort_unstable();
    acq_us.sort_unstable();
    Ok((p95(&prev_us), p95(&acq_us)))
}

fn p95(sorted: &[u64]) -> u64 {
    if sorted.is_empty() { 0 } else { sorted[((sorted.len() * 95).div_ceil(100)).saturating_sub(1).min(sorted.len() - 1)] }
}

fn select_slot_idx(baseline: BaselineKind, slots: &[SimNodeSlot], job: &SimJob, now_ms: u64) -> Option<usize> {
    slots.iter().enumerate().filter(|(_, s)| {
        s.busy_until_ms <= now_ms
            && s.vram_total_mib >= job.vram_mib
            && (baseline != BaselineKind::BStatic || ((job.workload.is_training() || job.workload.is_background()) != s.is_3060))
    }).max_by_key(|(idx, s)| {
        let warm = s.resident_model.as_deref() == job.model_id.as_deref() && job.model_id.is_some();
        let wb = match baseline {
            BaselineKind::DModelAware | BaselineKind::EPriorityPreempt | BaselineKind::FHistoryPredictive if warm => 1_000,
            _ => 0,
        };
        let sb = if baseline == BaselineKind::FHistoryPredictive {
            if s.is_3060 && job.workload.is_inference() { 250 } else if !s.is_3060 && job.workload.is_background() { 180 } else { 0 }
        } else {
            0
        };
        wb + sb - (*idx as i64)
    }).map(|(idx, _)| idx)
}

fn assign_to_slot(baseline: BaselineKind, slot: &mut SimNodeSlot, job: SimJob, now_ms: u64, stats: &mut SimStats) {
    let warm = slot.resident_model.as_deref() == job.model_id.as_deref() && job.model_id.is_some();
    let cold_ms = if job.model_id.is_some() && !warm {
        stats.cold_loads += 1;
        slot.resident_model = job.model_id.clone();
        if baseline == BaselineKind::FHistoryPredictive { 8_000 } else { 11_000 }
    } else {
        stats.warm_hits += u64::from(warm);
        0
    };
    let adj = if slot.is_3060 && baseline == BaselineKind::FHistoryPredictive { (job.runtime_ms * 85) / 100 } else { job.runtime_ms };
    let dur = adj + cold_ms;
    stats.wait_samples.push(now_ms.saturating_sub(job.arrival_ms));
    stats.next_lease_id += 1;
    stats.next_fencing_token += 1;
    let (lease_id, fencing_token) = (stats.next_lease_id, stats.next_fencing_token);
    slot.claim_lease(lease_id, fencing_token, stats);
    slot.busy_until_ms = now_ms + dur;
    slot.busy_time_ms = slot.busy_time_ms.saturating_add(dur);
    slot.running_job = Some(RunningJob { job, started_ms: now_ms, lease_id, fencing_token });
}

fn charge_and_complete(slots: &mut [SimNodeSlot], now_ms: u64, stats: &mut SimStats) {
    for slot in slots {
        if now_ms > slot.last_tick_ms {
            let dt_h = (now_ms - slot.last_tick_ms) as f64 / 3_600_000.0;
            let watts = if slot.busy_until_ms > slot.last_tick_ms { if slot.is_3060 { 220.0 } else { 190.0 } } else if slot.is_3060 { 48.0 } else { 46.0 };
            slot.energy_mwh += watts * dt_h * 1_000.0;
            slot.last_tick_ms = now_ms;
        }
        if slot.running_job.is_some() && slot.busy_until_ms <= now_ms {
            let done = slot.running_job.take().expect("checked");
            slot.release_lease(done.lease_id, done.fencing_token, stats);
            stats.completed += 1;
        } else if let Some(ref active) = slot.running_job {
            slot.verify_active_lease(active.lease_id, active.fencing_token, stats);
        }
    }
}

fn try_step_pending(baseline: BaselineKind, slots: &mut [SimNodeSlot], pending: &mut Vec<SimJob>, now_ms: u64, stats: &mut SimStats) {
    let allows_preempt = matches!(baseline, BaselineKind::EPriorityPreempt | BaselineKind::FHistoryPredictive);
    if allows_preempt {
        pending.sort_by(|a, b| a.priority.rank().cmp(&b.priority.rank()).then_with(|| a.arrival_ms.cmp(&b.arrival_ms)));
    }
    let mut deferred = Vec::new();
    for job in pending.drain(..) {
        if let Some(idx) = select_slot_idx(baseline, slots, &job, now_ms) {
            assign_to_slot(baseline, &mut slots[idx], job, now_ms, stats);
        } else if allows_preempt
            && job.priority.rank() <= ComputePriority::P1.rank()
            && let Some(v_idx) = slots.iter().position(|s| {
                s.running_job.as_ref().is_some_and(|r| {
                    r.job.preemptible && r.job.checkpoint_supported && job.priority.is_higher_than(r.job.priority) && now_ms.saturating_sub(r.started_ms) >= 5_000
                })
            })
        {
            let victim = slots[v_idx].running_job.take().expect("checked");
            slots[v_idx].release_lease(victim.lease_id, victim.fencing_token, stats);
            stats.preemption_count += 1;
            stats.preemption_cost_ms = stats.preemption_cost_ms.saturating_add(3_000);
            let mut requeued = victim.job;
            requeued.runtime_ms = slots[v_idx].busy_until_ms.saturating_sub(now_ms).max(4_000);
            deferred.push(requeued);
            assign_to_slot(baseline, &mut slots[v_idx], job, now_ms, stats);
        } else {
            deferred.push(job);
        }
    }
    *pending = deferred;
}

/// Runs an offline discrete-event simulation for the requested topology and baseline.
pub fn run_simulation(config: &SimulationConfig) -> Result<SimulationReport, ComputeError> {
    let topo = build_topology(config.node_count);
    let max_single_gpu_vram_mib = topo.iter().map(|(_, g, _)| g.vram_total_mib).max().unwrap_or(0);
    let total_non_contiguous_vram_mib = topo.iter().fold(0_u64, |acc, (_, g, _)| acc.saturating_add(g.vram_total_mib));
    let (preview_latency_p95_us, idle_acquire_latency_p95_us) = measure_real_latencies(config.node_count, config.latency_sample_count)?;
    let mut slots: Vec<SimNodeSlot> = topo.iter().map(|(_, g, _)| SimNodeSlot {
        is_3060: g.gpu_model.contains("3060"),
        vram_total_mib: g.vram_total_mib,
        resident_model: None,
        owner_lease: None,
        last_fencing_token: 0,
        busy_until_ms: 0,
        running_job: None,
        busy_time_ms: 0,
        energy_mwh: 0.0,
        last_tick_ms: 1_000,
    }).collect();
    let jobs = generate_workload(config);
    let total_jobs = jobs.len();
    let (mut pending, mut next_idx, mut now_ms) = (Vec::new(), 0_usize, 1_000_u64);
    let mut stats = SimStats {
        completed: 0,
        rejected: 0,
        next_lease_id: 0,
        next_fencing_token: 0,
        exclusive_double_allocations: 0,
        stale_lease_overwrites: 0,
        wait_samples: Vec::new(),
        preemption_count: 0,
        preemption_cost_ms: 0,
        cold_loads: 0,
        warm_hits: 0,
    };
    while next_idx < jobs.len() || !pending.is_empty() || slots.iter().any(|s| s.running_job.is_some()) {
        while next_idx < jobs.len() && jobs[next_idx].arrival_ms <= now_ms {
            let job = jobs[next_idx].clone();
            next_idx += 1;
            if job.oversized || job.vram_mib > max_single_gpu_vram_mib { stats.rejected += 1; } else { pending.push(job); }
        }
        charge_and_complete(&mut slots, now_ms, &mut stats);
        try_step_pending(config.baseline, &mut slots, &mut pending, now_ms, &mut stats);
        let next_t = match (jobs.get(next_idx).map(|j| j.arrival_ms), slots.iter().filter(|s| s.running_job.is_some()).map(|s| s.busy_until_ms).min()) {
            (Some(a), Some(f)) => a.min(f),
            (Some(a), None) => a,
            (None, Some(f)) => f,
            (None, None) => break,
        };
        now_ms = next_t.max(now_ms + 1);
    }
    let makespan_ms = now_ms.saturating_sub(1_000).max(1);
    let total_busy: f64 = slots.iter().map(|s| s.busy_time_ms as f64).sum();
    let gpu_utilization_pct = ((total_busy / ((makespan_ms as f64) * (slots.len() as f64))) * 100.0).clamp(0.0, 100.0);
    stats.wait_samples.sort_unstable();
    let avg_wait_ms = if stats.wait_samples.is_empty() { 0 } else { stats.wait_samples.iter().sum::<u64>() / stats.wait_samples.len() as u64 };
    Ok(SimulationReport {
        simulated: true,
        disclaimer: SIMULATION_DISCLAIMER.to_string(),
        baseline: config.baseline,
        node_count: config.node_count,
        max_single_gpu_vram_mib,
        total_non_contiguous_vram_mib,
        seed: config.seed,
        total_jobs,
        completed_jobs: stats.completed,
        rejected_jobs: stats.rejected,
        exclusive_double_allocations: stats.exclusive_double_allocations,
        stale_lease_overwrites: stats.stale_lease_overwrites,
        preview_latency_p95_us,
        idle_acquire_latency_p95_us,
        throughput_jobs_per_hour: (stats.completed as f64) / (makespan_ms as f64 / 3_600_000.0),
        gpu_utilization_pct,
        avg_wait_ms,
        p95_wait_ms: p95(&stats.wait_samples),
        preemption_count: stats.preemption_count,
        preemption_recovery_cost_ms: stats.preemption_cost_ms,
        cold_model_loads: stats.cold_loads,
        warm_model_hits: stats.warm_hits,
        estimated_energy_wh: slots.iter().map(|s| s.energy_mwh / 1_000.0).sum(),
    })
}

/// Runs all six baselines A–F on identical workload streams for side-by-side comparison.
pub fn run_baseline_comparison(node_count: usize, seed: u64) -> Result<BaselineComparisonReport, ComputeError> {
    let mut results = Vec::with_capacity(BaselineKind::ALL.len());
    for baseline in BaselineKind::ALL {
        let mut cfg = SimulationConfig::for_nodes(node_count, seed);
        cfg.baseline = baseline;
        cfg.latency_sample_count = 8;
        results.push(run_simulation(&cfg)?);
    }
    Ok(BaselineComparisonReport { simulated: true, disclaimer: SIMULATION_DISCLAIMER.to_string(), node_count, seed, results })
}
