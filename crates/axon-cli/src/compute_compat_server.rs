//! Isolated loopback AECP V1.0.1 compatibility server (`axon compute compat-server`).
//!
//! Launches the real `axon-pool-daemon` HTTP routes, real `ComputeOrchestrator`, and a real
//! SQLite database (`<data_dir>/aecp-compute.sqlite`) with synthetic 8 GiB GPU nodes.
//! Never accesses real GPUs, production services, or non-loopback interfaces.

use std::env;
use std::fs;
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axon_core::compute::{
    GpuRecord, ModelRecord, ModelState, NodeRecord, ResourceState, StorageNetworkView,
};
use axon_pool::compute::{ComputeOrchestrator, OrchestratorConfig};
use axon_pool::{
    DaemonOptions, PoolConfig, PoolLedger, PoolScheduler, SecretStore,
    secrets_path_for_state_dir, wall_now_ms,
};
use axon_store::compute::{ComputeStore, GpuHeartbeat, NodeHeartbeat};
use serde_json::json;
use tempfile::TempDir;
use uuid::Uuid;

use crate::compute_cmd::{
    validate_compat_node_count, validate_contract_manifest_sha256, validate_gpus_per_node,
    validate_verifier_mode,
};

const COMPAT_DB_FILENAME: &str = "aecp-compute.sqlite";
const COMPAT_SINGLE_GPU_VRAM_MIB: u64 = 8_192;
const COMPAT_CAPABILITIES: &[&str] = &[
    "cuda",
    "persistent_storage",
    "checkpoint_supported",
    "embedding",
    "reranking",
    "document_processing",
    "knowledge_indexing",
    "memory_consolidation",
    "semantic_deduplication",
    "offline_analysis",
];

/// Configuration for `axon compute compat-server`.
#[derive(Debug, Clone)]
pub(crate) struct CompatServerConfig {
    pub ip: IpAddr,
    pub port: u16,
    pub data_dir: Option<PathBuf>,
    pub nodes: usize,
    pub gpus_per_node: usize,
    pub seed: u64,
    pub run_id: String,
    pub instance_id: Option<String>,
    pub verifier_mode: String,
    pub contract_manifest_sha256: Option<String>,
    pub enable_test_control: bool,
}

fn resolve_instance_id(requested: Option<String>) -> String {
    requested
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("inst-{}", &Uuid::new_v4().simple().to_string()[..8]))
}

fn current_binary_sha256() -> Result<String, String> {
    let exe = env::current_exe().map_err(|e| format!("current_exe failed: {e}"))?;
    let bytes =
        fs::read(&exe).map_err(|e| format!("failed reading executable `{}`: {e}", exe.display()))?;
    Ok(axon_core::sha256_hex(&bytes))
}

fn format_listen_url(addr: SocketAddr) -> String {
    match addr.ip() {
        IpAddr::V4(v4) => format!("http://{v4}:{}", addr.port()),
        IpAddr::V6(v6) => format!("http://[{v6}]:{}", addr.port()),
    }
}

fn resolve_compat_token() -> String {
    env::var("AXON_COMPAT_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("compat-{}", Uuid::new_v4().simple()))
}

fn resolve_data_dir(requested: Option<PathBuf>) -> Result<(PathBuf, Option<TempDir>), String> {
    if let Some(dir) = requested {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create --data-dir `{}`: {e}", dir.display()))?;
        return Ok((dir, None));
    }
    let tmp = tempfile::Builder::new()
        .prefix("axon-aecp-compat-")
        .tempdir()
        .map_err(|e| format!("failed to create temporary data dir: {e}"))?;
    Ok((tmp.path().to_path_buf(), Some(tmp)))
}

fn build_compat_node(
    idx: usize,
    gpus_per_node: usize,
    seed: u64,
    now_ms: u64,
) -> (NodeRecord, Vec<GpuRecord>, StorageNetworkView) {
    let ordinal = idx + 1;
    let is_3060 = idx % 2 == 0;
    let node_id = format!("node-compat-{ordinal:02}");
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
        capabilities: COMPAT_CAPABILITIES.iter().map(|s| (*s).to_string()).collect(),
        worker_version: Some("aecp-worker-compat/1.0.1".to_string()),
        last_heartbeat_ms: now_ms,
        resource_owner: None,
        enabled: true,
        maintenance_mode: false,
        power_controllable: false,
        idle_power_watts: Some(idle_w + 28),
        max_power_watts: Some(max_w + 65),
        endpoint_id_ref: None,
        generation: 1,
        tags: vec![
            "simulated:true".to_string(),
            format!("seed:{seed}"),
            "zone:compat-loopback".to_string(),
        ],
    };
    let gpus = (0..gpus_per_node)
        .map(|slot| {
            let gpu_ordinal = idx * gpus_per_node + slot + 1;
            GpuRecord {
                gpu_id: format!("gpu-{slot}"),
                gpu_uuid: format!("GPU-compat-{gpu_ordinal:02}"),
                node_id: node_id.clone(),
                gpu_model: model.to_string(),
                architecture: arch.to_string(),
                compute_capability: cc.to_string(),
                driver_version: "560.35".to_string(),
                cuda_version: "12.6".to_string(),
                vram_total_mib: COMPAT_SINGLE_GPU_VRAM_MIB,
                vram_used_mib: 0,
                vram_available_mib: COMPAT_SINGLE_GPU_VRAM_MIB,
                reserved_vram_mib: 0,
                gpu_utilization_pct: Some(0),
                memory_utilization_pct: Some(0),
                temperature_celsius: Some(38),
                power_draw_watts: Some(idle_w),
                power_limit_watts: Some(max_w),
                supported_precision: vec!["fp16".into(), "bf16".into(), "int8".into()],
                supported_backends: vec!["cuda".into(), "llama.cpp".into(), "vllm".into()],
                loaded_models: Vec::new(),
                active_workloads: Vec::new(),
                active_leases: Vec::new(),
                state: ResourceState::Idle,
                generation: 1,
                last_heartbeat_ms: now_ms,
                health_score: 98,
            }
        })
        .collect();
    let storage = StorageNetworkView {
        node_id,
        storage_total_mib: Some(131_072),
        storage_available_mib: Some(65_536),
        cache_available_mib: Some(16_384),
        network_status: "online".to_string(),
        link_speed_mbps: Some(1_000),
        latency_ms: Some(1),
    };
    (node, gpus, storage)
}

fn seed_default_models(orch: &ComputeOrchestrator) -> Result<(), String> {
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
        })
        .map_err(|e| format!("failed to seed model `{id}`: {e}"))?;
    }
    Ok(())
}

/// Seeds synthetic nodes, GPUs, storage views, and models ONLY when the DB has zero nodes.
/// Restarting on the same `--data-dir` preserves all persisted jobs, leases, and fencing state.
fn seed_compat_store_if_empty(
    db_path: &Path,
    nodes: usize,
    gpus_per_node: usize,
    seed: u64,
) -> Result<(), String> {
    let store =
        ComputeStore::open(db_path).map_err(|e| format!("open `{}`: {e}", db_path.display()))?;
    let existing = store
        .list_nodes()
        .map_err(|e| format!("list_nodes failed: {e}"))?;
    if !existing.is_empty() {
        return Ok(());
    }
    let orch = ComputeOrchestrator::new(store, OrchestratorConfig::default());
    let now_ms = wall_now_ms();
    for idx in 0..nodes {
        let (node, gpus, storage) = build_compat_node(idx, gpus_per_node, seed, now_ms);
        orch.register_node(node.clone())
            .map_err(|e| format!("register_node `{}`: {e}", node.node_id))?;
        let mut ghbs = Vec::with_capacity(gpus.len());
        for gpu in gpus {
            orch.upsert_gpu(gpu.clone())
                .map_err(|e| format!("upsert_gpu `{}`: {e}", gpu.gpu_uuid))?;
            ghbs.push(GpuHeartbeat {
                gpu_uuid: gpu.gpu_uuid,
                timestamp_ms: now_ms,
                vram_used_mib: Some(gpu.vram_used_mib),
                vram_available_mib: Some(gpu.vram_available_mib),
                gpu_utilization_pct: gpu.gpu_utilization_pct,
                memory_utilization_pct: gpu.memory_utilization_pct,
                temperature_celsius: gpu.temperature_celsius,
                power_draw_watts: gpu.power_draw_watts,
                power_limit_watts: gpu.power_limit_watts,
                loaded_models: Some(gpu.loaded_models),
                active_workloads: Some(gpu.active_workloads),
                health_score: Some(gpu.health_score),
            });
        }
        orch.update_storage_view(storage)
            .map_err(|e| format!("update_storage_view `{}`: {e}", node.node_id))?;
        let nhb = NodeHeartbeat {
            node_id: node.node_id.clone(),
            timestamp_ms: now_ms,
            cpu_usage_pct: node.cpu_usage_pct,
            memory_available_mib: Some(node.memory_available_mib),
            network_status: Some(node.network_status),
            worker_version: node.worker_version,
        };
        orch.record_heartbeat(&nhb, &ghbs)
            .map_err(|e| format!("record_heartbeat `{}`: {e}", node.node_id))?;
    }
    seed_default_models(&orch)
}

fn build_pool_scheduler(data_dir: &Path, db_path: &Path) -> Result<Arc<PoolScheduler>, String> {
    let ledger =
        PoolLedger::open(db_path).map_err(|e| format!("open `{}`: {e}", db_path.display()))?;
    let secrets = Arc::new(
        SecretStore::load_or_create(secrets_path_for_state_dir(data_dir))
            .map_err(|e| format!("secret store failed: {e}"))?,
    );
    let scheduler = PoolScheduler::new(PoolConfig::default(), ledger)
        .map_err(|e| format!("pool scheduler failed: {e}"))?
        .with_secret_store(secrets);
    Ok(Arc::new(scheduler))
}

/// Starts the isolated real loopback daemon, emits one JSON readiness line, and waits for `/shutdown`.
pub(crate) fn serve_compat_server(cfg: CompatServerConfig) -> Result<(), String> {
    if !cfg.ip.is_loopback() {
        return Err(format!("refusing non-loopback bind address {}", cfg.ip));
    }
    let nodes = validate_compat_node_count(cfg.nodes)?;
    let gpus_per_node = validate_gpus_per_node(cfg.gpus_per_node)?;
    let verifier_mode = validate_verifier_mode(&cfg.verifier_mode)?;
    let contract_manifest_sha256 =
        validate_contract_manifest_sha256(cfg.contract_manifest_sha256)?;
    let instance_id = resolve_instance_id(cfg.instance_id);
    let binary_sha256 = current_binary_sha256()?;
    let (data_dir, _tempdir) = resolve_data_dir(cfg.data_dir)?;
    let compute_db_path = data_dir.join(COMPAT_DB_FILENAME);
    seed_compat_store_if_empty(&compute_db_path, nodes, gpus_per_node, cfg.seed)?;

    let pool_db_path = data_dir.join("pool.db");
    let config_path = data_dir.join("pool.toml");
    let worktree_dir = data_dir.join("worktrees");
    let scheduler = build_pool_scheduler(&data_dir, &pool_db_path)?;
    let mcp_token = resolve_compat_token();

    let opts = DaemonOptions {
        host: cfg.ip.to_string(),
        port: cfg.port,
        state_dir: data_dir.clone(),
        worktree_dir,
        config_path,
        db_path: pool_db_path,
        allow_writer: false,
        probe_on_start: false,
        inline_utf16_limit: axon_pool::DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: Some(mcp_token.clone()),
    };
    let compute_opts = axon_pool::daemon::ComputeDaemonOptions {
        enable_test_control: cfg.enable_test_control,
        run_id: Some(cfg.run_id.clone()),
        instance_id: Some(instance_id.clone()),
        verifier_mode: Some(verifier_mode.clone()),
        seed: Some(cfg.seed),
        contract_manifest_sha256: contract_manifest_sha256.clone(),
        binary_sha256: Some(binary_sha256.clone()),
        ..axon_pool::daemon::ComputeDaemonOptions::default()
    };
    let handle = axon_pool::daemon::spawn_daemon_with_compute_options(
        opts,
        scheduler,
        compute_opts,
    )
    .map_err(|e| format!("failed to spawn compat daemon: {e}"))?;

    let addr = handle.addr();
    let ready = json!({
        "ok": true,
        "listening": format_listen_url(addr),
        "port": handle.port(),
        "data_dir": data_dir.display().to_string(),
        "run_id": cfg.run_id,
        "instance_id": instance_id,
        "verifier_mode": verifier_mode,
        "gpus_per_node": gpus_per_node,
        "seed": cfg.seed,
        "contract_manifest_sha256": contract_manifest_sha256,
        "binary_sha256": binary_sha256,
        "test_control_enabled": cfg.enable_test_control,
        "simulated": true,
        "control_token": handle.control_token(),
        "mcp_token": mcp_token,
    });
    println!("{ready}");
    let _ = std::io::stdout().flush();

    handle.wait();
    Ok(())
}
