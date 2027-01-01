//! AECP V1.0/V1.0.1 compute CLI subcommands (`axon compute sim|mock-server|compat-server`).

use std::net::IpAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use axon_pool::compute::simulator::{
    BaselineComparisonReport, SIMULATION_DISCLAIMER, SimulationConfig, SimulationReport,
    run_baseline_comparison, run_simulation,
};
use clap::Subcommand;
use serde::Serialize;

use crate::compute_compat_server::{CompatServerConfig, serve_compat_server};
use crate::compute_mock_http::{MockServerConfig, serve_mock_server};

#[derive(Debug, Subcommand)]
pub(crate) enum ComputeAction {
    /// Run an offline discrete-event simulation for 7, 14, or 30 simulated GPU nodes.
    Sim {
        /// Simulated cluster size (must be 7, 14, or 30).
        #[arg(long, default_value_t = 7)]
        nodes: usize,
        /// Deterministic RNG seed for workload generation.
        #[arg(long, default_value_t = 2026_1230)]
        seed: u64,
        /// Compare all six scheduling baselines (A through F) on identical workloads.
        #[arg(long = "compare-baselines")]
        compare_baselines: bool,
        /// Emit strictly one JSON value on stdout.
        #[arg(long)]
        json: bool,
    },
    /// Run a loopback-only Mock Compute Provider backed by `ComputeOrchestrator`.
    MockServer {
        /// Bind host (must be loopback: 127.0.0.1, ::1, or localhost).
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// TCP port (pass 0 to let the OS assign an ephemeral port).
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Simulated cluster size (must be 7, 14, or 30).
        #[arg(long, default_value_t = 7)]
        nodes: usize,
        /// Deterministic RNG seed exposed to `/v1/compute/simulate` defaults.
        #[arg(long, default_value_t = 2026_1230)]
        seed: u64,
    },
    /// Run a real isolated loopback AECP V1.0.1 daemon with persistent SQLite and synthetic nodes.
    CompatServer {
        /// Bind host (must be loopback: 127.0.0.1, ::1, or localhost).
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// TCP port (pass 0 to let the OS assign an ephemeral port).
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Persistent data directory for `aecp-compute.sqlite` (temp dir created when omitted).
        #[arg(long = "data-dir")]
        data_dir: Option<PathBuf>,
        /// Simulated cluster size (must be in 1..=30).
        #[arg(long, default_value_t = 2)]
        nodes: usize,
        /// Deterministic seed recorded in synthetic topology metadata.
        #[arg(long, default_value_t = 2026_1230)]
        seed: u64,
        /// Compatibility run identifier echoed in readiness JSON and test ledger.
        #[arg(long = "run-id", default_value = "local-compat")]
        run_id: String,
        /// Unique server instance identifier (auto-generated `inst-<uuid8>` when omitted).
        #[arg(long = "instance-id")]
        instance_id: Option<String>,
        /// Device release verifier mode (`simulated` or `real_gpu_probe_stub`).
        #[arg(long = "verifier-mode", default_value = "simulated")]
        verifier_mode: String,
        /// Synthetic GPUs seeded per node when DB is empty (must be in 1..=4).
        #[arg(long = "gpus-per-node", default_value_t = 1)]
        gpus_per_node: usize,
        /// Optional lowercase 64-hex SHA-256 of the contract package `manifest.json`.
        #[arg(long = "contract-manifest-sha256")]
        contract_manifest_sha256: Option<String>,
        /// Explicitly enable `/v1/compute/_test/*` control and fault-injection endpoints.
        #[arg(long = "enable-test-control", default_value_t = false)]
        enable_test_control: bool,
    },
}

#[derive(Debug, Serialize)]
struct SimJsonOutput {
    ok: bool,
    simulated: bool,
    disclaimer: String,
    non_contiguous_vram_note: String,
    #[serde(flatten)]
    report: SimulationReport,
}

#[derive(Debug, Serialize)]
struct CompareJsonOutput {
    ok: bool,
    simulated: bool,
    disclaimer: String,
    non_contiguous_vram_note: String,
    #[serde(flatten)]
    comparison: BaselineComparisonReport,
}

/// Validates that the requested simulated topology size is one of 7, 14, or 30.
pub(crate) fn validate_node_count(nodes: usize) -> Result<usize, String> {
    match nodes {
        7 | 14 | 30 => Ok(nodes),
        other => Err(format!(
            "invalid --nodes `{other}`: expected one of 7, 14, or 30"
        )),
    }
}

/// Validates that the compat-server synthetic node count is within `1..=30`.
pub(crate) fn validate_compat_node_count(nodes: usize) -> Result<usize, String> {
    if (1..=30).contains(&nodes) {
        Ok(nodes)
    } else {
        Err(format!(
            "invalid --nodes `{nodes}`: expected value in 1..=30"
        ))
    }
}

/// Validates that `--gpus-per-node` is within `1..=4`.
pub(crate) fn validate_gpus_per_node(gpus: usize) -> Result<usize, String> {
    if (1..=4).contains(&gpus) {
        Ok(gpus)
    } else {
        Err(format!(
            "invalid --gpus-per-node `{gpus}`: expected value in 1..=4"
        ))
    }
}

/// Validates that `--verifier-mode` is either `simulated` or `real_gpu_probe_stub`.
pub(crate) fn validate_verifier_mode(mode: &str) -> Result<String, String> {
    match mode.trim().to_ascii_lowercase().as_str() {
        "simulated" => Ok("simulated".to_string()),
        "real_gpu_probe_stub" => Ok("real_gpu_probe_stub".to_string()),
        other => Err(format!(
            "invalid --verifier-mode `{other}`: expected `simulated` or `real_gpu_probe_stub`"
        )),
    }
}

/// Validates an optional `--contract-manifest-sha256` as strict lowercase 64-hex SHA-256.
pub(crate) fn validate_contract_manifest_sha256(
    raw: Option<String>,
) -> Result<Option<String>, String> {
    let Some(val) = raw else { return Ok(None) };
    let trimmed = val.trim();
    if !axon_core::compute::is_valid_sha256_hex(trimmed) {
        return Err(format!(
            "invalid --contract-manifest-sha256 `{val}`: expected lowercase 64-hex SHA-256"
        ));
    }
    Ok(Some(trimmed.to_string()))
}

/// Validates that `--host` strictly refers to a loopback address (prevents accidental LAN exposure).
pub(crate) fn parse_loopback_host(host: &str) -> Result<IpAddr, String> {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return Err("invalid --host: must not be empty".to_string());
    }
    let unbracketed = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if unbracketed.eq_ignore_ascii_case("localhost") {
        return Ok(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }
    let addr: IpAddr = unbracketed.parse().map_err(|_| {
        format!(
            "invalid --host `{host}`: only loopback IP addresses (127.0.0.1, ::1, or localhost) are allowed"
        )
    })?;
    if !addr.is_loopback() {
        return Err(format!(
            "refusing to bind non-loopback address `{host}`: mock-server is restricted to loopback"
        ));
    }
    Ok(addr)
}

/// Returns the explicit honesty note explaining that aggregate VRAM is non-contiguous and simulated.
pub(crate) fn non_contiguous_vram_note(node_count: usize) -> String {
    let total_gb = node_count.saturating_mul(8);
    format!(
        "{total_gb}GB 为 {node_count}×8GB 独立卡总和、非真实硬件验证（单卡物理显存上限 8GB，simulated=true）"
    )
}

pub(crate) fn dispatch(action: ComputeAction) -> ExitCode {
    match action {
        ComputeAction::Sim {
            nodes,
            seed,
            compare_baselines,
            json,
        } => match run_sim(nodes, seed, compare_baselines, json) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("axon compute sim error: {err}");
                ExitCode::FAILURE
            }
        },
        ComputeAction::MockServer {
            host,
            port,
            nodes,
            seed,
        } => match run_mock_server(&host, port, nodes, seed) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("axon compute mock-server error: {err}");
                ExitCode::FAILURE
            }
        },
        ComputeAction::CompatServer {
            host,
            port,
            data_dir,
            nodes,
            seed,
            run_id,
            instance_id,
            verifier_mode,
            gpus_per_node,
            contract_manifest_sha256,
            enable_test_control,
        } => match run_compat_server(
            &host,
            port,
            data_dir,
            nodes,
            seed,
            run_id,
            instance_id,
            &verifier_mode,
            gpus_per_node,
            contract_manifest_sha256,
            enable_test_control,
        ) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("axon compute compat-server error: {err}");
                ExitCode::FAILURE
            }
        },
    }
}

fn run_sim(nodes: usize, seed: u64, compare_baselines: bool, json: bool) -> Result<(), String> {
    let nodes = validate_node_count(nodes)?;
    let note = non_contiguous_vram_note(nodes);
    if compare_baselines {
        let comparison = run_baseline_comparison(nodes, seed).map_err(|e| e.to_string())?;
        if json {
            let out = CompareJsonOutput {
                ok: true,
                simulated: true,
                disclaimer: SIMULATION_DISCLAIMER.to_string(),
                non_contiguous_vram_note: note,
                comparison,
            };
            super::print_json(&out);
        } else {
            print_comparison_text(&comparison, &note);
        }
    } else {
        let cfg = SimulationConfig::for_nodes(nodes, seed);
        let report = run_simulation(&cfg).map_err(|e| e.to_string())?;
        if json {
            let out = SimJsonOutput {
                ok: true,
                simulated: true,
                disclaimer: SIMULATION_DISCLAIMER.to_string(),
                non_contiguous_vram_note: note,
                report,
            };
            super::print_json(&out);
        } else {
            print_report_text(&report, &note);
        }
    }
    Ok(())
}

fn run_mock_server(host: &str, port: u16, nodes: usize, seed: u64) -> Result<(), String> {
    let ip = parse_loopback_host(host)?;
    let nodes = validate_node_count(nodes)?;
    let cfg = MockServerConfig {
        ip,
        port,
        nodes,
        seed,
    };
    serve_mock_server(cfg)
}

#[allow(clippy::too_many_arguments)]
fn run_compat_server(
    host: &str,
    port: u16,
    data_dir: Option<PathBuf>,
    nodes: usize,
    seed: u64,
    run_id: String,
    instance_id: Option<String>,
    verifier_mode: &str,
    gpus_per_node: usize,
    contract_manifest_sha256: Option<String>,
    enable_test_control: bool,
) -> Result<(), String> {
    let ip = parse_loopback_host(host)?;
    let nodes = validate_compat_node_count(nodes)?;
    let gpus_per_node = validate_gpus_per_node(gpus_per_node)?;
    let verifier_mode = validate_verifier_mode(verifier_mode)?;
    let contract_manifest_sha256 = validate_contract_manifest_sha256(contract_manifest_sha256)?;
    let cfg = CompatServerConfig {
        ip,
        port,
        data_dir,
        nodes,
        gpus_per_node,
        seed,
        run_id,
        instance_id,
        verifier_mode,
        contract_manifest_sha256,
        enable_test_control,
    };
    serve_compat_server(cfg)
}

fn print_report_text(r: &SimulationReport, note: &str) {
    println!(
        "AECP offline simulation (simulated=true) nodes={} seed={} baseline={}",
        r.node_count,
        r.seed,
        r.baseline.as_str()
    );
    println!("NOTICE: {note}");
    println!("DISCLAIMER: {}", r.disclaimer);
    println!(
        "jobs={}/{} rejected={} max_single_vram={}MiB total_non_contiguous_vram={}MiB double_alloc={} stale_ow={}",
        r.completed_jobs,
        r.total_jobs,
        r.rejected_jobs,
        r.max_single_gpu_vram_mib,
        r.total_non_contiguous_vram_mib,
        r.exclusive_double_allocations,
        r.stale_lease_overwrites
    );
    println!(
        "throughput={:.1}/h gpu_util={:.1}% wait_avg={}ms wait_p95={}ms preview_p95={}us acq_p95={}us preempt={} cold={} warm={} energy={:.2}Wh",
        r.throughput_jobs_per_hour,
        r.gpu_utilization_pct,
        r.avg_wait_ms,
        r.p95_wait_ms,
        r.preview_latency_p95_us,
        r.idle_acquire_latency_p95_us,
        r.preemption_count,
        r.cold_model_loads,
        r.warm_model_hits,
        r.estimated_energy_wh
    );
}

fn print_comparison_text(c: &BaselineComparisonReport, note: &str) {
    println!(
        "AECP baseline comparison A-F (simulated=true) nodes={} seed={}",
        c.node_count, c.seed
    );
    println!("NOTICE: {note}");
    println!("DISCLAIMER: {}", c.disclaimer);
    for r in &c.results {
        println!(
            "  {:<22} ok={}/{} rej={} thr={:>6.1}/h util={:>5.1}% wait_avg={:>5}ms wait_p95={:>6}ms preempt={:>2} warm={:>3} cold={:>3} energy={:.2}Wh",
            r.baseline.as_str(),
            r.completed_jobs,
            r.total_jobs,
            r.rejected_jobs,
            r.throughput_jobs_per_hour,
            r.gpu_utilization_pct,
            r.avg_wait_ms,
            r.p95_wait_ms,
            r.preemption_count,
            r.warm_model_hits,
            r.cold_model_loads,
            r.estimated_energy_wh
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_validation_accepts_only_loopback_hosts() {
        assert!(parse_loopback_host("127.0.0.1").is_ok());
        assert!(parse_loopback_host("::1").is_ok());
        assert!(parse_loopback_host("[::1]").is_ok());
        assert!(parse_loopback_host("localhost").is_ok());
        assert!(parse_loopback_host("0.0.0.0").is_err());
        assert!(parse_loopback_host("::").is_err());
        assert!(parse_loopback_host("192.168.1.10").is_err());
        assert!(parse_loopback_host("example.com").is_err());
        assert!(parse_loopback_host("").is_err());
    }

    #[test]
    fn node_count_validation_allows_only_7_14_30() {
        assert_eq!(validate_node_count(7), Ok(7));
        assert_eq!(validate_node_count(14), Ok(14));
        assert_eq!(validate_node_count(30), Ok(30));
        assert!(validate_node_count(0).is_err());
        assert!(validate_node_count(8).is_err());
    }

    #[test]
    fn compat_node_count_validation_allows_1_to_30() {
        assert_eq!(validate_compat_node_count(1), Ok(1));
        assert_eq!(validate_compat_node_count(2), Ok(2));
        assert_eq!(validate_compat_node_count(30), Ok(30));
        assert!(validate_compat_node_count(0).is_err());
        assert!(validate_compat_node_count(31).is_err());
    }

    #[test]
    fn compat_gpus_per_node_and_verifier_mode_validation() {
        assert_eq!(validate_gpus_per_node(1), Ok(1));
        assert_eq!(validate_gpus_per_node(2), Ok(2));
        assert_eq!(validate_gpus_per_node(4), Ok(4));
        assert!(validate_gpus_per_node(0).is_err());
        assert!(validate_gpus_per_node(5).is_err());
        assert_eq!(validate_verifier_mode("simulated").as_deref(), Ok("simulated"));
        assert_eq!(
            validate_verifier_mode("REAL_GPU_PROBE_STUB").as_deref(),
            Ok("real_gpu_probe_stub")
        );
        assert!(validate_verifier_mode("fake_nvml").is_err());
        let valid_sha = "a".repeat(64);
        assert_eq!(validate_contract_manifest_sha256(None), Ok(None));
        assert_eq!(
            validate_contract_manifest_sha256(Some(valid_sha.clone())),
            Ok(Some(valid_sha))
        );
        assert!(validate_contract_manifest_sha256(Some("A".repeat(64))).is_err());
        assert!(validate_contract_manifest_sha256(Some("deadbeef".to_string())).is_err());
    }

    #[test]
    fn non_contiguous_note_mentions_7x8gb_56gb() {
        let note = non_contiguous_vram_note(7);
        assert!(note.contains("56GB"));
        assert!(note.contains("7×8GB"));
        assert!(note.contains("非真实硬件验证"));
    }
}
