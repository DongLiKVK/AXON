//! AXON CLI binary (`axon`).
//!
//! When `--json` is passed, stdout contains strictly one JSON value and diagnostics go to stderr.

mod cli_dispatch;
mod compute_cmd;
mod compute_compat_server;
mod compute_mock_http;
mod context_cmd;
mod daemon_cmd;
mod emergency_stop_cmd;
#[cfg(windows)]
mod governed;
mod harness;
mod pool_cmd;
mod recovery;
mod sandbox_cmd;
mod setup;
use std::path::PathBuf;
use std::process::ExitCode;

use axon_bench::BenchSuite;
use axon_cli::hook_cmd;
use axon_security::{Level, Operation};
use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "axon",
    version,
    about = "AXON deterministic Rust runtime (v0.2.2)"
)]
struct Cli {
    /// Raise the execution minimum (L0..L3). Read-only commands remain available.
    #[arg(long, global = true, default_value = "L0", value_name = "LEVEL")]
    min_security: Level,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum InspectFormatArg {
    Json,
    Text,
    Html,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Open the local browser setup page to select hosts and apply changes only after explicit consent.
    Setup(setup::Options),
    /// Native cross-harness fail-open hook gate enforcing free-pool-first dispatch.
    Hook(hook_cmd::HookOptions),
    /// Serve the Axon lead-engineer workflow over MCP stdio, or print its connection settings.
    Mcp(harness::Options),
    /// Render a Swarm DAG and optional execution report as a self-contained topology on stdout.
    Topology(harness::Topology),
    /// Inspect host signals and policy without launching a sandbox or changing settings.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Probe native OS kernel sandbox readiness (LPAC + Job Object on Windows).
    SandboxProbe {
        #[arg(long)]
        json: bool,
    },
    /// Execute a single workspace command inside the native LPAC + Job Object sandbox.
    SandboxExec(sandbox_cmd::SandboxExecArgs),
    /// Print machine-readable build identity, lockfile digest, and live binary SHA-256.
    Version {
        #[arg(long)]
        json: bool,
    },
    /// Read-only diagnostics, redacted timeline replay, trace diagnostic bundle, and HTML/text/JSON export.
    Inspect {
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long = "run-id")]
        run_id: Option<String>,
        #[arg(long, value_enum, default_value_t = InspectFormatArg::Json)]
        format: InspectFormatArg,
        /// Emit a strictly read-only redacted JSON trace diagnostic bundle (whole DB or filtered by --run-id).
        #[arg(long = "trace-bundle")]
        trace_bundle: bool,
        /// Inspect all host integrations and run a live loopback HTTP MCP handshake self-check.
        #[arg(long = "mcp-check")]
        mcp_check: bool,
        /// Loopback HTTP MCP endpoint URL to probe with --mcp-check.
        #[arg(long = "mcp-url")]
        mcp_url: Option<String>,
        /// Per-step HTTP timeout in milliseconds for --mcp-check.
        #[arg(long = "timeout-ms", default_value_t = 3_000)]
        timeout_ms: u64,
        /// Convenience flag for JSON output (trace-bundle always emits JSON).
        #[arg(long)]
        json: bool,
    },
    /// Run the offline real-Git retry, verify, merge, re-verify, and idempotent budget demo.
    Demo {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Run the complete offline task execution pipeline against a local Git repository.
    Run {
        #[arg(long)]
        task: PathBuf,
        #[arg(long)]
        repo: PathBuf,
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "provider-script", conflicts_with = "provider_url")]
        provider_script: Option<PathBuf>,
        #[arg(long = "provider-url", conflicts_with = "provider_script")]
        provider_url: Option<String>,
        #[arg(long = "idempotency-prefix")]
        idempotency_prefix: Option<String>,
        #[arg(long = "timeout-ms", default_value_t = 15_000)]
        timeout_ms: u64,
        #[arg(long)]
        json: bool,
    },
    /// Inspect queue/leases/unknown holds or run lease reclamation and budget reconciliation.
    Recover {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "run-id")]
        run_id: String,
        #[arg(long = "reclaim-now-ms")]
        reclaim_now_ms: Option<u64>,
        #[arg(long = "reconcile")]
        reconcile: Option<String>,
        #[arg(long = "actual")]
        actual: Option<u64>,
        #[arg(long = "note")]
        note: Option<String>,
        #[arg(long = "reverify-merge", conflicts_with = "rollback_merge")]
        reverify_merge: Option<String>,
        #[arg(long = "rollback-merge", conflicts_with = "reverify_merge")]
        rollback_merge: Option<String>,
        #[arg(long = "repo")]
        repo: Option<PathBuf>,
        #[arg(long = "now-ms")]
        now_ms: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Independently force-stop managed long-running process groups without requiring `axon daemon`.
    EmergencyStop(emergency_stop_cmd::EmergencyStopArgs),
    /// Open a run database strictly read-only and verify event/checkpoint replay consistency.
    Replay {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "run-id")]
        run_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Benchmark validation and self-check commands.
    Bench {
        #[command(subcommand)]
        action: BenchAction,
    },
    /// Offline routing strategy comparison commands.
    Route {
        #[command(subcommand)]
        action: RouteAction,
    },
    /// AECP V1.0 offline compute simulation and loopback Mock Compute Provider.
    Compute {
        #[command(subcommand)]
        action: compute_cmd::ComputeAction,
    },
    /// Pure-Rust compute pool configuration, status, legacy import, and dispatch.
    Pool {
        #[command(subcommand)]
        action: pool_cmd::PoolAction,
    },
    /// Pure-Rust loopback daemon serving /health, /api/status, /shutdown, and /mcp.
    Daemon {
        #[command(subcommand)]
        action: daemon_cmd::DaemonAction,
    },
    /// Wait on one or more async daemon jobs via Condvar long-poll until any (default) or all finish.
    Wait {
        /// One or more Axon job IDs returned by `axon_dispatch`.
        #[arg(required = true, value_name = "JOB_ID")]
        job_ids: Vec<String>,
        /// Wait until all specified jobs reach a terminal state.
        #[arg(long, conflicts_with = "any")]
        all: bool,
        /// Wake as soon as any specified job reaches a terminal state (default).
        #[arg(long, conflicts_with = "all")]
        any: bool,
        /// Maximum seconds to wait before returning timedOut=true (clamped to 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// Override daemon loopback port (defaults to AXON_POOL_PORT or 4771).
        #[arg(long)]
        port: Option<u16>,
        /// Accepted for consistency (`axon wait` always emits single-line JSON on stdout).
        #[arg(long)]
        json: bool,
    },
    /// Tree-sitter context evaluation, lossless CLI output folding, and hash-delta file reads.
    Context {
        #[command(subcommand)]
        action: context_cmd::ContextAction,
    },
    /// Concurrent multi-worker DAG delivery commands.
    Swarm {
        #[command(subcommand)]
        action: SwarmAction,
    },
    /// Run unified offline comparison across routing, context pruning, and seeded replay.
    Compare {
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long, default_value_t = 100)]
        budget: u64,
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        #[arg(long)]
        json: bool,
    },
    /// Execute multi-batch offline soak tests checking worktrees, locks, balances, and SQLite replay.
    Soak {
        #[arg(long, default_value_t = 12)]
        rounds: usize,
        #[arg(long = "inject-interrupts")]
        inject_interrupts: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum SwarmAction {
    /// Compute the exact input and edit grants without executing any tests.
    Preview {
        #[arg(long)]
        policy: PathBuf,
        #[arg(long)]
        plan: PathBuf,
    },
    /// Execute a plan in a fresh candidate under an external policy.
    Run {
        #[arg(long)]
        policy: PathBuf,
        #[arg(long)]
        plan: PathBuf,
    },
    /// Read the last receipt and live Windows accounting counters.
    Status {
        #[arg(long)]
        id: String,
    },
    /// Change the target within the initial immutable maximum.
    Scale {
        #[arg(long)]
        id: String,
        #[arg(long)]
        workers: usize,
    },
    /// Terminate one entire managed job, including its scheduler.
    Stop {
        #[arg(long)]
        id: String,
    },
    /// Run a 2-worker concurrent isolated-worktree demo preserving uncommitted user edits.
    Demo {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RouteStrategyArg {
    #[value(name = "single")]
    Single,
    #[value(name = "low-cost-escalate")]
    LowCostEscalate,
}

#[derive(Debug, Args)]
struct RouteRunArgs {
    #[arg(long, value_enum)]
    strategy: RouteStrategyArg,
    #[arg(long)]
    task: PathBuf,
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    db: PathBuf,
    #[arg(long = "provider-url")]
    provider_url: String,
    #[arg(long)]
    budget: u64,
    #[arg(long = "reserve-per-attempt")]
    reserve_per_attempt: Option<u64>,
    #[arg(long = "cheap-model", default_value = "cheap")]
    cheap_model: String,
    #[arg(long = "strong-model", default_value = "strong")]
    strong_model: String,
    #[arg(long = "timeout-ms", default_value_t = 15_000)]
    timeout_ms: u64,
    #[arg(long = "max-concurrency", default_value_t = 2)]
    max_concurrency: usize,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Subcommand)]
enum RouteAction {
    /// Compare SingleModel vs LowCostEscalate on the built-in offline synthetic trace.
    Compare {
        #[arg(long)]
        json: bool,
    },
    /// Inspect online feedback slot profiles and routing decisions strictly read-only.
    InspectPool {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long = "max-cost-tier", default_value = "free_pool")]
        max_cost_tier: String,
        #[arg(long)]
        json: bool,
    },
    /// Execute a task through a loopback HTTP mock provider using a routing strategy.
    Run(Box<RouteRunArgs>),
}

#[derive(Debug, Subcommand)]
enum BenchAction {
    /// Independently run starter and reference solutions with real `node --test`.
    SelfCheck {
        #[arg(long, value_enum)]
        suite: SuiteArg,
        #[arg(long = "input-dir")]
        input_dir: Option<PathBuf>,
        #[arg(long = "file")]
        file: Option<PathBuf>,
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
        #[arg(long = "timeout-ms", default_value_t = 15_000)]
        timeout_ms: u64,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum SuiteArg {
    #[value(name = "w4_23")]
    W4_23,
    #[value(name = "base100")]
    Base100,
    #[value(name = "builtin")]
    Builtin,
    #[value(name = "custom")]
    Custom,
}

impl From<SuiteArg> for BenchSuite {
    fn from(value: SuiteArg) -> Self {
        match value {
            SuiteArg::W4_23 => BenchSuite::W4_23,
            SuiteArg::Base100 => BenchSuite::Base100,
            SuiteArg::Builtin => BenchSuite::Builtin,
            SuiteArg::Custom => BenchSuite::Custom,
        }
    }
}

impl Commands {
    // Keep this exhaustive. A new command must explicitly declare its execution path.
    fn operation(&self) -> Operation {
        use Commands::*;
        match self {
            Setup(_) | Hook(_) | SandboxExec(_) | EmergencyStop(_) => Operation::TrustedTool,
            Mcp(options) if options.connects_to_pool() => Operation::TrustedTool,
            Mcp(_) | Topology(_) => Operation::ReadOnly,
            Version { .. }
            | Doctor { .. }
            | SandboxProbe { .. }
            | Inspect { .. }
            | Replay { .. }
            | Route {
                action: RouteAction::Compare { .. } | RouteAction::InspectPool { .. },
            } => Operation::ReadOnly,
            Compute { action } => match action {
                compute_cmd::ComputeAction::Sim { .. } => Operation::ReadOnly,
                compute_cmd::ComputeAction::MockServer { .. }
                | compute_cmd::ComputeAction::CompatServer { .. } => Operation::TrustedTool,
            },
            Recover {
                reverify_merge: Some(_),
                ..
            }
            | Run { .. }
            | Bench { .. }
            | Route {
                action: RouteAction::Run(_),
            }
            | Context { .. } => Operation::GeneratedCode,
            Demo { .. } => Operation::GeneratedCode,
            Recover { .. }
            | Pool {
                action:
                    pool_cmd::PoolAction::ImportLegacy { .. }
                    | pool_cmd::PoolAction::Dispatch { .. }
                    | pool_cmd::PoolAction::VerifyFeedback { .. },
            } => Operation::TrustedTool,
            Pool {
                action: pool_cmd::PoolAction::Status { .. },
            }
            | Daemon {
                action: daemon_cmd::DaemonAction::Status { .. },
            }
            | Wait { .. } => Operation::ReadOnly,
            Daemon { .. } => Operation::TrustedTool,
            Compare { .. } | Soak { .. } => Operation::Swarm,
            Swarm { action } => match action {
                SwarmAction::Preview { .. } | SwarmAction::Status { .. } => Operation::ReadOnly,
                SwarmAction::Scale { .. } | SwarmAction::Stop { .. } => Operation::TrustedTool,
                SwarmAction::Run { .. } | SwarmAction::Demo { .. } => Operation::Swarm,
            },
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    // Clap propagates global values across subcommands and keeps the deepest
    // occurrence. Reject duplicates across scopes before any side effects.
    if std::env::args_os()
        .skip(1)
        .filter(|arg| {
            arg == "--min-security" || arg.as_encoded_bytes().starts_with(b"--min-security=")
        })
        .nth(1)
        .is_some()
    {
        eprintln!("security: --min-security may only be specified once");
        return ExitCode::FAILURE;
    }
    let operation = cli.command.operation();
    if operation != Operation::ReadOnly
        && let Err(e) = operation.check(cli.min_security)
    {
        eprintln!("{e}");
        return ExitCode::FAILURE;
    }
    #[cfg(windows)]
    if matches!(
        cli.command,
        Commands::Swarm {
            action: SwarmAction::Demo { .. }
        } | Commands::Soak { .. }
    ) && let Err(error) = axon_sandbox::bind_swarm(
        uuid::Uuid::new_v4(),
        axon_sandbox::Limits {
            active_processes: 64,
            memory_mib: 4096,
            cpu_percent: 70,
        },
    ) {
        eprintln!("swarm containment failed: {error}");
        return ExitCode::FAILURE;
    }
    cli_dispatch::dispatch(cli.command, cli.min_security)
}

pub(crate) fn print_json<T: serde::Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(s) => println!("{s}"),
        Err(e) => eprintln!("failed to serialize json output: {e}"),
    }
}
