//! AXON CLI binary (`axon`).
//!
//! When `--json` is passed, stdout contains strictly one JSON value and diagnostics go to stderr.

mod context_cmd;
mod daemon_cmd;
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
use axon_cli::{bench_cmd, build_info, demo, hook_cmd, inspect, pipeline, replay, route_cmd, soak};
use axon_security::{Level, Operation};
use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "axon",
    version,
    about = "AXON deterministic Rust runtime (v0.2.0-rc.1 offline)"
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
            Setup(_) | Hook(_) | SandboxExec(_) => Operation::TrustedTool,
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
    match cli.command {
        Commands::Setup(o) => run_or_fail("setup", o.run()),
        Commands::Hook(o) => {
            hook_cmd::run_cli(o);
            ExitCode::SUCCESS
        }
        Commands::Topology(o) => run_or_fail("topology", o.run()),
        Commands::Mcp(o) => run_or_fail("mcp", o.run()),
        Commands::SandboxProbe { json } => sandbox_cmd::run_sandbox_probe(json),
        Commands::SandboxExec(opts) => sandbox_cmd::run_sandbox_exec(opts),
        Commands::Doctor { json } => {
            let report = axon_security::doctor();
            if json {
                print_json(&report);
            } else {
                let host = &report.host;
                println!("Axon doctor (read-only, no sandbox launch)");
                println!("Operating system: {}", host.os);
                if host.os == "windows" {
                    let signal = |value| match value {
                        Some(true) => "yes",
                        Some(false) => "no",
                        None => "unknown",
                    };
                    println!(
                        "Windows build: {}",
                        host.windows_build
                            .map_or_else(|| "unknown".to_owned(), |b| b.to_string())
                    );
                    println!(
                        "Firmware virtualization reported by Windows: {}",
                        signal(host.firmware_virtualization_reported)
                    );
                    println!("vmcompute running: {}", signal(host.vmcompute_running));
                    println!("These signals do not determine L2 availability or grant L3 access.");
                }
                for item in report.operations {
                    println!(
                        "{:?} {:?} {:?} - {}",
                        item.required, item.operation, item.status, item.reason
                    );
                }
                println!(
                    "L0 git command guard self-check: {} (blocked={}, allowed={})",
                    if report.l0_command_guard.ok {
                        "ok"
                    } else {
                        "failed"
                    },
                    report.l0_command_guard.blocked_probes,
                    report.l0_command_guard.allowed_probes
                );
            }
            ExitCode::SUCCESS
        }
        Commands::Version { json } => match build_info::runtime_build_info() {
            Ok(info) => {
                if json {
                    print_json(&info);
                } else {
                    print!("{}", build_info::render_text(&info));
                }
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("axon version error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Inspect {
            db,
            run_id,
            format,
            trace_bundle,
            mcp_check,
            mcp_url,
            timeout_ms,
            json,
        } => run_inspect_cmd(
            db,
            run_id,
            format,
            trace_bundle,
            mcp_check,
            mcp_url,
            timeout_ms,
            json,
        ),
        Commands::Demo { db, json } => match demo::run_demo(&db) {
            Ok(report) => {
                if json {
                    print_json(&report);
                } else {
                    println!(
                        "demo ok run_id={} delivery={:?} budget={}/{}/{} (avail/settled/reserved)",
                        report.run_id,
                        report.four_state.delivery_status,
                        report.budget.available,
                        report.budget.settled,
                        report.budget.reserved
                    );
                }
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                }
            }
            Err(err) => {
                eprintln!("axon demo error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Run {
            task,
            repo,
            db,
            provider_script,
            provider_url,
            idempotency_prefix,
            timeout_ms,
            json,
        } => {
            let source = match (provider_script, provider_url) {
                (Some(path), None) => pipeline::PipelineProviderSource::ScriptPath(path),
                (None, Some(url)) => pipeline::PipelineProviderSource::LoopbackUrl(url),
                _ => {
                    eprintln!("axon run error: specify either --provider-script or --provider-url");
                    return ExitCode::FAILURE;
                }
            };
            let opts = pipeline::PipelineOptions {
                task_path: task,
                repo_dir: repo,
                db_path: db,
                provider: source,
                idempotency_prefix,
                timeout_ms,
            };
            match pipeline::run_task_pipeline(&opts) {
                Ok(report) => {
                    if json {
                        print_json(&report);
                    } else {
                        println!(
                            "run ok={} run_id={} task={} delivery={:?} merge={:?} settled={}/{} (avail={})",
                            report.ok,
                            report.run_id,
                            report.task_id,
                            report.delivery_status,
                            report.merge.status,
                            report.settlement.settled,
                            report.settlement.initial,
                            report.settlement.available
                        );
                        for err in &report.errors {
                            eprintln!("RUN ERROR: {err}");
                        }
                    }
                    if report.ok {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }
                Err(err) => {
                    eprintln!("axon run error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Recover {
            db,
            run_id,
            reclaim_now_ms,
            reconcile,
            actual,
            note,
            reverify_merge,
            rollback_merge,
            repo,
            now_ms,
            json,
        } => {
            match recovery::recover(recovery::RecoveryRequest {
                db,
                run_id,
                reclaim_now_ms,
                reconcile,
                actual,
                note,
                reverify_merge,
                rollback_merge,
                repo,
                now_ms,
            }) {
                Ok(recovery::RecoveryReport {
                    overall_ok,
                    diag,
                    reclaim_report,
                    cleaned_worktrees,
                    worktree_diagnostics,
                    post_merge_action,
                }) => {
                    if json {
                        let mut out = serde_json::json!({
                            "ok": overall_ok,
                            "reclaim": reclaim_report,
                            "cleanedWorktrees": cleaned_worktrees,
                            "worktreeDiagnostics": worktree_diagnostics,
                            "diagnosis": diag,
                        });
                        if let Some(ref act) = post_merge_action {
                            out["postMergeAction"] = act.clone();
                        }
                        print_json(&out);
                    } else {
                        println!(
                            "recover ok={} run_id={} queued={} active_leases={} expired_leases={} reconciliation_pending={} unknown_reservations={} orphaned_reservations={} pending_post_merge={} cleaned_worktrees={}",
                            overall_ok,
                            diag.run_id,
                            diag.queued_tasks.len(),
                            diag.active_leases.len(),
                            diag.expired_leases.len(),
                            diag.reconciliation_pending_tasks.len(),
                            diag.unknown_reservations.len(),
                            diag.orphaned_active_reservations.len(),
                            diag.pending_post_merge_tasks.len(),
                            cleaned_worktrees.len()
                        );
                        for cmd in &diag.recommended_commands {
                            eprintln!("RECOMMEND: {cmd}");
                        }
                    }
                    if overall_ok {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }
                Err(err) => {
                    eprintln!("{err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Replay { db, run_id, json } => match replay::run_replay(&db, &run_id) {
            Ok(report) => {
                if json {
                    print_json(&report);
                } else {
                    println!(
                        "replay ok={} run_id={} events={} checkpoint={:?} states_match={} db_tables_match={} conservation_ok={}",
                        report.ok,
                        report.run_id,
                        report.event_count,
                        report.checkpoint_seq,
                        report.states_match,
                        report.db_tables_match,
                        report.conservation_ok
                    );
                }
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    for m in &report.mismatches {
                        eprintln!("REPLAY MISMATCH: {m}");
                    }
                    ExitCode::FAILURE
                }
            }
            Err(err) => {
                eprintln!("axon replay error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Bench { action } => match action {
            BenchAction::SelfCheck {
                suite,
                input_dir,
                file,
                concurrency,
                timeout_ms,
                json,
            } => {
                let suite_kind: BenchSuite = suite.into();
                match bench_cmd::run_bench_self_check(
                    suite_kind,
                    input_dir.as_deref(),
                    file.as_deref(),
                    concurrency,
                    timeout_ms,
                ) {
                    Ok(report) => {
                        if json {
                            print_json(&report);
                        } else {
                            println!(
                                "bench self-check suite={} ok={} starters_failed={}/{} refs_passed={}/{} infra_errors={} elapsed={}ms",
                                report.suite,
                                report.ok,
                                report.starters_failed_as_expected,
                                report.total_tasks,
                                report.refs_passed,
                                report.total_tasks,
                                report.infra_errors,
                                report.duration_ms
                            );
                            for a in &report.anomalies {
                                eprintln!("ANOMALY [{} {}]: {}", a.id, a.stage, a.reason);
                            }
                        }
                        if report.ok {
                            ExitCode::SUCCESS
                        } else {
                            ExitCode::FAILURE
                        }
                    }
                    Err(err) => {
                        eprintln!("axon bench self-check error: {err}");
                        ExitCode::FAILURE
                    }
                }
            }
        },
        Commands::Route { action } => match action {
            RouteAction::Compare { json } => {
                let dataset = axon_router::builtin_offline_trace();
                let policy = axon_router::builtin_default_policy();
                let baseline = axon_router::RoutingStrategy::SingleModel {
                    model: "strong".into(),
                };
                let candidate = axon_router::RoutingStrategy::LowCostEscalate {
                    tiers: vec!["cheap".into(), "strong".into()],
                };
                match axon_router::compare_strategies(&dataset, &baseline, &candidate, &policy) {
                    Ok(report) => {
                        if json {
                            print_json(&report);
                        } else {
                            println!(
                                "route compare origin={} baseline_delivered={}/{} candidate_delivered={}/{} candidate_cost_cov={}%",
                                report.data_origin,
                                report.baseline.final_delivered_count,
                                report.baseline.evaluated_tasks,
                                report.candidate.final_delivered_count,
                                report.candidate.evaluated_tasks,
                                report.candidate.cost_coverage_pct
                            );
                        }
                        if report.ok {
                            ExitCode::SUCCESS
                        } else {
                            ExitCode::FAILURE
                        }
                    }
                    Err(err) => {
                        eprintln!("axon route compare error: {err}");
                        ExitCode::FAILURE
                    }
                }
            }
            RouteAction::InspectPool {
                config,
                db,
                max_cost_tier,
                json,
            } => {
                let Some(tier) = axon_pool::CostTier::parse(&max_cost_tier) else {
                    eprintln!("invalid --max-cost-tier `{max_cost_tier}`");
                    return ExitCode::FAILURE;
                };
                let cfg_path = config.unwrap_or_else(axon_pool::default_config_path);
                let db_path = db.unwrap_or_else(axon_pool::default_ledger_path);
                let cfg = if cfg_path.is_file() {
                    match axon_pool::load_config(&cfg_path) {
                        Ok(c) => c,
                        Err(e) => {
                            eprintln!("axon route inspect-pool config error: {e}");
                            return ExitCode::FAILURE;
                        }
                    }
                } else {
                    axon_pool::PoolConfig::default()
                };
                let store = match axon_store::SqliteStore::open_read_only(&db_path) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("axon route inspect-pool db error: {e}");
                        return ExitCode::FAILURE;
                    }
                };
                let ledger = axon_pool::PoolLedger::from_store(store);
                let scheduler = match axon_pool::PoolScheduler::new(cfg, ledger) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("axon route inspect-pool scheduler error: {e}");
                        return ExitCode::FAILURE;
                    }
                };
                let now = axon_pool::wall_now_ms();
                let req = axon_pool::DispatchRequest::simple("", tier);
                let decision = scheduler.evaluate_online_openai_routing(&req, now);
                let status = match scheduler.status(now) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("axon route inspect-pool status error: {e}");
                        return ExitCode::FAILURE;
                    }
                };
                if json {
                    let payload = serde_json::json!({
                        "ok": true,
                        "mode": "read_only_online_profile",
                        "db": db_path.display().to_string(),
                        "config": cfg_path.display().to_string(),
                        "decision": decision,
                        "endpoints": status.endpoints,
                        "cliAccounts": status.cli_accounts,
                        "ledger": status.ledger,
                    });
                    print_json(&payload);
                } else {
                    println!(
                        "route inspect-pool ceiling={} escalation={} snap={} ranked={}",
                        decision.effective_ceiling.as_str(),
                        decision.escalation_allowed,
                        &decision.snapshot_sha256[..16],
                        decision.ranked.len()
                    );
                    for r in &decision.ranked {
                        println!(
                            "  - {} tier={} action={} score={} reason={}",
                            r.slot_id,
                            r.cost_tier.as_str(),
                            r.action.as_str(),
                            r.score,
                            r.reason
                        );
                    }
                }
                ExitCode::SUCCESS
            }
            RouteAction::Run(args) => {
                let RouteRunArgs {
                    strategy,
                    task,
                    repo,
                    db,
                    provider_url,
                    budget,
                    reserve_per_attempt,
                    cheap_model,
                    strong_model,
                    timeout_ms,
                    max_concurrency,
                    json,
                } = *args;
                let strat = match strategy {
                    RouteStrategyArg::Single => axon_router::RoutingStrategy::SingleModel {
                        model: strong_model,
                    },
                    RouteStrategyArg::LowCostEscalate => {
                        axon_router::RoutingStrategy::LowCostEscalate {
                            tiers: vec![cheap_model, strong_model],
                        }
                    }
                };
                let opts = route_cmd::RouteRunOptions {
                    strategy: strat,
                    task_path: task,
                    repo_dir: repo,
                    db_path: db,
                    provider_url,
                    budget,
                    reserve_per_attempt,
                    timeout_ms,
                    max_concurrency,
                };
                match route_cmd::run_routed_pipeline(&opts) {
                    Ok(report) => {
                        if json {
                            print_json(&report);
                        } else {
                            println!(
                                "route run ok={} strategy={} delivery={:?} settled={}/{} unknown_held={} attempts={}",
                                report.ok,
                                report.strategy,
                                report.delivery_status,
                                report.settled_budget,
                                report.initial_budget,
                                report.unknown_held,
                                report.attempts.len()
                            );
                        }
                        if report.ok {
                            ExitCode::SUCCESS
                        } else {
                            ExitCode::FAILURE
                        }
                    }
                    Err(err) => {
                        eprintln!("axon route run error: {err}");
                        ExitCode::FAILURE
                    }
                }
            }
        },
        Commands::Pool { action } => match pool_cmd::run(action) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(err) => {
                eprintln!("axon pool error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Daemon { action } => match daemon_cmd::run(action) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(err) => {
                eprintln!("axon daemon error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Wait {
            job_ids,
            all,
            timeout,
            port,
            ..
        } => match daemon_cmd::run_wait(job_ids, all, timeout, port) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Context { action } => context_cmd::run(action),
        Commands::Swarm { action } => match action {
            #[cfg(windows)]
            managed @ (SwarmAction::Run { .. }
            | SwarmAction::Preview { .. }
            | SwarmAction::Status { .. }
            | SwarmAction::Stop { .. }
            | SwarmAction::Scale { .. }) => match governed::command(managed, cli.min_security) {
                Ok(output) => {
                    print_json(&output);
                    if output["phase"] == "failed" {
                        ExitCode::FAILURE
                    } else {
                        ExitCode::SUCCESS
                    }
                }
                Err(e) => {
                    eprintln!("swarm: {e}");
                    ExitCode::FAILURE
                }
            },
            #[cfg(not(windows))]
            SwarmAction::Run { .. }
            | SwarmAction::Preview { .. }
            | SwarmAction::Status { .. }
            | SwarmAction::Stop { .. }
            | SwarmAction::Scale { .. } => {
                eprintln!("managed Swarm requires Windows job and LPAC support");
                ExitCode::FAILURE
            }
            SwarmAction::Demo { db, json } => match axon_swarm::run_concurrent_demo(&db) {
                Ok(report) => {
                    if json {
                        print_json(&report);
                    } else {
                        println!(
                            "swarm demo ok={} run_id={} workers={} rolled_back={} user_wip_intact={} user_untracked_intact={}",
                            report.ok,
                            report.run_id,
                            report.workers.len(),
                            report.rolled_back,
                            report.user_wip_intact,
                            report.user_untracked_intact
                        );
                    }
                    if report.ok {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }
                Err(err) => {
                    eprintln!("axon swarm demo error: {err}");
                    ExitCode::FAILURE
                }
            },
        },
        Commands::Compare {
            seed,
            budget,
            concurrency,
            json,
        } => match soak::run_unified_compare(seed, budget, concurrency) {
            Ok(report) => {
                if json {
                    print_json(&report);
                } else {
                    println!(
                        "compare ok={} seed={} budget={} concurrency={} replay_ok={} conservation_ok={}",
                        report.ok,
                        report.seed,
                        report.budget,
                        report.concurrency,
                        report.state_machine_replay.replay_matches,
                        report.state_machine_replay.conservation_ok
                    );
                }
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                }
            }
            Err(err) => {
                eprintln!("axon compare error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Soak {
            rounds,
            inject_interrupts,
            json,
        } => match soak::run_soak(rounds, inject_interrupts) {
            Ok(report) => {
                if json {
                    print_json(&report);
                } else {
                    println!(
                        "soak ok={} rounds={}/{} clean={} faulted={} recovered={} rolled_back={} leaks={}/{}/{}",
                        report.ok,
                        report.rounds_completed,
                        report.rounds_requested,
                        report.clean_delivered,
                        report.injected_fault_rounds,
                        report.recovered_rounds,
                        report.rolled_back_rounds,
                        report.dangling_worktree_violations,
                        report.stale_lock_violations,
                        report.frozen_balance_violations
                    );
                }
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                }
            }
            Err(err) => {
                eprintln!("axon soak error: {err}");
                ExitCode::FAILURE
            }
        },
    }
}

fn run_or_fail<E: std::fmt::Display>(label: &str, res: Result<(), E>) -> ExitCode {
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("axon {label}: {err}");
            ExitCode::FAILURE
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_inspect_cmd(
    db: Option<PathBuf>,
    run_id: Option<String>,
    format: InspectFormatArg,
    trace_bundle: bool,
    mcp_check: bool,
    mcp_url: Option<String>,
    timeout_ms: u64,
    json: bool,
) -> ExitCode {
    if mcp_check {
        let report = inspect::inspect_multi_host_setup(mcp_url.as_deref(), None, timeout_ms);
        if json || matches!(format, InspectFormatArg::Json) {
            print_json(&report);
        } else {
            print!("{}", inspect::render_multi_host_text(&report));
        }
        return if report.ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    let Some(db) = db else {
        eprintln!("axon inspect error: --db is required unless --mcp-check is passed");
        return ExitCode::FAILURE;
    };
    if trace_bundle {
        let bundle = inspect::build_trace_bundle(&db, run_id.as_deref());
        let Ok(mut val) = serde_json::to_value(&bundle) else {
            eprintln!("axon inspect trace-bundle serialize error");
            return ExitCode::FAILURE;
        };
        inspect::redact_json_value(&mut val);
        print_json(&val);
        return if bundle.ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    let Some(rid) = run_id else {
        eprintln!("axon inspect error: --run-id is required unless --trace-bundle is passed");
        return ExitCode::FAILURE;
    };
    let report = inspect::inspect_run(&db, &rid);
    match if json { InspectFormatArg::Json } else { format } {
        InspectFormatArg::Json => print_json(&report),
        InspectFormatArg::Text => print!("{}", inspect::render_text(&report)),
        InspectFormatArg::Html => print!("{}", inspect::render_html(&report)),
    }
    if report.replay_ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn print_json<T: serde::Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(s) => println!("{s}"),
        Err(e) => eprintln!("failed to serialize json output: {e}"),
    }
}
