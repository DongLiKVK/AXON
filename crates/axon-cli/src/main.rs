//! AXON CLI binary (`axon`).
//!
//! When `--json` is passed, stdout contains strictly one JSON value and diagnostics go to stderr.

#[cfg(windows)]
mod governed;
use std::path::PathBuf;
use std::process::ExitCode;

use axon_bench::BenchSuite;
use axon_cli::{bench_cmd, demo, inspect, pipeline, replay, route_cmd, soak};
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
    /// Inspect host signals and policy without launching a sandbox or changing settings.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Read-only diagnostics, redacted timeline replay, and HTML/text/JSON export.
    Inspect {
        #[arg(long)]
        db: PathBuf,
        #[arg(long = "run-id")]
        run_id: String,
        #[arg(long, value_enum, default_value_t = InspectFormatArg::Json)]
        format: InspectFormatArg,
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
    /// Tree-sitter context pruning and dynamic fallback evaluation commands.
    Context {
        #[command(subcommand)]
        action: ContextAction,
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
    /// Execute a task through a loopback HTTP mock provider using a routing strategy.
    Run(Box<RouteRunArgs>),
}

#[derive(Debug, Subcommand)]
enum ContextAction {
    /// Run real `node --test` evaluation of full vs target-only vs pruned vs fallback context.
    Eval {
        #[arg(long)]
        json: bool,
    },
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
            Doctor { .. }
            | Inspect { .. }
            | Replay { .. }
            | Route {
                action: RouteAction::Compare { .. },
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
            Recover { .. } => Operation::TrustedTool,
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
            }
            ExitCode::SUCCESS
        }
        Commands::Inspect { db, run_id, format } => {
            let report = inspect::inspect_run(&db, &run_id);
            match format {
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
            let eff_now = now_ms.or(reclaim_now_ms).unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0)
            });
            let mut reclaim_report = None;
            let mut cleaned_worktrees = Vec::new();
            let mut worktree_diagnostics = Vec::new();
            if let Some(rm_ms) = reclaim_now_ms {
                match axon_store::SqliteStore::open(&db).and_then(|mut s| {
                    let r = s.reclaim_expired_leases(&run_id, rm_ms)?;
                    let payloads = s.list_queue_payloads(&run_id).unwrap_or_default();
                    let (cleaned, diags) =
                        cleanup_recorded_worktrees(&mut s, &run_id, &payloads, rm_ms);
                    let _ = s.checkpoint_wal();
                    Ok((r, cleaned, diags))
                }) {
                    Ok((r, cleaned, diags)) => {
                        cleaned_worktrees = cleaned;
                        worktree_diagnostics = diags;
                        reclaim_report = Some(r);
                    }
                    Err(err) => {
                        eprintln!("axon recover reclaim error: {err}");
                        return ExitCode::FAILURE;
                    }
                }
            }
            if let Some(res_id) = reconcile {
                let Some(actual_amount) = actual else {
                    eprintln!("axon recover error: --reconcile requires --actual <amount>");
                    return ExitCode::FAILURE;
                };
                if let Err(err) = axon_store::SqliteStore::open(&db).and_then(|mut s| {
                    s.reconcile_unknown_and_close_queue(
                        &run_id,
                        &res_id,
                        actual_amount,
                        note,
                        eff_now,
                    )?;
                    let _ = s.checkpoint_wal();
                    Ok(())
                }) {
                    eprintln!("axon recover reconcile error: {err}");
                    return ExitCode::FAILURE;
                }
            }
            let mut post_merge_action: Option<serde_json::Value> = None;
            let mut action_failed = false;
            if let Some(ref task_id) = reverify_merge {
                match handle_reverify_merge(&db, &run_id, task_id, repo.as_deref(), eff_now) {
                    Ok(val) => {
                        if val.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
                            action_failed = true;
                        }
                        post_merge_action = Some(val);
                    }
                    Err(err) => {
                        action_failed = true;
                        post_merge_action = Some(serde_json::json!({
                            "action": "reverify_merge",
                            "taskId": task_id,
                            "ok": false,
                            "error": err,
                        }));
                    }
                }
            }
            if let Some(ref task_id) = rollback_merge {
                match handle_rollback_merge(&db, &run_id, task_id, repo.as_deref(), eff_now) {
                    Ok(val) => {
                        if val.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
                            action_failed = true;
                        }
                        post_merge_action = Some(val);
                    }
                    Err(err) => {
                        action_failed = true;
                        post_merge_action = Some(serde_json::json!({
                            "action": "rollback_merge",
                            "taskId": task_id,
                            "ok": false,
                            "error": err,
                        }));
                    }
                }
            }
            match axon_store::SqliteStore::open_read_only(&db)
                .and_then(|s| s.diagnose_recovery(&db, &run_id, eff_now))
            {
                Ok(diag) => {
                    let overall_ok = diag.ok && !action_failed;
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
                    eprintln!("axon recover error: {err}");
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
        Commands::Context { action } => match action {
            ContextAction::Eval { json } => match axon_context::run_context_eval() {
                Ok(report) => {
                    if json {
                        print_json(&report);
                    } else {
                        println!(
                            "context eval ok={} cache_hits={} cache_invalidations={}",
                            report.ok, report.cache_hits, report.cache_invalidations
                        );
                    }
                    if report.ok {
                        ExitCode::SUCCESS
                    } else {
                        ExitCode::FAILURE
                    }
                }
                Err(err) => {
                    eprintln!("axon context eval error: {err}");
                    ExitCode::FAILURE
                }
            },
        },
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

fn load_kernel_state_for_run(
    store: &axon_store::SqliteStore,
    run_id: &str,
) -> Result<axon_core::KernelState, String> {
    let cp = store
        .load_latest_checkpoint(run_id)
        .map_err(|e| format!("failed to load checkpoint: {e}"))?;
    let after = cp.as_ref().map_or(0, |c| c.last_seq);
    let evs = store
        .load_events(run_id, after)
        .map_err(|e| format!("failed to load events: {e}"))?;
    axon_core::replay_events(cp.as_ref(), &evs).map_err(|e| format!("failed to replay events: {e}"))
}

struct PendingMergeContext {
    repo_dir: PathBuf,
    baseline_ws: axon_cli::git_ops::WorkspaceIdentity,
    merged_commit: String,
    attempt_id: String,
    // A malformed test plan blocks re-verification, but not protected rollback.
    verification: Result<RecordedVerification, String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecordedVerification {
    test_files: Vec<String>,
    verifier: axon_cli::verifier::Verifier,
    timeout_ms: u64,
}

impl RecordedVerification {
    fn parse(applied: Option<&serde_json::Value>) -> Result<Self, String> {
        let record = applied
            .filter(|v| v.is_object())
            .ok_or("missing appliedMerge")?;
        let plan = <Self as serde::Deserialize>::deserialize(record).map_err(|e| e.to_string())?;
        if plan.test_files.is_empty() || plan.timeout_ms < 50 {
            return Err("empty testFiles or invalid timeoutMs".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for path in &plan.test_files {
            axon_bench::validate_relative_path(path).map_err(|e| e.to_string())?;
            if !seen.insert(path.replace('\\', "/").to_ascii_lowercase()) {
                return Err("duplicate test file".into());
            }
        }
        plan.verifier
            .validate(&plan.test_files, Some(&[]))
            .map_err(|e| e.to_string())?;
        Ok(plan)
    }
}

fn resolve_pending_merge_context(
    store: &axon_store::SqliteStore,
    run_id: &str,
    task_id: &str,
    task: &axon_core::TaskRecord,
    repo_override: Option<&std::path::Path>,
) -> Result<PendingMergeContext, String> {
    use axon_cli::git_ops::{
        HeadIdentity, WorkspaceIdentity, capture_workspace_identity, load_merge_receipt,
    };

    let payloads = store
        .list_queue_payloads(run_id)
        .map_err(|e| format!("failed to read queue payloads: {e}"))?;
    let val = payloads
        .into_iter()
        .find(|(tid, _, _)| tid == task_id)
        .and_then(|(_, _, raw)| raw)
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok());
    let applied = val.as_ref().and_then(|v| v.get("appliedMerge"));

    let repo_dir = repo_override
        .map(std::path::Path::to_path_buf)
        .or_else(|| {
            applied
                .and_then(|a| a.get("repoDir"))
                .and_then(serde_json::Value::as_str)
                .map(PathBuf::from)
        })
        .or_else(|| {
            val.as_ref()
                .and_then(|v| v.get("repoDir"))
                .and_then(serde_json::Value::as_str)
                .map(PathBuf::from)
        })
        .ok_or_else(|| {
            format!("repository path unavailable for task `{task_id}`; pass --repo <path>")
        })?;
    let merged_commit = task
        .merged_commit
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("mergedCommit"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded merged_commit"))?;
    let baseline_commit = task
        .baseline_commit
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("baselineCommit"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded baseline_commit"))?;
    let attempt_id = task
        .active_attempt_id
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("attemptId"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded attempt_id"))?;

    let verification = RecordedVerification::parse(applied)
        .map_err(|e| format!("invalid verification record for task `{task_id}`: {e}"));

    let baseline_ws = if let Some(a) = applied
        && let (Some(common), Some(root), Some(gdir), Some(head_val)) = (
            a.get("repoCommonDir").and_then(serde_json::Value::as_str),
            a.get("worktreeRoot").and_then(serde_json::Value::as_str),
            a.get("gitDir").and_then(serde_json::Value::as_str),
            a.get("targetHead"),
        )
        && let Ok(head) = serde_json::from_value::<HeadIdentity>(head_val.clone())
    {
        WorkspaceIdentity {
            repo_common_dir: PathBuf::from(common),
            worktree_root: PathBuf::from(root),
            git_dir: PathBuf::from(gdir),
            head,
        }
    } else {
        let cur = capture_workspace_identity(&repo_dir)
            .map_err(|e| format!("failed to inspect repository identity: {e}"))?;
        if let Some(receipt) = load_merge_receipt(&cur.git_dir, &merged_commit)? {
            WorkspaceIdentity {
                repo_common_dir: receipt.repo_common_dir,
                worktree_root: receipt.worktree_root,
                git_dir: receipt.git_dir,
                head: receipt.target_head.with_commit(receipt.baseline_commit),
            }
        } else {
            cur.with_commit(baseline_commit.clone())
        }
    };

    if let Some(receipt) = load_merge_receipt(&baseline_ws.git_dir, &merged_commit)?
        && (receipt.merged_commit != merged_commit
            || receipt.baseline_commit != baseline_commit
            || !receipt.target_head.matches_target_ref(&baseline_ws.head))
    {
        return Err(format!(
            "merge receipt mismatch for commit `{merged_commit}` on task `{task_id}`"
        ));
    }

    Ok(PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        verification,
    })
}

fn handle_reverify_merge(
    db: &std::path::Path,
    run_id: &str,
    task_id: &str,
    repo_override: Option<&std::path::Path>,
    now_ms: u64,
) -> Result<serde_json::Value, String> {
    use axon_bench::BenchConfig;
    use axon_cli::git_ops::{
        GitOpError, capture_workspace_identity, merge_receipt_path, rollback_merge_with_identity,
    };
    use axon_core::{Command, DeliveryStatus, MergeStatus, VerificationStatus};
    use axon_store::{QueueStatus, SqliteStore};

    let mut store = SqliteStore::open(db).map_err(|e| format!("open db failed: {e}"))?;
    let state = load_kernel_state_for_run(&store, run_id)?;
    let task = state
        .tasks
        .get(task_id)
        .ok_or_else(|| format!("task `{task_id}` not found in run `{run_id}`"))?;

    if task.four_state.delivery_status == DeliveryStatus::Delivered {
        return Ok(serde_json::json!({
            "action": "reverify_merge",
            "taskId": task_id,
            "ok": true,
            "status": "already_delivered",
        }));
    }
    if task.four_state.merge_status != MergeStatus::Applied {
        return Err(format!(
            "task `{task_id}` merge_status is {:?}, expected Applied",
            task.four_state.merge_status
        ));
    }
    if task.post_merge_verified == Some(false) {
        return Err(format!(
            "task `{task_id}` already failed post-merge verification; run `axon recover --db \"{}\" --run-id \"{run_id}\" --rollback-merge \"{task_id}\" --json` instead",
            db.display()
        ));
    }
    if task.unknown_pending_reservations > 0 {
        return Err(format!(
            "task `{task_id}` still has {} unknown reservation(s); reconcile budget before finalizing delivery",
            task.unknown_pending_reservations
        ));
    }

    let PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        verification,
    } = resolve_pending_merge_context(&store, run_id, task_id, task, repo_override)?;
    let RecordedVerification {
        test_files,
        verifier,
        timeout_ms,
    } = verification?;
    let current_ws = capture_workspace_identity(&repo_dir)
        .map_err(|e| format!("failed to inspect repository before re-verification: {e}"))?;
    let expected_ws = baseline_ws.with_commit(merged_commit.clone());
    if current_ws != expected_ws {
        return Err(format!(
            "workspace or branch identity changed before re-verification: expected=({}), observed=({})",
            expected_ws.describe(),
            current_ws.describe()
        ));
    }

    let bench_cfg = BenchConfig {
        timeout_ms,
        concurrency: 1,
        ..BenchConfig::default()
    };
    let pm = verifier
        .run(&repo_dir, &test_files, &bench_cfg)
        .map_err(|e| format!("post-merge re-verification failed to run: {e}"))?;
    let pm_passed = pm.infra_error.is_none()
        && pm.passed
        && pm.exit_code == Some(0)
        && pm.tests_run > 0
        && pm.tests_failed == 0;

    if task.post_merge_verified.is_none() {
        store
            .execute_command(
                run_id,
                Some(&format!("recover-pm-{run_id}-{task_id}-{attempt_id}")),
                now_ms,
                Command::RecordPostMergeVerification {
                    task_id: task_id.to_string(),
                    attempt_id: attempt_id.clone(),
                    status: if pm_passed {
                        VerificationStatus::Passed
                    } else {
                        VerificationStatus::Failed
                    },
                    exit_code: pm.exit_code,
                    tests_run: pm.tests_run,
                    tests_failed: pm.tests_failed,
                    summary: verifier.summary("recovered post-merge", pm_passed, &pm),
                },
            )
            .map_err(|e| format!("record post-merge verification failed: {e}"))?;
    }

    if pm_passed {
        store
            .execute_command(
                run_id,
                Some(&format!("recover-del-{run_id}-{task_id}-{attempt_id}")),
                now_ms.saturating_add(1),
                Command::RecordDelivery {
                    task_id: task_id.to_string(),
                    attempt_id: attempt_id.clone(),
                },
            )
            .map_err(|e| format!("record delivery failed: {e}"))?;
        let _ = std::fs::remove_file(merge_receipt_path(&baseline_ws.git_dir, &merged_commit));
        let _ = store.set_queue_status(
            run_id,
            task_id,
            QueueStatus::Completed,
            None,
            now_ms.saturating_add(2),
        );
        let _ = store.checkpoint_wal();
        return Ok(serde_json::json!({
            "action": "reverify_merge",
            "taskId": task_id,
            "ok": true,
            "status": "delivered",
            "mergedCommit": merged_commit,
        }));
    }

    let artifacts_dir = db
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let rb_dir = artifacts_dir.join(format!("recover-rollback-{attempt_id}"));
    match rollback_merge_with_identity(&repo_dir, &baseline_ws, &merged_commit, Some(&rb_dir)) {
        Ok(rb) => {
            store
                .execute_command(
                    run_id,
                    Some(&format!("recover-rb-{run_id}-{task_id}-{attempt_id}")),
                    now_ms.saturating_add(1),
                    Command::RecordMerge {
                        task_id: task_id.to_string(),
                        attempt_id,
                        status: MergeStatus::RolledBack,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: rb.patch_path.clone(),
                        diagnostic: Some(
                            "recovered post-merge verification failed; rolled back cleanly".into(),
                        ),
                    },
                )
                .map_err(|e| format!("record rollback failed: {e}"))?;
            let _ = store.set_queue_status(
                run_id,
                task_id,
                QueueStatus::Failed,
                Some("recovered post-merge verification failed; rolled back cleanly"),
                now_ms.saturating_add(2),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "reverify_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rolled_back",
                "patchPath": rb.patch_path,
                "diagnosticPath": rb.diagnostic_path,
            }))
        }
        Err(rb_err) => {
            let (refusal_patch, refusal_diag) = match &rb_err {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            let msg =
                format!("recovered post-merge verification failed and rollback refused: {rb_err}");
            let _ = store.merge_queue_payload_json(
                run_id,
                task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": merged_commit,
                        "baselineCommit": baseline_ws.head.commit(),
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                now_ms.saturating_add(1),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "reverify_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rollback_refused",
                "error": msg,
                "patchPath": refusal_patch,
                "diagnosticPath": refusal_diag,
            }))
        }
    }
}

fn handle_rollback_merge(
    db: &std::path::Path,
    run_id: &str,
    task_id: &str,
    repo_override: Option<&std::path::Path>,
    now_ms: u64,
) -> Result<serde_json::Value, String> {
    use axon_cli::git_ops::{GitOpError, rollback_merge_with_identity};
    use axon_core::{Command, DeliveryStatus, MergeStatus};
    use axon_store::{QueueStatus, SqliteStore};

    let mut store = SqliteStore::open(db).map_err(|e| format!("open db failed: {e}"))?;
    let state = load_kernel_state_for_run(&store, run_id)?;
    let task = state
        .tasks
        .get(task_id)
        .ok_or_else(|| format!("task `{task_id}` not found in run `{run_id}`"))?;

    if task.four_state.merge_status == MergeStatus::RolledBack {
        return Ok(serde_json::json!({
            "action": "rollback_merge",
            "taskId": task_id,
            "ok": true,
            "status": "already_rolled_back",
        }));
    }
    if task.four_state.merge_status != MergeStatus::Applied
        || task.four_state.delivery_status == DeliveryStatus::Delivered
    {
        return Err(format!(
            "task `{task_id}` is not in an applied undelivered merge state (merge={:?}, delivery={:?})",
            task.four_state.merge_status, task.four_state.delivery_status
        ));
    }

    let PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        ..
    } = resolve_pending_merge_context(&store, run_id, task_id, task, repo_override)?;
    let artifacts_dir = db
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let rb_dir = artifacts_dir.join(format!("recover-rollback-{attempt_id}"));
    match rollback_merge_with_identity(&repo_dir, &baseline_ws, &merged_commit, Some(&rb_dir)) {
        Ok(rb) => {
            store
                .execute_command(
                    run_id,
                    Some(&format!("recover-rb-{run_id}-{task_id}-{attempt_id}")),
                    now_ms,
                    Command::RecordMerge {
                        task_id: task_id.to_string(),
                        attempt_id,
                        status: MergeStatus::RolledBack,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: rb.patch_path.clone(),
                        diagnostic: Some("protected recovery rollback completed cleanly".into()),
                    },
                )
                .map_err(|e| format!("record rollback failed: {e}"))?;
            let next_q = if task.unknown_pending_reservations == 0 {
                QueueStatus::Failed
            } else {
                QueueStatus::ReconciliationPending
            };
            let _ = store.set_queue_status(
                run_id,
                task_id,
                next_q,
                Some("protected recovery rollback completed cleanly"),
                now_ms.saturating_add(1),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "rollback_merge",
                "taskId": task_id,
                "ok": true,
                "status": "rolled_back",
                "baselineCommit": rb.baseline_commit,
                "rolledBackCommit": rb.rolled_back_commit,
                "patchPath": rb.patch_path,
                "diagnosticPath": rb.diagnostic_path,
            }))
        }
        Err(rb_err) => {
            let (refusal_patch, refusal_diag) = match &rb_err {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            let msg = format!("protected recovery rollback refused: {rb_err}");
            let _ = store.merge_queue_payload_json(
                run_id,
                task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": merged_commit,
                        "baselineCommit": baseline_ws.head.commit(),
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                now_ms,
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "rollback_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rollback_refused",
                "error": msg,
                "patchPath": refusal_patch,
                "diagnosticPath": refusal_diag,
            }))
        }
    }
}

fn cleanup_recorded_worktrees(
    store: &mut axon_store::SqliteStore,
    run_id: &str,
    payloads: &[(String, String, Option<String>)],
    now_ms: u64,
) -> (Vec<String>, Vec<axon_cli::git_ops::WorktreeCleanupRecord>) {
    use axon_cli::git_ops::{
        WorktreeCleanupRecord, WorktreeCleanupStatus, WorktreeInstanceRecord,
        safe_remove_owned_worktree,
    };

    let mut cleaned = Vec::new();
    let mut diagnostics = Vec::new();
    for (task_id, status, raw_opt) in payloads {
        if !matches!(
            status.as_str(),
            "reconciliation_pending" | "queued" | "failed"
        ) {
            continue;
        }
        let Some(raw) = raw_opt else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        let repo_str = val.get("repoDir").and_then(serde_json::Value::as_str);
        let wt_str = val.get("worktreePath").and_then(serde_json::Value::as_str);

        if let Some(prev_val) = val.get("worktreeCleanup")
            && let Ok(prev) = serde_json::from_value::<WorktreeCleanupRecord>(prev_val.clone())
            && matches!(
                prev.status,
                WorktreeCleanupStatus::Cleaned
                    | WorktreeCleanupStatus::AlreadyCleaned
                    | WorktreeCleanupStatus::AlreadyAbsent
            )
        {
            let target = wt_str.unwrap_or(&prev.path);
            if std::path::Path::new(target).exists() {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: prev.instance_id,
                    path: target.to_string(),
                    branch_ref: prev.branch_ref,
                    cleaned_at_ms: now_ms,
                    reason: "worktree instance was previously cleaned; current directory at path is not owned by this task".into(),
                    dirty_paths: Vec::new(),
                });
            } else {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::AlreadyCleaned,
                    instance_id: prev.instance_id,
                    path: target.to_string(),
                    branch_ref: prev.branch_ref,
                    cleaned_at_ms: prev.cleaned_at_ms,
                    reason: "worktree instance was already cleaned".into(),
                    dirty_paths: Vec::new(),
                });
            }
            continue;
        }

        let Some(repo_str) = repo_str else {
            continue;
        };
        let repo_dir = std::path::Path::new(repo_str);
        if !repo_dir.is_dir() {
            if let Some(wt) = wt_str {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: String::new(),
                    cleaned_at_ms: now_ms,
                    reason: format!("repository directory `{repo_str}` is unavailable"),
                    dirty_paths: Vec::new(),
                });
            }
            continue;
        }

        let Some(instance_val) = val.get("worktreeInstance") else {
            if let Some(wt) = wt_str {
                let rec = WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: val
                        .get("branch")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    cleaned_at_ms: now_ms,
                    reason:
                        "missing worktreeInstance ownership metadata; refusing unverified removal"
                            .into(),
                    dirty_paths: Vec::new(),
                };
                let _ = store.merge_queue_payload_json(
                    run_id,
                    task_id,
                    &serde_json::json!({ "worktreeCleanup": rec }),
                    now_ms,
                );
                diagnostics.push(rec);
            }
            continue;
        };

        let Ok(record) = serde_json::from_value::<WorktreeInstanceRecord>(instance_val.clone())
        else {
            if let Some(wt) = wt_str {
                let rec = WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: String::new(),
                    cleaned_at_ms: now_ms,
                    reason: "corrupt worktreeInstance ownership metadata; refusing removal".into(),
                    dirty_paths: Vec::new(),
                };
                let _ = store.merge_queue_payload_json(
                    run_id,
                    task_id,
                    &serde_json::json!({ "worktreeCleanup": rec }),
                    now_ms,
                );
                diagnostics.push(rec);
            }
            continue;
        };

        let rec = safe_remove_owned_worktree(repo_dir, &record, false, now_ms);
        if rec.status == WorktreeCleanupStatus::Cleaned {
            cleaned.push(rec.path.clone());
        }
        let _ = store.merge_queue_payload_json(
            run_id,
            task_id,
            &serde_json::json!({ "worktreeCleanup": rec }),
            now_ms,
        );
        diagnostics.push(rec);
    }
    (cleaned, diagnostics)
}

fn print_json<T: serde::Serialize>(value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(s) => println!("{s}"),
        Err(e) => eprintln!("failed to serialize json output: {e}"),
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::RecordedVerification;
    use axon_cli::verifier::Verifier;
    use serde_json::json;

    #[test]
    fn reverify_requires_the_complete_recorded_plan() {
        let record = json!({
            "testFiles":["tests/floor.rs"], "verifier":"cargoStrict", "timeoutMs":120000
        });
        assert!(RecordedVerification::parse(None).is_err());
        for field in ["testFiles", "verifier", "timeoutMs"] {
            let mut missing = record.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                RecordedVerification::parse(Some(&missing)).is_err(),
                "{field}"
            );
        }
        for (key, value) in [
            ("testFiles", json!([])),
            ("testFiles", json!(["tests/floor.rs", null])),
            ("testFiles", json!(["tests/floor.rs", "tests/Floor.rs"])),
            ("testFiles", json!(["../tests/floor.rs"])),
            ("testFiles", json!(["src/lib.rs"])),
            ("verifier", json!("unsupported")),
            ("timeoutMs", json!(0)),
        ] {
            let mut invalid = record.clone();
            invalid[key] = value;
            assert!(
                RecordedVerification::parse(Some(&invalid)).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn reverify_keeps_the_explicit_backend_and_all_targets() {
        for verifier in [Verifier::CargoStrict, Verifier::Cargo, Verifier::Node] {
            let tests = if verifier == Verifier::Node {
                ["test/a.mjs", "test/b.mjs"]
            } else {
                ["tests/a.rs", "tests/b.rs"]
            };
            let record = json!({"verifier":verifier, "testFiles":tests, "timeoutMs":5000});
            let plan = RecordedVerification::parse(Some(&record)).unwrap();
            assert_eq!(plan.verifier, verifier);
            assert_eq!(plan.test_files, tests);
            assert_eq!(plan.timeout_ms, 5000);
        }
    }
}
