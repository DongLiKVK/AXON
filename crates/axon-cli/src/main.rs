//! AXON CLI binary (`axon`).
//!
//! When `--json` is passed, stdout contains strictly one JSON value and diagnostics go to stderr.

use std::path::PathBuf;
use std::process::ExitCode;

use axon_bench::BenchSuite;
use axon_cli::{bench_cmd, demo, inspect, pipeline, replay, route_cmd, soak};
use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "axon",
    version,
    about = "AXON deterministic Rust runtime (v0.2.0-rc.1 offline)"
)]
struct Cli {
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

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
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
            match axon_store::SqliteStore::open_read_only(&db)
                .and_then(|s| s.diagnose_recovery(&db, &run_id, eff_now))
            {
                Ok(diag) => {
                    if json {
                        let out = serde_json::json!({
                            "ok": diag.ok,
                            "reclaim": reclaim_report,
                            "cleanedWorktrees": cleaned_worktrees,
                            "worktreeDiagnostics": worktree_diagnostics,
                            "diagnosis": diag,
                        });
                        print_json(&out);
                    } else {
                        println!(
                            "recover ok={} run_id={} queued={} active_leases={} expired_leases={} reconciliation_pending={} unknown_reservations={} orphaned_reservations={} cleaned_worktrees={}",
                            diag.ok,
                            diag.run_id,
                            diag.queued_tasks.len(),
                            diag.active_leases.len(),
                            diag.expired_leases.len(),
                            diag.reconciliation_pending_tasks.len(),
                            diag.unknown_reservations.len(),
                            diag.orphaned_active_reservations.len(),
                            cleaned_worktrees.len()
                        );
                        for cmd in &diag.recommended_commands {
                            eprintln!("RECOMMEND: {cmd}");
                        }
                    }
                    if diag.ok {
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
