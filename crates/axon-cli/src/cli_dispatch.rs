//! Grouped CLI command dispatchers for the `axon` binary.

use std::path::PathBuf;
use std::process::ExitCode;

use axon_bench::BenchSuite;
use axon_cli::{bench_cmd, build_info, demo, hook_cmd, inspect, pipeline, replay, route_cmd, soak};
use axon_security::Level;

#[cfg(windows)]
use crate::governed;
use crate::{
    BenchAction, Commands, InspectFormatArg, RouteAction, RouteRunArgs, RouteStrategyArg,
    SwarmAction, compute_cmd, context_cmd, daemon_cmd, emergency_stop_cmd, pool_cmd, print_json,
    recovery, sandbox_cmd,
};

pub(crate) fn dispatch(command: Commands, min_security: Level) -> ExitCode {
    match command {
        Commands::Setup(o) => run_or_fail("setup", o.run()),
        Commands::Hook(o) => {
            hook_cmd::run_cli(o);
            ExitCode::SUCCESS
        }
        Commands::Topology(o) => run_or_fail("topology", o.run()),
        Commands::Mcp(o) => run_or_fail("mcp", o.run()),
        Commands::SandboxProbe { json } => sandbox_cmd::run_sandbox_probe(json),
        Commands::SandboxExec(opts) => sandbox_cmd::run_sandbox_exec(opts),
        Commands::Doctor { json } => dispatch_doctor(json),
        Commands::Version { json } => dispatch_version(json),
        Commands::Inspect {
            db,
            run_id,
            format,
            trace_bundle,
            mcp_check,
            mcp_url,
            timeout_ms,
            json,
        } => dispatch_inspect(
            db,
            run_id,
            format,
            trace_bundle,
            mcp_check,
            mcp_url,
            timeout_ms,
            json,
        ),
        Commands::Demo { db, json } => dispatch_demo(db, json),
        Commands::Run {
            task,
            repo,
            db,
            provider_script,
            provider_url,
            idempotency_prefix,
            timeout_ms,
            json,
        } => dispatch_run(
            task,
            repo,
            db,
            provider_script,
            provider_url,
            idempotency_prefix,
            timeout_ms,
            json,
        ),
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
        } => dispatch_recover(
            recovery::RecoveryRequest {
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
            },
            json,
        ),
        Commands::EmergencyStop(args) => emergency_stop_cmd::run(args),
        Commands::Replay { db, run_id, json } => dispatch_replay(db, run_id, json),
        Commands::Bench { action } => dispatch_bench(action),
        Commands::Route { action } => dispatch_route(action),
        Commands::Compute { action } => compute_cmd::dispatch(action),
        Commands::Pool { action } => dispatch_bool_result("axon pool error", pool_cmd::run(action)),
        Commands::Daemon { action } => {
            dispatch_bool_result("axon daemon error", daemon_cmd::run(action))
        }
        Commands::Wait {
            job_ids,
            all,
            timeout,
            port,
            ..
        } => dispatch_bool_result("error", daemon_cmd::run_wait(job_ids, all, timeout, port)),
        Commands::Context { action } => context_cmd::run(action),
        Commands::Swarm { action } => dispatch_swarm(action, min_security),
        Commands::Compare {
            seed,
            budget,
            concurrency,
            json,
        } => dispatch_compare(seed, budget, concurrency, json),
        Commands::Soak {
            rounds,
            inject_interrupts,
            json,
        } => dispatch_soak(rounds, inject_interrupts, json),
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

fn dispatch_bool_result<E: std::fmt::Display>(prefix: &str, res: Result<bool, E>) -> ExitCode {
    match res {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(err) => {
            eprintln!("{prefix}: {err}");
            ExitCode::FAILURE
        }
    }
}

fn dispatch_doctor(json: bool) -> ExitCode {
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

fn dispatch_version(json: bool) -> ExitCode {
    match build_info::runtime_build_info() {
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
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_inspect(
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

fn dispatch_demo(db: PathBuf, json: bool) -> ExitCode {
    match demo::run_demo(&db) {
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
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_run(
    task: PathBuf,
    repo: PathBuf,
    db: PathBuf,
    provider_script: Option<PathBuf>,
    provider_url: Option<String>,
    idempotency_prefix: Option<String>,
    timeout_ms: u64,
    json: bool,
) -> ExitCode {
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

fn dispatch_recover(request: recovery::RecoveryRequest, json: bool) -> ExitCode {
    match recovery::recover(request) {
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

fn dispatch_replay(db: PathBuf, run_id: String, json: bool) -> ExitCode {
    match replay::run_replay(&db, &run_id) {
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
    }
}

fn dispatch_bench(action: BenchAction) -> ExitCode {
    match action {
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
    }
}

fn dispatch_route(action: RouteAction) -> ExitCode {
    match action {
        RouteAction::Compare { json } => dispatch_route_compare(json),
        RouteAction::InspectPool {
            config,
            db,
            max_cost_tier,
            json,
        } => dispatch_route_inspect_pool(config, db, max_cost_tier, json),
        RouteAction::Run(args) => dispatch_route_run(*args),
    }
}

fn dispatch_route_compare(json: bool) -> ExitCode {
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

fn dispatch_route_inspect_pool(
    config: Option<PathBuf>,
    db: Option<PathBuf>,
    max_cost_tier: String,
    json: bool,
) -> ExitCode {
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

fn dispatch_route_run(args: RouteRunArgs) -> ExitCode {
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
    } = args;
    let strat = match strategy {
        RouteStrategyArg::Single => axon_router::RoutingStrategy::SingleModel {
            model: strong_model,
        },
        RouteStrategyArg::LowCostEscalate => axon_router::RoutingStrategy::LowCostEscalate {
            tiers: vec![cheap_model, strong_model],
        },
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

#[cfg_attr(not(windows), allow(unused_variables))]
fn dispatch_swarm(action: SwarmAction, min_security: Level) -> ExitCode {
    match action {
        #[cfg(windows)]
        managed @ (SwarmAction::Run { .. }
        | SwarmAction::Preview { .. }
        | SwarmAction::Status { .. }
        | SwarmAction::Stop { .. }
        | SwarmAction::Scale { .. }) => match governed::command(managed, min_security) {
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
    }
}

fn dispatch_compare(seed: u64, budget: u64, concurrency: usize, json: bool) -> ExitCode {
    match soak::run_unified_compare(seed, budget, concurrency) {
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
    }
}

fn dispatch_soak(rounds: usize, inject_interrupts: bool, json: bool) -> ExitCode {
    match soak::run_soak(rounds, inject_interrupts) {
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
    }
}
