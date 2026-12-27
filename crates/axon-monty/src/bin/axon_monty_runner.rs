//! Self-spawning experimental Monty subprocess runner.
//!
//! Invoked internally by `monty-pool` with `subprocess` (or `__worker`), or directly
//! with `probe --json` to verify stateful execution, memory limits, crash/timeout
//! kill, worker reclamation, PID rebuild, and clean shutdown.

use std::collections::BTreeSet;
use std::env;
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_monty::{MontyExperimentReport, MontyLimits, MontyPoolExperimentReport};
use monty_pool::{Pool, PoolConfig, ReplConfig, TurnEvent, on_print_sync};
use monty_types::ResourceLimits;

#[global_allocator]
static ALLOC: monty_alloc::LimitedAllocator = monty_alloc::LimitedAllocator;

fn main() -> ExitCode {
    if let Err(e) = axon_security::Operation::DynamicInterpreter.check(axon_security::Level::L0) {
        eprintln!("{e}");
        return ExitCode::FAILURE;
    }
    let args: Vec<String> = env::args().collect();
    if let Some(first) = args.get(1)
        && matches!(first.as_str(), "subprocess" | "__worker")
    {
        return axon_monty::subprocess::run(args.iter().any(|s| s == "--prewarm-type-checker"));
    }

    let as_json = args.iter().any(|s| s == "--json");
    let mode = args.get(1).map(String::as_str).unwrap_or("probe");
    if mode != "probe" && mode != "pool-probe" {
        eprintln!("usage: axon-monty-runner <probe|pool-probe [--workers N] [--tasks M]> [--json]");
        return ExitCode::FAILURE;
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("failed to build tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    if mode == "pool-probe" {
        let workers = parse_flag_usize(&args, "--workers").unwrap_or(2).max(1);
        let tasks = parse_flag_usize(&args, "--tasks").unwrap_or(6).max(1);
        return match rt.block_on(run_pool_probe(workers, tasks)) {
            Ok(report) => {
                if as_json {
                    match serde_json::to_string_pretty(&report) {
                        Ok(s) => println!("{s}"),
                        Err(e) => {
                            eprintln!("json serialize error: {e}");
                            return ExitCode::FAILURE;
                        }
                    }
                } else {
                    println!(
                        "monty pool-probe ok={} workers={} tasks={} mem_limit={} rebuilt={} distinct_pid={} cleaned={}",
                        report.ok,
                        report.workers,
                        report.tasks_completed,
                        report.memory_limit_rejected,
                        report.timeout_crash_rebuilt,
                        report.rebuilt_pids_distinct,
                        report.residual_workers_cleaned
                    );
                }
                if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                }
            }
            Err(err) => {
                eprintln!("monty pool-probe error: {err}");
                ExitCode::FAILURE
            }
        };
    }

    match rt.block_on(run_probe()) {
        Ok(report) => {
            if as_json {
                match serde_json::to_string_pretty(&report) {
                    Ok(s) => println!("{s}"),
                    Err(e) => {
                        eprintln!("json serialize error: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                println!(
                    "monty probe ok={} normal={} mem_limit={} crash={} pid={}->{} rebuilt={} cleaned={}",
                    report.ok,
                    report.normal_turn_passed,
                    report.memory_limit_rejected,
                    report.crash_detected,
                    report.pid_before_crash,
                    report.pid_after_rebuild,
                    report.rebuilt_task_passed,
                    report.residual_workers_cleaned
                );
            }
            if report.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(err) => {
            eprintln!("monty probe error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run_probe() -> Result<MontyExperimentReport, String> {
    let limits = MontyLimits::default();
    let exe = env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let mut cfg = PoolConfig::subprocess(exe);
    cfg.min_processes = limits.max_processes;
    cfg.max_processes = limits.max_processes;
    cfg.request_timeout = Some(Duration::from_millis(limits.request_timeout_ms));

    let pool = Arc::new(
        Pool::new(cfg)
            .await
            .map_err(|e| format!("Pool::new failed: {e}"))?,
    );

    let initial_pids = pool.idle_worker_pids();
    let pid_initial = initial_pids.first().copied().unwrap_or(0);

    // 1. Normal multi-turn stateful execution.
    let normal_turn_passed = {
        let mut session = pool
            .checkout(&ReplConfig::default())
            .await
            .map_err(|e| format!("checkout normal: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        let first = session
            .feed(
                "n = 2000\nsum(x * x for x in range(n))",
                vec![],
                vec![],
                false,
                &mut print,
            )
            .await
            .map_err(|e| format!("normal turn 1 failed: {e}"))?;
        let second = session
            .feed("n + 7", vec![], vec![], false, &mut print)
            .await
            .map_err(|e| format!("normal turn 2 failed: {e}"))?;
        let passed = matches!(first, TurnEvent::Complete(v) if v.to_string() == "2664667000")
            && matches!(second, TurnEvent::Complete(v) if v.to_string() == "2007");
        let _ = session.finish().await;
        passed
    };

    // 2. Strict memory limit enforcement.
    let (memory_limit_rejected, memory_limit_error) = {
        let mem_cfg = ReplConfig {
            limits: Some(ResourceLimits {
                max_memory: Some(limits.max_memory_bytes),
                max_feed_duration: Some(Duration::from_millis(500)),
                max_turn_duration: Some(Duration::from_millis(500)),
                ..ResourceLimits::default()
            }),
            ..ReplConfig::default()
        };
        let mut session = pool
            .checkout(&mem_cfg)
            .await
            .map_err(|e| format!("checkout mem_limit: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        let res = match session
            .feed(
                "buf = [0] * 5000000\nlen(buf)",
                vec![],
                vec![],
                false,
                &mut print,
            )
            .await
        {
            Ok(TurnEvent::Complete(v)) => (false, Some(format!("unexpected success: {v}"))),
            Ok(other) => (true, Some(format!("{other:?}"))),
            Err(err) => (true, Some(err.to_string())),
        };
        let _ = session.finish().await;
        res
    };

    // 3. Real runaway timeout/crash kill, reclamation, and PID rebuild.
    let pid_before_crash = pool
        .idle_worker_pids()
        .first()
        .copied()
        .unwrap_or(pid_initial);
    let (crash_detected, crash_error) = {
        let crash_cfg = ReplConfig {
            limits: Some(ResourceLimits {
                max_memory: Some(16 * 1024 * 1024),
                ..ResourceLimits::default()
            }),
            ..ReplConfig::default()
        };
        let mut session = pool
            .checkout(&crash_cfg)
            .await
            .map_err(|e| format!("checkout crash: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        let res = match session
            .feed(
                "sum(i for i in range(100000000))",
                vec![],
                vec![],
                false,
                &mut print,
            )
            .await
        {
            Ok(TurnEvent::Complete(v)) => {
                (false, Some(format!("runaway completed unexpectedly: {v}")))
            }
            Ok(other) => (true, Some(format!("{other:?}"))),
            Err(err) => (true, Some(err.to_string())),
        };
        let _ = session.finish().await;
        res
    };

    // Wait briefly for pool replacement worker PID if pool rebuilds asynchronously.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut pid_after_rebuild = 0u32;
    while Instant::now() < deadline {
        if let Some(pid) = pool.idle_worker_pids().first().copied() {
            pid_after_rebuild = pid;
            if pid != pid_before_crash {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut rebuilt_task_passed = false;
    {
        let mut session = pool
            .checkout(&ReplConfig::default())
            .await
            .map_err(|e| format!("checkout rebuilt: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        if let Ok(TurnEvent::Complete(v)) = session
            .feed("6 * 7", vec![], vec![], false, &mut print)
            .await
        {
            rebuilt_task_passed = v.to_string() == "42";
        }
        let _ = session.finish().await;
    }
    if pid_after_rebuild == 0 {
        pid_after_rebuild = pool.idle_worker_pids().first().copied().unwrap_or(0);
    }

    let pids_to_verify: Vec<u32> = [pid_initial, pid_before_crash, pid_after_rebuild]
        .into_iter()
        .filter(|p| *p != 0)
        .collect();
    pool.close().await;

    // Poll briefly for OS process exit confirmation after pool shutdown.
    let cleanup_deadline = Instant::now() + Duration::from_secs(3);
    let mut residual_workers_cleaned = false;
    while Instant::now() < cleanup_deadline {
        if pids_to_verify.iter().all(|pid| !pid_is_alive(*pid)) {
            residual_workers_cleaned = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let ok = normal_turn_passed
        && memory_limit_rejected
        && crash_detected
        && pid_after_rebuild != 0
        && pid_after_rebuild != pid_before_crash
        && rebuilt_task_passed
        && residual_workers_cleaned;

    Ok(MontyExperimentReport {
        ok,
        experimental_feature: true,
        normal_turn_passed,
        memory_limit_rejected,
        memory_limit_error,
        crash_detected,
        crash_error,
        pid_initial,
        pid_before_crash,
        pid_after_rebuild,
        rebuilt_task_passed,
        residual_workers_cleaned,
        limits,
    })
}

fn parse_flag_usize(args: &[String], flag: &str) -> Option<usize> {
    args.windows(2).find_map(|w| {
        if w[0] == flag {
            w[1].parse::<usize>().ok()
        } else {
            None
        }
    })
}

async fn run_pool_probe(workers: usize, tasks: usize) -> Result<MontyPoolExperimentReport, String> {
    let t0 = Instant::now();
    let limits = MontyLimits {
        max_processes: workers,
        ..MontyLimits::default()
    };
    let exe = env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
    let mut cfg = PoolConfig::subprocess(exe);
    cfg.min_processes = workers;
    cfg.max_processes = workers;
    cfg.request_timeout = Some(Duration::from_millis(limits.request_timeout_ms));

    let pool = Arc::new(
        Pool::new(cfg)
            .await
            .map_err(|e| format!("Pool::new failed: {e}"))?,
    );

    let mut tracked_pids: BTreeSet<u32> = pool.idle_worker_pids().into_iter().collect();
    let before_pids = tracked_pids.clone();

    // 1. Run `tasks` concurrent multi-turn evaluations across `workers` subprocesses.
    let mut handles = Vec::with_capacity(tasks);
    for i in 0..tasks {
        let p = pool.clone();
        handles.push(tokio::spawn(async move {
            let mut session = p
                .checkout(&ReplConfig::default())
                .await
                .map_err(|e| format!("task {i} checkout: {e}"))?;
            let mut print = on_print_sync(|_, _| {});
            let code = format!("x = {}\nx * x + 1", i + 2);
            let expected = ((i + 2) * (i + 2) + 1).to_string();
            let first = session
                .feed(&code, vec![], vec![], false, &mut print)
                .await
                .map_err(|e| format!("task {i} turn 1: {e}"))?;
            let second = session
                .feed("x + 10", vec![], vec![], false, &mut print)
                .await
                .map_err(|e| format!("task {i} turn 2: {e}"))?;
            let expected2 = (i + 12).to_string();
            let ok = matches!(first, TurnEvent::Complete(v) if v.to_string() == expected)
                && matches!(second, TurnEvent::Complete(v) if v.to_string() == expected2);
            let _ = session.finish().await;
            Ok::<bool, String>(ok)
        }));
    }

    let mut tasks_completed = 0usize;
    let mut concurrent_tasks_passed = true;
    for h in handles {
        match h.await.map_err(|e| format!("join: {e}"))? {
            Ok(true) => tasks_completed += 1,
            Ok(false) => concurrent_tasks_passed = false,
            Err(_) => concurrent_tasks_passed = false,
        }
    }
    tracked_pids.extend(pool.idle_worker_pids());

    // 2. Enforce memory ceiling inside the concurrent pool.
    let memory_limit_rejected = {
        let mem_cfg = ReplConfig {
            limits: Some(ResourceLimits {
                max_memory: Some(limits.max_memory_bytes),
                max_feed_duration: Some(Duration::from_millis(500)),
                max_turn_duration: Some(Duration::from_millis(500)),
                ..ResourceLimits::default()
            }),
            ..ReplConfig::default()
        };
        let mut session = pool
            .checkout(&mem_cfg)
            .await
            .map_err(|e| format!("mem checkout: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        let res = session
            .feed(
                "buf = [0] * 5000000\nlen(buf)",
                vec![],
                vec![],
                false,
                &mut print,
            )
            .await;
        let rejected = !matches!(res, Ok(TurnEvent::Complete(_)));
        let _ = session.finish().await;
        rejected
    };
    tracked_pids.extend(pool.idle_worker_pids());

    // 3. Trigger timeout crash kill, wait for replacement PID, and verify rebuilt worker runs.
    let crash_killed = {
        let crash_cfg = ReplConfig {
            limits: Some(ResourceLimits {
                max_memory: Some(16 * 1024 * 1024),
                ..ResourceLimits::default()
            }),
            ..ReplConfig::default()
        };
        let mut session = pool
            .checkout(&crash_cfg)
            .await
            .map_err(|e| format!("crash checkout: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        let res = session
            .feed(
                "sum(i for i in range(100000000))",
                vec![],
                vec![],
                false,
                &mut print,
            )
            .await;
        let killed = !matches!(res, Ok(TurnEvent::Complete(_)));
        let _ = session.finish().await;
        killed
    };

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut rebuilt_pids_distinct = false;
    while Instant::now() < deadline {
        let now_pids = pool.idle_worker_pids();
        tracked_pids.extend(now_pids.iter().copied());
        if now_pids.iter().any(|pid| !before_pids.contains(pid)) {
            rebuilt_pids_distinct = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut post_ok = false;
    for _ in 0..workers {
        let mut session = pool
            .checkout(&ReplConfig::default())
            .await
            .map_err(|e| format!("post-rebuild checkout: {e}"))?;
        let mut print = on_print_sync(|_, _| {});
        if matches!(
            session.feed("6 * 7", vec![], vec![], false, &mut print).await,
            Ok(TurnEvent::Complete(v)) if v.to_string() == "42"
        ) {
            post_ok = true;
        }
        let _ = session.finish().await;
    }
    tracked_pids.extend(pool.idle_worker_pids());

    let pid_list: Vec<u32> = tracked_pids.into_iter().filter(|&p| p != 0).collect();
    pool.close().await;

    let cleanup_deadline = Instant::now() + Duration::from_secs(4);
    let mut residual_workers_cleaned = false;
    while Instant::now() < cleanup_deadline {
        if pid_list.iter().all(|pid| !pid_is_alive(*pid)) {
            residual_workers_cleaned = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let timeout_crash_rebuilt = crash_killed && post_ok;
    let ok = concurrent_tasks_passed
        && tasks_completed == tasks
        && memory_limit_rejected
        && timeout_crash_rebuilt
        && rebuilt_pids_distinct
        && residual_workers_cleaned;

    Ok(MontyPoolExperimentReport {
        ok,
        workers,
        tasks_completed,
        concurrent_tasks_passed,
        memory_limit_rejected,
        timeout_crash_rebuilt,
        rebuilt_pids_distinct,
        residual_workers_cleaned,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        limits,
    })
}

#[cfg(windows)]
fn pid_is_alive(pid: u32) -> bool {
    use std::os::windows::process::CommandExt;
    let filter = format!("PID eq {pid}");
    Command::new("tasklist")
        .args(["/FI", &filter, "/NH"])
        .creation_flags(0x0800_0000)
        .output()
        .ok()
        .is_some_and(|out| {
            let txt = String::from_utf8_lossy(&out.stdout);
            txt.contains(&pid.to_string())
        })
}

#[cfg(not(windows))]
fn pid_is_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .status()
        .is_ok_and(|s| s.success())
}
