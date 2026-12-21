//! Self-spawning experimental Monty subprocess runner.
//!
//! Invoked internally by `monty-pool` with `subprocess` (or `__worker`), or directly
//! with `probe --json` to verify stateful execution, memory limits, crash/timeout
//! kill, worker reclamation, PID rebuild, and clean shutdown.

use std::env;
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axon_monty::{MontyExperimentReport, MontyLimits};
use monty_pool::{Pool, PoolConfig, ReplConfig, TurnEvent, on_print_sync};
use monty_types::ResourceLimits;

#[global_allocator]
static ALLOC: monty_alloc::LimitedAllocator = monty_alloc::LimitedAllocator;

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if let Some(first) = args.get(1)
        && matches!(first.as_str(), "subprocess" | "__worker")
    {
        return axon_monty::subprocess::run(args.iter().any(|s| s == "--prewarm-type-checker"));
    }

    let as_json = args.iter().any(|s| s == "--json");
    let mode = args.get(1).map(String::as_str).unwrap_or("probe");
    if mode != "probe" {
        eprintln!("usage: axon-monty-runner probe [--json]");
        return ExitCode::FAILURE;
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(r) => r,
        Err(e) => {
            eprintln!("failed to build tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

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

#[cfg(windows)]
fn pid_is_alive(pid: u32) -> bool {
    let filter = format!("PID eq {pid}");
    Command::new("tasklist")
        .args(["/FI", &filter, "/NH"])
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
