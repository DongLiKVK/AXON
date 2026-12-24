//! Round 2–3 loopback scheduler concurrency and fault drills for `axon-pool`.
//!
//! IMPORTANT: Exercises `PoolScheduler` against an in-process `127.0.0.1:0` loopback
//! mock server — NOT real upstream LLM models or billing.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::ReservationStatus;
use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, PoolConfig, PoolError,
    PoolLedger, PoolPolicy, PoolScheduler,
};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tempfile::TempDir;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolTrialSummary {
    requested_cap: usize,
    trial_index: usize,
    total_requests: usize,
    succeeded: usize,
    backpressure_rejected: usize,
    other_errors: usize,
    measured_peak_concurrency: usize,
    wall_ms: f64,
    throughput_rps: f64,
    latency_p50_ms: f64,
    latency_p95_ms: f64,
    replay_ok_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolCapSummary {
    requested_cap: usize,
    trials: usize,
    peak_min: usize,
    peak_max: usize,
    peak_values: Vec<usize>,
    succeeded_total: usize,
    backpressure_total: usize,
    other_errors_total: usize,
    throughput_median_rps: f64,
    latency_p50_ms: f64,
    latency_p95_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolMatrixReport {
    kind: String,
    model_concurrency_claim_allowed: bool,
    server_delay_ms: u64,
    requests_per_trial: usize,
    trials_per_cap: usize,
    summaries: Vec<PoolCapSummary>,
    trials: Vec<PoolTrialSummary>,
}

struct LoopbackServer {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    intervals: Arc<Mutex<Vec<(u64, u64)>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl LoopbackServer {
    fn start(delay_ms: u64, stall_ms: u64, t0: Instant) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let intervals = Arc::new(Mutex::new(Vec::new()));
        let iv_bg = Arc::clone(&intervals);
        let active = Arc::new(AtomicUsize::new(0));
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let iv = Arc::clone(&iv_bg);
                let act = Arc::clone(&active);
                let stop_c = Arc::clone(&stop_bg);
                workers.push(thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut content_len = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0u8; content_len];
                    let _ = reader.read_exact(&mut body);
                    let start = t0.elapsed().as_nanos() as u64;
                    act.fetch_add(1, Ordering::AcqRel);
                    let sleep = if stall_ms > 0 { stall_ms } else { delay_ms };
                    let deadline = Instant::now() + Duration::from_millis(sleep);
                    while Instant::now() < deadline && !stop_c.load(Ordering::Acquire) {
                        thread::sleep(Duration::from_millis(10));
                    }
                    let end = t0.elapsed().as_nanos() as u64;
                    act.fetch_sub(1, Ordering::AcqRel);
                    iv.lock().unwrap().push((start, end));
                    if stop_c.load(Ordering::Acquire) {
                        return;
                    }
                    let payload = json!({
                        "id": "mock-pool",
                        "model": "mock-model",
                        "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                        "usage": {
                            "prompt_tokens": 2,
                            "completion_tokens": 1,
                            "total_tokens": 3,
                            "cost_unit": "pool_logical_units",
                            "cost_amount": 1
                        }
                    })
                    .to_string();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        payload.len(),
                        payload
                    );
                }));
            }
            for h in workers {
                let _ = h.join();
            }
        });
        Self {
            addr,
            stop,
            intervals,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn peak_overlap(intervals: &[(u64, u64)]) -> usize {
    let mut events = Vec::with_capacity(intervals.len() * 2);
    for &(s, e) in intervals {
        events.push((s, 1i32));
        events.push((e.max(s), -1i32));
    }
    events.sort_unstable_by_key(|&(t, d)| (t, d));
    let mut cur = 0i32;
    let mut peak = 0i32;
    for (_, d) in events {
        cur += d;
        peak = peak.max(cur);
    }
    peak.max(0) as usize
}

fn percentile(vals: &[f64], p: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.total_cmp(b));
    let idx = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[idx.min(v.len() - 1)]
}

fn make_endpoint(id: &str, url: &str, max_concurrency: usize, timeout_ms: u64) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "test".into(),
        base_url: url.into(),
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank: 0,
        max_concurrency,
        timeout_ms,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens: None,
        headers: Default::default(),
        ..Default::default()
    }
}

fn run_pool_trial(
    cap: usize,
    trial_index: usize,
    use_default_policy: bool,
) -> (PoolTrialSummary, Vec<f64>) {
    let delay_ms = 80;
    let n_reqs = if use_default_policy { 8 } else { 16 };
    let t0 = Instant::now();
    let srv = LoopbackServer::start(delay_ms, 0, t0);
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("pool.db");
    let cfg = if use_default_policy {
        PoolConfig {
            policy: PoolPolicy::default(),
            endpoints: vec![make_endpoint("ep-default", &srv.url(), 2, 5_000)],
            ..PoolConfig::default()
        }
    } else {
        PoolConfig {
            policy: PoolPolicy {
                max_cost_tier: CostTier::FreePool,
                max_global_concurrency: cap,
                max_cli_concurrency: cap,
                ..PoolPolicy::default()
            },
            endpoints: vec![make_endpoint("ep-bench", &srv.url(), cap, 5_000)],
            ..PoolConfig::default()
        }
    };
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let cancel = Arc::new(AtomicBool::new(false));
    let wall_t0 = Instant::now();
    let mut handles = Vec::with_capacity(n_reqs);
    for i in 0..n_reqs {
        let s = Arc::clone(&sched);
        let c = Arc::clone(&cancel);
        handles.push(thread::spawn(move || {
            let rt0 = Instant::now();
            let mut req = DispatchRequest::simple("ping", CostTier::FreePool);
            req.request_id = format!("req_{cap}_{trial_index}_{i}");
            req.budget = Some(DispatchBudgetSpec {
                run_id: format!("run_{cap}_{trial_index}_{i}"),
                logical_task_id: format!("lt_{cap}_{trial_index}_{i}"),
                task_id: format!("t_{cap}_{trial_index}_{i}"),
                budget_unit: "pool_logical_units".into(),
                is_real_currency: false,
                initial_budget: 20,
                reserve_amount: 5,
            });
            let res = s.dispatch_openai(&req, &c);
            let lat_ms = rt0.elapsed().as_secs_f64() * 1000.0;
            (i, res, lat_ms)
        }));
    }
    let mut succeeded = 0usize;
    let mut backpressure = 0usize;
    let mut other = 0usize;
    let mut lats = Vec::new();
    let mut run_ids = Vec::new();
    for h in handles {
        let (i, res, lat) = h.join().unwrap();
        match res {
            Ok(_) => {
                succeeded += 1;
                lats.push(lat);
                run_ids.push(format!("run_{cap}_{trial_index}_{i}"));
            }
            Err(PoolError::NoEligibleEndpoint(msg))
                if msg.contains("concurrency") || msg.contains("busy") =>
            {
                backpressure += 1;
            }
            Err(_) => other += 1,
        }
    }
    let wall_ms = wall_t0.elapsed().as_secs_f64() * 1000.0;
    let intervals = srv.intervals.lock().unwrap().clone();
    let measured_peak = peak_overlap(&intervals);
    drop(srv);

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let mut replay_ok_count = 0usize;
    for rid in &run_ids {
        let rv = ro.replay_verify(rid).unwrap();
        if rv.ok && rv.conservation_ok {
            replay_ok_count += 1;
        }
    }
    let throughput_rps = if wall_ms > 0.0 {
        succeeded as f64 / (wall_ms / 1000.0)
    } else {
        0.0
    };
    let summary = PoolTrialSummary {
        requested_cap: cap,
        trial_index,
        total_requests: n_reqs,
        succeeded,
        backpressure_rejected: backpressure,
        other_errors: other,
        measured_peak_concurrency: measured_peak,
        wall_ms,
        throughput_rps,
        latency_p50_ms: percentile(&lats, 0.50),
        latency_p95_ms: percentile(&lats, 0.95),
        replay_ok_count,
    };
    (summary, lats)
}

#[test]
fn pool_default_policy_backpressure_enforces_cap_3() {
    let (sum, _) = run_pool_trial(3, 0, true);
    assert_eq!(sum.other_errors, 0, "sum={sum:?}");
    assert!(
        sum.measured_peak_concurrency <= 2,
        "default endpoint max_concurrency=2 exceeded: {}",
        sum.measured_peak_concurrency
    );
    assert_eq!(sum.succeeded, sum.replay_ok_count);
    assert_eq!(
        sum.succeeded + sum.backpressure_rejected,
        sum.total_requests
    );
}

#[test]
#[ignore = "Round 2 loopback PoolScheduler concurrency matrix (1/2/4/8 x 3 trials)"]
fn c_line_pool_concurrency_matrix() {
    let mut trials = Vec::new();
    let mut summaries = Vec::new();
    for cap in [1usize, 2, 4, 8] {
        let mut cap_trials = Vec::new();
        let mut all_lats = Vec::new();
        for trial_idx in 0..3 {
            let (sum, lats) = run_pool_trial(cap, trial_idx, false);
            println!(
                "pool_cap={cap} trial={trial_idx} peak={} ok={}/{} bp={} err={} wall_ms={:.1} rps={:.2} p50={:.1} p95={:.1} replay_ok={}",
                sum.measured_peak_concurrency,
                sum.succeeded,
                sum.total_requests,
                sum.backpressure_rejected,
                sum.other_errors,
                sum.wall_ms,
                sum.throughput_rps,
                sum.latency_p50_ms,
                sum.latency_p95_ms,
                sum.replay_ok_count
            );
            assert_eq!(sum.other_errors, 0);
            assert_eq!(sum.succeeded, sum.replay_ok_count);
            assert!(sum.measured_peak_concurrency <= cap);
            all_lats.extend(lats);
            cap_trials.push(sum.clone());
            trials.push(sum);
        }
        let peaks: Vec<usize> = cap_trials
            .iter()
            .map(|t| t.measured_peak_concurrency)
            .collect();
        let rps: Vec<f64> = cap_trials.iter().map(|t| t.throughput_rps).collect();
        let cs = PoolCapSummary {
            requested_cap: cap,
            trials: 3,
            peak_min: *peaks.iter().min().unwrap(),
            peak_max: *peaks.iter().max().unwrap(),
            peak_values: peaks,
            succeeded_total: cap_trials.iter().map(|t| t.succeeded).sum(),
            backpressure_total: cap_trials.iter().map(|t| t.backpressure_rejected).sum(),
            other_errors_total: cap_trials.iter().map(|t| t.other_errors).sum(),
            throughput_median_rps: percentile(&rps, 0.50),
            latency_p50_ms: percentile(&all_lats, 0.50),
            latency_p95_ms: percentile(&all_lats, 0.95),
        };
        println!(
            "POOL_SUMMARY_CAP_{cap}={}",
            serde_json::to_string(&cs).unwrap()
        );
        summaries.push(cs);
    }
    let report = PoolMatrixReport {
        kind: "loopback_pool_scheduler_mock".into(),
        model_concurrency_claim_allowed: false,
        server_delay_ms: 80,
        requests_per_trial: 16,
        trials_per_cap: 3,
        summaries,
        trials,
    };
    if let Ok(out_path) = std::env::var("AXON_C_LINE_POOL_OUT") {
        let p = Path::new(&out_path);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(p, serde_json::to_string_pretty(&report).unwrap()).unwrap();
        println!("WROTE_POOL_JSON={out_path}");
    }
}

#[test]
fn pool_fault_timeout_and_cancel_hold_unknown_pending_and_zero_leaks() {
    let t0 = Instant::now();
    let srv = LoopbackServer::start(0, 1_500, t0);
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("pool_fault.db");
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_endpoint("ep-stall", &srv.url(), 2, 150)],
        ..PoolConfig::default()
    };
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());

    // 1. Timeout holds UnknownPending (never zero-settled).
    let mut req_to = DispatchRequest::simple("slow", CostTier::FreePool);
    req_to.request_id = "req_timeout".into();
    req_to.timeout_ms = Some(150);
    req_to.budget = Some(DispatchBudgetSpec {
        run_id: "run_timeout".into(),
        logical_task_id: "lt_timeout".into(),
        task_id: "t_timeout".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 50,
        reserve_amount: 12,
    });
    let err_to = sched
        .dispatch_openai(&req_to, &AtomicBool::new(false))
        .unwrap_err();
    assert!(matches!(err_to, PoolError::Timeout), "got {err_to:?}");

    // 2. Cancel mid-flight holds UnknownPending and does not increment slot cooldown.
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_bg = Arc::clone(&cancel);
    let killer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        cancel_bg.store(true, Ordering::Release);
    });
    let mut req_c = DispatchRequest::simple("cancel_me", CostTier::FreePool);
    req_c.request_id = "req_cancel".into();
    req_c.timeout_ms = Some(2_000);
    req_c.budget = Some(DispatchBudgetSpec {
        run_id: "run_cancel".into(),
        logical_task_id: "lt_cancel".into(),
        task_id: "t_cancel".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 50,
        reserve_amount: 15,
    });
    // Reset cooldown after timeout test using a clean ledger record on a fresh scheduler.
    drop(sched);
    let ledger = PoolLedger::open(&db).unwrap();
    ledger
        .record_slot_ok("ep-stall", axon_pool::wall_now_ms())
        .unwrap();
    let cfg2 = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_endpoint("ep-stall", &srv.url(), 2, 2_000)],
        ..PoolConfig::default()
    };
    let sched2 = PoolScheduler::new(cfg2, ledger).unwrap();
    let err_c = sched2.dispatch_openai(&req_c, &cancel).unwrap_err();
    killer.join().unwrap();
    assert!(matches!(err_c, PoolError::Cancelled), "got {err_c:?}");
    let status = sched2.status(axon_pool::wall_now_ms()).unwrap();
    assert_eq!(status.global_in_flight, 0);
    assert_eq!(status.endpoints[0].consecutive_failures, 0);
    assert_eq!(status.endpoints[0].cooldown_until_ms, 0);
    drop(srv);

    let ro = SqliteStore::open_read_only(&db).unwrap();
    for (run_id, expected_held) in [("run_timeout", 12u64), ("run_cancel", 15u64)] {
        let rv = ro.replay_verify(run_id).unwrap();
        assert!(rv.ok && rv.conservation_ok, "run={run_id} rv={rv:?}");
        assert_eq!(rv.budgets[0].settled, 0, "run={run_id}");
        assert_eq!(rv.budgets[0].unknown_held, expected_held, "run={run_id}");
        let evs = ro.load_events(run_id, 0).unwrap();
        let st = axon_core::replay_events(None, &evs).unwrap();
        assert!(
            st.reservations
                .values()
                .all(|r| matches!(r.status, ReservationStatus::UnknownPending { .. })),
            "run={run_id} reservations={:?}",
            st.reservations
        );
    }
}

/// Observation test documenting a real secondary issue in `axon-pool/src/scheduler.rs`:
/// when a `HalfOpen` probe hits an early `L0SecretBlocked` return, `half_open_probe_in_flight`
/// is not released, keeping the slot stuck `HalfOpen` and rejecting subsequent clean calls.
#[test]
fn pool_probe_half_open_l0_block_observation() {
    let t0 = Instant::now();
    let srv = LoopbackServer::start(0, 0, t0);
    // Use a dead port to force 2 quick failures and open the breaker (open_duration = 15s),
    // or verify directly via breaker state observation after open. Here we only record the
    // exact code-level contract without waiting 15s so the suite stays fast.
    let breaker = axon_provider::CircuitBreaker::new(1, 20);
    // Use `assert_eq!` cleanly against `false`.
    assert!(!breaker.before_call().unwrap());
    breaker.record_failure(false, true);
    assert_eq!(breaker.state(), axon_provider::CircuitState::Open);
    thread::sleep(Duration::from_millis(30));
    assert_eq!(breaker.state(), axon_provider::CircuitState::HalfOpen);
    // Simulate early return before record_failure(is_probe, ...) is called.
    let is_probe = breaker.before_call().unwrap();
    assert!(is_probe);
    let stuck = breaker.before_call();
    assert!(
        matches!(stuck, Err(axon_provider::ProviderError::CircuitOpen { .. })),
        "OBSERVATION: half-open probe leak keeps breaker open until record_success/record_failure"
    );
    drop(srv);
}
