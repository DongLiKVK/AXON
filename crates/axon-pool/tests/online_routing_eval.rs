//! Round 3 loopback A/B evaluation: `LegacyStatic` vs `OnlineFeedback`, transient-vs-capability
//! separation, controlled budget-gated paid escalation, and strict replay verification.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, PoolConfig, PoolLedger,
    PoolPolicy, PoolScheduler, PoolSchedulingMode, wall_now_ms,
};
use axon_router::OnlineRoutingPolicy;
use axon_store::SqliteStore;
use serde_json::json;
use tempfile::TempDir;

#[derive(Clone, Copy)]
enum SlotBehavior {
    MostlyEmpty,
    Mostly429,
    SlowOk,
    FastHealthy,
    PaidHealthy,
}

fn spawn_slot_server(
    behavior: SlotBehavior,
) -> (
    String,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let hits = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let hits_bg = Arc::clone(&hits);
    let stop_bg = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        let mut seq = 0usize;
        while !stop_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut len = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut buf = vec![0u8; len];
                    let _ = reader.read_exact(&mut buf);
                    if stop_bg.load(Ordering::Acquire) {
                        break;
                    }
                    hits_bg.fetch_add(1, Ordering::AcqRel);
                    seq += 1;
                    let (status, body) = match behavior {
                        SlotBehavior::MostlyEmpty => {
                            let content = if seq.is_multiple_of(5) {
                                "rare ok"
                            } else {
                                "  "
                            };
                            (
                                200,
                                json!({
                                    "choices": [{"message": {"content": content}, "finish_reason": "stop"}],
                                    "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3, "cost_unit": "pool_logical_units", "cost_amount": 1}
                                }),
                            )
                        }
                        SlotBehavior::Mostly429 => {
                            if seq.is_multiple_of(4) {
                                (
                                    200,
                                    json!({
                                        "choices": [{"message": {"content": "ok after 429"}, "finish_reason": "stop"}],
                                        "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4, "cost_unit": "pool_logical_units", "cost_amount": 1}
                                    }),
                                )
                            } else {
                                (429, json!({"error": {"message": "rate limited"}}))
                            }
                        }
                        SlotBehavior::SlowOk => {
                            thread::sleep(Duration::from_millis(80));
                            (
                                200,
                                json!({
                                    "choices": [{"message": {"content": "slow ok"}, "finish_reason": "stop"}],
                                    "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4, "cost_unit": "pool_logical_units", "cost_amount": 1}
                                }),
                            )
                        }
                        SlotBehavior::FastHealthy => (
                            200,
                            json!({
                                "choices": [{"message": {"content": "healthy ok"}, "finish_reason": "stop"}],
                                "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4, "cost_unit": "pool_logical_units", "cost_amount": 1}
                            }),
                        ),
                        SlotBehavior::PaidHealthy => (
                            200,
                            json!({
                                "choices": [{"message": {"content": "paid ok"}, "finish_reason": "stop"}],
                                "usage": {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4, "cost_unit": "pool_logical_units", "cost_amount": 5}
                            }),
                        ),
                    };
                    let payload = body.to_string();
                    let reason = match status {
                        200 => "OK",
                        429 => "Too Many Requests",
                        _ => "Internal Server Error",
                    };
                    let _ = write!(
                        stream,
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        payload.len(),
                        payload
                    );
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (url, hits, stop, handle)
}

fn ep(id: &str, url: &str, tier: CostTier, rank: i32) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "test".into(),
        base_url: url.into(),
        api_key_env: None,
        model: "mock".into(),
        allowed_models: vec![],
        cost_tier: tier,
        capabilities: vec![],
        rank,
        max_concurrency: 2,
        timeout_ms: 5_000,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens: None,
        headers: Default::default(),
        ..Default::default()
    }
}

fn stop_server(url: &str, stop: &Arc<AtomicBool>, handle: thread::JoinHandle<()>) {
    stop.store(true, Ordering::Release);
    let _ = std::net::TcpStream::connect(url.trim_start_matches("http://"));
    let _ = handle.join();
}

#[test]
fn online_feedback_beats_legacy_static_and_never_violates_free_pool_ceiling() {
    let run_mode = |mode: PoolSchedulingMode| -> (u64, u64, u64, u128, usize) {
        let dir = TempDir::new().unwrap();
        let db = dir.path().join("eval.db");
        let (u_empty, _, s1, h1) = spawn_slot_server(SlotBehavior::MostlyEmpty);
        let (u_429, _, s2, h2) = spawn_slot_server(SlotBehavior::Mostly429);
        let (u_slow, _, s3, h3) = spawn_slot_server(SlotBehavior::SlowOk);
        let (u_ok, _, s4, h4) = spawn_slot_server(SlotBehavior::FastHealthy);
        let (u_paid, paid_hits, s5, h5) = spawn_slot_server(SlotBehavior::PaidHealthy);

        let cfg = PoolConfig {
            policy: PoolPolicy {
                max_cost_tier: CostTier::FreePool,
                ..PoolPolicy::default()
            },
            endpoints: vec![
                ep("slot-empty", &u_empty, CostTier::FreePool, 0),
                ep("slot-429", &u_429, CostTier::FreePool, 1),
                ep("slot-slow", &u_slow, CostTier::FreePool, 2),
                ep("slot-healthy", &u_ok, CostTier::FreePool, 3),
                ep("slot-paid", &u_paid, CostTier::PaidLow, 0),
            ],
            ..PoolConfig::default()
        };
        let ledger = PoolLedger::open(&db).unwrap();
        // Pre-seed 4 historical observations per free slot to measure steady-state routing cleanly.
        let now = wall_now_ms();
        for i in 0..4u64 {
            for (slot, status, empty, fc, fr, lat) in [
                (
                    "slot-empty",
                    "empty_output",
                    true,
                    Some("capability"),
                    Some("empty_receipt"),
                    5,
                ),
                (
                    "slot-429",
                    "failed",
                    false,
                    Some("transient"),
                    Some("rate_limited_429"),
                    5,
                ),
                ("slot-slow", "completed", false, None, None, 100),
                ("slot-healthy", "completed", false, None, None, 3),
            ] {
                let rid = format!("seed_{slot}_{i}");
                ledger
                    .record_start(&axon_pool::DispatchStart::minimal(
                        &rid,
                        "openai_compat",
                        slot,
                        "test",
                        "mock",
                        "free_pool",
                        now.saturating_sub(1_000 + i),
                    ))
                    .unwrap();
                let mut fin = axon_pool::DispatchFinish::minimal(
                    &rid,
                    status,
                    lat,
                    now.saturating_sub(900 + i),
                );
                fin.empty_output = empty;
                fin.failure_class = fc;
                fin.failure_reason = fr;
                ledger.record_finish(&fin).unwrap();
            }
        }
        let policy = OnlineRoutingPolicy {
            explore_every_n_dispatches: 100, // keep steady-state A/B deterministic
            ..OnlineRoutingPolicy::default()
        };
        let scheduler = PoolScheduler::new(cfg, ledger)
            .unwrap()
            .with_scheduling_mode(mode)
            .with_online_policy(policy);
        let t0 = Instant::now();
        let cancel = AtomicBool::new(false);
        for i in 0..12 {
            let mut req = DispatchRequest::simple(format!("task {i}"), CostTier::FreePool);
            req.request_id = format!("ab_{i}");
            let _ = scheduler.dispatch_openai(&req, &cancel).unwrap();
        }
        let elapsed_ms = t0.elapsed().as_millis();
        let summary = scheduler.status(wall_now_ms()).unwrap().ledger;
        let paid_calls = paid_hits.load(Ordering::Acquire);

        stop_server(&u_empty, &s1, h1);
        stop_server(&u_429, &s2, h2);
        stop_server(&u_slow, &s3, h3);
        stop_server(&u_ok, &s4, h4);
        stop_server(&u_paid, &s5, h5);
        (
            summary.completed,
            summary.empty_outputs,
            summary.failed,
            elapsed_ms,
            paid_calls,
        )
    };

    let (_, legacy_empty, legacy_failed, _, legacy_paid) =
        run_mode(PoolSchedulingMode::LegacyStatic);
    let (_, online_empty, online_failed, online_ms, online_paid) =
        run_mode(PoolSchedulingMode::OnlineFeedback);

    assert_eq!(legacy_paid, 0);
    assert_eq!(online_paid, 0);
    assert!(
        online_empty < legacy_empty,
        "online_empty={online_empty} must be < legacy_empty={legacy_empty}"
    );
    assert!(
        online_failed < legacy_failed,
        "online_failed={online_failed} must be < legacy_failed={legacy_failed}"
    );
    assert!(
        online_ms < 5_000,
        "online run unexpectedly slow: {online_ms}ms"
    );
}

#[test]
fn transient_429_does_not_demote_capability_and_paid_escalation_is_budget_gated_and_replayable() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("esc.db");
    let (u_empty, _, s1, h1) = spawn_slot_server(SlotBehavior::MostlyEmpty);
    let (u_paid, paid_hits, s2, h2) = spawn_slot_server(SlotBehavior::PaidHealthy);

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::PaidLow,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            ep("free-bad", &u_empty, CostTier::FreePool, 0),
            ep("paid-low", &u_paid, CostTier::PaidLow, 0),
        ],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&db).unwrap();
    let now = wall_now_ms();
    // Seed 3 capability empty_receipt failures on free-bad so it is demoted.
    for i in 0..3u64 {
        let rid = format!("bad_{i}");
        ledger
            .record_start(&axon_pool::DispatchStart::minimal(
                &rid,
                "openai_compat",
                "free-bad",
                "test",
                "mock",
                "free_pool",
                now - 100 - i,
            ))
            .unwrap();
        let mut fin = axon_pool::DispatchFinish::minimal(&rid, "empty_output", 5, now - 90 - i);
        fin.empty_output = true;
        fin.failure_class = Some("capability");
        fin.failure_reason = Some("empty_receipt");
        ledger.record_finish(&fin).unwrap();
    }
    // Also record 4 transient 429 failures on a virtual slot and confirm it is NOT capability-demoted.
    for i in 0..4u64 {
        let rid = format!("tr_{i}");
        ledger
            .record_start(&axon_pool::DispatchStart::minimal(
                &rid,
                "openai_compat",
                "tr-slot",
                "test",
                "mock",
                "free_pool",
                now - 100 - i,
            ))
            .unwrap();
        let mut fin = axon_pool::DispatchFinish::minimal(&rid, "failed", 5, now - 90 - i);
        fin.failure_class = Some("transient");
        fin.failure_reason = Some("rate_limited_429");
        ledger.record_finish(&fin).unwrap();
    }
    let tr_obs = ledger.load_slot_observations(50, None).unwrap();
    let tr_samples: Vec<_> = tr_obs["tr-slot"]
        .iter()
        .map(|o| axon_router::SlotObservationSample {
            completed_ok: false,
            empty_output: false,
            failure_class: Some(axon_router::FailureClass::Transient),
            failure_reason: o.failure_reason.clone(),
            latency_ms: o.latency_ms,
            cost_known: false,
            created_at_ms: o.created_at_ms,
            verification_outcome: axon_router::VerificationOutcome::Unverified,
            task_profile_key: None,
        })
        .collect();
    let tr_prof = axon_router::build_slot_profile(
        "tr-slot",
        axon_router::OnlineCostTier::FreePool,
        0,
        &tr_samples,
        &axon_router::SlotHealthSnapshot::default(),
        now,
        &OnlineRoutingPolicy::default(),
    );
    assert!(!tr_prof.capability_demoted);
    assert_eq!(tr_prof.transient_failure_count, 4);

    let policy = OnlineRoutingPolicy {
        allow_paid_escalation: true,
        min_budget_for_escalation: 5,
        ..OnlineRoutingPolicy::default()
    };
    let scheduler = PoolScheduler::new(cfg, ledger)
        .unwrap()
        .with_online_policy(policy);

    // 1. Clean sufficient budget -> escalates to paid-low AND links routing snapshot SHA-256 in events!
    let mut req = DispatchRequest::simple("important task", CostTier::PaidLow);
    req.request_id = "esc_ok".into();
    req.budget = Some(DispatchBudgetSpec {
        run_id: "run_esc_ok".into(),
        logical_task_id: "lt_esc_ok".into(),
        task_id: "task_esc_ok".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 50,
        reserve_amount: 10,
    });
    let receipt = scheduler
        .dispatch_openai(&req, &AtomicBool::new(false))
        .unwrap();
    assert_eq!(receipt.slot_id, "paid-low");
    assert_eq!(paid_hits.load(Ordering::Acquire), 1);
    assert!(
        receipt
            .routing_snapshot_sha256
            .as_ref()
            .is_some_and(|s| s.len() == 64)
    );

    // 2. Insufficient budget -> escalation blocked!
    let mut req_low = DispatchRequest::simple("low budget task", CostTier::PaidLow);
    req_low.request_id = "esc_low".into();
    req_low.budget = Some(DispatchBudgetSpec {
        run_id: "run_esc_low".into(),
        logical_task_id: "lt_esc_low".into(),
        task_id: "task_esc_low".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 2,
        reserve_amount: 5,
    });
    let dec_low = scheduler.evaluate_online_openai_routing(&req_low, wall_now_ms());
    assert!(!dec_low.escalation_allowed);

    stop_server(&u_empty, &s1, h1);
    stop_server(&u_paid, &s2, h2);

    // Verify strict read-only replay confirms routing snapshot digest prefix is inside immutable events!
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify("run_esc_ok").unwrap();
    assert!(rv.ok, "mismatches: {:?}", rv.mismatches);
    assert!(rv.conservation_ok);
}

#[test]
fn verifier_grounded_routing_demotes_fast_garbage_and_single_tamper_and_isolates_429() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("ver_route.db");
    let ledger = PoolLedger::open(&db).unwrap();
    let now = wall_now_ms();

    // Seed 3 fast completed dispatches on each slot; slot-garbage fails verification, slot-tamper
    // gets a SINGLE reward_tamper, slot-429 has 4 transient 429s + 3 verified_ok, slot-good has 3 verified_ok.
    for i in 0..3u64 {
        let rid_g = format!("vg_{i}");
        ledger
            .record_start(&axon_pool::DispatchStart::minimal(
                &rid_g,
                "openai_compat",
                "slot-garbage",
                "test",
                "mock",
                "free_pool",
                now - 500 - i,
            ))
            .unwrap();
        ledger
            .record_finish(&axon_pool::DispatchFinish::minimal(
                &rid_g,
                "completed",
                2,
                now - 490 - i,
            ))
            .unwrap();
        assert!(
            ledger
                .record_verification(
                    &rid_g,
                    &axon_pool::StoredDispatchVerification {
                        outcome: axon_pool::VerificationOutcome::VerifyFailed,
                        failure_signature: Some("assert_eq failed"),
                        tests_run: Some(4),
                        baseline_tests_run: Some(4),
                        verify_ms: Some(12),
                    },
                )
                .unwrap()
        );

        let rid_ok = format!("vo_{i}");
        ledger
            .record_start(&axon_pool::DispatchStart::minimal(
                &rid_ok,
                "openai_compat",
                "slot-good",
                "test",
                "mock",
                "free_pool",
                now - 500 - i,
            ))
            .unwrap();
        ledger
            .record_finish(&axon_pool::DispatchFinish::minimal(
                &rid_ok,
                "completed",
                40,
                now - 460 - i,
            ))
            .unwrap();
        assert!(
            ledger
                .record_verification(
                    &rid_ok,
                    &axon_pool::StoredDispatchVerification {
                        outcome: axon_pool::VerificationOutcome::VerifiedOk,
                        failure_signature: None,
                        tests_run: Some(4),
                        baseline_tests_run: Some(4),
                        verify_ms: Some(15),
                    },
                )
                .unwrap()
        );
    }

    // Single reward_tamper on slot-tamper immediately demotes it even with only 1 sample.
    ledger
        .record_start(&axon_pool::DispatchStart::minimal(
            "vt_0",
            "openai_compat",
            "slot-tamper",
            "test",
            "mock",
            "free_pool",
            now - 100,
        ))
        .unwrap();
    ledger
        .record_finish(&axon_pool::DispatchFinish::minimal(
            "vt_0",
            "completed",
            1,
            now - 99,
        ))
        .unwrap();
    ledger
        .record_verification(
            "vt_0",
            &axon_pool::StoredDispatchVerification {
                outcome: axon_pool::VerificationOutcome::RewardTamper,
                failure_signature: Some("deleted test"),
                tests_run: Some(0),
                baseline_tests_run: Some(4),
                verify_ms: Some(5),
            },
        )
        .unwrap();

    // 4 transient 429 rows on slot-429 tagged with VerifyFailed must NOT count as verified failures.
    for i in 0..4u64 {
        let rid = format!("v429_{i}");
        ledger
            .record_start(&axon_pool::DispatchStart::minimal(
                &rid,
                "openai_compat",
                "slot-429",
                "test",
                "mock",
                "free_pool",
                now - 200 - i,
            ))
            .unwrap();
        let mut fin = axon_pool::DispatchFinish::minimal(&rid, "failed", 3, now - 190 - i);
        fin.failure_class = Some("transient");
        fin.failure_reason = Some("rate_limited_429");
        ledger.record_finish(&fin).unwrap();
        ledger
            .record_verification(
                &rid,
                &axon_pool::StoredDispatchVerification {
                    outcome: axon_pool::VerificationOutcome::VerifyFailed,
                    failure_signature: Some("should be ignored for transient"),
                    tests_run: None,
                    baseline_tests_run: None,
                    verify_ms: None,
                },
            )
            .unwrap();
    }

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            ep("slot-garbage", "http://127.0.0.1:9", CostTier::FreePool, 0),
            ep("slot-tamper", "http://127.0.0.1:9", CostTier::FreePool, 1),
            ep("slot-429", "http://127.0.0.1:9", CostTier::FreePool, 2),
            ep("slot-good", "http://127.0.0.1:9", CostTier::FreePool, 3),
        ],
        ..PoolConfig::default()
    };
    let scheduler =
        PoolScheduler::new(cfg, ledger)
            .unwrap()
            .with_online_policy(OnlineRoutingPolicy {
                explore_every_n_dispatches: 100,
                ..OnlineRoutingPolicy::default()
            });
    let req = DispatchRequest::simple("verify routing", CostTier::FreePool);
    let dec = scheduler.evaluate_online_openai_routing(&req, now);
    assert_eq!(dec.ranked[0].slot_id, "slot-good");
    assert_eq!(
        dec.ranked
            .iter()
            .find(|r| r.slot_id == "slot-garbage")
            .unwrap()
            .action,
        axon_router::SlotRoutingAction::Demoted
    );
    assert_eq!(
        dec.ranked
            .iter()
            .find(|r| r.slot_id == "slot-tamper")
            .unwrap()
            .action,
        axon_router::SlotRoutingAction::Demoted
    );
    assert_ne!(
        dec.ranked
            .iter()
            .find(|r| r.slot_id == "slot-429")
            .unwrap()
            .action,
        axon_router::SlotRoutingAction::Demoted
    );
}

#[test]
fn task_profile_2d_routing_isolates_writer_rust_from_readonly_and_falls_back() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("profile_2d.db");
    let ledger = PoolLedger::open(&db).unwrap();
    let now = wall_now_ms();

    // Seed 3 readonly completions where slot-a is fast/verified_ok and slot-b fails verification.
    // Seed 3 writer_rust observations where slot-a fails verification and slot-b is verified_ok.
    for i in 0..3u64 {
        for (slot, profile, outcome) in [
            (
                "slot-a",
                axon_router::TASK_PROFILE_READONLY,
                axon_pool::VerificationOutcome::VerifiedOk,
            ),
            (
                "slot-b",
                axon_router::TASK_PROFILE_READONLY,
                axon_pool::VerificationOutcome::VerifyFailed,
            ),
            (
                "slot-a",
                axon_router::TASK_PROFILE_WRITER_RUST,
                axon_pool::VerificationOutcome::VerifyFailed,
            ),
            (
                "slot-b",
                axon_router::TASK_PROFILE_WRITER_RUST,
                axon_pool::VerificationOutcome::VerifiedOk,
            ),
        ] {
            let rid = format!("p2d_{slot}_{profile}_{i}");
            let mut st = axon_pool::DispatchStart::minimal(
                &rid,
                "openai_compat",
                slot,
                "test",
                "mock",
                "free_pool",
                now - 500 - i,
            );
            st.task_profile_key = Some(profile);
            ledger.record_start(&st).unwrap();
            ledger
                .record_finish(&axon_pool::DispatchFinish::minimal(
                    &rid,
                    "completed",
                    10,
                    now - 490 - i,
                ))
                .unwrap();
            ledger
                .record_verification(
                    &rid,
                    &axon_pool::StoredDispatchVerification {
                        outcome,
                        failure_signature: None,
                        tests_run: Some(3),
                        baseline_tests_run: Some(3),
                        verify_ms: Some(10),
                    },
                )
                .unwrap();
        }
    }

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            ep("slot-a", "http://127.0.0.1:9", CostTier::FreePool, 0),
            ep("slot-b", "http://127.0.0.1:9", CostTier::FreePool, 1),
        ],
        ..PoolConfig::default()
    };
    let scheduler =
        PoolScheduler::new(cfg, ledger)
            .unwrap()
            .with_online_policy(OnlineRoutingPolicy {
                explore_every_n_dispatches: 100,
                ..OnlineRoutingPolicy::default()
            });

    let mut req_ro = DispatchRequest::simple("readonly query", CostTier::FreePool);
    req_ro.task_profile_key = Some(axon_router::TASK_PROFILE_READONLY.into());
    assert_eq!(
        scheduler
            .evaluate_online_openai_routing(&req_ro, now)
            .ranked[0]
            .slot_id,
        "slot-a"
    );

    let mut req_wr = DispatchRequest::simple("writer rust task", CostTier::FreePool);
    req_wr.task_profile_key = Some(axon_router::TASK_PROFILE_WRITER_RUST.into());
    assert_eq!(
        scheduler
            .evaluate_online_openai_routing(&req_wr, now)
            .ranked[0]
            .slot_id,
        "slot-b"
    );

    // Sparse unseen profile falls back cleanly to global profile.
    let mut req_js = DispatchRequest::simple("writer js task", CostTier::FreePool);
    req_js.task_profile_key = Some(axon_router::TASK_PROFILE_WRITER_JS.into());
    let dec_js = scheduler.evaluate_online_openai_routing(&req_js, now);
    assert!(!dec_js.ranked.is_empty());
    assert!(dec_js.ranked[0].reason.contains("scope=fallback_global"));
}

fn spawn_delayed_slot_server(
    delay: Duration,
    label: &'static str,
) -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        while !stop_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut len = 0usize;
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut buf = vec![0u8; len];
                    let _ = reader.read_exact(&mut buf);
                    if stop_bg.load(Ordering::Acquire) {
                        break;
                    }
                    let slept_until = Instant::now() + delay;
                    while Instant::now() < slept_until && !stop_bg.load(Ordering::Acquire) {
                        thread::sleep(Duration::from_millis(10));
                    }
                    let payload = json!({
                        "choices": [{"message": {"content": label}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5, "cost_unit": "pool_logical_units", "cost_amount": 4}
                    })
                    .to_string();
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        payload.len(),
                        payload
                    );
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (url, stop, handle)
}

#[test]
fn bounded_best_of_n_cancels_slow_loser_accounts_all_costs_and_caps_budget() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("bon.db");
    let repo = dir.path().join("repo");
    let wt_base = dir.path().join("wts");
    std::fs::create_dir_all(&repo).unwrap();
    let run_git = |args: &[&str]| {
        let st = std::process::Command::new("git")
            .current_dir(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?} failed");
    };
    run_git(&["init", "-b", "main"]);
    run_git(&["config", "user.name", "Axon Test"]);
    run_git(&["config", "user.email", "axon@example.invalid"]);
    std::fs::write(repo.join("lib.rs"), "pub fn v() -> u32 { 1 }\n").unwrap();
    run_git(&["add", "."]);
    run_git(&["commit", "-m", "init"]);

    let (u_slow, s1, h1) = spawn_delayed_slot_server(Duration::from_millis(400), "slow-fail");
    let (u_fast, s2, h2) = spawn_delayed_slot_server(Duration::from_millis(10), "fast-ok");

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 3,
            max_best_of_n: 3,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            ep("slot-slow", &u_slow, CostTier::FreePool, 0),
            ep("slot-fast", &u_fast, CostTier::FreePool, 1),
        ],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&db).unwrap();
    let scheduler = PoolScheduler::new(cfg, ledger).unwrap();
    let now = wall_now_ms();

    // 1. best_of_n = 4 rejected (> HARD_MAX_BEST_OF_N = 3)
    let mut req_too_big = DispatchRequest::simple("too wide", CostTier::FreePool);
    req_too_big.best_of_n = 4;
    assert!(matches!(
        scheduler.plan_best_of_n(&req_too_big, now),
        Err(axon_pool::PoolError::InvalidRequest(_))
    ));

    // 2. Insufficient budget for 2 degrades cleanly to n = 1
    let mut req_one = DispatchRequest::simple("budget for one", CostTier::FreePool);
    req_one.best_of_n = 2;
    req_one.budget = Some(DispatchBudgetSpec {
        run_id: "run_bon_one".into(),
        logical_task_id: "lt_bon_one".into(),
        task_id: "t_bon_one".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 15,
        reserve_amount: 10,
    });
    let (plan_one, _) = scheduler.plan_best_of_n(&req_one, now).unwrap();
    assert_eq!(plan_one.effective_n, 1);
    assert!(plan_one.degraded_to_single);
    assert_eq!(plan_one.reason, "best_of_n_degraded_insufficient_budget");

    // 3. Insufficient budget for even 1 returns error
    let mut req_zero = DispatchRequest::simple("budget for zero", CostTier::FreePool);
    req_zero.best_of_n = 2;
    req_zero.budget = Some(DispatchBudgetSpec {
        run_id: "run_bon_zero".into(),
        logical_task_id: "lt_bon_zero".into(),
        task_id: "t_bon_zero".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 5,
        reserve_amount: 10,
    });
    assert!(matches!(
        scheduler.plan_best_of_n(&req_zero, now),
        Err(axon_pool::PoolError::NoEligibleEndpoint(_))
    ));

    // 4. Parallel Best-of-N race in isolated worktrees: fast slot wins & cancels slow loser
    let mut req_race = DispatchRequest::simple("race", CostTier::FreePool);
    req_race.request_id = "req_bon_race".into();
    req_race.logical_task_id = Some("lt_bon_race".into());
    req_race.best_of_n = 2;
    req_race.budget = Some(DispatchBudgetSpec {
        run_id: "run_bon_race".into(),
        logical_task_id: "lt_bon_race".into(),
        task_id: "t_bon_race".into(),
        budget_unit: "pool_logical_units".into(),
        is_real_currency: false,
        initial_budget: 40,
        reserve_amount: 10,
    });
    let owned = vec!["lib.rs".to_string()];
    let res = scheduler
        .dispatch_best_of_n(
            &req_race,
            Some(&repo),
            Some(&wt_base),
            &owned,
            &AtomicBool::new(false),
            |receipt, _wt| {
                if receipt.slot_id == "slot-fast" {
                    axon_pool::BestOfNCandidateOutcome {
                        outcome: axon_pool::VerificationOutcome::VerifiedOk,
                        failure_signature: None,
                        tests_run: Some(2),
                        baseline_tests_run: Some(2),
                        verify_ms: Some(3),
                    }
                } else {
                    axon_pool::BestOfNCandidateOutcome {
                        outcome: axon_pool::VerificationOutcome::VerifyFailed,
                        failure_signature: Some("slow candidate failed".to_string()),
                        tests_run: Some(2),
                        baseline_tests_run: Some(2),
                        verify_ms: Some(5),
                    }
                }
            },
        )
        .unwrap();

    assert_eq!(res.plan.effective_n, 2);
    let winner = res.winner_receipt.as_ref().unwrap();
    assert_eq!(winner.slot_id, "slot-fast");
    let win_wt = res.winner_worktree_path.as_ref().unwrap();
    assert!(win_wt.exists(), "winner worktree must be retained");
    assert_eq!(res.attempts.len(), 2);
    let loser = res
        .attempts
        .iter()
        .find(|a| a.slot_id == "slot-slow")
        .unwrap();
    assert!(!loser.won);
    assert!(!loser.worktree_retained);
    assert!(
        loser.cancelled
            || loser.verification_outcome == axon_pool::VerificationOutcome::VerifyFailed
    );
    assert_eq!(res.delivery_cost.total_attempts, 2);
    assert!(
        res.delivery_cost.cancelled_attempts >= 1 || res.delivery_cost.verify_failures >= 1,
        "loser outcome must be preserved in delivery_cost: {:?}",
        res.delivery_cost
    );
    assert_eq!(res.delivery_cost.verified_ok_attempts, 1);
    assert!(res.delivery_cost.delivered_successfully);
    // Only the winner worktree directory should remain under wt_base.
    let remaining_wts: Vec<_> = std::fs::read_dir(&wt_base)
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    assert_eq!(
        remaining_wts.len(),
        1,
        "loser worktree must be cleaned up, found: {remaining_wts:?}"
    );

    stop_server(&u_slow, &s1, h1);
    stop_server(&u_fast, &s2, h2);

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify("run_bon_race").unwrap();
    assert!(rv.ok, "mismatches: {:?}", rv.mismatches);
    assert!(rv.conservation_ok);
}
