use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use axon_pool_scheduler::scheduler::{
    DispatchRequest, PoolScheduler, parse_lan_health_body, resolve_endpoint_model,
};
use axon_pool_transport::PoolError;
use axon_pool_transport::cli_driver::CliDriver;
use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig};
use axon_pool_transport::ledger::{
    DispatchFinish, DispatchStart, PoolLedger, StageTimings, StoredDispatchVerification,
    VerificationOutcome,
};
use axon_pool_transport::policy_profile::{PolicyProfile, PolicyProfileStore};
use axon_provider::CircuitState;
use axon_router::V41RoutingRequest;

fn free_ep(id: &str, base_url: &str, model: &str, supports_tools: bool) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "openai".into(),
        base_url: base_url.into(),
        api_key_env: None,
        model: model.into(),
        cost_tier: CostTier::FreePool,
        supports_tools,
        allow_private_network: true,
        max_concurrency: 2,
        ..EndpointConfig::default()
    }
}

fn make_scheduler(endpoints: Vec<EndpointConfig>) -> PoolScheduler {
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.policy.max_global_concurrency = 18;
    cfg.policy.max_writer_concurrency = Some(18);
    cfg.endpoints = endpoints;
    let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
    PoolScheduler::with_cli_driver(cfg, ledger, CliDriver::discover(None)).expect("scheduler")
}

fn record_attempt(
    sched: &PoolScheduler,
    req_id: &str,
    slot_id: &str,
    status: &str,
    failure_class: Option<&str>,
    failure_reason: Option<&str>,
    ts_ms: u64,
) {
    let ledger = sched.ledger.lock().unwrap();
    let start = DispatchStart::minimal(
        req_id,
        "openai_compat",
        slot_id,
        "openai",
        "gpt-test",
        "free_pool",
        ts_ms,
    );
    ledger.record_start(&start).unwrap();
    let mut fin = DispatchFinish::minimal(req_id, status, 50, ts_ms + 50);
    fin.failure_class = failure_class;
    fin.failure_reason = failure_reason;
    fin.timings = StageTimings::default();
    ledger.record_finish(&fin).unwrap();
}

#[test]
fn lan_health_parser_treats_online_count_zero_as_unhealthy_even_on_http_200() {
    let z1 = parse_lan_health_body(200, r#"{"status":"ok","online_count":0}"#);
    assert!(!z1.healthy);
    assert_eq!(z1.online_count, Some(0));
    assert_eq!(z1.reason.as_deref(), Some("online_count_zero"));

    let z2 = parse_lan_health_body(200, r#"{"onlineCount":0}"#);
    assert!(!z2.healthy);
    assert_eq!(z2.online_count, Some(0));

    let z3 = parse_lan_health_body(200, r#"{"data":{"online_count":0}}"#);
    assert!(!z3.healthy);
    assert_eq!(z3.online_count, Some(0));

    let ok = parse_lan_health_body(200, r#"{"online_count":3}"#);
    assert!(ok.healthy);
    assert_eq!(ok.online_count, Some(3));

    let err = parse_lan_health_body(503, r#"{"online_count":5}"#);
    assert!(!err.healthy);
    assert_eq!(err.reason.as_deref(), Some("http_503"));

    // CLI accounts are strictly forbidden from active health probes.
    let sched = make_scheduler(vec![]);
    let cli_ignored = sched.record_lan_health_probe("cli:acct-a", 503, "", 1_000);
    assert!(cli_ignored.healthy);
    assert_eq!(cli_ignored.reason.as_deref(), Some("cli_probe_forbidden"));
    assert!(sched.failure_domain_tracker().all_snapshots().is_empty());
}

#[test]
fn shared_failure_domain_blocks_all_three_same_origin_lan_slots_and_respects_policy_flag() {
    let shared_url = "http://192.168.1.50:8080/v1";
    let sched = make_scheduler(vec![
        free_ep("lan-a", shared_url, "model-a", true),
        free_ep("lan-b", shared_url, "model-b", true),
        free_ep("lan-c", shared_url, "model-c", true),
        free_ep(
            "remote-ok",
            "https://remote.example.invalid/v1",
            "model-r",
            true,
        ),
    ]);
    let now = 10_000_000u64;

    // Report online_count=0 even with HTTP 200 -> all 3 LAN slots blocked immediately.
    let probe = sched.record_lan_health_probe(
        "http://192.168.1.50:8080",
        200,
        r#"{"online_count":0}"#,
        now,
    );
    assert!(!probe.healthy);

    let req = DispatchRequest::simple("hello", CostTier::FreePool);
    let selected: Vec<&str> = sched
        .select_candidates(&req, now)
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(selected, vec!["remote-ok"]);

    // Disabling failure_domain_isolation_enabled lifts the domain block.
    let store = Arc::new(PolicyProfileStore::new());
    store
        .apply_update(
            PolicyProfile {
                failure_domain_isolation_enabled: false,
                ..PolicyProfile::default()
            },
            None,
            Some("test_toggle".into()),
        )
        .unwrap();
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints = vec![
        free_ep("lan-a", shared_url, "model-a", true),
        free_ep("lan-b", shared_url, "model-b", true),
        free_ep("lan-c", shared_url, "model-c", true),
    ];
    let sched_disabled = PoolScheduler::with_cli_driver(
        cfg,
        PoolLedger::open_in_memory().unwrap(),
        CliDriver::discover(None),
    )
    .unwrap()
    .with_policy_profile(store);
    sched_disabled.record_lan_health_probe(
        "http://192.168.1.50:8080",
        200,
        r#"{"online_count":0}"#,
        now,
    );
    assert_eq!(sched_disabled.select_candidates(&req, now).len(), 3);
}

#[test]
fn single_request_short_circuits_third_same_origin_lan_503_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let hits_srv = Arc::clone(&hits);
    let stop_srv = Arc::clone(&stop);

    listener.set_nonblocking(true).unwrap();
    let srv = thread::spawn(move || {
        while !stop_srv.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    hits_srv.fetch_add(1, Ordering::SeqCst);
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf);
                    let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    let base_url = format!("http://{addr}/v1");
    let sched = make_scheduler(vec![
        free_ep("lan-1", &base_url, "m1", false),
        free_ep("lan-2", &base_url, "m2", false),
        free_ep("lan-3", &base_url, "m3", false),
    ]);
    let req = DispatchRequest::simple("ping", CostTier::FreePool);
    let cancel = AtomicBool::new(false);
    let res = sched.dispatch_openai(&req, &cancel);
    assert!(res.is_err());

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();

    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "third same-origin LAN slot must be short-circuited after 2 consecutive 503s"
    );
}

#[test]
fn sixteen_consecutive_protocol_failures_demote_proxy_despite_high_capability() {
    let sched = make_scheduler(vec![
        free_ep(
            "gpt-local-proxy",
            "http://127.0.0.1:18080/v1",
            "gpt-proxy",
            true,
        ),
        free_ep(
            "peer-ok",
            "https://peer.example.invalid/v1",
            "deepseek-chat",
            true,
        ),
    ]);
    let base_ts = 2_000_000u64;

    // Give gpt-local-proxy strong prior completed history so capability score stays high.
    for i in 0..8u64 {
        record_attempt(
            &sched,
            &format!("proxy-ok-{i}"),
            "gpt-local-proxy",
            "completed",
            None,
            None,
            base_ts + i * 100,
        );
    }
    // Followed by 16 consecutive protocol failures.
    for i in 0..16u64 {
        record_attempt(
            &sched,
            &format!("proxy-fail-{i}"),
            "gpt-local-proxy",
            "failed",
            Some("transient"),
            Some("network_error"),
            base_ts + 10_000 + i * 100,
        );
    }
    for i in 0..4u64 {
        record_attempt(
            &sched,
            &format!("peer-ok-{i}"),
            "peer-ok",
            "completed",
            None,
            None,
            base_ts + 10_000 + i * 100,
        );
    }

    let now = base_ts + 50_000;
    let req = DispatchRequest::simple("write code", CostTier::FreePool);
    let decision = sched.evaluate_online_openai_routing(&req, now);
    assert_eq!(decision.ranked[0].slot_id, "peer-ok");
    let proxy_entry = decision
        .ranked
        .iter()
        .find(|r| r.slot_id == "gpt-local-proxy")
        .expect("proxy present in decision");
    assert!(
        proxy_entry.reason.contains("protocol_unhealthy"),
        "expected protocol_unhealthy tag, got: {}",
        proxy_entry.reason
    );

    let v41_dec = sched.evaluate_v41_routing(&V41RoutingRequest::default(), now);
    assert!(v41_dec.ranked.iter().any(|s| s.slot_id == "peer-ok"));
    assert!(
        !v41_dec
            .ranked
            .iter()
            .any(|s| s.slot_id == "gpt-local-proxy"),
        "protocol_unhealthy proxy must be excluded from v41 ranked candidates"
    );
}

#[test]
fn healthy_free_writer_idle_excludes_unhealthy_domain_protocol_and_demoted_slots() {
    let sched = make_scheduler(vec![
        free_ep("healthy-one", "https://h1.example.invalid/v1", "m1", true),
        free_ep("proto-dead", "https://dead.example.invalid/v1", "m2", true),
        free_ep("domain-down", "http://192.168.1.99:8080/v1", "m3", true),
        free_ep("cooldown-slot", "https://cd.example.invalid/v1", "m4", true),
        free_ep("cap-demoted", "https://cap.example.invalid/v1", "m5", true),
    ]);
    let now = 5_000_000u64;

    // proto-dead: 16 consecutive protocol failures.
    for i in 0..16u64 {
        record_attempt(
            &sched,
            &format!("pd-{i}"),
            "proto-dead",
            "failed",
            Some("transient"),
            Some("http_503"),
            now - 10_000 + i * 100,
        );
    }
    // domain-down: LAN health probe reports online_count=0.
    sched.record_lan_health_probe(
        "http://192.168.1.99:8080",
        200,
        r#"{"online_count":0}"#,
        now,
    );
    // cooldown-slot: active cooldown window.
    sched
        .ledger
        .lock()
        .unwrap()
        .record_slot_failure("cooldown-slot", "http_503", now + 60_000, now)
        .unwrap();
    // cap-demoted: repeated empty_output capability failures.
    for i in 0..6u64 {
        record_attempt(
            &sched,
            &format!("cd-{i}"),
            "cap-demoted",
            "empty_output",
            Some("capability"),
            Some("empty_receipt"),
            now - 5_000 + i * 100,
        );
    }

    // Only healthy-one (max_concurrency=2) should be counted (NOT hardware cap 18!).
    let healthy = sched.healthy_free_writer_idle(now, true).unwrap();
    assert_eq!(healthy, 2);

    // Status report agrees.
    let status = sched.status(now).unwrap();
    assert_eq!(
        status
            .endpoints
            .iter()
            .find(|e| e.id == "healthy-one")
            .unwrap()
            .circuit_state,
        "closed"
    );
    assert_eq!(CircuitState::Closed, CircuitState::Closed);
}

#[test]
fn strict_model_rewrite_checks_allowed_models_and_respects_explicit_pin() {
    let mut ep = free_ep(
        "slot-b",
        "https://b.example.invalid/v1",
        "deepseek-chat",
        true,
    );
    ep.allowed_models = vec!["deepseek-chat".into(), "deepseek-reasoner".into()];

    // Compatible model preserved.
    assert_eq!(
        resolve_endpoint_model(Some("deepseek-reasoner"), &ep, true, false),
        "deepseek-reasoner"
    );
    // Incompatible cross-slot failover rewritten to ep.model.
    assert_eq!(
        resolve_endpoint_model(Some("gpt-4.1-mini"), &ep, true, false),
        "deepseek-chat"
    );
    // Explicit pin preserves requested model.
    assert_eq!(
        resolve_endpoint_model(Some("gpt-4.1-mini"), &ep, true, true),
        "gpt-4.1-mini"
    );
    // Flag disabled preserves requested model.
    assert_eq!(
        resolve_endpoint_model(Some("gpt-4.1-mini"), &ep, false, false),
        "gpt-4.1-mini"
    );
}

#[test]
fn record_verification_rejects_verified_ok_on_non_completed_row() {
    let sched = make_scheduler(vec![]);
    record_attempt(
        &sched,
        "req-timeout",
        "slot-a",
        "timeout",
        Some("transient"),
        Some("timeout"),
        1_000,
    );
    record_attempt(&sched, "req-ok", "slot-a", "completed", None, None, 2_000);

    let err = sched
        .record_verification(
            "req-timeout",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(10),
                baseline_tests_run: Some(10),
                verify_ms: Some(100),
            },
        )
        .expect_err("timeout row must reject verified_ok");
    assert!(matches!(
        err,
        PoolError::Store(axon_store::StoreError::InvalidStateTransition { .. })
    ));

    let ok = sched
        .record_verification(
            "req-ok",
            &StoredDispatchVerification {
                outcome: VerificationOutcome::VerifiedOk,
                failure_signature: None,
                tests_run: Some(10),
                baseline_tests_run: Some(10),
                verify_ms: Some(100),
            },
        )
        .expect("completed row accepts verified_ok");
    assert!(ok);
}
