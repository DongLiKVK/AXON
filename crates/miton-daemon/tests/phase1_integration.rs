//! Phase 1 integration tests for standalone `miton-daemon`:
//! - Startup orphan `slot_health` cleanup without touching `dispatch_log`
//! - Scoped Bearer authentication (`401 miton_auth_401`)
//! - OpenAI `/v1/models` & `/v1/chat/completions` with `Idempotency-Key` single-charge replay
//! - Cost-tier enforcement (`403 miton_tier_forbidden`) and budget-cap enforcement (`402 miton_budget_exceeded`)
//! - Honest usage accounting (`usage: null` when upstream omits usage)
//! - Active slot probing (`ok`, `http_503_unloaded`, `port_closed`) and auto-recovery
//! - Concurrent dual-DB writes (`miton.db` + `axon.db`) with zero `SQLITE_BUSY`

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig, save_config};
use axon_pool_transport::ledger::{DispatchStart, PoolLedger};
use axon_pool_transport::secrets::SecretStore;
use axon_store::SqliteStore;
use miton_daemon::{MitonOptions, loopback_http_request, start_miton_server};
use serde_json::{Value, json};
use tempfile::tempdir;

struct MockServer {
    port: u16,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(mode: &'static str, expected_key: Option<&'static str>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("local addr").port();
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let hits_bg = Arc::clone(&hits);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 8192];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");

                        if let Some(key) = expected_key {
                            let expected_hdr = format!("authorization: bearer {key}");
                            if !req.to_ascii_lowercase().contains(&expected_hdr) {
                                let body = br#"{"error":{"message":"invalid key"}}"#;
                                let resp = format!(
                                    "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    body.len()
                                );
                                let _ = stream.write_all(resp.as_bytes());
                                let _ = stream.write_all(body);
                                continue;
                            }
                        }

                        if mode == "503" {
                            let body = br#"{"error":{"message":"model unloaded"}}"#;
                            let resp = format!(
                                "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.write_all(body);
                            continue;
                        }

                        if first_line.starts_with("GET ") {
                            let body = br#"{"object":"list","data":[{"id":"mock-model"}]}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.write_all(body);
                            continue;
                        }

                        hits_bg.fetch_add(1, Ordering::AcqRel);
                        let body = if mode == "no_usage" {
                            json!({
                                "id": "cmpl-no-usage",
                                "object": "chat.completion",
                                "model": "mock-model",
                                "choices": [{
                                    "index": 0,
                                    "message": {"role": "assistant", "content": "hello without usage"},
                                    "finish_reason": "stop"
                                }]
                            })
                            .to_string()
                        } else {
                            json!({
                                "id": "cmpl-ok",
                                "object": "chat.completion",
                                "model": "mock-model",
                                "choices": [{
                                    "index": 0,
                                    "message": {"role": "assistant", "content": "hello from miton"},
                                    "finish_reason": "stop"
                                }],
                                "usage": {
                                    "prompt_tokens": 11,
                                    "completion_tokens": 7,
                                    "total_tokens": 18
                                }
                            })
                            .to_string()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
                        let _ = stream.write_all(body.as_bytes());
                    }
                    Err(_) => thread::sleep(Duration::from_millis(10)),
                }
            }
        });

        Self {
            port,
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        let scheme = "http";
        format!("{scheme}://127.0.0.1:{}", self.port)
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::Acquire)
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn free_closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    listener.local_addr().expect("addr").port()
}

#[test]
fn miton_gateway_auth_idempotency_budget_probe_and_orphan_pruning() {
    let dir = tempdir().expect("tempdir");
    let mock_ok = MockServer::start("ok", Some("test-miton-secret-key"));
    let mock_no_usage = MockServer::start("no_usage", None);
    let mock_503 = MockServer::start("503", None);
    let closed_port = free_closed_port();
    let scheme = "http";

    // Build pool.toml with 4 slots (healthy, no-usage, 503-unloaded, closed-port) + 1 paid slot.
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-ok".to_string(),
        display_name: "Slot OK".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: mock_ok.url(),
        api_key_env: Some("OPENAI_API_KEY".to_string()),
        model: "mock-model".to_string(),
        cost_tier: CostTier::FreePool,
        allow_private_network: true,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-no-usage".to_string(),
        display_name: "Slot No Usage".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: mock_no_usage.url(),
        api_key_env: None,
        model: "mock-no-usage".to_string(),
        cost_tier: CostTier::FreePool,
        allow_private_network: true,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-503".to_string(),
        display_name: "Slot 503".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: mock_503.url(),
        api_key_env: None,
        model: "mock-503".to_string(),
        cost_tier: CostTier::FreePool,
        allow_private_network: true,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-closed".to_string(),
        display_name: "Slot Closed".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: format!("{scheme}://127.0.0.1:{closed_port}"),
        api_key_env: None,
        model: "mock-closed".to_string(),
        cost_tier: CostTier::FreePool,
        allow_private_network: true,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-paid".to_string(),
        display_name: "Slot Paid".to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: mock_ok.url(),
        api_key_env: Some("OPENAI_API_KEY".to_string()),
        model: "mock-paid".to_string(),
        cost_tier: CostTier::PaidHigh,
        allow_private_network: true,
        ..EndpointConfig::default()
    });

    let cfg_path = dir.path().join("pool.toml");
    save_config(&cfg_path, &cfg).expect("save pool.toml");

    // Store upstream API key inside Miton's secrets.toml (never in Axon).
    let secrets_path = dir.path().join("secrets.toml");
    let secrets = SecretStore::load_or_create(secrets_path.clone()).expect("secrets");
    secrets
        .set_key("OPENAI_API_KEY", "test-miton-secret-key")
        .expect("set secret");

    // Seed miton.db with an orphan slot_health row + historical dispatch_log row.
    let db_path = dir.path().join("miton.db");
    {
        let ledger = PoolLedger::open(&db_path).expect("open ledger");
        ledger
            .record_slot_failure("lan-dead-zombie", "timeout", 9_999_999_999_999, 1_000)
            .expect("seed zombie");
        ledger
            .record_start(&DispatchStart::minimal(
                "hist-req-1",
                "http",
                "lan-dead-zombie",
                "openai",
                "legacy-model",
                "free_pool",
                1_000,
            ))
            .expect("seed dispatch_log");
    }

    let mut opts = MitonOptions::for_state_dir(dir.path().to_path_buf(), 0);
    opts.auth_token = Some("miton-scoped-token".to_string());
    let miton = start_miton_server(opts).expect("start miton");

    // 1. Health reports startup orphan cleanup = 1, and historical dispatch_log is intact.
    let (st, body) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "GET",
        "/health",
        &[],
        &[],
        Duration::from_secs(3),
    )
    .expect("health");
    assert_eq!(st, 200);
    let health: Value = serde_json::from_slice(&body).expect("health json");
    assert_eq!(health["ok"], true);
    assert_eq!(health["service"], "miton");
    assert_eq!(health["prunedOrphanSlots"], 1);
    {
        let ledger = PoolLedger::open(&db_path).expect("reopen ledger");
        assert!(!ledger.load_slot_health().expect("health").contains_key("lan-dead-zombie"));
        assert!(ledger.has_dispatch_request("hist-req-1").expect("hist dispatch"));
    }

    // 2. Unauthenticated chat request is rejected with 401 miton_auth_401.
    let req_body = serde_json::to_vec(&json!({
        "model": "slot-ok",
        "messages": [{"role": "user", "content": "ping"}]
    }))
    .unwrap();
    let (st, body) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &[("Content-Type", "application/json")],
        &req_body,
        Duration::from_secs(5),
    )
    .expect("unauth chat");
    assert_eq!(st, 401);
    let err_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err_json["error"]["code"], "miton_auth_401");

    // 3. Authenticated chat with Idempotency-Key succeeds and replays without double upstream call.
    let headers = [
        ("Content-Type", "application/json"),
        ("Authorization", "Bearer miton-scoped-token"),
        ("X-Synoe-Caller", "axon-test"),
        ("X-Synoe-Job-Id", "job-42"),
        ("X-Synoe-Cost-Tier", "free_pool"),
        ("X-Synoe-Budget-Cap", "1"),
        ("Idempotency-Key", "idem-key-1"),
    ];
    let (st1, body1) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &headers,
        &req_body,
        Duration::from_secs(5),
    )
    .expect("chat 1");
    assert_eq!(st1, 200);
    let r1: Value = serde_json::from_slice(&body1).unwrap();
    assert_eq!(r1["x_miton_slot_id"], "slot-ok");
    assert_eq!(r1["x_miton_cost_tier"], "free_pool");
    assert_eq!(r1["x_miton_idempotent_replay"], false);
    assert_eq!(r1["x_miton_usage_known"], true);
    assert_eq!(r1["usage"]["total_tokens"], 18);
    assert_eq!(mock_ok.hits(), 1);

    // Repeat with same Idempotency-Key -> replayed, upstream hits stay 1, no 402 budget error.
    let (st2, body2) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &headers,
        &req_body,
        Duration::from_secs(5),
    )
    .expect("chat 2 replay");
    assert_eq!(st2, 200);
    let r2: Value = serde_json::from_slice(&body2).unwrap();
    assert_eq!(r2["x_miton_receipt_id"], r1["x_miton_receipt_id"]);
    assert_eq!(r2["x_miton_idempotent_replay"], true);
    assert_eq!(mock_ok.hits(), 1);

    // 4. New Idempotency-Key with same caller exceeding budget cap=1 -> 402 miton_budget_exceeded.
    let headers_over_budget = [
        ("Content-Type", "application/json"),
        ("Authorization", "Bearer miton-scoped-token"),
        ("X-Synoe-Caller", "axon-test"),
        ("X-Synoe-Budget-Cap", "1"),
        ("Idempotency-Key", "idem-key-2"),
    ];
    let (st_budget, body_budget) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &headers_over_budget,
        &req_body,
        Duration::from_secs(5),
    )
    .expect("over budget");
    assert_eq!(st_budget, 402);
    let err_budget: Value = serde_json::from_slice(&body_budget).unwrap();
    assert_eq!(err_budget["error"]["code"], "miton_budget_exceeded");

    // 5. Escalating beyond policy max_cost_tier -> 403 miton_tier_forbidden.
    let headers_paid = [
        ("Content-Type", "application/json"),
        ("Authorization", "Bearer miton-scoped-token"),
        ("X-Synoe-Caller", "other-caller"),
        ("X-Synoe-Cost-Tier", "paid_high"),
    ];
    let (st_tier, body_tier) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &headers_paid,
        &req_body,
        Duration::from_secs(5),
    )
    .expect("tier forbidden");
    assert_eq!(st_tier, 403);
    let err_tier: Value = serde_json::from_slice(&body_tier).unwrap();
    assert_eq!(err_tier["error"]["code"], "miton_tier_forbidden");

    // 6. Upstream omitting usage -> usage is null and x_miton_usage_known is false (never fake 0).
    let no_usage_body = serde_json::to_vec(&json!({
        "model": "slot-no-usage",
        "messages": [{"role": "user", "content": "ping"}]
    }))
    .unwrap();
    let (st_nu, body_nu) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "POST",
        "/v1/chat/completions",
        &[
            ("Content-Type", "application/json"),
            ("Authorization", "Bearer miton-scoped-token"),
            ("X-Synoe-Caller", "usage-tester"),
        ],
        &no_usage_body,
        Duration::from_secs(5),
    )
    .expect("no usage chat");
    assert_eq!(st_nu, 200);
    let r_nu: Value = serde_json::from_slice(&body_nu).unwrap();
    assert!(r_nu["usage"].is_null());
    assert_eq!(r_nu["x_miton_usage_known"], false);

    // 7. Active slot probing classifies ok, http_503_unloaded, and port_closed.
    for (slot_id, expected_class, expected_healthy) in [
        ("slot-ok", "ok", true),
        ("slot-503", "http_503_unloaded", false),
        ("slot-closed", "port_closed", false),
    ] {
        let (st_p, body_p) = loopback_http_request(
            "127.0.0.1",
            miton.port(),
            "POST",
            &format!("/api/slots/{slot_id}/probe"),
            &[],
            b"{}",
            Duration::from_secs(5),
        )
        .expect("probe");
        assert_eq!(st_p, 200);
        let pj: Value = serde_json::from_slice(&body_p).unwrap();
        assert_eq!(pj["probe"]["classification"], expected_class);
        assert_eq!(pj["probe"]["healthy"], expected_healthy);
    }

    // 8. Compute read endpoint & usage endpoint succeed from miton.db.
    let (st_c, body_c) = loopback_http_request(
        "127.0.0.1",
        miton.port(),
        "GET",
        "/v1/compute/overview",
        &[],
        &[],
        Duration::from_secs(3),
    )
    .expect("compute overview");
    assert_eq!(st_c, 200);
    let cj: Value = serde_json::from_slice(&body_c).unwrap();
    assert_eq!(cj["service"], "miton");

    miton.shutdown();
}

#[test]
fn dual_db_concurrent_writes_have_zero_sqlite_busy() {
    let dir = tempdir().expect("tempdir");
    let miton_db = dir.path().join("miton.db");
    let axon_db = dir.path().join("axon.db");

    let m_path = miton_db.clone();
    let a_path = axon_db.clone();

    let t_miton = thread::spawn(move || {
        let store = SqliteStore::open(&m_path).expect("open miton.db");
        for i in 0..40u64 {
            store
                .record_slot_ok(&format!("slot-{}", i % 4), 10_000 + i)
                .expect("miton slot_health write must not SQLITE_BUSY");
        }
    });

    let t_axon = thread::spawn(move || {
        let store = SqliteStore::open(&a_path).expect("open axon.db");
        for i in 0..40u64 {
            store
                .record_negative_result(&axon_store::NewNegativeResult {
                    run_id: Some("run-concurrent"),
                    logical_task_id: Some("lt-concurrent"),
                    repo_baseline: "base",
                    patch_sha256: &format!("sha-{i}"),
                    failure_stage: "verify",
                    failure_class: "test",
                    failure_signature: &format!("sig-{i}"),
                    summary: "concurrent axon write",
                    slot_id: Some("slot-0"),
                    created_at_ms: 20_000 + i,
                })
                .expect("axon negative_results write must not SQLITE_BUSY");
        }
    });

    t_miton.join().expect("miton thread");
    t_axon.join().expect("axon thread");

    let m_check = SqliteStore::open(&miton_db).expect("verify miton.db");
    assert_eq!(m_check.load_slot_health().expect("load").len(), 4);
    let a_check = SqliteStore::open(&axon_db).expect("verify axon.db");
    assert_eq!(
        a_check
            .recent_negative_results("lt-concurrent", 50)
            .expect("load")
            .len(),
        40
    );
}
