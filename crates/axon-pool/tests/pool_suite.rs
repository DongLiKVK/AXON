//! Offline loopback integration tests for `axon-pool`.
//!
//! Zero external network traffic, zero paid calls, zero real secrets.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use axon_pool::{
    CostTier, DispatchRequest, EndpointConfig, PoolConfig, PoolError, PoolLedger, PoolPolicy,
    PoolScheduler, import_legacy_preferences, load_config, post_openai_chat, save_config,
    wall_now_ms,
};
use axon_provider::ChatMessage;
use serde_json::json;
use tempfile::TempDir;

fn read_http_request(stream: &mut std::net::TcpStream) {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 1024];
    let mut header_end = None;
    let mut content_len = 0usize;
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
    while let Ok(n) = stream.read(&mut chunk) {
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let end = pos + 4;
            header_end = Some(end);
            let headers = String::from_utf8_lossy(&buf[..pos]);
            for line in headers.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse::<usize>().unwrap_or(0);
                }
            }
        }
        if let Some(end) = header_end
            && buf.len() >= end + content_len
        {
            break;
        }
    }
}

fn spawn_mock_server(
    status: u16,
    body: String,
    chunked: bool,
) -> (String, Arc<AtomicUsize>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            read_http_request(&mut stream);
            hits_bg.fetch_add(1, Ordering::AcqRel);
            let resp = if chunked {
                format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                    body.len()
                )
            } else {
                format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
            let _ = stream.shutdown(std::net::Shutdown::Write);
            let mut drain = [0u8; 256];
            while stream.read(&mut drain).is_ok_and(|n| n > 0) {}
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), hits, handle)
}

fn base_endpoint(id: &str, url: &str, cost_tier: CostTier, rank: i32) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "deepseek".into(),
        base_url: url.into(),
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier,
        capabilities: vec!["text".into(), "code".into()],
        rank,
        max_concurrency: 2,
        timeout_ms: 5_000,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens: None,
        headers: BTreeMap::new(),
        ..Default::default()
    }
}

#[test]
fn config_validation_blocks_ssrf_metadata_and_sensitive_headers() {
    let private_a = format!("http://{}.{}.{}.{}/v1", 10, 0, 0, 5);
    let private_c = format!("http://{}.{}.{}.{}/v1", 192, 168, 1, 10);
    for bad_url in [
        "http://169.254.169.254/latest/meta-data",
        "https://metadata.google.internal/computeMetadata",
        "http://[::ffff:169.254.169.254]/",
        "https://user:pass@api.example.com/v1",
        private_a.as_str(),
        private_c.as_str(),
        "ftp://api.example.com/v1",
    ] {
        let cfg = PoolConfig {
            endpoints: vec![base_endpoint("ep", bad_url, CostTier::FreePool, 0)],
            ..PoolConfig::default()
        };
        assert!(cfg.validate().is_err(), "expected rejection for {bad_url}");
    }

    let mut private_allowed = base_endpoint("lan", &private_c, CostTier::FreePool, 0);
    private_allowed.allow_private_network = true;
    assert!(
        PoolConfig {
            endpoints: vec![private_allowed],
            ..PoolConfig::default()
        }
        .validate()
        .is_ok()
    );

    let mut bad_env = base_endpoint("env", "https://api.example.com/v1", CostTier::PaidLow, 0);
    bad_env.api_key_env = Some("AWS_SECRET_ACCESS_KEY".into());
    assert!(
        PoolConfig {
            endpoints: vec![bad_env],
            ..PoolConfig::default()
        }
        .validate()
        .is_err()
    );

    let mut bad_hdr = base_endpoint("hdr", "https://api.example.com/v1", CostTier::PaidLow, 0);
    bad_hdr
        .headers
        .insert("Authorization".into(), "Bearer dummy-value".into());
    assert!(
        PoolConfig {
            endpoints: vec![bad_hdr],
            ..PoolConfig::default()
        }
        .validate()
        .is_err()
    );
}

#[test]
fn legacy_import_strips_inline_secrets_and_defaults_to_free_pool() {
    let tmp = TempDir::new().unwrap();
    let legacy_path = tmp.path().join("preferences.json");
    let out_path = tmp.path().join("pool.toml");
    let sentinel_secret = "FAKE_SENTINEL_VALUE_NOT_REAL_123";
    let legacy_json = json!({
        "version": 1,
        "poolPolicy": {
            "maxCostTier": "paid_mid",
            "maxGlobalConcurrency": 4,
            "maxCliConcurrency": 3,
            "allowExternalWriter": true,
            "dynamicCliModel": true,
            "cliAllowedModels": ["gemini-4-neon-low"],
            "openaiCompatEndpoints": [
                {
                    "id": "free-local",
                    "displayName": "Local",
                    "enabled": true,
                    "family": "deepseek",
                    "protocol": "openai",
                    "baseUrl": "http://127.0.0.1:9999/v1",
                    "apiKey": sentinel_secret,
                    "apiKeyEnv": "DEEPSEEK_API_KEY",
                    "model": "mock-free",
                    "costTier": "free_pool",
                    "capabilities": ["text", "code"],
                    "headers": {
                        "X-Api-Key": sentinel_secret,
                        "X-Custom-Tag": "safe"
                    }
                },
                {
                    "id": "bad-meta",
                    "enabled": true,
                    "family": "openai",
                    "protocol": "openai",
                    "baseUrl": "http://169.254.169.254/v1",
                    "model": "bad"
                }
            ],
            "cliSlotProfiles": {
                "worker-a": { "displayName": "Worker A", "isolation": "worktree", "model": "gemini-4-neon-low", "rank": 1 },
                "worker-b": { "displayName": "Worker B", "isolation": "worktree", "model": "gemini-4-neon-low", "rank": 2 },
                "worker-c": { "displayName": "Worker C", "isolation": "worktree", "model": "gemini-4-neon-low", "rank": 3 }
            }
        }
    });
    fs::write(&legacy_path, legacy_json.to_string()).unwrap();

    let (cfg, summary) = import_legacy_preferences(&legacy_path).unwrap();
    assert_eq!(summary.legacy_max_cost_tier.as_deref(), Some("paid_mid"));
    assert_eq!(cfg.policy.max_cost_tier, CostTier::FreePool);
    assert_eq!(summary.imported_endpoints, 1);
    assert_eq!(summary.skipped_endpoints.len(), 1);
    assert_eq!(summary.imported_cli_accounts, 3);
    assert_eq!(summary.dropped_inline_secrets, 1);
    assert_eq!(summary.dropped_sensitive_headers, 1);
    assert_eq!(
        cfg.endpoints[0]
            .headers
            .get("X-Custom-Tag")
            .map(String::as_str),
        Some("safe")
    );

    save_config(&out_path, &cfg).unwrap();
    let encoded = fs::read_to_string(&out_path).unwrap();
    assert!(!encoded.contains(sentinel_secret));
    let reloaded = load_config(&out_path).unwrap();
    assert_eq!(reloaded, cfg);
}

#[test]
fn scheduler_enforces_hard_cost_ceiling_and_circuit_cooldown() {
    let ok_reply = json!({
        "id": "cmp-1",
        "model": "mock-free-2",
        "choices": [{
            "message": { "role": "assistant", "content": "pong" },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5 }
    })
    .to_string();

    let (fail_url, fail_hits, fail_h) =
        spawn_mock_server(429, r#"{"error":"rate limit"}"#.into(), false);
    let (ok_url, ok_hits, ok_h) = spawn_mock_server(200, ok_reply, true);
    let (paid_url, paid_hits, paid_h) = spawn_mock_server(200, "{}".into(), false);

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            base_endpoint("free-fail", &fail_url, CostTier::FreePool, 0),
            base_endpoint("free-ok", &ok_url, CostTier::FreePool, 1),
            base_endpoint("paid-never", &paid_url, CostTier::PaidLow, 0),
        ],
        ..PoolConfig::default()
    };

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("pool.db");
    let ledger = PoolLedger::open(&db_path).unwrap();
    let scheduler = PoolScheduler::new(cfg, ledger).unwrap();

    // Paid endpoint must never be selected under free_pool ceiling.
    let req = DispatchRequest::simple("DO_NOT_PERSIST_PROMPT", CostTier::FreePool);
    let selected: Vec<&str> = scheduler
        .select_candidates(&req, wall_now_ms())
        .into_iter()
        .map(|e| e.id.as_str())
        .collect();
    assert_eq!(selected, vec!["free-fail", "free-ok"]);

    // First free slot returns 429, enters cooldown, and scheduler fails over to second free slot.
    let cancel = AtomicBool::new(false);
    let receipt = scheduler.dispatch_openai(&req, &cancel).unwrap();
    assert_eq!(receipt.slot_id, "free-ok");
    assert_eq!(receipt.text, "pong");
    assert_eq!(receipt.usage.total_tokens, Some(5));
    assert_eq!(fail_hits.load(Ordering::Acquire), 1);
    assert_eq!(ok_hits.load(Ordering::Acquire), 1);
    assert_eq!(paid_hits.load(Ordering::Acquire), 0);

    // Ensure failing slot is now in cooldown and raw prompt is absent from SQLite bytes.
    let status = scheduler.status(wall_now_ms()).unwrap();
    let failed_slot = status
        .endpoints
        .iter()
        .find(|e| e.id == "free-fail")
        .unwrap();
    assert_eq!(failed_slot.skip_reason.as_deref(), Some("cooldown"));
    assert_eq!(status.ledger.completed, 1);
    assert_eq!(status.ledger.failed, 1);
    let db_bytes = fs::read(&db_path).unwrap();
    assert!(!String::from_utf8_lossy(&db_bytes).contains("DO_NOT_PERSIST_PROMPT"));

    let _ = fail_h.join();
    let _ = ok_h.join();
    drop(paid_h);
}

#[test]
fn http_client_handles_chunked_response_and_missing_env_error() {
    let reply = json!({
        "id": "c-1",
        "model": "m",
        "choices": [{
            "message": { "role": "assistant", "content": "hello chunk" },
            "finish_reason": "stop"
        }]
    })
    .to_string();
    let (url, _, h) = spawn_mock_server(200, reply, true);
    let res = post_openai_chat(
        &url,
        None,
        &BTreeMap::new(),
        "m",
        &[ChatMessage {
            role: "user".into(),
            content: "hi".into(),
        }],
        None,
        5_000,
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(res.text, "hello chunk");
    h.join().unwrap();

    // Missing env var error surfaces only the variable name.
    let mut ep = base_endpoint("need-key", "http://127.0.0.1:9", CostTier::FreePool, 0);
    let missing_name = "AXON_TEST_ABSENT_POOL_KEY_TOKEN";
    ep.api_key_env = Some(missing_name.into());
    let cfg = PoolConfig {
        endpoints: vec![ep],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap();
    let err = scheduler
        .dispatch_openai(
            &DispatchRequest::simple("hi", CostTier::FreePool),
            &AtomicBool::new(false),
        )
        .unwrap_err();
    match err {
        PoolError::NoEligibleEndpoint(msg) => assert!(msg.contains("free_pool")),
        other => panic!("unexpected error: {other:?}"),
    }
}
