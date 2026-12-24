//! Integration tests for Ingraham-hardening upgrades (Tasks 1 & 2):
//! - multi-vendor cached token extraction persisted alongside finish_reason
//! - `max_output_tokens` config validation, backward-compatible TOML loading, and routing skip reason
//! - `finish_reason == "length"` fail-closed handling, capability demotion, and `allow_truncated` opt-in

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;
use std::thread;

use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, PoolConfig, PoolError,
    PoolLedger, PoolPolicy, PoolScheduler, wall_now_ms,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn spawn_sequence_server(responses: Vec<Value>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for body_val in responses {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
            if content_len > 0 {
                let mut body = vec![0u8; content_len];
                let _ = reader.read_exact(&mut body);
            }
            let payload = body_val.to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

fn make_ep(id: &str, url: &str, rank: i32, max_output_tokens: Option<u32>) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: "test".into(),
        base_url: url.into(),
        api_key_env: None,
        model: format!("model-{id}"),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank,
        max_concurrency: 2,
        timeout_ms: 5_000,
        allow_private_network: false,
        supports_tools: false,
        max_output_tokens,
        headers: Default::default(),
        ..Default::default()
    }
}

#[test]
fn legacy_pool_toml_loads_and_zero_max_output_tokens_is_rejected() {
    let legacy_toml = r#"
schema_version = 1

[policy]
max_cost_tier = "free_pool"

[[endpoints]]
id = "ep-legacy"
family = "openai"
base_url = "http://127.0.0.1:9999/v1"
model = "mock-model"

[[cli_accounts]]
account = "cli-legacy"
model = "auto"
"#;
    let cfg: PoolConfig = toml::from_str(legacy_toml).unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.endpoints[0].max_output_tokens, None);
    assert_eq!(cfg.cli_accounts[0].max_output_tokens, None);

    let mut bad_ep = cfg.clone();
    bad_ep.endpoints[0].max_output_tokens = Some(0);
    assert!(bad_ep.validate().is_err());

    let mut bad_cli = cfg;
    bad_cli.cli_accounts[0].max_output_tokens = Some(0);
    assert!(bad_cli.validate().is_err());
}

#[test]
fn max_tokens_request_skips_short_output_slot_with_skip_reason() {
    let dir = TempDir::new().unwrap();
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            make_ep("short-8k", "http://127.0.0.1:9101", 0, Some(8_000)),
            make_ep("long-32k", "http://127.0.0.1:9102", 10, Some(32_000)),
            make_ep("unset-cap", "http://127.0.0.1:9103", 20, None),
        ],
        ..PoolConfig::default()
    };
    let scheduler =
        PoolScheduler::new(cfg, PoolLedger::open(&dir.path().join("pool.db")).unwrap()).unwrap();
    let mut req = DispatchRequest::simple("write long code", CostTier::FreePool);
    req.max_tokens = Some(16_000);
    let decision = scheduler.evaluate_online_openai_routing(&req, wall_now_ms());
    assert_eq!(decision.selected().unwrap().slot_id, "long-32k");
    assert!(decision.ranked.iter().all(|r| r.slot_id != "short-8k"));
    assert!(
        decision
            .skipped
            .iter()
            .any(|s| s.slot_id == "short-8k" && s.skip_reason == "output_limit_exceeded"),
        "expected output_limit_exceeded skip, got {:?}",
        decision.skipped
    );

    let mut req_min = DispatchRequest::simple("write long code", CostTier::FreePool);
    req_min.min_output_tokens = Some(16_000);
    let dec_min = scheduler.evaluate_online_openai_routing(&req_min, wall_now_ms());
    assert!(dec_min.ranked.iter().all(|r| r.slot_id != "short-8k"));
}

#[test]
fn truncated_finish_reason_is_fail_closed_demotes_slot_and_persists_cached_usage() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("trunc.db");
    let (url_trunc, s_trunc) = spawn_sequence_server(vec![
        json!({
            "id": "t1",
            "model": "model-shorty",
            "choices": [{"message": {"content": "partial 1"}, "finish_reason": "length"}],
            "usage": {"prompt_cache_hit_tokens": 50, "prompt_cache_miss_tokens": 30, "completion_tokens": 100, "total_tokens": 180}
        }),
        json!({
            "id": "t2",
            "model": "model-shorty",
            "choices": [{"message": {"content": "partial 2"}, "finish_reason": "length"}],
            "usage": {"prompt_tokens": 100, "prompt_tokens_details": {"cached_tokens": 40}, "completion_tokens": 100, "total_tokens": 200}
        }),
        json!({
            "id": "t3",
            "model": "model-shorty",
            "choices": [{"message": {"content": "partial 3"}, "finish_reason": "length"}],
            "usage": {"prompt_tokens": 90, "cache_read_input_tokens": 30, "completion_tokens": 100, "total_tokens": 190}
        }),
        json!({
            "id": "t4",
            "model": "model-shorty",
            "choices": [{"message": {"content": "partial allowed"}, "finish_reason": "length"}],
            "usage": {"prompt_tokens": 60, "completion_tokens": 20, "total_tokens": 80}
        }),
    ]);
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![make_ep("shorty", &url_trunc, 0, None)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, PoolLedger::open(&db_path).unwrap()).unwrap();
    let cancel = AtomicBool::new(false);

    for i in 0..3 {
        let mut req = DispatchRequest::simple(format!("long task {i}"), CostTier::FreePool);
        let id = req.request_id.clone();
        req.budget = Some(DispatchBudgetSpec::logical_default(&id));
        let err = scheduler.dispatch_openai(&req, &cancel).unwrap_err();
        assert!(
            matches!(err, PoolError::OutputTruncated { .. }),
            "expected OutputTruncated, got {err:?}"
        );
    }

    // Check status profile: 3 capability truncation failures -> demoted, 0 effective completed!
    let status = scheduler.status(wall_now_ms()).unwrap();
    let ep_status = &status.endpoints[0];
    let profile = ep_status.profile.as_ref().unwrap();
    assert_eq!(profile.effective_completed_count, 0);
    assert_eq!(profile.capability_failure_count, 3);
    assert_eq!(profile.transient_failure_count, 0);
    assert!(profile.capability_demoted);
    assert!(!profile.in_cooldown);

    // Check ledger rows & three-segment summary.
    assert_eq!(status.ledger.truncated_outputs, 3);
    assert_eq!(status.ledger.capability_failures, 3);
    assert_eq!(status.ledger.completed, 0);
    assert_eq!(status.ledger.failed, 3);
    // Uncached: (80-50) + (100-40) + (90-30) = 30 + 60 + 60 = 150
    // Cached:   50 + 40 + 30 = 120
    // Completion: 100 + 100 + 100 = 300
    assert_eq!(status.ledger.uncached_prompt_tokens, Some(150));
    assert_eq!(status.ledger.cached_prompt_tokens, Some(120));
    assert_eq!(status.ledger.completion_tokens, Some(300));
    assert_eq!(status.ledger.token_breakdown.known_cache_split_rows, 3);
    assert_eq!(status.ledger.token_breakdown.unknown_cache_split_rows, 0);

    // Explicit allow_truncated: true allows the 4th truncated response through as completed.
    let mut req_allow = DispatchRequest::simple("allow partial", CostTier::FreePool);
    req_allow.allow_truncated = true;
    let receipt = scheduler.dispatch_openai(&req_allow, &cancel).unwrap();
    assert_eq!(receipt.finish_reason, "length");
    assert_eq!(receipt.text, "partial allowed");

    s_trunc.join().unwrap();
}
