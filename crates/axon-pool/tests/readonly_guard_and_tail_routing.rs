//! Integration tests for ledger-backed v4.1 tail-latency routing and the
//! `axon_dispatch(role="readonly")` no-disk-tools warning guard.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use axon_pool::config::{CliAccountConfig, CostTier, EndpointConfig, PoolConfig};
use axon_pool::ledger::{DispatchFinish, DispatchStart, PoolLedger, StageTimings};
use axon_pool::{
    CliDriver, DaemonHardeningConfig, DaemonOptions, PoolScheduler, spawn_daemon_with_hardening,
};
use axon_provider::mockllm::{MockLlmServer, MockStep};
use axon_router::{RunMode, TaskRisk, V41RoutingRequest};
use serde_json::{Value, json};
use tempfile::TempDir;

fn raw_mcp(port: u16, body: &Value) -> Value {
    let payload = serde_json::to_vec(body).unwrap();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    serde_json::from_slice(&raw[split + 4..]).unwrap()
}

fn call_tool(port: u16, id: u64, name: &str, args: Value) -> Value {
    let rpc = raw_mcp(
        port,
        &json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }),
    );
    let text = rpc["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

fn record_sample(
    ledger: &PoolLedger,
    req_id: &str,
    slot_id: &str,
    status: &str,
    failure_reason: Option<&str>,
    latency_ms: u64,
    ts_ms: u64,
) {
    ledger
        .record_start(&DispatchStart {
            request_id: req_id,
            backend_kind: "cli",
            slot_id,
            family: "gemini",
            model: "gemini-test",
            cost_tier: "free_pool",
            created_at_ms: ts_ms,
            run_id: None,
            logical_task_id: None,
            task_id: None,
            attempt_id: None,
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
            task_profile_key: Some("readonly"),
        })
        .unwrap();
    ledger
        .record_finish(&DispatchFinish {
            request_id: req_id,
            status,
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cached_prompt_tokens: None,
            finish_reason: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: failure_reason,
            finished_at_ms: ts_ms + latency_ms,
            empty_output: false,
            failure_class: failure_reason.map(|_| "transient"),
            failure_reason,
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
}

#[test]
fn scheduler_v41_routing_demotes_high_p95_cli_slot_from_ledger_observations() {
    let mut cfg = PoolConfig::default();
    cfg.cli_accounts.push(CliAccountConfig {
        account: "slot-c".into(),
        display_name: "slot-c".into(),
        enabled: true,
        model: "gemini-4-neon-low".into(),
        isolation: "readonly".into(),
        max_concurrency: 1,
        rank: 1,
        pool_tier: Some(axon_router::PoolTier::Workhorse),
        billing: Some(axon_router::BillingKind::FreeCredits),
        ..CliAccountConfig::default()
    });
    cfg.cli_accounts.push(CliAccountConfig {
        account: "slot-a".into(),
        display_name: "slot-a".into(),
        enabled: true,
        model: "gemini-4-neon-low".into(),
        isolation: "readonly".into(),
        max_concurrency: 1,
        rank: 10,
        pool_tier: Some(axon_router::PoolTier::Workhorse),
        billing: Some(axon_router::BillingKind::FreeCredits),
        ..CliAccountConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "paid-fast".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "https://example.invalid/v1".into(),
        api_key_env: None,
        model: "gpt-paid".into(),
        cost_tier: CostTier::PaidLow,
        pool_tier: Some(axon_router::PoolTier::Workhorse),
        billing: Some(axon_router::BillingKind::Payg),
        ..EndpointConfig::default()
    });

    let ledger = PoolLedger::open_in_memory().unwrap();
    for i in 0..6u64 {
        let is_timeout = i < 2;
        record_sample(
            &ledger,
            &format!("slot-c-{i}"),
            "cli:slot-c",
            if is_timeout { "timeout" } else { "completed" },
            is_timeout.then_some("timeout"),
            85_000 + i * 1_000,
            1_000 + i,
        );
    }
    for i in 0..6u64 {
        record_sample(
            &ledger,
            &format!("slot-a-{i}"),
            "cli:slot-a",
            "completed",
            None,
            5_000 + i * 500,
            1_000 + i,
        );
    }

    let sched = PoolScheduler::with_cli_driver(cfg, ledger, CliDriver::discover(None)).unwrap();
    let req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 13,
        ..Default::default()
    };
    let decision = sched.evaluate_v41_routing(&req, 10_000);
    let ids: Vec<&str> = decision.ranked.iter().map(|s| s.slot_id.as_str()).collect();
    assert_eq!(ids, vec!["cli:slot-a", "cli:slot-c", "paid-fast"]);
    assert!(decision.ranked[1].reason.contains("tail_demoted=true"));
}

#[test]
fn daemon_mcp_readonly_schema_and_non_blocking_disk_tool_warnings() {
    let mock = MockLlmServer::start(
        (1..=4)
            .map(|i| MockStep::OpenAiChat {
                model: "mock-model".into(),
                stream: false,
                chunks: vec![format!("ok-{i}")],
                reasoning: None,
                tool_calls: vec![],
                usage: Some(axon_provider::mockllm::MockUsage {
                    prompt_tokens: 10,
                    completion_tokens: 2,
                    cached_tokens: 0,
                }),
                truncate_after_chunks: None,
                delay_before_first_byte_ms: 0,
            })
            .collect(),
    )
    .unwrap();

    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(EndpointConfig {
        id: "mock-free".into(),
        enabled: true,
        family: "openai".into(),
        base_url: mock.base_url(),
        api_key_env: None,
        model: "mock-model".into(),
        cost_tier: CostTier::FreePool,
        ..EndpointConfig::default()
    });
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let daemon = spawn_daemon_with_hardening(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: tmp.path().join("pool.toml"),
            db_path: db,
            allow_writer: false,
            probe_on_start: false,
            inline_utf16_limit: 8000,
            mcp_token: None,
        },
        sched,
        Default::default(),
        DaemonHardeningConfig {
            restricted_scopes: vec![],
            enforce_sandbox_probe: false,
            sandbox_probe_hook: None,
        },
    )
    .unwrap();
    let port = daemon.port();

    // 1. tools/list advertises no-disk-tools guidance and warnings outputSchema field.
    let tools_rpc = raw_mcp(
        port,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
    );
    let tools = tools_rpc["result"]["tools"].as_array().unwrap();
    let dispatch_tool = tools
        .iter()
        .find(|t| t["name"] == "axon_dispatch")
        .expect("axon_dispatch spec");
    let desc = dispatch_tool["description"].as_str().unwrap();
    assert!(desc.contains("NO disk/file-reading tools"), "desc={desc}");
    assert!(desc.contains("referenceFiles"));
    assert!(desc.contains("contextSymbols"));
    assert!(dispatch_tool["outputSchema"]["properties"]["warnings"].is_object());

    // 2. Local path reference without referenceFiles / contextSymbols succeeds WITH warning.
    let warned = call_tool(
        port,
        2,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "async": false,
            "prompt": "Please inspect crates/axon-pool/src/scheduler/routing.rs and summarize tail scoring."
        }),
    );
    assert_eq!(warned["ok"], true);
    let w_arr = warned["warnings"].as_array().expect("warnings on response");
    assert!(!w_arr.is_empty());
    assert!(w_arr[0].as_str().unwrap().contains("referenceFiles"));
    assert_eq!(warned["job"]["result"]["readonlyDiskTools"], false);
    assert!(warned["job"]["result"]["warnings"].as_array().is_some());

    // 3. Pure Q&A with URL, HTTP/1.1, and P50/P95 prose emits NO warning.
    let clean_qa = call_tool(
        port,
        3,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "async": false,
            "prompt": "Explain HTTP/1.1 keep-alive and P50/P95 latency using https://example.com/docs as context."
        }),
    );
    assert_eq!(clean_qa["ok"], true);
    assert!(clean_qa.get("warnings").is_none(), "unexpected: {clean_qa}");
    assert!(clean_qa["job"]["result"].get("warnings").is_none());

    // 4. Path reference WITH referenceFiles emits NO warning.
    let with_ref = call_tool(
        port,
        4,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "async": false,
            "referenceFiles": ["crates/axon-pool/src/scheduler/routing.rs"],
            "prompt": "Inspect crates/axon-pool/src/scheduler/routing.rs and summarize."
        }),
    );
    assert_eq!(with_ref["ok"], true);
    assert!(with_ref.get("warnings").is_none(), "unexpected: {with_ref}");

    // 5. Path reference WITH contextSymbols emits NO warning.
    let with_sym = call_tool(
        port,
        5,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "async": false,
            "contextSymbols": ["rank_online_slots"],
            "prompt": "Inspect crates/axon-router/src/online.rs around rank_online_slots."
        }),
    );
    assert_eq!(with_sym["ok"], true);
    assert!(with_sym.get("warnings").is_none(), "unexpected: {with_sym}");
}
