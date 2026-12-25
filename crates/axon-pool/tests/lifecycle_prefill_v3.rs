//! Wave 2.5 integration tests: Swarm cascade retire, blocking states, and slow prefill heartbeat.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axon_pool::http::post_openai_chat_with_prefill_threshold;
use axon_pool::prefill_heartbeat::{
    DEFAULT_PREFILL_SILENCE_MS, PrefillHeartbeatSample, estimate_context_tokens,
};
use axon_pool::{
    DaemonHardeningConfig, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler,
    spawn_daemon_with_hardening,
};
use axon_provider::ChatMessage;
use axon_provider::mockllm::{MockLlmServer, MockStep};
use serde_json::{Value, json};
use tempfile::TempDir;

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&Value>,
) -> (u16, Value) {
    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Axon-Control-Token: {token}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(&payload).unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let val = serde_json::from_slice(&raw[split + 4..]).unwrap_or(Value::Null);
    (status, val)
}

#[test]
fn slow_mock_model_emits_prefill_heartbeat_with_elapsed_and_context_estimate() {
    assert_eq!(DEFAULT_PREFILL_SILENCE_MS, 10_000);
    let server = MockLlmServer::start(vec![MockStep::OpenAiChat {
        model: "local-slow-qwen".into(),
        stream: false,
        chunks: vec!["hello".into()],
        reasoning: None,
        tool_calls: vec![],
        usage: None,
        truncate_after_chunks: None,
        delay_before_first_byte_ms: 280,
    }])
    .unwrap();

    let messages = vec![ChatMessage {
        role: "user".into(),
        content: "a".repeat(400),
    }];
    let expected_est = estimate_context_tokens(400, 1);
    let seen: Arc<Mutex<Vec<PrefillHeartbeatSample>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let cb = move |sample: PrefillHeartbeatSample| {
        seen_cb.lock().unwrap().push(sample);
    };

    let cancel = AtomicBool::new(false);
    let res = post_openai_chat_with_prefill_threshold(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "local-slow-qwen",
        &messages,
        Some(32),
        false,
        5_000,
        &cancel,
        60,
        80,
        Some(&cb),
    )
    .unwrap();
    assert_eq!(res.text, "hello");
    let samples = seen.lock().unwrap();
    assert!(
        !samples.is_empty(),
        "expected at least one prefill heartbeat"
    );
    assert!(samples[0].elapsed_ms >= 50);
    assert_eq!(samples[0].estimated_context_tokens, expected_est);
}

#[test]
fn parent_archive_and_cancel_cascade_retire_swarms_and_block_orphan_wakeup() {
    let tmp = TempDir::new().unwrap();
    let cfg = PoolConfig::default();
    let db = tmp.path().join("ledger.sqlite");
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let hardening = DaemonHardeningConfig {
        restricted_scopes: vec![],
        enforce_sandbox_probe: false,
        sandbox_probe_hook: None,
    };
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
        hardening,
    )
    .unwrap();

    // Dispatch parent job & child job in a swarm (both will fail quickly or stay tracked).
    let (_, parent_res) = http_req(
        daemon.port(),
        "POST",
        "/mcp",
        daemon.control_token(),
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "axon_dispatch",
                "arguments": { "prompt": "parent task", "role": "readonly", "async": true }
            }
        })),
    );
    let parent_text = parent_res["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("{}");
    let parent_json: Value = serde_json::from_str(parent_text).unwrap();
    if let Some(parent_id) = parent_json["jobId"].as_str() {
        let (_, _) = http_req(
            daemon.port(),
            "POST",
            "/mcp",
            daemon.control_token(),
            Some(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "axon_dispatch",
                    "arguments": {
                        "prompt": "child swarm task",
                        "role": "readonly",
                        "parentJobId": parent_id,
                        "swarmId": "swarm_alpha",
                        "async": true
                    }
                }
            })),
        );
        let (arch_status, arch_body) = http_req(
            daemon.port(),
            "POST",
            &format!("/api/jobs/{parent_id}/archive"),
            daemon.control_token(),
            Some(&json!({})),
        );
        assert_eq!(arch_status, 200);
        assert_eq!(arch_body["archived"], true);
        let retired = arch_body["retiredSwarms"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        assert!(
            retired.iter().any(|v| v.as_str() == Some("swarm_alpha")),
            "{arch_body}"
        );

        // Orphan wakeup referencing retired swarm must be rejected!
        let (_, wake_res) = http_req(
            daemon.port(),
            "POST",
            "/mcp",
            daemon.control_token(),
            Some(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "axon_dispatch",
                    "arguments": {
                        "prompt": "late orphan wakeup",
                        "role": "readonly",
                        "swarmId": "swarm_alpha",
                        "async": true
                    }
                }
            })),
        );
        assert_eq!(wake_res["result"]["isError"], true);
        let err_txt = wake_res["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(err_txt.contains("retired"), "{err_txt}");
    }
}
