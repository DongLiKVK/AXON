//! Round 4 end-to-end test proving `axon-pool` persists identical `prefix_hash`/`prefix_bytes`
//! across multi-turn retries into unified `dispatch_log` and sends byte-identical `messages[0]`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::thread;

use axon_pool::{
    CostTier, DispatchBudgetSpec, DispatchRequest, EndpointConfig, PoolConfig, PoolLedger,
    PoolPolicy, PoolScheduler,
};
use axon_store::SqliteStore;
use serde_json::{Value, json};
use tempfile::TempDir;

#[test]
fn pool_dispatches_persist_stable_prefix_hash_and_wire_system_prefix_across_retries() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("prefix.db");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}");
    let seen_prefixes = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_bg = Arc::clone(&seen_prefixes);

    let server = thread::spawn(move || {
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            reader.read_exact(&mut body).unwrap();
            let doc: Value = serde_json::from_slice(&body).unwrap();
            let sys = doc["messages"][0]["content"].as_str().unwrap().to_string();
            seen_bg.lock().unwrap().push(sys);
            let resp = json!({
                "model": "mock",
                "choices": [{"message": {"content": "ok"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 2, "total_tokens": 22, "cost_unit": "pool_logical_units", "cost_amount": 1}
            })
            .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp.len(),
                resp
            )
            .unwrap();
        }
    });

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            ..PoolPolicy::default()
        },
        endpoints: vec![EndpointConfig {
            id: "pfx-ep".into(),
            display_name: "pfx-ep".into(),
            enabled: true,
            family: "test".into(),
            base_url: url,
            api_key_env: None,
            model: "mock".into(),
            allowed_models: vec![],
            cost_tier: CostTier::FreePool,
            capabilities: vec![],
            rank: 0,
            max_concurrency: 2,
            timeout_ms: 5_000,
            allow_private_network: false,
            supports_tools: false,
            max_output_tokens: None,
            headers: Default::default(),
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(cfg, PoolLedger::open(&db_path).unwrap()).unwrap();
    let frozen =
        "FROZEN SYSTEM CONSTRAINTS\n<context path=\"src/lib.rs\">\npub fn x() {}\n</context>\n";
    let suffixes = [
        "Initial task description.",
        "Retry 1: compile failed at line 12.",
        "Follow-up: confirm boundary behavior.",
    ];
    let mut receipts = Vec::new();
    for (i, suffix) in suffixes.iter().enumerate() {
        let mut req = DispatchRequest::with_frozen_prefix(frozen, *suffix, CostTier::FreePool);
        req.request_id = format!("pfx_req_{i}");
        req.logical_task_id = Some("lt_prefix".into());
        req.budget = Some(DispatchBudgetSpec {
            run_id: "run_prefix".into(),
            logical_task_id: "lt_prefix".into(),
            task_id: format!("task_prefix_{i}"),
            budget_unit: "pool_logical_units".into(),
            is_real_currency: false,
            initial_budget: 100,
            reserve_amount: 10,
        });
        receipts.push(
            scheduler
                .dispatch_openai(&req, &AtomicBool::new(false))
                .unwrap(),
        );
    }
    server.join().unwrap();

    let captured = seen_prefixes.lock().unwrap();
    assert_eq!(captured.len(), 3);
    assert_eq!(captured[0], frozen);
    assert_eq!(captured[1], frozen);
    assert_eq!(captured[2], frozen);

    let h0 = receipts[0].prefix_hash.as_deref().unwrap();
    assert_eq!(receipts[1].prefix_hash.as_deref(), Some(h0));
    assert_eq!(receipts[2].prefix_hash.as_deref(), Some(h0));
    assert_eq!(receipts[0].prefix_bytes, frozen.len() as u64);

    let ro = SqliteStore::open_read_only(&db_path).unwrap();
    let rows = ro.query_dispatch_logs_for_run("run_prefix").unwrap();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(row.prefix_hash.as_deref(), Some(h0));
        assert_eq!(row.prefix_bytes, frozen.len() as u64);
    }
    let rv = ro.replay_verify("run_prefix").unwrap();
    assert!(rv.ok, "mismatches: {:?}", rv.mismatches);
}
