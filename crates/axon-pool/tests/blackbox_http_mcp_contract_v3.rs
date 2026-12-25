//! Wave 2.6 black-box HTTP/SSE & MCP JSON-RPC 2.0 contract test suite against live daemon + `mockllm`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use axon_pool::{
    DaemonHardeningConfig, DaemonOptions, PoolConfig, PoolLedger, PoolScheduler,
    spawn_daemon_with_hardening,
};
use axon_provider::mockllm::{MockLlmServer, MockStep};
use serde_json::{Value, json};
use tempfile::TempDir;

fn raw_http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, String) {
    let payload = body.unwrap_or("").as_bytes();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(payload).unwrap();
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
    let body_str = String::from_utf8_lossy(&raw[split + 4..]).into_owned();
    (status, body_str)
}

#[test]
fn blackbox_http_sse_and_mcp_contract_suite() {
    let _mock = MockLlmServer::start(vec![MockStep::ModelsList {
        models: vec!["mock-a".into()],
    }])
    .unwrap();
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("ledger.sqlite");
    let sched = Arc::new(
        PoolScheduler::new(PoolConfig::default(), PoolLedger::open(&db).unwrap()).unwrap(),
    );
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

    // 1. Health & Status & Jobs HTTP endpoints
    let (st, health) = raw_http(port, "GET", "/health", &[], None);
    assert_eq!(st, 200);
    let hjson: Value = serde_json::from_str(&health).unwrap();
    assert_eq!(hjson["ok"], true);

    let (st, status_body) = raw_http(port, "GET", "/api/status", &[], None);
    assert_eq!(st, 200);
    assert!(serde_json::from_str::<Value>(&status_body).unwrap()["ok"] == true);

    let (st, jobs_body) = raw_http(port, "GET", "/api/jobs?limit=10", &[], None);
    assert_eq!(st, 200);
    assert_eq!(
        serde_json::from_str::<Value>(&jobs_body).unwrap()["ok"],
        true
    );

    // 2. MCP JSON-RPC 2.0 contract: initialize, notification 202, ping, tools/list, parse/method errors
    let (st, init_s) = raw_http(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "bb", "version": "1"}}
        }).to_string()),
    );
    assert_eq!(st, 200);
    let init_v: Value = serde_json::from_str(&init_s).unwrap();
    assert_eq!(init_v["result"]["serverInfo"]["name"], "axon-pool-daemon");

    let (st, _) = raw_http(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})
                .to_string(),
        ),
    );
    assert_eq!(st, 202);

    let (st, ping_s) = raw_http(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(&json!({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}}).to_string()),
    );
    assert_eq!(st, 200);
    assert!(serde_json::from_str::<Value>(&ping_s).unwrap()["result"].is_object());

    let (st, bad_json) = raw_http(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some("{not-json"),
    );
    assert_eq!(st, 200);
    assert_eq!(
        serde_json::from_str::<Value>(&bad_json).unwrap()["error"]["code"],
        -32700
    );

    let (st, bad_method) = raw_http(
        port,
        "POST",
        "/mcp",
        &[("Content-Type", "application/json")],
        Some(
            &json!({"jsonrpc": "2.0", "id": 9, "method": "nope/method", "params": {}}).to_string(),
        ),
    );
    assert_eq!(st, 200);
    assert_eq!(
        serde_json::from_str::<Value>(&bad_method).unwrap()["error"]["code"],
        -32601
    );

    // 3. Unauthorized cancel & archive rejected
    let (st, _) = raw_http(
        port,
        "POST",
        "/api/jobs/job_missing/cancel",
        &[],
        Some("{}"),
    );
    assert_eq!(st, 401);
    let (st, _) = raw_http(
        port,
        "POST",
        "/api/jobs/job_missing/archive",
        &[],
        Some("{}"),
    );
    assert_eq!(st, 401);

    // 4. Mission SSE stream emits initial `event: snapshot` frame
    let mut sse = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sse.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sse.write_all(
        format!("GET /api/missions/events?limit=5 HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAccept: text/event-stream\r\n\r\n").as_bytes()
    ).unwrap();
    let mut reader = BufReader::new(sse);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).unwrap();
    assert!(status_line.contains("200"), "{status_line}");
    let mut saw_snapshot = false;
    for _ in 0..12 {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        if line.contains("event: snapshot") {
            saw_snapshot = true;
            break;
        }
    }
    assert!(
        saw_snapshot,
        "SSE stream did not emit initial snapshot event"
    );
}
