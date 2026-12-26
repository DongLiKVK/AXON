//! End-to-end integration tests for `GET /api/usage/calls`, `GET /api/usage/summary`,
//! strict L0 redaction, pagination/aggregation edge cases, and Soma-compatible loopback
//! Best-of-N race + parallel isolated worktree writer dispatch telemetry.

use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, DispatchFinish, DispatchStart,
    EndpointConfig, HostResourceSnapshot, PoolConfig, PoolLedger, PoolPolicy, PoolScheduler,
    StageTimings, spawn_daemon, wall_now_ms,
};
use serde_json::{Value, json};
use tempfile::TempDir;

struct HttpResp {
    status: u16,
    headers: String,
    body: Value,
    raw_body: String,
}

fn http_request(port: u16, method: &str, path: &str) -> HttpResp {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let req =
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http header separator");
    let headers = String::from_utf8_lossy(&raw[..split]).to_string();
    let status: u16 = headers
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("parse status");
    let raw_body = String::from_utf8_lossy(&raw[split + 4..]).to_string();
    let body: Value = serde_json::from_str(&raw_body).unwrap_or_else(|_| json!({}));
    HttpResp {
        status,
        headers,
        body,
        raw_body,
    }
}

fn mcp_call(port: u16, tool: &str, args: Value) -> (bool, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": tool, "arguments": args }
    })
    .to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write mcp");
    stream.flush().expect("flush mcp");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read mcp");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("mcp header separator");
    let rpc: Value = serde_json::from_slice(&raw[split + 4..]).expect("parse rpc");
    let is_err = rpc["result"]["isError"].as_bool().unwrap_or(false);
    let text = rpc["result"]["content"][0]["text"].as_str().unwrap_or("{}");
    let val = serde_json::from_str(text).unwrap_or_else(|_| json!({ "raw": text }));
    (is_err, val)
}

fn header_contains_ci(headers: &str, name: &str, expected: &str) -> bool {
    headers.lines().any(|line| {
        if let Some((k, v)) = line.split_once(':') {
            k.trim().eq_ignore_ascii_case(name)
                && v.to_ascii_lowercase()
                    .contains(&expected.to_ascii_lowercase())
        } else {
            false
        }
    })
}

fn spawn_test_daemon(
    tmp: &TempDir,
    cfg: PoolConfig,
    ledger: PoolLedger,
    allow_writer: bool,
) -> (axon_pool::DaemonHandle, Arc<PoolScheduler>) {
    let config_path = tmp.path().join("pool.json");
    let db_path = tmp.path().join("pool.db");
    std::fs::write(&config_path, serde_json::to_vec(&cfg).expect("ser cfg")).expect("write cfg");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("scheduler"));
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("worktrees"),
            config_path,
            db_path,
            allow_writer,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        Arc::clone(&scheduler),
    )
    .expect("spawn daemon");
    scheduler.update_host_snapshot(HostResourceSnapshot {
        cpu_cores: 16,
        cpu_used_percent: Some(10),
        total_memory_mb: Some(32_768),
        free_memory_mb: Some(24_000),
        memory_used_percent: Some(25),
        sampled_at_ms: wall_now_ms(),
        source: "test".into(),
    });
    (handle, scheduler)
}

#[allow(clippy::too_many_arguments)]
fn seed_dispatch(
    ledger: &PoolLedger,
    id: &str,
    slot_id: &str,
    model: &str,
    status: &str,
    created_at_ms: u64,
    latency_ms: u64,
    prompt_tokens: Option<u64>,
    cached_prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    total_tokens: Option<u64>,
    cost_known: bool,
    cost_unit: Option<&str>,
    cost_amount: Option<u64>,
    routing_reason: Option<&str>,
    error_code: Option<&str>,
    failure_reason: Option<&str>,
) {
    ledger
        .record_start(&DispatchStart {
            request_id: id,
            backend_kind: "openai_http",
            slot_id,
            family: "openai",
            model,
            cost_tier: "free_pool",
            created_at_ms,
            run_id: Some("run_test"),
            logical_task_id: Some(&format!("lt_{id}")),
            task_id: Some(&format!("t_{id}")),
            attempt_id: Some(&format!("att_{id}")),
            reservation_id: None,
            prefix_hash: None,
            prefix_bytes: 0,
            redaction_hits: 0,
            redaction_categories: None,
            routing_reason,
            routing_snapshot_sha256: None,
            task_profile_key: None,
        })
        .expect("record start");
    if status == "running" {
        return;
    }
    ledger
        .record_finish(&DispatchFinish {
            request_id: id,
            status,
            prompt_tokens,
            completion_tokens,
            total_tokens,
            cached_prompt_tokens,
            finish_reason: Some("stop"),
            cost_known,
            cost_unit,
            cost_amount,
            latency_ms,
            error_code,
            finished_at_ms: created_at_ms + latency_ms,
            empty_output: false,
            failure_class: (status == "failed" || status == "error").then_some("transient"),
            failure_reason,
            timings: StageTimings::default(),
            redaction_hits: None,
            redaction_categories: None,
            routing_reason,
            routing_snapshot_sha256: None,
        })
        .expect("record finish");
}

#[test]
fn usage_endpoints_handle_empty_ledger_and_method_validation() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let (daemon, _) = spawn_test_daemon(&tmp, PoolConfig::default(), ledger, false);
    let port = daemon.port();

    let calls = http_request(port, "GET", "/api/usage/calls");
    assert_eq!(calls.status, 200);
    assert!(header_contains_ci(
        &calls.headers,
        "cache-control",
        "no-store"
    ));
    assert_eq!(calls.body["ok"], true);
    assert_eq!(calls.body["total"], 0);
    assert_eq!(calls.body["limit"], 50);
    assert_eq!(calls.body["offset"], 0);
    assert_eq!(calls.body["hasMore"], false);
    assert!(calls.body["nextCursor"].is_null());
    assert_eq!(calls.body["calls"].as_array().unwrap().len(), 0);

    let summary = http_request(port, "GET", "/api/usage/summary");
    assert_eq!(summary.status, 200);
    assert!(header_contains_ci(
        &summary.headers,
        "cache-control",
        "no-store"
    ));
    assert_eq!(summary.body["ok"], true);
    assert_eq!(summary.body["global"]["calls"], 0);
    assert_eq!(summary.body["bySlot"].as_object().unwrap().len(), 0);
    assert_eq!(summary.body["byModel"].as_object().unwrap().len(), 0);

    let bad_method_calls = http_request(port, "POST", "/api/usage/calls");
    assert_eq!(bad_method_calls.status, 405);
    assert!(header_contains_ci(
        &bad_method_calls.headers,
        "allow",
        "GET"
    ));
    assert!(header_contains_ci(
        &bad_method_calls.headers,
        "cache-control",
        "no-store"
    ));

    let bad_method_sum = http_request(port, "DELETE", "/api/usage/summary");
    assert_eq!(bad_method_sum.status, 405);

    for bad_path in [
        "/api/usage/calls?limit=0",
        "/api/usage/calls?limit=",
        "/api/usage/calls?offset=-1",
        "/api/usage/calls?sinceMs=abc",
        "/api/usage/calls?sinceMs=2000&untilMs=1000",
        "/api/usage/calls?cursor=malformed",
        "/api/usage/summary?sinceMs=900&untilMs=100",
        "/api/usage/calls?slotId=%ZZ",
    ] {
        let resp = http_request(port, "GET", bad_path);
        assert_eq!(resp.status, 400, "expected 400 for {bad_path}");
        assert!(header_contains_ci(
            &resp.headers,
            "cache-control",
            "no-store"
        ));
    }
}

#[test]
fn usage_calls_filtering_pagination_and_cursor_stability() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();

    // Seed 7 rows with tied created_at_ms to prove deterministic tie-safe cursor paging.
    seed_dispatch(
        &ledger,
        "c1",
        "slot-a",
        "model-x",
        "ok",
        1000,
        100,
        Some(100),
        Some(50),
        Some(20),
        Some(120),
        true,
        Some("usd_micros"),
        Some(10),
        Some("fast"),
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "c2",
        "slot-a",
        "model-x",
        "completed",
        2000,
        200,
        Some(200),
        Some(100),
        Some(40),
        Some(240),
        true,
        Some("usd_micros"),
        Some(20),
        Some("fast"),
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "c3",
        "slot-b",
        "model-y",
        "failed",
        2000,
        300,
        Some(150),
        Some(0),
        Some(10),
        Some(160),
        false,
        None,
        None,
        Some("fallback"),
        Some("http_500"),
        Some("upstream"),
    );
    seed_dispatch(
        &ledger,
        "c4",
        "slot-b",
        "model-y",
        "error",
        2000,
        400,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
        Some("fallback"),
        Some("timeout"),
        Some("timeout"),
    );
    seed_dispatch(
        &ledger,
        "c5",
        "slot-a",
        "model-y",
        "cancelled",
        3000,
        50,
        Some(80),
        Some(40),
        Some(0),
        Some(80),
        false,
        None,
        None,
        Some("race_loser"),
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "c6",
        "slot-b",
        "model-x",
        "completed",
        4000,
        120,
        Some(300),
        Some(180),
        Some(60),
        Some(360),
        true,
        Some("credits"),
        Some(3),
        Some("best"),
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "c7",
        "slot-a",
        "model-x",
        "running",
        5000,
        0,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
        Some("inflight"),
        None,
        None,
    );

    let (daemon, _) = spawn_test_daemon(&tmp, PoolConfig::default(), ledger, false);
    let port = daemon.port();

    // Limit clamp (>500 -> 500).
    let clamped = http_request(port, "GET", "/api/usage/calls?limit=9999");
    assert_eq!(clamped.status, 200);
    assert_eq!(clamped.body["limit"], 500);
    assert_eq!(clamped.body["total"], 7);
    let expected_order: Vec<String> = clamped.body["calls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["requestId"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        expected_order,
        vec!["c7", "c6", "c5", "c4", "c3", "c2", "c1"]
    );

    // Walk all pages via cursor with limit=2 and assert exact union without duplicates/skips.
    let mut seen = Vec::new();
    let mut seen_set = HashSet::new();
    let mut cursor: Option<String> = None;
    loop {
        let path = match cursor.as_deref() {
            Some(c) => format!("/api/usage/calls?limit=2&cursor={}", c.replace(':', "%3A")),
            None => "/api/usage/calls?limit=2".to_string(),
        };
        let page = http_request(port, "GET", &path);
        assert_eq!(page.status, 200);
        for item in page.body["calls"].as_array().unwrap() {
            let id = item["requestId"].as_str().unwrap().to_string();
            assert!(seen_set.insert(id.clone()), "duplicate id {id}");
            seen.push(id);
        }
        if page.body["hasMore"].as_bool().unwrap() {
            cursor = page.body["nextCursor"].as_str().map(str::to_string);
            assert!(cursor.is_some());
        } else {
            assert!(page.body["nextCursor"].is_null());
            break;
        }
    }
    assert_eq!(seen, expected_order);

    // Offset pagination and snake_case filter aliases.
    let off = http_request(port, "GET", "/api/usage/calls?offset=2&limit=2");
    assert_eq!(off.status, 200);
    assert_eq!(off.body["offset"], 2);
    assert_eq!(off.body["calls"][0]["requestId"], "c5");
    assert_eq!(off.body["calls"][1]["requestId"], "c4");

    let by_slot = http_request(
        port,
        "GET",
        "/api/usage/calls?slot_id=slot-b&since_ms=2000&until_ms=4000",
    );
    assert_eq!(by_slot.status, 200);
    assert_eq!(by_slot.body["total"], 3);

    let by_model = http_request(
        port,
        "GET",
        "/api/usage/calls?model=model-x&status=completed",
    );
    assert_eq!(by_model.status, 200);
    assert_eq!(by_model.body["total"], 3);
}

#[test]
fn usage_summary_aggregates_global_slot_model_cache_cost_and_percentiles() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();

    seed_dispatch(
        &ledger,
        "s1",
        "slot-a",
        "model-x",
        "ok",
        1000,
        100,
        Some(100),
        Some(50),
        Some(20),
        Some(120),
        true,
        Some("usd_micros"),
        Some(15),
        None,
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "s2",
        "slot-a",
        "model-x",
        "completed",
        2000,
        200,
        Some(300),
        Some(150),
        Some(50),
        Some(350),
        true,
        Some("usd_micros"),
        Some(25),
        None,
        None,
        None,
    );
    seed_dispatch(
        &ledger,
        "s3",
        "slot-b",
        "model-y",
        "failed",
        3000,
        500,
        Some(200),
        Some(0),
        Some(10),
        Some(210),
        true,
        Some("credits"),
        Some(4),
        None,
        Some("err"),
        Some("boom"),
    );
    seed_dispatch(
        &ledger,
        "s4",
        "slot-b",
        "model-y",
        "completed",
        4000,
        1000,
        Some(400),
        Some(300),
        Some(80),
        Some(480),
        false,
        None,
        None,
        None,
        None,
        None,
    );

    let (daemon, _) = spawn_test_daemon(&tmp, PoolConfig::default(), ledger, false);
    let port = daemon.port();

    let resp = http_request(port, "GET", "/api/usage/summary");
    assert_eq!(resp.status, 200);
    let g = &resp.body["global"];
    assert_eq!(g["calls"], 4);
    assert_eq!(g["completed"], 3);
    assert_eq!(g["failed"], 1);
    assert!((g["successRate"].as_f64().unwrap() - 0.75).abs() < 1e-6);
    assert_eq!(g["promptTokens"], 1000);
    assert_eq!(g["cachedPromptTokens"], 500);
    assert_eq!(g["uncachedPromptTokens"], 500);
    assert_eq!(g["completionTokens"], 160);
    assert_eq!(g["totalTokens"], 1160);
    assert_eq!(g["cacheHitRate"], 0.5);
    assert_eq!(g["cacheHitRatePct"], 50.0);
    assert_eq!(g["costKnownCalls"], 3);
    assert_eq!(g["costUnknownCalls"], 1);
    assert_eq!(g["knownCostByUnit"]["usd_micros"], 40);
    assert_eq!(g["knownCostByUnit"]["credits"], 4);
    assert_eq!(g["avgLatencyMs"], 450);
    assert_eq!(g["p50LatencyMs"], 200);
    assert_eq!(g["p95LatencyMs"], 1000);

    assert_eq!(resp.body["bySlot"]["slot-a"]["calls"], 2);
    assert_eq!(resp.body["bySlot"]["slot-a"]["cacheHitRatePct"], 50.0);
    assert_eq!(resp.body["byModel"]["model-y"]["promptTokens"], 600);
    assert_eq!(resp.body["byModel"]["model-y"]["cachedPromptTokens"], 300);

    let filtered = http_request(
        port,
        "GET",
        "/api/usage/summary?slotId=slot-a&sinceMs=1500&untilMs=2500",
    );
    assert_eq!(filtered.status, 200);
    assert_eq!(filtered.body["global"]["calls"], 1);
    assert_eq!(filtered.body["global"]["promptTokens"], 300);
}

#[test]
fn usage_endpoints_redact_secrets_and_never_expose_prompts() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let fake_key = ["sk", "proj", "secret1234567890abcdefghij"].join("-");
    let fake_bearer = format!(
        "Bearer {}.{}",
        "eyJhbGciOiJIUzI1NiJ9", "supersecretpayload.signature"
    );
    let fake_pem = format!("{}BEGIN {} KEY{}", "-----", "PRIVATE", "-----");

    seed_dispatch(
        &ledger,
        "sec-1",
        "slot-sec",
        "model-sec",
        "failed",
        1000,
        50,
        Some(10),
        Some(0),
        Some(5),
        Some(15),
        false,
        None,
        None,
        Some(&format!("route with {fake_key}")),
        Some(&format!("auth {fake_bearer}")),
        Some(&format!("leaked {fake_pem}")),
    );
    let _ = ledger.record_failure_signature("sec-1", &format!("sig {fake_key}"), true);

    let (daemon, _) = spawn_test_daemon(&tmp, PoolConfig::default(), ledger, false);
    let port = daemon.port();

    let calls = http_request(port, "GET", "/api/usage/calls");
    assert_eq!(calls.status, 200);
    for forbidden in [fake_key.as_str(), "supersecretpayload", fake_pem.as_str()] {
        assert!(
            !calls.raw_body.contains(forbidden),
            "secret `{forbidden}` leaked in /api/usage/calls"
        );
    }
    let first = calls.body["calls"][0].as_object().unwrap();
    for forbidden_field in [
        "prompt",
        "messages",
        "completion",
        "completionText",
        "headers",
        "authorization",
    ] {
        assert!(
            !first.contains_key(forbidden_field),
            "unexpected sensitive key `{forbidden_field}` in /api/usage/calls"
        );
    }

    let summary = http_request(port, "GET", "/api/usage/summary");
    assert_eq!(summary.status, 200);
    for forbidden in [fake_key.as_str(), "supersecretpayload", fake_pem.as_str()] {
        assert!(!summary.raw_body.contains(forbidden));
    }
}

type MockHandler = Arc<dyn Fn(&str, usize) -> (u16, String) + Send + Sync>;

struct MockOpenAiServer {
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockOpenAiServer {
    fn start(handler: MockHandler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock openai");
        let port = listener.local_addr().expect("mock addr").port();
        let stop = Arc::new(AtomicBool::new(false));
        let hits = Arc::new(AtomicUsize::new(0));
        let (stop_c, hits_c) = (Arc::clone(&stop), Arc::clone(&hits));
        let handle = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if stop_c.load(Ordering::SeqCst) {
                    break;
                }
                let (h, ht) = (Arc::clone(&handler), Arc::clone(&hits_c));
                thread::spawn(move || serve_mock_http(stream, &*h, &ht));
            }
        });
        Self {
            port,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}/v1", self.port)
    }
}

impl Drop for MockOpenAiServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn serve_mock_http(
    mut stream: TcpStream,
    handler: &(dyn Fn(&str, usize) -> (u16, String) + Send + Sync),
    hits: &AtomicUsize,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            }
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let content_len: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    let body = String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + content_len)]);
    let idx = hits.fetch_add(1, Ordering::SeqCst);
    let (status, resp_body) = handler(&body, idx);
    let reason = if status == 200 { "OK" } else { "Error" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.current_dir(dir).args(args).output().expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(dir: &Path, files: &[(&str, &str)]) {
    std::fs::create_dir_all(dir).expect("mkdir repo");
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    for (rel, content) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).expect("mkdir parent");
        }
        std::fs::write(&p, content).expect("write seed");
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
}

fn mk_ep(id: &str, family: &str, model: &str, base_url: String) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: family.into(),
        base_url,
        api_key_env: None,
        model: model.into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank: 0,
        max_concurrency: 4,
        timeout_ms: 10_000,
        allow_private_network: true,
        supports_tools: true,
        max_output_tokens: None,
        headers: BTreeMap::new(),
        ..Default::default()
    }
}

#[test]
fn loopback_race_and_parallel_worktree_dispatches_record_usage_for_soma_bridge() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    init_repo(
        &repo,
        &[
            ("src/a.rs", "pub const A: u32 = 1;\n"),
            ("src/b.rs", "pub const B: u32 = 2;\n"),
            ("src/c.rs", "pub const C: u32 = 3;\n"),
        ],
    );

    let mock = MockOpenAiServer::start(Arc::new(|body, idx| {
        let parsed: Value = serde_json::from_str(body).unwrap_or_else(|_| json!({}));
        let model = parsed["model"].as_str().unwrap_or("mock-model");
        let is_writer_req = body.contains("\"tools\"");
        let has_tool_result =
            body.contains("\"role\":\"tool\"") || body.contains("\"role\": \"tool\"");
        if is_writer_req && !has_tool_result {
            let (path, old_t, new_t) = if body.contains("src/b.rs") {
                (
                    "src/b.rs",
                    "pub const B: u32 = 2;",
                    "pub const B: u32 = 20;",
                )
            } else if body.contains("src/c.rs") {
                (
                    "src/c.rs",
                    "pub const C: u32 = 3;",
                    "pub const C: u32 = 30;",
                )
            } else {
                (
                    "src/a.rs",
                    "pub const A: u32 = 1;",
                    "pub const A: u32 = 10;",
                )
            };
            let resp = json!({
                "id": format!("cmpl-tool-{idx}"),
                "object": "chat.completion",
                "model": model,
                "usage": {
                    "prompt_tokens": 200,
                    "completion_tokens": 40,
                    "total_tokens": 240,
                    "prompt_tokens_details": { "cached_tokens": 100 }
                },
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": null,
                        "tool_calls": [{
                            "id": format!("call_{idx}"),
                            "type": "function",
                            "function": {
                                "name": "edit_file",
                                "arguments": json!({
                                    "path": path,
                                    "mode": "replace",
                                    "old_text": old_t,
                                    "new_text": new_t
                                }).to_string()
                            }
                        }]
                    },
                    "finish_reason": "tool_calls"
                }]
            });
            return (200, resp.to_string());
        }

        let resp = json!({
            "id": format!("cmpl-txt-{idx}"),
            "object": "chat.completion",
            "model": model,
            "usage": {
                "prompt_tokens": 120,
                "completion_tokens": 30,
                "total_tokens": 150,
                "prompt_tokens_details": { "cached_tokens": 60 }
            },
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": "ok-done" },
                "finish_reason": "stop"
            }]
        });
        (200, resp.to_string())
    }));

    let cfg = PoolConfig {
        endpoints: vec![
            mk_ep("free-ep-a", "deepseek", "mock-alpha", mock.base_url()),
            mk_ep("free-ep-b", "openai", "mock-beta", mock.base_url()),
        ],
        cli_accounts: vec![],
        policy: PoolPolicy {
            max_cli_concurrency: 1,
            max_global_concurrency: 6,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let (daemon, _) = spawn_test_daemon(&tmp, cfg, ledger, true);
    let port = daemon.port();

    // 1. Best-of-N race: 2 writer dispatch (disjoint owned file src/c.rs).
    let (err, race_dispatch) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "Update C to 30 in src/c.rs",
            "role": "writer",
            "isolation": "worktree",
            "keepWorktree": true,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/c.rs"],
            "maxCostTier": "free_pool",
            "race": 2,
            "async": true
        }),
    );
    assert!(!err, "race dispatch error: {race_dispatch}");
    let race_job_id = race_dispatch["jobId"].as_str().unwrap().to_string();

    // 1b. Readonly dispatch to verify prompt redaction and mixed-role accounting.
    let (err, ro_dispatch) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "Summarize cache telemetry contract.",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!err, "readonly dispatch error: {ro_dispatch}");
    let ro_job_id = ro_dispatch["jobId"].as_str().unwrap().to_string();

    // 2. Two parallel isolated writer dispatches (disjoint ownedFiles DAG wave).
    let (err, w_a) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "Update A to 10 in src/a.rs",
            "role": "writer",
            "isolation": "worktree",
            "keepWorktree": true,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.rs"],
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!err, "writer a dispatch error: {w_a}");
    let job_a = w_a["jobId"].as_str().unwrap().to_string();

    let (err, w_b) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "Update B to 20 in src/b.rs",
            "role": "writer",
            "isolation": "worktree",
            "keepWorktree": true,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/b.rs"],
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!err, "writer b dispatch error: {w_b}");
    let job_b = w_b["jobId"].as_str().unwrap().to_string();

    let (wait_err, waited) = mcp_call(
        port,
        "axon_wait",
        json!({
            "jobIds": [race_job_id, ro_job_id, job_a, job_b],
            "mode": "all",
            "timeoutMs": 30_000
        }),
    );
    assert!(!wait_err, "wait error: {waited}");
    assert_eq!(waited["ready"].as_array().unwrap().len(), 4);

    // 3. Verify Soma-compatible per-call and aggregate usage endpoints.
    let calls = http_request(port, "GET", "/api/usage/calls?limit=20");
    assert_eq!(calls.status, 200);
    assert!(calls.body["total"].as_u64().unwrap() >= 4);
    let call_items = calls.body["calls"].as_array().unwrap();
    assert!(call_items.iter().all(|c| {
        c.get("promptTokens").is_some()
            && c.get("uncachedPromptTokens").is_some()
            && c.get("cachedPromptTokens").is_some()
            && c.get("completionTokens").is_some()
            && c.get("totalTokens").is_some()
            && c.get("cacheHitRate").is_some()
            && c.get("costKnown").is_some()
            && c.get("slotId").is_some()
            && c.get("model").is_some()
            && c.get("routingReason").is_some()
    }));
    assert!(
        !calls
            .raw_body
            .contains("Summarize cache telemetry contract")
    );

    let summary = http_request(port, "GET", "/api/usage/summary");
    assert_eq!(summary.status, 200);
    let g = &summary.body["global"];
    assert!(g["calls"].as_u64().unwrap() >= 3);
    assert!(g["promptTokens"].as_u64().unwrap() > 0);
    assert!(g["cachedPromptTokens"].as_u64().unwrap() > 0);
    assert!(g["cacheHitRatePct"].as_f64().unwrap() > 0.0);
    assert!(g["p50LatencyMs"].as_u64().is_some());
    assert!(g["p95LatencyMs"].as_u64().is_some());
    assert!(!summary.body["bySlot"].as_object().unwrap().is_empty());
    assert!(!summary.body["byModel"].as_object().unwrap().is_empty());
}
