//! Offline integration and policy tests for turbo throughput scheduling,
//! queue HOL elimination, fast timeout cooldown + half-open recovery,
//! fast-lane tiered routing, hedged writer dispatch, and MCP instructions.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::scheduler_writer_policy::{
    WriterHealthSortKey, compute_fast_timeout_cooldown_ms, half_open_recovery_probe_slot,
    prefers_http_writer_fast_lane, readonly_lane_tier,
};
use axon_pool::slot_profile::is_fast_readonly_latency;
use axon_pool::{
    CostTier, DaemonOptions, EndpointConfig, PoolConfig, PoolLedger, PoolPolicy, PoolScheduler,
    WriterDispatchRequest, spawn_daemon,
};
use serde_json::{Value, json};
use tempfile::TempDir;

struct MockWriterServer {
    base_url: String,
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for MockWriterServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn spawn_mock_writer_server(delay_ms: u64, tag: &'static str) -> MockWriterServer {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock writer listener");
    let addr = listener.local_addr().expect("mock writer local_addr");
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        while !stop_bg.load(Ordering::Acquire) {
            let (stream, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(_) => break,
            };
            if stop_bg.load(Ordering::Acquire) {
                break;
            }
            let stop_conn = Arc::clone(&stop_bg);
            thread::spawn(move || {
                handle_mock_writer_conn(stream, delay_ms, tag, &stop_conn);
            });
        }
    });

    MockWriterServer {
        base_url: format!("http://{addr}/v1"),
        addr,
        stop,
        handle: Some(handle),
    }
}

fn handle_mock_writer_conn(
    mut stream: TcpStream,
    delay_ms: u64,
    tag: &'static str,
    stop: &AtomicBool,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let mut reader = BufReader::new(match stream.try_clone() {
        Ok(s) => s,
        Err(_) => return,
    });
    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {
                if line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_length = v.trim().parse().unwrap_or(0);
                }
            }
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 && reader.read_exact(&mut body).is_err() {
        return;
    }
    let body_str = String::from_utf8_lossy(&body);
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let has_tool_result = parsed
        .get("messages")
        .and_then(Value::as_array)
        .is_some_and(|msgs| {
            msgs.iter()
                .any(|m| m.get("role").and_then(Value::as_str) == Some("tool"))
        });

    if !has_tool_result && delay_ms > 0 {
        let deadline = Instant::now() + Duration::from_millis(delay_ms);
        while Instant::now() < deadline && !stop.load(Ordering::Acquire) {
            let rem = deadline.saturating_duration_since(Instant::now());
            thread::sleep(rem.min(Duration::from_millis(20)));
        }
    }

    let resp_json = if has_tool_result {
        json!({
            "id": format!("mock-{tag}-turn2"),
            "object": "chat.completion",
            "model": format!("mock-{tag}"),
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "DONE"
                },
                "finish_reason": "stop"
            }],
            "usage": {
                "prompt_tokens": 30,
                "completion_tokens": 5,
                "total_tokens": 35
            }
        })
    } else {
        let target_file = if body_str.contains("src/b.rs") {
            "src/b.rs"
        } else if body_str.contains("src/c.rs") {
            "src/c.rs"
        } else if body_str.contains("src/d.rs") {
            "src/d.rs"
        } else {
            "src/lib.rs"
        };
        let fn_name = tag.replace('-', "_");
        let args = json!({
            "path": target_file,
            "mode": "write",
            "content": format!("pub fn edited_by_{fn_name}() -> i32 {{ 42 }}\n")
        })
        .to_string();
        json!({
            "id": format!("mock-{tag}-turn1"),
            "object": "chat.completion",
            "model": format!("mock-{tag}"),
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {
                            "name": "edit_file",
                            "arguments": args
                        }
                    }]
                },
                "finish_reason": "tool_calls"
            }],
            "usage": {
                "prompt_tokens": 20,
                "completion_tokens": 15,
                "total_tokens": 35
            }
        })
    };

    let payload = resp_json.to_string();
    let http_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    let _ = stream.write_all(http_resp.as_bytes());
    let _ = stream.flush();
}

fn make_opts(root: &Path) -> DaemonOptions {
    let state_dir = root.join("state");
    let worktree_dir = root.join("worktrees");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    fs::create_dir_all(&worktree_dir).expect("create worktree_dir");
    DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: state_dir.clone(),
        worktree_dir,
        config_path: state_dir.join("pool.toml"),
        db_path: state_dir.join("pool.db"),
        allow_writer: true,
        probe_on_start: false,
        inline_utf16_limit: 16_000,
        mcp_token: None,
    }
}

fn make_writer_endpoint(
    id: &str,
    family: &str,
    base_url: String,
    rank: i32,
    max_concurrency: usize,
) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        display_name: id.into(),
        enabled: true,
        family: family.into(),
        base_url,
        model: format!("mock-{id}"),
        cost_tier: CostTier::FreePool,
        rank,
        max_concurrency,
        timeout_ms: 20_000,
        allow_private_network: true,
        supports_tools: true,
        ..EndpointConfig::default()
    }
}

fn make_pool_config(endpoints: Vec<EndpointConfig>) -> PoolConfig {
    PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 8,
            max_writer_concurrency: Some(8),
            allow_external_writer: true,
            host_guard_enabled: false,
            ..PoolPolicy::default()
        },
        endpoints,
        ..PoolConfig::default()
    }
}

fn http_json(addr: SocketAddr, method: &str, path: &str, body: Option<&Value>) -> Value {
    let mut stream = TcpStream::connect(addr).expect("connect to daemon");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set_read_timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("set_write_timeout");

    let req = if let Some(val) = body {
        let s = val.to_string();
        format!(
            "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{s}",
            s.len()
        )
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
    };
    stream.write_all(req.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let raw_str = String::from_utf8_lossy(&raw);
    let (_, body_part) = raw_str
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw_str}"));
    serde_json::from_str(body_part)
        .unwrap_or_else(|e| panic!("failed to parse JSON body ({e}): {body_part}"))
}

fn mcp_rpc(addr: SocketAddr, method: &str, params: Value) -> Value {
    http_json(
        addr,
        "POST",
        "/mcp",
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        })),
    )
}

fn mcp_call(addr: SocketAddr, tool: &str, arguments: Value) -> Value {
    let resp = mcp_rpc(
        addr,
        "tools/call",
        json!({
            "name": tool,
            "arguments": arguments
        }),
    );
    let result = resp
        .get("result")
        .unwrap_or_else(|| panic!("missing result in MCP response: {resp}"));
    if let Some(sc) = result.get("structuredContent") {
        return sc.clone();
    }
    let text = result
        .pointer("/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("missing content text in MCP response: {resp}"));
    serde_json::from_str(text).unwrap_or_else(|e| panic!("invalid tool JSON ({e}): {text}"))
}

fn run_git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("failed to run git {args:?}: {e}"));
    assert!(
        out.status.success(),
        "git {args:?} failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path) {
    fs::create_dir_all(dir.join("src")).expect("create src dir");
    run_git(dir, &["init"]);
    run_git(dir, &["config", "user.email", "test@example.com"]);
    run_git(dir, &["config", "user.name", "Axon Test"]);
    fs::write(dir.join("src/lib.rs"), "pub fn a() -> i32 { 1 }\n").expect("write src/lib.rs");
    fs::write(dir.join("src/b.rs"), "pub fn b() -> i32 { 1 }\n").expect("write src/b.rs");
    fs::write(dir.join("src/c.rs"), "pub fn c() -> i32 { 3 }\n").expect("write src/c.rs");
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
}

fn wait_for_completed(addr: SocketAddr, job_id: &str, timeout: Duration) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        let snap = mcp_call(addr, "axon_job_status", json!({ "jobId": job_id }));
        let status = snap["job"]["status"].as_str().unwrap_or("");
        if status == "completed" {
            return snap;
        }
        assert_ne!(status, "failed", "job {job_id} failed unexpectedly: {snap}");
        assert_ne!(
            status, "cancelled",
            "job {job_id} cancelled unexpectedly: {snap}"
        );
        assert!(
            Instant::now() < deadline,
            "timed out waiting for job {job_id}: last={snap}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn find_job_in_api(addr: SocketAddr, job_id: &str) -> Option<Value> {
    let body = http_json(addr, "GET", "/api/jobs?limit=50", None);
    for section in ["active", "recent"] {
        if let Some(arr) = body.get(section).and_then(Value::as_array)
            && let Some(found) = arr
                .iter()
                .find(|item| item.get("jobId").and_then(Value::as_str) == Some(job_id))
        {
            return Some(found.clone());
        }
    }
    None
}

#[test]
fn queue_hol_eliminated_cross_slot_starts_immediately() {
    let tmp = TempDir::new().expect("tempdir");
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    fs::write(repo.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").expect("write src/d.rs");
    run_git(&repo, &["add", "src/d.rs"]);
    run_git(&repo, &["commit", "-m", "add d.rs"]);
    let repo_str = repo.to_string_lossy().to_string();

    let srv_a = spawn_mock_writer_server(700, "slot-a");
    let srv_b = spawn_mock_writer_server(0, "slot-b");

    let cfg = make_pool_config(vec![
        make_writer_endpoint("slot-a", "fam-a", srv_a.base_url.clone(), 10, 1),
        make_writer_endpoint("slot-b", "fam-b", srv_b.base_url.clone(), 20, 1),
    ]);
    let opts = make_opts(tmp.path());
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let j0 = mcp_call(
        addr,
        "axon_dispatch",
        json!({
            "role": "writer",
            "workspaceKey": repo_str,
            "prompt": "edit src/lib.rs",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "maxCostTier": "free_pool",
            "slotId": "slot-a",
            "async": true
        }),
    );
    assert_eq!(j0["status"], "running", "job0 should start running: {j0}");
    let job0_id = j0["jobId"].as_str().expect("job0 id").to_string();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let j0_snap = mcp_call(addr, "axon_job_status", json!({ "jobId": job0_id }));
        if j0_snap["job"]["stage"] == "running_model" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "job0 did not reach running_model in time: {j0_snap}"
        );
        thread::sleep(Duration::from_millis(10));
    }

    let j1 = mcp_call(
        addr,
        "axon_dispatch",
        json!({
            "role": "writer",
            "workspaceKey": repo_str,
            "prompt": "edit src/c.rs",
            "ownedFiles": ["src/c.rs"],
            "isolation": "worktree",
            "maxCostTier": "free_pool",
            "slotId": "slot-a",
            "async": true
        }),
    );
    assert_eq!(j1["status"], "queued", "job1 should be queued: {j1}");
    let job1_id = j1["jobId"].as_str().expect("job1 id").to_string();

    let j2 = mcp_call(
        addr,
        "axon_dispatch",
        json!({
            "role": "writer",
            "workspaceKey": repo_str,
            "prompt": "edit src/b.rs",
            "ownedFiles": ["src/b.rs"],
            "isolation": "worktree",
            "maxCostTier": "free_pool",
            "slotId": "slot-b",
            "async": true
        }),
    );
    let job2_id = j2["jobId"].as_str().expect("job2 id").to_string();

    let deadline = Instant::now() + Duration::from_secs(5);
    let job2_started = loop {
        let snap = mcp_call(addr, "axon_job_status", json!({ "jobId": job2_id }));
        let st = snap["job"]["status"].as_str().unwrap_or("");
        if st == "running" || st == "completed" {
            break snap;
        }
        assert!(
            Instant::now() < deadline,
            "job2 did not start in time: {snap}"
        );
        thread::sleep(Duration::from_millis(15));
    };

    let j1_now = mcp_call(addr, "axon_job_status", json!({ "jobId": job1_id }));
    let j0_now = mcp_call(addr, "axon_job_status", json!({ "jobId": job0_id }));
    assert!(
        j1_now["job"]["status"] == "queued" || j0_now["job"]["status"] != "completed",
        "job2 should start/complete before slot-a finishes: job2={job2_started}, job1={j1_now}, job0={j0_now}"
    );

    let queue_wait_ms = job2_started
        .pointer("/job/queueWaitMs")
        .or_else(|| job2_started.pointer("/job/result/queueWaitMs"))
        .and_then(Value::as_u64)
        .or_else(|| {
            find_job_in_api(addr, &job2_id)
                .and_then(|v| v.get("queueWaitMs").and_then(Value::as_u64))
        })
        .expect("job2 queueWaitMs should be present");
    assert!(
        queue_wait_ms < 250,
        "expected cross-slot job2 queueWaitMs < 250, got {queue_wait_ms}"
    );

    wait_for_completed(addr, &job0_id, Duration::from_secs(10));
    wait_for_completed(addr, &job1_id, Duration::from_secs(10));
    wait_for_completed(addr, &job2_id, Duration::from_secs(10));

    daemon.stop();
}

#[test]
fn queue_fifo_fairness_same_slot() {
    let tmp = TempDir::new().expect("tempdir");
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    fs::write(repo.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").expect("write src/d.rs");
    run_git(&repo, &["add", "src/d.rs"]);
    run_git(&repo, &["commit", "-m", "add d.rs"]);
    let repo_str = repo.to_string_lossy().to_string();

    let srv_a = spawn_mock_writer_server(300, "slot-a");
    let cfg = make_pool_config(vec![make_writer_endpoint(
        "slot-a",
        "fam-a",
        srv_a.base_url.clone(),
        10,
        1,
    )]);
    let opts = make_opts(tmp.path());
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let dispatch_slot_a = |prompt: &str, file: &str| {
        mcp_call(
            addr,
            "axon_dispatch",
            json!({
                "role": "writer",
                "workspaceKey": repo_str,
                "prompt": prompt,
                "ownedFiles": [file],
                "isolation": "worktree",
                "maxCostTier": "free_pool",
                "slotId": "slot-a",
                "async": true
            }),
        )
    };

    let j0 = dispatch_slot_a("job0 edit src/lib.rs", "src/lib.rs");
    assert_eq!(j0["status"], "running", "job0 should be running: {j0}");
    let job0_id = j0["jobId"].as_str().expect("job0 id").to_string();

    let j1 = dispatch_slot_a("job1 edit src/b.rs", "src/b.rs");
    assert_eq!(j1["status"], "queued", "job1 should be queued: {j1}");
    let job1_id = j1["jobId"].as_str().expect("job1 id").to_string();

    let j3 = dispatch_slot_a("job3 edit src/c.rs", "src/c.rs");
    assert_eq!(j3["status"], "queued", "job3 should be queued: {j3}");
    let job3_id = j3["jobId"].as_str().expect("job3 id").to_string();

    wait_for_completed(addr, &job0_id, Duration::from_secs(10));
    wait_for_completed(addr, &job1_id, Duration::from_secs(10));
    wait_for_completed(addr, &job3_id, Duration::from_secs(10));

    let j1_api = find_job_in_api(addr, &job1_id).expect("job1 in /api/jobs");
    let j3_api = find_job_in_api(addr, &job3_id).expect("job3 in /api/jobs");
    let j1_start = j1_api["startedAtMs"]
        .as_u64()
        .expect("job1 startedAtMs present");
    let j3_start = j3_api["startedAtMs"]
        .as_u64()
        .expect("job3 startedAtMs present");
    assert!(
        j1_start <= j3_start,
        "expected FIFO ordering: job1.startedAtMs ({j1_start}) <= job3.startedAtMs ({j3_start})"
    );

    daemon.stop();
}

#[test]
fn queue_fifo_fairness_same_slot_across_reprobe_boundary() {
    let tmp = TempDir::new().expect("tempdir");
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    fs::write(repo.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").expect("write src/d.rs");
    run_git(&repo, &["add", "src/d.rs"]);
    run_git(&repo, &["commit", "-m", "add d.rs"]);
    let repo_str = repo.to_string_lossy().to_string();

    // Hold slot-a past BLOCKED_EPOCH_REPROBE_MS (200ms) so queued waiters cross
    // a reprobe boundary before job0 releases the slot.
    let srv_a = spawn_mock_writer_server(260, "slot-a");
    let cfg = make_pool_config(vec![make_writer_endpoint(
        "slot-a",
        "fam-a",
        srv_a.base_url.clone(),
        10,
        1,
    )]);
    let opts = make_opts(tmp.path());
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let dispatch_slot_a = |prompt: &str, file: &str| {
        mcp_call(
            addr,
            "axon_dispatch",
            json!({
                "role": "writer",
                "workspaceKey": repo_str,
                "prompt": prompt,
                "ownedFiles": [file],
                "isolation": "worktree",
                "maxCostTier": "free_pool",
                "slotId": "slot-a",
                "async": true
            }),
        )
    };

    let j0 = dispatch_slot_a("job0 edit src/lib.rs", "src/lib.rs");
    assert_eq!(j0["status"], "running", "job0 should be running: {j0}");
    let j0_id = j0["jobId"].as_str().expect("job0 id").to_string();

    let j1 = dispatch_slot_a("job1 edit src/b.rs", "src/b.rs");
    let j2 = dispatch_slot_a("job2 edit src/c.rs", "src/c.rs");
    let j3 = dispatch_slot_a("job3 edit src/d.rs", "src/d.rs");
    for (name, val) in [("job1", &j1), ("job2", &j2), ("job3", &j3)] {
        assert_eq!(val["status"], "queued", "{name} should be queued: {val}");
    }
    let j1_id = j1["jobId"].as_str().expect("job1 id").to_string();
    let j2_id = j2["jobId"].as_str().expect("job2 id").to_string();
    let j3_id = j3["jobId"].as_str().expect("job3 id").to_string();

    for id in [&j0_id, &j1_id, &j2_id, &j3_id] {
        wait_for_completed(addr, id, Duration::from_secs(15));
    }

    let start_of = |id: &str| {
        find_job_in_api(addr, id).expect("job in /api/jobs")["startedAtMs"]
            .as_u64()
            .expect("startedAtMs present")
    };
    let s1 = start_of(&j1_id);
    let s2 = start_of(&j2_id);
    let s3 = start_of(&j3_id);
    assert!(
        s1 <= s2 && s2 <= s3,
        "expected strict same-slot FIFO across reprobe boundary: j1={s1} <= j2={s2} <= j3={s3}"
    );

    daemon.stop();
}

#[test]
fn fast_timeout_cooldown_and_half_open_recovery() {
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 0, true),
        0
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 0, false),
        15_000
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 1, true),
        45_000
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 2, false),
        90_000
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 3, false),
        180_000
    );
    assert_eq!(
        compute_fast_timeout_cooldown_ms(false, "timeout", 4, false),
        300_000
    );

    assert_eq!(
        half_open_recovery_probe_slot(true, false, false, false, 0),
        1
    );
    assert_eq!(
        half_open_recovery_probe_slot(false, false, false, false, 0),
        0
    );
    assert_eq!(
        half_open_recovery_probe_slot(true, true, false, false, 0),
        0
    );
    assert_eq!(
        half_open_recovery_probe_slot(true, false, true, false, 0),
        0
    );
    assert_eq!(
        half_open_recovery_probe_slot(true, false, false, true, 0),
        0
    );
    assert_eq!(
        half_open_recovery_probe_slot(true, false, false, false, 1),
        0
    );

    let now_ms = 1_000_000u64;
    let cfg = make_pool_config(vec![
        make_writer_endpoint("ep-ok", "fam-a", "http://127.0.0.1:19991/v1".into(), 10, 1),
        make_writer_endpoint("ep-deg", "fam-b", "http://127.0.0.1:19992/v1".into(), 20, 2),
    ]);
    let ledger = PoolLedger::open_in_memory().expect("open in-memory ledger");
    ledger
        .record_slot_failure("ep-deg", "timeout", now_ms - 10_000, now_ms - 20_000)
        .expect("record 1st timeout");
    ledger
        .record_slot_failure("ep-deg", "timeout", now_ms - 5_000, now_ms - 10_000)
        .expect("record 2nd timeout");

    let sched = PoolScheduler::new(cfg, ledger).expect("new scheduler");
    let req1 = WriterDispatchRequest::simple(
        "req-1",
        "edit src/lib.rs",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    let req2 = WriterDispatchRequest::simple(
        "req-2",
        "edit src/b.rs",
        vec!["src/b.rs".into()],
        CostTier::FreePool,
    );

    let _permit1 = sched
        .try_reserve_writer_permit(&req1, now_ms)
        .expect("1st writer permit on healthy ep-ok should succeed");
    let _permit2 = sched
        .try_reserve_writer_permit(&req2, now_ms)
        .expect("2nd writer permit should be admitted via half-open recovery probe on idle ep-deg");
}

#[test]
fn fast_lane_tiered_routing_readonly_and_scoped_writer() {
    assert!(is_fast_readonly_latency(Some(12_000), false));
    assert!(!is_fast_readonly_latency(Some(45_000), true));
    assert!(is_fast_readonly_latency(None, true));
    assert!(!is_fast_readonly_latency(None, false));

    let tier_fast_http = readonly_lane_tier(true, true, false);
    let tier_slow_http = readonly_lane_tier(true, false, false);
    let tier_cli = readonly_lane_tier(false, false, false);
    let tier_degraded = readonly_lane_tier(true, true, true);
    assert!(tier_fast_http < tier_slow_http);
    assert!(tier_slow_http < tier_cli);
    assert!(tier_cli < tier_degraded);

    assert!(prefers_http_writer_fast_lane(1));
    assert!(prefers_http_writer_fast_lane(3));
    assert!(!prefers_http_writer_fast_lane(4));
    assert!(!prefers_http_writer_fast_lane(0));

    let healthy_http = WriterHealthSortKey {
        demoted: false,
        soft_degraded: false,
        cost_tier: CostTier::FreePool,
        saturated: false,
        lane_rank: 0,
        neg_efficiency_score: -7_500,
        load_permille: 0,
    };
    let healthy_cli = WriterHealthSortKey {
        demoted: false,
        soft_degraded: false,
        cost_tier: CostTier::FreePool,
        saturated: false,
        lane_rank: 1,
        neg_efficiency_score: -7_500,
        load_permille: 0,
    };
    let soft_degraded_http = WriterHealthSortKey {
        demoted: false,
        soft_degraded: true,
        cost_tier: CostTier::FreePool,
        saturated: false,
        lane_rank: 0,
        neg_efficiency_score: -9_000,
        load_permille: 0,
    };
    let paid_low_http = WriterHealthSortKey {
        demoted: false,
        soft_degraded: false,
        cost_tier: CostTier::PaidLow,
        saturated: false,
        lane_rank: 0,
        neg_efficiency_score: -9_500,
        load_permille: 0,
    };

    assert!(healthy_http < healthy_cli);
    assert!(soft_degraded_http > healthy_cli);
    assert!(healthy_cli < paid_low_http);
    assert!(healthy_http < paid_low_http);
}

#[test]
fn hedged_writer_cancels_slow_primary_and_cleans_loser_worktree() {
    let tmp = TempDir::new().expect("tempdir");
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    fs::write(repo.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").expect("write src/d.rs");
    run_git(&repo, &["add", "src/d.rs"]);
    run_git(&repo, &["commit", "-m", "add d.rs"]);
    let repo_str = repo.to_string_lossy().to_string();

    let slow_srv = spawn_mock_writer_server(8000, "slow-fam-a");
    let fast_srv = spawn_mock_writer_server(0, "fast-fam-b");

    let cfg = make_pool_config(vec![
        make_writer_endpoint("slow-fam-a", "fam-a", slow_srv.base_url.clone(), 10, 1),
        make_writer_endpoint("fast-fam-b", "fam-b", fast_srv.base_url.clone(), 50, 1),
    ]);
    let opts = make_opts(tmp.path());
    let worktree_dir = opts.worktree_dir.clone();
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let resp = mcp_call(
        addr,
        "axon_dispatch",
        json!({
            "role": "writer",
            "workspaceKey": repo_str,
            "prompt": "edit src/lib.rs",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "maxCostTier": "free_pool",
            "keepWorktree": true,
            "verifyCommand": "git rev-parse HEAD",
            "hedgeAfterMs": 120,
            "async": false
        }),
    );

    let job = &resp["job"];
    assert_eq!(job["status"], "completed", "hedged dispatch failed: {resp}");
    let result = &job["result"];
    assert_eq!(result["hedged"], true, "expected hedged=true: {resp}");
    assert_eq!(
        result["winnerSlotId"], "fast-fam-b",
        "expected fast-fam-b to win hedge: {resp}"
    );
    assert_eq!(
        result["winnerLeg"], "hedge",
        "expected winnerLeg=hedge: {resp}"
    );
    assert_eq!(
        result["cancelledJobIds"]
            .as_array()
            .expect("cancelledJobIds array")
            .len(),
        1,
        "expected exactly 1 cancelled job: {resp}"
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    let (job_wts, standby_wts, unknown) = loop {
        let mut job_wts = Vec::new();
        let mut standby_wts = Vec::new();
        let mut unknown = Vec::new();
        for entry in fs::read_dir(&worktree_dir)
            .expect("read worktree_dir")
            .filter_map(Result::ok)
        {
            let name = entry.file_name().to_string_lossy().into_owned();
            let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
            if is_dir && name.starts_with("wt_standby_") {
                standby_wts.push(name);
            } else if is_dir && name.starts_with("wt_") {
                job_wts.push(name);
            } else {
                unknown.push(name);
            }
        }
        if (job_wts.len() == 1 && unknown.is_empty()) || Instant::now() >= deadline {
            break (job_wts, standby_wts, unknown);
        }
        thread::sleep(Duration::from_millis(25));
    };
    assert!(
        unknown.is_empty(),
        "unexpected non-worktree entries in {}: {unknown:?}",
        worktree_dir.display()
    );
    assert_eq!(
        job_wts.len(),
        1,
        "expected only 1 winner job worktree dir remaining in {}; got {job_wts:?}",
        worktree_dir.display()
    );
    assert!(
        standby_wts.len() <= 3,
        "standby worktrees exceed TARGET_STANDBY_PER_REPO (3) in {}: {standby_wts:?}",
        worktree_dir.display()
    );
    if let (Some(parent), Some(dir_name)) = (worktree_dir.parent(), worktree_dir.file_name()) {
        let sibling_standby = parent.join(format!(".{}-standby", dir_name.to_string_lossy()));
        if sibling_standby.exists() {
            let entries: Vec<_> = fs::read_dir(&sibling_standby)
                .expect("read sibling standby dir")
                .filter_map(Result::ok)
                .collect();
            for entry in &entries {
                let name = entry.file_name().to_string_lossy().into_owned();
                let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                assert!(
                    is_dir && name.starts_with("wt_standby_"),
                    "unexpected entry in sibling standby dir {}: {name}",
                    sibling_standby.display()
                );
            }
            assert!(
                entries.len() <= 3,
                "sibling standby worktrees exceed TARGET_STANDBY_PER_REPO (3): {}",
                entries.len()
            );
        }
    }

    daemon.stop();
}

#[test]
fn hedged_writer_skips_hedge_when_fast_primary_finishes() {
    let tmp = TempDir::new().expect("tempdir");
    let repo = tmp.path().join("repo");
    init_repo(&repo);
    fs::write(repo.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").expect("write src/d.rs");
    run_git(&repo, &["add", "src/d.rs"]);
    run_git(&repo, &["commit", "-m", "add d.rs"]);
    let repo_str = repo.to_string_lossy().to_string();

    let fast_srv = spawn_mock_writer_server(0, "fast-primary");
    let cfg = make_pool_config(vec![make_writer_endpoint(
        "fast-primary",
        "fam-a",
        fast_srv.base_url.clone(),
        10,
        1,
    )]);
    let opts = make_opts(tmp.path());
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let resp = mcp_call(
        addr,
        "axon_dispatch",
        json!({
            "role": "writer",
            "workspaceKey": repo_str,
            "prompt": "edit src/lib.rs",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "maxCostTier": "free_pool",
            "keepWorktree": true,
            "hedgeAfterMs": 5000,
            "async": false
        }),
    );

    let job = &resp["job"];
    assert_eq!(job["status"], "completed", "fast primary failed: {resp}");
    let result = &job["result"];
    assert_eq!(
        result["hedged"], false,
        "expected hedged=false when primary finishes before hedgeAfterMs: {resp}"
    );

    daemon.stop();
}

#[test]
fn mcp_instructions_promote_streaming_mode_any_and_batch_pipeline() {
    let tmp = TempDir::new().expect("tempdir");
    let cfg = make_pool_config(Vec::new());
    let opts = make_opts(tmp.path());
    let ledger = PoolLedger::open(&opts.db_path).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");
    let addr = daemon.addr();

    let init_resp = mcp_rpc(
        addr,
        "initialize",
        json!({
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": { "name": "turbo-test", "version": "0.1.0" }
        }),
    );
    let instructions = init_resp
        .pointer("/result/instructions")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("missing instructions in initialize response: {init_resp}"));

    for needle in [
        r#"axon_wait(mode="any")"#,
        "diffBrief",
        "axon_apply_batch",
        "contextSymbols",
        "verifyCommand",
        "hedgeAfterMs",
    ] {
        assert!(
            instructions.contains(needle),
            "initialize.result.instructions missing `{needle}`: {instructions}"
        );
    }

    let list_resp = mcp_rpc(addr, "tools/list", json!({}));
    let tools = list_resp
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("missing tools array in tools/list response: {list_resp}"));

    let find_tool = |name: &str| -> &Value {
        tools
            .iter()
            .find(|t| t.get("name").and_then(Value::as_str) == Some(name))
            .unwrap_or_else(|| panic!("tool `{name}` missing from tools/list"))
    };

    let dispatch_tool = find_tool("axon_dispatch");
    assert!(
        dispatch_tool
            .pointer("/inputSchema/properties/hedgeAfterMs")
            .is_some(),
        "axon_dispatch inputSchema missing hedgeAfterMs: {dispatch_tool}"
    );

    let wait_tool = find_tool("axon_wait");
    let wait_desc = wait_tool["description"].as_str().unwrap_or("");
    assert!(
        wait_desc.contains(r#"mode="any""#),
        "axon_wait description should mention mode=\"any\": {wait_desc}"
    );

    let batch_tool = find_tool("axon_apply_batch");
    let batch_desc = batch_tool["description"].as_str().unwrap_or("");
    assert!(
        batch_desc.contains(r#"mode="any""#) && batch_desc.contains("diffBrief"),
        "axon_apply_batch description should mention mode=\"any\" and diffBrief: {batch_desc}"
    );

    daemon.stop();
}

#[test]
fn free_pool_http_503_readonly_fails_over_cleanly_without_reconciliation_error() {
    fn mock_chat(status: &str, body: Value) -> (MockWriterServer, Arc<AtomicBool>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let hit = Arc::new(AtomicBool::new(false));
        let hit_bg = Arc::clone(&hit);
        let handle = thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&stream);
                let mut len = 0;
                for line in reader.by_ref().lines() {
                    let line = line.unwrap();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        len = value.trim().parse().unwrap();
                    }
                }
                reader.read_exact(&mut vec![0; len]).unwrap();
                hit_bg.store(true, Ordering::Release);
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        let server = MockWriterServer {
            base_url: format!("http://{addr}/v1"),
            addr,
            stop,
            handle: Some(handle),
        };
        (server, hit)
    }

    let (failed, hit_503) = mock_chat("503 Service Unavailable", json!({"error": "upstream 503"}));
    let (ok, _) = mock_chat(
        "200 OK",
        json!({
            "id": "mock-ok",
            "object": "chat.completion",
            "model": "mock-slot-ok",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "FAILOVER_OK"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}
        }),
    );
    let cfg = make_pool_config(vec![
        make_writer_endpoint("slot-503", "fam-a", failed.base_url.clone(), 1, 1),
        make_writer_endpoint("slot-ok", "fam-b", ok.base_url.clone(), 2, 1),
    ]);
    let sched = PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap();
    let mut req = axon_pool::DispatchRequest::simple("ping", CostTier::FreePool);
    req.budget = Some(axon_pool::DispatchBudgetSpec::logical_default(
        "test_503_failover",
    ));
    let receipt = sched
        .dispatch_readonly(&req, &AtomicBool::new(false))
        .expect("503 on free_pool slot should fail over to slot-ok without ReconciliationPending");
    assert!(hit_503.load(Ordering::Acquire), "slot-503 was skipped");
    assert_eq!(receipt.slot_id, "slot-ok");
    assert!(receipt.text.contains("FAILOVER_OK"));
}

#[test]
fn pinned_cli_readonly_not_starved_by_pending_non_cli() {
    let tmp = TempDir::new().unwrap();
    let script = tmp.path().join("fake_cli.mjs");
    fs::write(&script, "// dummy").unwrap();
    let mut cfg = make_pool_config(vec![make_writer_endpoint(
        "ep-openai",
        "openai",
        "http://127.0.0.1:8080/v1".into(),
        1,
        2,
    )]);
    cfg.policy.max_global_concurrency = 4;
    cfg.policy.max_writer_concurrency = None;
    cfg.policy.max_cli_concurrency = 2;
    cfg.cli_dispatch_script = Some(script.to_string_lossy().into_owned());
    cfg.cli_accounts = vec![axon_pool::CliAccountConfig {
        account: "slot-b".into(),
        enabled: true,
        model: "auto".into(),
        max_concurrency: 1,
        ..Default::default()
    }];
    let sched = PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap();
    let now_ms = axon_pool::wall_now_ms();
    let openai_req = axon_pool::DispatchRequest::simple("ping", CostTier::FreePool);
    let _pending_non_cli = sched
        .try_reserve_readonly_permit(&openai_req, now_ms)
        .expect("reserve openai permit");

    let mut cli_req = axon_pool::DispatchRequest::simple("ping", CostTier::FreePool);
    cli_req.slot_id = Some("cli:slot-b".into());
    assert!(sched.try_reserve_readonly_permit(&cli_req, now_ms).is_ok());
}
