use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT;
use axon_pool::{
    CostTier, DaemonOptions, EndpointConfig, HostResourceSnapshot, PoolConfig, PoolLedger,
    PoolPolicy, PoolScheduler, spawn_daemon, wall_now_ms,
};
use serde_json::{Value, json};

macro_rules! snapshot {
    ($cores:expr, $cpu:expr, $total:expr, $free:expr, $mem_pct:expr) => {
        HostResourceSnapshot {
            cpu_cores: $cores,
            cpu_used_percent: Some($cpu),
            total_memory_mb: Some($total),
            free_memory_mb: Some($free),
            memory_used_percent: Some($mem_pct),
            sampled_at_ms: wall_now_ms(),
            source: "test".into(),
        }
    };
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "axon-host-guard-{tag}-{}-{}-{n}",
            std::process::id(),
            wall_now_ms()
        ));
        fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct MockServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("local_addr");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let turns = Arc::new(AtomicUsize::new(0));
        let handle = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if stop_flag.load(Ordering::SeqCst) {
                    break;
                }
                Self::handle_conn(stream, &turns);
            }
        });
        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn handle_conn(mut stream: TcpStream, turns: &AtomicUsize) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut content_len = 0usize;
        let mut header_end = None;
        while let Ok(n) = stream.read(&mut tmp) {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if header_end.is_none()
                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
            {
                header_end = Some(pos + 4);
                let head = String::from_utf8_lossy(&buf[..pos]);
                for line in head.lines() {
                    if let Some((k, v)) = line.split_once(':')
                        && k.eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
            }
            if let Some(end) = header_end
                && buf.len() >= end + content_len
            {
                break;
            }
        }
        let turn = turns.fetch_add(1, Ordering::SeqCst);
        let body = if turn == 0 {
            json!({
                "id": "chatcmpl-1",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": Value::Null,
                        "tool_calls": [{
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": "edit_file",
                                "arguments": json!({
                                    "path": "src/lib.rs",
                                    "mode": "replace",
                                    "old_text": "1",
                                    "new_text": "42"
                                }).to_string()
                            }
                        }]
                    },
                    "finish_reason": "tool_calls"
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
            })
        } else {
            json!({
                "id": "chatcmpl-2",
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "done"},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
            })
        }
        .to_string();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes());
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn make_endpoint(base_url: String, max_concurrency: usize) -> EndpointConfig {
    EndpointConfig {
        id: "ep-http".into(),
        display_name: "ep".into(),
        enabled: true,
        family: "deepseek".into(),
        base_url,
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank: 0,
        max_concurrency,
        timeout_ms: 10_000,
        allow_private_network: true,
        supports_tools: true,
        max_output_tokens: None,
        headers: BTreeMap::new(),
        ..Default::default()
    }
}

fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    let status = cmd.current_dir(dir).args(args).status().expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

fn init_repo(dir: &Path) {
    fs::create_dir_all(dir.join("src")).expect("create src");
    fs::write(dir.join("src/lib.rs"), "pub fn answer() -> i32 { 1 }\n").expect("write lib.rs");
    git(dir, &["init"]);
    git(dir, &["config", "user.name", "test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
}

fn decode_chunked(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < raw.len() {
        let Some(rel) = raw[i..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size = usize::from_str_radix(String::from_utf8_lossy(&raw[i..i + rel]).trim(), 16)
            .unwrap_or(0);
        i += rel + 2;
        if size == 0 || i + size > raw.len() {
            break;
        }
        out.extend_from_slice(&raw[i..i + size]);
        i += size + 2;
    }
    out
}

fn mcp_call(port: u16, tool: &str, args: Value) -> (bool, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": tool, "arguments": args}
    })
    .to_string();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nAccept: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect mcp");
    stream.write_all(req.as_bytes()).expect("write mcp req");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read mcp resp");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http headers");
    let headers = String::from_utf8_lossy(&raw[..split]).to_ascii_lowercase();
    let body_bytes = if headers.contains("transfer-encoding: chunked") {
        decode_chunked(&raw[split + 4..])
    } else {
        raw[split + 4..].to_vec()
    };
    let resp: Value = serde_json::from_slice(&body_bytes).expect("parse jsonrpc");
    let result = &resp["result"];
    let is_error = result["isError"].as_bool().unwrap_or(false);
    let text = result["content"][0]["text"].as_str().expect("mcp text");
    let payload = serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()));
    (is_error, payload)
}

#[test]
fn host_guard_clamps_overprovisioned_concurrency_on_small_machine() {
    let dir = TestDir::new("clamp");
    let ledger = PoolLedger::open(&dir.path().join("pool.sqlite")).expect("open ledger");
    let policy = PoolPolicy {
        max_global_concurrency: 50,
        max_writer_concurrency: Some(20),
        ..PoolPolicy::default()
    };
    let config = PoolConfig {
        policy,
        endpoints: vec![make_endpoint("http://127.0.0.1:1/v1".into(), 20)],
        ..PoolConfig::default()
    };
    let scheduler = PoolScheduler::new(config, ledger).expect("scheduler");
    let status = scheduler.update_host_snapshot(snapshot!(4, 10, 8192, 6000, 27));
    assert!(status.effective_global_concurrency <= 8);
    assert!(status.effective_writer_concurrency <= 4);
    assert!(scheduler.free_lane_counts(wall_now_ms(), true).unwrap().1 <= 4);
}

#[test]
fn host_guard_pauses_at_90_percent_queues_and_resumes_with_hysteresis() {
    let dir = TestDir::new("hysteresis");
    let repo_dir = dir.path().join("repo");
    let state_dir = dir.path().join("state");
    let worktree_dir = dir.path().join("worktrees");
    let config_path = dir.path().join("pool.json");
    let db_path = dir.path().join("pool.sqlite");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    fs::create_dir_all(&worktree_dir).expect("create worktree_dir");
    init_repo(&repo_dir);

    let mock = MockServer::start();
    let ledger = PoolLedger::open(&db_path).expect("open ledger");
    let policy = PoolPolicy {
        host_max_cpu_percent: 90,
        host_resume_hysteresis_percent: 8,
        queue_wait_ms: 10_000,
        allow_external_writer: true,
        ..PoolPolicy::default()
    };
    let config = PoolConfig {
        policy,
        endpoints: vec![make_endpoint(mock.base_url(), 2)],
        ..PoolConfig::default()
    };
    let scheduler = Arc::new(PoolScheduler::new(config, ledger).expect("scheduler"));
    let daemon = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir,
            worktree_dir,
            config_path,
            db_path,
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        Arc::clone(&scheduler),
    )
    .expect("spawn daemon");
    let port = daemon.port();

    scheduler.update_host_snapshot(snapshot!(16, 92, 32768, 24000, 25));
    let (err, status) = mcp_call(port, "axon_status", json!({}));
    assert!(!err, "axon_status failed: {status}");
    assert_eq!(status["pool"]["summary"]["hostPressureState"], "paused");
    assert_eq!(status["pool"]["summary"]["freeWriterIdle"], 0);

    let (err, dispatch) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "replace 1 with 42 in src/lib.rs",
            "workspaceKey": repo_dir.to_string_lossy(),
            "role": "writer",
            "isolation": "worktree",
            "ownedFiles": ["src/lib.rs"],
            "keepWorktree": true,
            "async": true,
            "maxCostTier": "free_pool"
        }),
    );
    assert!(!err, "axon_dispatch failed: {dispatch}");
    assert_eq!(dispatch["status"], "queued");
    let job_id = dispatch["jobId"].as_str().expect("jobId").to_string();

    thread::sleep(Duration::from_millis(200));
    scheduler.update_host_snapshot(snapshot!(16, 85, 32768, 24000, 25));
    let (err, status) = mcp_call(port, "axon_status", json!({}));
    assert!(!err, "axon_status cooldown failed: {status}");
    assert_eq!(status["pool"]["summary"]["hostPressureState"], "paused");
    let (err, job) = mcp_call(port, "axon_job_status", json!({"jobId": job_id}));
    assert!(!err, "axon_job_status cooldown failed: {job}");
    assert_eq!(job["job"]["status"].as_str(), Some("queued"));

    scheduler.update_host_snapshot(snapshot!(16, 75, 32768, 24000, 25));
    let (err, status) = mcp_call(port, "axon_status", json!({}));
    assert!(!err, "axon_status resumed failed: {status}");
    assert_eq!(status["pool"]["summary"]["hostPressureState"], "normal");

    let deadline = Instant::now() + Duration::from_secs(30);
    let final_job = loop {
        let (err, job) = mcp_call(port, "axon_job_status", json!({"jobId": job_id}));
        assert!(!err, "axon_job_status poll failed: {job}");
        match job["job"]["status"].as_str() {
            Some("completed") => break job,
            Some("failed" | "cancelled") => panic!("job ended unexpectedly: {job}"),
            _ if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            _ => panic!("timed out waiting for job completion: {job}"),
        }
    };

    let wt_path = final_job["job"]["result"]["worktree"]["worktreePath"]
        .as_str()
        .expect("worktreePath");
    let content = fs::read_to_string(Path::new(wt_path).join("src/lib.rs")).expect("read lib.rs");
    assert!(
        content.contains("42"),
        "expected 42 in src/lib.rs: {content}"
    );
}
