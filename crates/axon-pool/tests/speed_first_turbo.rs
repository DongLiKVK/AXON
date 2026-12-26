use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, EndpointConfig, HttpWriterConfig,
    IsolatedWorktree, PoolConfig, PoolLedger, PoolPolicy, PoolScheduler, RoutingObjective,
    run_http_tool_writer, spawn_daemon, wall_now_ms,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "axon_speed_turbo_{tag}_{}_{}_{n}",
            std::process::id(),
            wall_now_ms()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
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
    recorded: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(responses: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("mock addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let rec = Arc::clone(&recorded);
        let st = Arc::clone(&stop);
        let mut queue: VecDeque<Value> = responses.into();
        let handle = thread::spawn(move || {
            for stream in listener.incoming() {
                if st.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = stream else { break };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let Some(body) = read_http_body(&mut stream) else {
                    continue;
                };
                if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                    rec.lock().expect("lock recorded").push(val);
                }
                let payload = queue
                    .pop_front()
                    .unwrap_or_else(|| text_resp("done"))
                    .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Self {
            addr,
            recorded,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn recorded(&self) -> Vec<Value> {
        self.recorded.lock().expect("lock recorded").clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_body(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let len = String::from_utf8_lossy(&buf[..header_end])
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < header_end + len {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let end = header_end + len.min(buf.len() - header_end);
    Some(buf[header_end..end].to_vec())
}

fn tool_resp(id: &str, name: &str, args: Value) -> Value {
    json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": id,
                    "type": "function",
                    "function": { "name": name, "arguments": args.to_string() }
                }]
            },
            "finish_reason": "tool_calls"
        }],
        "usage": { "prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70 }
    })
}

fn text_resp(content: &str) -> Value {
    json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 50, "completion_tokens": 10, "total_tokens": 60 }
    })
}

fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir).args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.output().expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(dir: &Path, files: &[(&str, &str)]) {
    fs::create_dir_all(dir).expect("create repo dir");
    git(dir, &["init"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    for (rel, body) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&p, body).expect("write file");
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
}

fn daemon_rpc(addr: SocketAddr, token: &str, method: &str, params: Value) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params
    })
    .to_string();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).expect("connect daemon");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set timeout");
    stream.write_all(req.as_bytes()).expect("write request");
    stream.flush().expect("flush");
    let raw = read_http_body(&mut stream).expect("read rpc body");
    serde_json::from_slice(&raw).expect("parse rpc json")
}

#[test]
fn pool_policy_speed_first_config_defaults_and_validation() {
    let default_policy = PoolPolicy::default();
    assert_eq!(default_policy.default_cost_tier, None);
    assert_eq!(
        default_policy.routing_objective,
        RoutingObjective::CostFirst
    );
    assert!(!default_policy.allow_paid_race);
    assert_eq!(default_policy.default_hedge_after_ms, None);
    assert_eq!(
        default_policy.effective_default_cost_tier(),
        CostTier::FreePool
    );

    let mut cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::PaidMid,
            default_cost_tier: Some(CostTier::PaidHigh),
            ..PoolPolicy::default()
        },
        ..PoolConfig::default()
    };
    assert!(cfg.validate().is_err(), "default_cost_tier > max_cost_tier");

    cfg.policy.default_cost_tier = Some(CostTier::PaidMid);
    cfg.policy.default_hedge_after_ms = Some(10);
    assert!(cfg.validate().is_err(), "hedge < 50ms must fail");

    cfg.policy.default_hedge_after_ms = Some(12_000);
    cfg.policy.routing_objective = RoutingObjective::SpeedFirst;
    cfg.policy.allow_paid_race = true;
    cfg.endpoints.push(EndpointConfig {
        id: "ep1".into(),
        family: "gemini".into(),
        base_url: "https://example.com/v1".into(),
        model: "gemini-4-neon".into(),
        cost_tier: CostTier::PaidMid,
        reasoning_effort: Some("turbo".into()),
        ..EndpointConfig::default()
    });
    assert!(
        cfg.validate().is_err(),
        "invalid reasoning_effort must fail"
    );

    cfg.endpoints[0].reasoning_effort = Some("low".into());
    cfg.validate().expect("valid speed-first config");
    assert_eq!(cfg.policy.effective_default_cost_tier(), CostTier::PaidMid);
}

#[test]
fn http_writer_multi_replace_atomic_success_and_rollback() {
    let tmp = TestDir::new("multi_replace");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    init_repo(
        &repo,
        &[(
            "src/calc.rs",
            "pub fn a() -> i32 { 1 }\npub fn b() -> i32 { 2 }\n",
        )],
    );
    let wt = IsolatedWorktree::create(&repo, &wt_base).expect("create worktree");
    let owned = vec!["src/calc.rs".to_string()];

    let server = MockServer::start(vec![
        // First attempt fails on edit #1 -> must NOT write edit #0 to disk.
        tool_resp(
            "c1",
            "edit_file",
            json!({
                "path": "src/calc.rs",
                "mode": "multi_replace",
                "edits": [
                    { "old_text": "{ 1 }", "new_text": "{ 10 }" },
                    { "old_text": "NONEXISTENT", "new_text": "{ 20 }" }
                ]
            }),
        ),
        // Second attempt applies both atomically.
        tool_resp(
            "c2",
            "edit_file",
            json!({
                "path": "src/calc.rs",
                "mode": "multi_replace",
                "edits": [
                    { "old_text": "{ 1 }", "new_text": "{ 10 }" },
                    { "old_text": "{ 2 }", "new_text": "{ 20 }" }
                ]
            }),
        ),
        text_resp("done"),
    ]);

    let cfg = HttpWriterConfig {
        max_turns: 4,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let out = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-model",
        "Update both functions.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("writer run succeeds");
    assert_eq!(out.edits_applied, 1);

    let recorded = server.recorded();
    let msgs_t2 = recorded[1]["messages"].as_array().expect("messages t2");
    let tool_err: Value = serde_json::from_str(
        msgs_t2
            .iter()
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == "c1")
            .expect("c1 tool msg")["content"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(tool_err["ok"], json!(false));
    assert!(tool_err["error"].as_str().unwrap().contains("edit #1"));

    let final_src = fs::read_to_string(wt.worktree_path().join("src/calc.rs")).unwrap();
    assert!(final_src.contains("10"));
    assert!(final_src.contains("20"));
}

#[test]
fn http_writer_packs_readonly_reference_files_and_forwards_reasoning_effort() {
    let tmp = TestDir::new("ref_and_effort");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    init_repo(
        &repo,
        &[
            ("src/lib.rs", "pub fn val() -> i32 { 1 }\n"),
            ("tests/spec.rs", "assert_eq!(val(), 42);\n"),
        ],
    );
    let wt = IsolatedWorktree::create(&repo, &wt_base).expect("create worktree");
    let owned = vec!["src/lib.rs".to_string()];

    let server = MockServer::start(vec![
        tool_resp(
            "c1",
            "edit_file",
            json!({
                "path": "src/lib.rs",
                "mode": "replace",
                "old_text": "1",
                "new_text": "42"
            }),
        ),
        text_resp("done"),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 4,
        reference_files: vec!["tests/spec.rs".into(), "src/lib.rs".into()],
        reasoning_effort: Some("low".into()),
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "gemini-4-neon",
        "Make tests/spec.rs pass.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("writer run succeeds");

    let recorded = server.recorded();
    assert_eq!(recorded[0]["reasoning_effort"], json!("low"));
    let user_msg = recorded[0]["messages"][1]["content"].as_str().unwrap();
    assert!(user_msg.contains("Read-only referenceFiles snapshots (DO NOT edit these files):"));
    assert!(user_msg.contains("--- [REF] tests/spec.rs ---"));
    assert!(user_msg.contains("assert_eq!(val(), 42);"));
    assert!(
        !user_msg.contains("--- [REF] src/lib.rs ---"),
        "owned file must not be duplicated in referenceFiles"
    );
}

#[test]
fn speed_first_daemon_defaults_tier_allows_paid_race_and_short_hedge() {
    let tmp = TestDir::new("daemon_race");
    let repo = tmp.path().join("repo");
    init_repo(&repo, &[("src/app.rs", "pub fn answer() -> i32 { 0 }\n")]);

    let s1 = MockServer::start(vec![
        tool_resp(
            "c1",
            "edit_file",
            json!({"path": "src/app.rs", "mode": "replace", "old_text": "0", "new_text": "42"}),
        ),
        text_resp("done"),
    ]);
    let s2 = MockServer::start(vec![
        tool_resp(
            "c2",
            "edit_file",
            json!({"path": "src/app.rs", "mode": "replace", "old_text": "0", "new_text": "42"}),
        ),
        text_resp("done"),
    ]);

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::PaidMid,
            default_cost_tier: Some(CostTier::PaidMid),
            routing_objective: RoutingObjective::SpeedFirst,
            allow_paid_race: true,
            default_hedge_after_ms: Some(12_000),
            max_global_concurrency: 6,
            allow_external_writer: true,
            host_guard_enabled: false,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            EndpointConfig {
                id: "fast-ds".into(),
                family: "deepseek".into(),
                base_url: s1.base_url(),
                model: "deepseek-flash".into(),
                cost_tier: CostTier::PaidMid,
                rank: 5,
                max_concurrency: 2,
                allow_private_network: true,
                supports_tools: true,
                ..EndpointConfig::default()
            },
            EndpointConfig {
                id: "fast-gem".into(),
                family: "gemini".into(),
                base_url: s2.base_url(),
                model: "gemini-4-neon".into(),
                cost_tier: CostTier::PaidMid,
                rank: 8,
                max_concurrency: 2,
                allow_private_network: true,
                supports_tools: true,
                ..EndpointConfig::default()
            },
        ],
        ..PoolConfig::default()
    };
    let db = tmp.path().join("pool.db");
    let ledger = PoolLedger::open(&db).expect("open ledger");
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).expect("new scheduler"));
    let state_dir = tmp.path().join("state");
    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: state_dir.clone(),
        worktree_dir: tmp.path().join("wt"),
        config_path: state_dir.join("pool.toml"),
        db_path: db.clone(),
        allow_writer: true,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    };
    let daemon = spawn_daemon(opts, sched).expect("spawn daemon");

    let rpc = daemon_rpc(
        daemon.addr(),
        daemon.control_token(),
        "tools/call",
        json!({
            "name": "axon_dispatch",
            "arguments": {
                "prompt": "Set answer to 42",
                "role": "writer",
                "isolation": "worktree",
                "workspaceKey": repo.to_string_lossy(),
                "ownedFiles": ["src/app.rs"],
                "race": 2,
                "async": false
            }
        }),
    );
    let text = rpc["result"]["content"][0]["text"]
        .as_str()
        .expect("rpc tool text");
    let parsed: Value = serde_json::from_str(text).expect("tool json");
    assert_eq!(parsed["ok"], json!(true), "rpc failed: {parsed}");
    assert_eq!(parsed["job"]["status"], json!("completed"), "job: {parsed}");
    assert_eq!(parsed["job"]["result"]["raceCount"], json!(2));
    assert_eq!(parsed["job"]["result"]["costTier"], json!("paid_mid"));
}
