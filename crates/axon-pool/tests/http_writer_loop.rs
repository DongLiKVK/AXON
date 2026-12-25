use axon_pool::{
    CostTier, DispatchBudgetSpec, EndpointConfig, HttpWriterConfig, IsolatedWorktree, PoolConfig,
    PoolLedger, PoolPolicy, PoolScheduler, WriterDispatchRequest, execute_verify_command,
    resolve_node_exe, run_http_tool_writer, wall_now_ms,
};
use rusqlite::Connection;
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
            "axon_http_writer_{tag}_{}_{}_{n}",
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
        let addr = listener.local_addr().expect("mock local addr");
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
                    .unwrap_or_else(|| text_resp("fallback", 1, 0, 1))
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

fn tool_resp(calls: &[(&str, &str, Value)], prompt: u64, cached: u64, completion: u64) -> Value {
    let tool_calls: Vec<Value> = calls
        .iter()
        .map(|(id, name, args)| {
            json!({
                "id": id,
                "type": "function",
                "function": { "name": name, "arguments": args.to_string() }
            })
        })
        .collect();
    json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": null, "tool_calls": tool_calls },
            "finish_reason": "tool_calls"
        }],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
            "prompt_tokens_details": { "cached_tokens": cached }
        }
    })
}

fn text_resp(content: &str, prompt: u64, cached: u64, completion: u64) -> Value {
    json!({
        "id": "chatcmpl-mock",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
            "prompt_tokens_details": { "cached_tokens": cached }
        }
    })
}

fn git(dir: &Path, args: &[&str]) -> String {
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
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path, files: &[(&str, &str)]) -> String {
    fs::create_dir_all(dir).expect("create repo dir");
    git(dir, &["init"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    for (rel, body) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).expect("create parent dir");
        }
        fs::write(&p, body).expect("write seed file");
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
    git(dir, &["rev-parse", "HEAD"])
}

fn node_verify(file: &str, needle: &str) -> String {
    let node = resolve_node_exe();
    format!(
        "\"{}\" -e \"const fs=require('fs');process.exit(fs.readFileSync('{}','utf8').includes('{}')?0:1)\"",
        Path::new(&node).display(),
        file,
        needle
    )
}

#[test]
fn http_tool_writer_multi_turn_read_edit_verify_self_repair_and_usage() {
    let tmp = TestDir::new("multi_turn");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let db_path = tmp.path().join("pool.db");
    let head = init_repo(&repo, &[("src/lib.rs", "pub fn value() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];

    let server = MockServer::start(vec![
        tool_resp(
            &[("c1", "read_file", json!({"path": "src/lib.rs"}))],
            100,
            10,
            20,
        ),
        tool_resp(
            &[(
                "c2",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "1", "new_text": "99"}),
            )],
            120,
            20,
            25,
        ),
        tool_resp(&[("c3", "run_verify", json!({}))], 140, 30, 15),
        tool_resp(
            &[
                (
                    "c4",
                    "edit_file",
                    json!({"path": "src/lib.rs", "mode": "replace", "old_text": "99", "new_text": "42"}),
                ),
                ("c5", "run_verify", json!({})),
            ],
            160,
            40,
            30,
        ),
    ]);

    let ep = EndpointConfig {
        id: "mock-ep".into(),
        display_name: "Mock DeepSeek".into(),
        enabled: true,
        family: "deepseek".into(),
        base_url: server.base_url(),
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec![],
        cost_tier: CostTier::FreePool,
        capabilities: vec![],
        rank: 0,
        max_concurrency: 2,
        timeout_ms: 10_000,
        allow_private_network: true,
        supports_tools: true,
        max_output_tokens: None,
        headers: BTreeMap::new(),
        ..Default::default()
    };
    let pool_cfg = PoolConfig {
        endpoints: vec![ep],
        policy: PoolPolicy::default(),
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&db_path).expect("open ledger");
    let scheduler = PoolScheduler::new(pool_cfg, ledger).expect("scheduler");

    let now_ms = wall_now_ms();
    let wt = IsolatedWorktree::create_for_attempt(
        &repo, &wt_base, &owned, "ltask-1", "att-1", None, None, None, now_ms,
    )
    .expect("create worktree");
    let mut req = WriterDispatchRequest::simple(
        "req-multi-turn-1",
        "Change src/lib.rs to return 42.",
        owned.clone(),
        CostTier::FreePool,
    );
    req.verify_command = Some(node_verify("src/lib.rs", "42"));
    req.budget = Some(DispatchBudgetSpec::logical_default("t1"));
    let permits = scheduler
        .try_reserve_writer_permit(&req, now_ms)
        .expect("reserve permit");
    let cancel = AtomicBool::new(false);
    let receipt = scheduler
        .dispatch_writer_with_permits(&req, wt.worktree_path(), &head, 0, permits, 0, &cancel)
        .expect("dispatch writer");

    assert!(
        fs::read_to_string(wt.worktree_path().join("src/lib.rs"))
            .unwrap()
            .contains("42")
    );
    assert!(
        fs::read_to_string(repo.join("src/lib.rs"))
            .unwrap()
            .contains('1')
    );
    assert!(wt.inspect_changes(&owned).is_ok());
    assert_eq!(receipt.writer_turns, Some(4));
    assert_eq!(receipt.verify_passed, Some(true));
    assert_eq!(receipt.finish_reason, "verified_fast_finish");

    assert_eq!(
        (
            receipt.usage.prompt_tokens,
            receipt.usage.cached_tokens,
            receipt.usage.completion_tokens
        ),
        (Some(520), Some(100), Some(90))
    );
    let conn = Connection::open(&db_path).expect("open sqlite");
    let row: (i64, i64, i64) = conn
        .query_row(
            "SELECT prompt_tokens, cached_prompt_tokens, completion_tokens FROM dispatch_log WHERE request_id = ?1",
            [&req.request_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .expect("query dispatch_log");
    assert_eq!(row, (520, 100, 90));
}

#[test]
fn http_tool_writer_auto_verify_gate_triggers_self_repair() {
    let tmp = TestDir::new("auto_verify");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    init_repo(&repo, &[("src/lib.rs", "pub fn value() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let wt = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &owned,
        "ltask-2",
        "att-1",
        None,
        None,
        None,
        wall_now_ms(),
    )
    .expect("create worktree");

    let server = MockServer::start(vec![
        tool_resp(
            &[(
                "c1",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "1", "new_text": "99"}),
            )],
            50,
            0,
            10,
        ),
        text_resp("done", 60, 10, 5),
        tool_resp(
            &[(
                "c2",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "99", "new_text": "42"}),
            )],
            70,
            20,
            10,
        ),
        text_resp("fixed", 80, 30, 5),
    ]);

    let cfg = HttpWriterConfig {
        max_turns: 8,
        verify_command: Some(node_verify("src/lib.rs", "42")),
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let outcome = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-model",
        "Fix src/lib.rs to return 42.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("run http tool writer");

    assert!(outcome.verify_passed && outcome.verify_runs >= 2);
    assert!(
        fs::read_to_string(wt.worktree_path().join("src/lib.rs"))
            .unwrap()
            .contains("42")
    );
}

#[test]
fn http_tool_writer_enforces_scope_placeholder_size_and_l0_guards() {
    let tmp = TestDir::new("guards");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let secret = concat!("sk-", "1234567890abcdef");
    let big_file: String = (0..320).map(|i| format!("// line {i}\n")).collect();
    let secret_file = format!("pub const KEY: &str = \"{secret}\";\n");
    init_repo(
        &repo,
        &[
            ("src/owned.rs", "let x = 1;\nlet x = 1;\npub fn ok() {}\n"),
            ("src/other.rs", "pub fn other() {}\n"),
            ("src/big.rs", &big_file),
            ("src/secret.rs", &secret_file),
        ],
    );
    let owned = vec!["src/owned.rs".to_string(), "src/big.rs".to_string()];
    let wt = IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &owned,
        "ltask-3",
        "att-1",
        None,
        None,
        None,
        wall_now_ms(),
    )
    .expect("create worktree");

    let rejected_ids = ["g1", "g2", "g3", "g4", "g5", "g6"];
    let server = MockServer::start(vec![
        tool_resp(
            &[
                (
                    "g1",
                    "edit_file",
                    json!({"path": "src/other.rs", "mode": "replace", "old_text": "other", "new_text": "bad"}),
                ),
                (
                    "g2",
                    "edit_file",
                    json!({"path": "../escape.rs", "mode": "write", "content": "bad"}),
                ),
                (
                    "g3",
                    "edit_file",
                    json!({"path": "src/owned.rs", "mode": "replace", "old_text": "let x = 1;", "new_text": "let x = 2;"}),
                ),
                (
                    "g4",
                    "edit_file",
                    json!({"path": "src/owned.rs", "mode": "replace", "old_text": "pub fn ok() {}", "new_text": "// ..."}),
                ),
                (
                    "g5",
                    "edit_file",
                    json!({"path": "src/big.rs", "mode": "write", "content": "small\n"}),
                ),
                ("g6", "read_file", json!({"path": "src/secret.rs"})),
            ],
            80,
            0,
            30,
        ),
        tool_resp(
            &[(
                "ok1",
                "edit_file",
                json!({"path": "src/owned.rs", "mode": "replace", "old_text": "pub fn ok() {}", "new_text": "pub fn ok() { let _ = 1; }"}),
            )],
            90,
            10,
            20,
        ),
        text_resp("done", 100, 20, 5),
    ]);

    let cfg = HttpWriterConfig {
        max_turns: 6,
        verify_command: None,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-model",
        "Edit src/owned.rs safely.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("guard test completes");

    let recorded = server.recorded();
    assert!(!recorded.is_empty());
    for body in &recorded {
        assert!(
            !body.to_string().contains(secret),
            "secret leaked in request"
        );
    }
    let last_msgs = recorded.last().unwrap()["messages"]
        .as_array()
        .expect("messages array");
    for id in rejected_ids {
        let msg = last_msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
            .unwrap_or_else(|| panic!("missing tool result for {id}"));
        let content = msg["content"].as_str().expect("tool content str");
        let parsed: Value = serde_json::from_str(content).expect("tool result json");
        assert_eq!(
            parsed["ok"],
            Value::Bool(false),
            "expected {id} rejected: {content}"
        );
    }
    assert!(
        fs::read_to_string(wt.worktree_path().join("src/owned.rs"))
            .unwrap()
            .contains("pub fn ok() { let _ = 1; }")
    );

    let l0_server = MockServer::start(vec![]);
    let l0_cfg = HttpWriterConfig {
        max_turns: 4,
        verify_command: Some("git reset --hard".into()),
        ..HttpWriterConfig::default()
    };
    let l0_res = run_http_tool_writer(
        &l0_server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-model",
        "Should fail immediately.",
        wt.worktree_path(),
        &owned,
        &l0_cfg,
        &cancel,
    );
    assert!(l0_res.is_err());
    assert!(l0_server.recorded().is_empty());
}

#[test]
fn execute_verify_command_sets_python_dont_write_bytecode() {
    let tmp = TestDir::new("pythondontwritebytecode");
    let cancel = AtomicBool::new(false);
    #[cfg(windows)]
    let cmd = "echo %PYTHONDONTWRITEBYTECODE%";
    #[cfg(not(windows))]
    let cmd = "printf %s \"$PYTHONDONTWRITEBYTECODE\"";

    let out = execute_verify_command(tmp.path(), cmd, 5_000, &cancel).expect("run verify");
    assert!(out.ok, "verify failed: {:?}", out);
    assert_eq!(out.redacted_output.trim(), "1");
}

#[test]
fn http_tool_writer_preserves_extra_content_thought_signature_across_turns() {
    let tmp = TestDir::new("extra_content");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wt");
    let _head = init_repo(&repo, &[("src/lib.rs", "pub fn val() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let wt = IsolatedWorktree::create(&repo, &wt_base).expect("create worktree");

    let turn1 = json!({
        "id": "chatcmpl-t1",
        "object": "chat.completion",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": null,
                "extra_content": { "google": { "msg_sig": "msg_sig_456" } },
                "tool_calls": [{
                    "id": "c1",
                    "type": "function",
                    "function": {
                        "name": "read_file",
                        "arguments": json!({"path": "src/lib.rs"}).to_string()
                    },
                    "extra_content": { "google": { "thought_signature": "sig_test_opaque_token_123" } }
                }]
            },
            "finish_reason": "tool_calls"
        }],
        "usage": { "prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120 }
    });
    let server = MockServer::start(vec![
        turn1,
        tool_resp(
            &[(
                "c2",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "1", "new_text": "2"}),
            )],
            120,
            0,
            20,
        ),
        text_resp("done", 140, 0, 10),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 4,
        verify_command: None,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let res = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "gemini-4-neon",
        "Change 1 to 2 in src/lib.rs.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("writer run succeeds");
    assert_eq!(res.turns_used, 3);

    let recorded = server.recorded();
    assert!(recorded.len() >= 2, "expected at least 2 requests");
    let turn2_msgs = recorded[1]["messages"].as_array().expect("turn2 messages");
    let assistant_t1 = turn2_msgs
        .iter()
        .find(|m| m["role"] == "assistant")
        .expect("assistant message in turn 2");
    assert_eq!(
        assistant_t1["extra_content"],
        json!({ "google": { "msg_sig": "msg_sig_456" } })
    );
    assert_eq!(
        assistant_t1["tool_calls"][0]["extra_content"],
        json!({ "google": { "thought_signature": "sig_test_opaque_token_123" } })
    );
    for m in turn2_msgs {
        if m["role"] != "assistant" {
            assert!(
                m.get("extra_content").is_none(),
                "non-assistant message should omit extra_content: {m}"
            );
        }
    }
    let turn3_msgs = recorded[2]["messages"].as_array().expect("turn3 messages");
    let assistants: Vec<&Value> = turn3_msgs
        .iter()
        .filter(|m| m["role"] == "assistant")
        .collect();
    assert_eq!(assistants.len(), 2);
    assert!(
        assistants[1].get("extra_content").is_none(),
        "assistant without message extra_content should omit key"
    );
    assert!(
        assistants[1]["tool_calls"][0]
            .get("extra_content")
            .is_none(),
        "tool call without extra_content should omit key"
    );
}
