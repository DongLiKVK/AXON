//! End-to-end integration tests for W2-Z Wave 2 cross-line integration:
//! - Explorer readonly mode (`enableReadonlyTools: true`): search/list/read, no worktree, no disk writes, TieredRedact
//! - `outputSchema` JSON validation with automatic 1x slot-rotation retry
//! - `taskKind` / `minCapability` routing and `referenceFiles` `path:start-end` line slicing
//! - `axon_dispatch_batch` + `axon_wait(mode="any")` + `axon_read_diff` + `axon_retry(allowCompleted=true)` + `axon_apply_batch`

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::thread;

use axon_pool::config::{CostTier, EndpointConfig, PoolConfig};
use axon_pool::daemon::{
    DaemonHandle, DaemonHardeningConfig, DaemonOptions, spawn_daemon_with_hardening,
};
use axon_pool::ledger::PoolLedger;
use axon_pool::scheduler::PoolScheduler;
use serde_json::{Value, json};
use tempfile::TempDir;

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_temp_repo(files: &[(&str, &str)]) -> (TempDir, String) {
    let tmp = TempDir::new().expect("tempdir repo");
    let root = tmp.path();
    git(root, &["init", "-b", "main"]);
    git(root, &["config", "user.email", "test@axon.local"]);
    git(root, &["config", "user.name", "Axon Test"]);
    for (rel, content) in files {
        let p = root.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(&p, content).expect("write file");
    }
    git(root, &["add", "."]);
    git(root, &["commit", "-m", "init"]);
    let head = git(root, &["rev-parse", "HEAD"]);
    (tmp, head)
}

fn read_http_body(stream: &mut std::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        let n = stream.read(&mut tmp).expect("read req");
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let hdr_end = pos + 4;
            let hdr_str = String::from_utf8_lossy(&buf[..hdr_end]);
            let cl = hdr_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if buf.len() >= hdr_end + cl {
                return String::from_utf8_lossy(&buf[hdr_end..hdr_end + cl]).to_string();
            }
        }
    }
    String::new()
}

fn spawn_mock_openai(
    handler: impl Fn(usize, &Value) -> Value + Send + Sync + 'static,
) -> (String, Arc<std::sync::Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let addr = listener.local_addr().expect("local addr");
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap_bg = Arc::clone(&captured);
    let counter = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(handler);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            let body_str = read_http_body(&mut stream);
            let req_json: Value = serde_json::from_str(&body_str).unwrap_or(Value::Null);
            cap_bg.lock().unwrap().push(req_json.clone());
            let idx = counter.fetch_add(1, Ordering::SeqCst);
            let resp_json = handler(idx, &req_json);
            let payload = serde_json::to_string(&resp_json).unwrap();
            let http = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            let _ = stream.write_all(http.as_bytes());
        }
    });
    (format!("http://{addr}/v1"), captured)
}

fn spawn_test_daemon(
    endpoints: Vec<EndpointConfig>,
    allow_writer: bool,
) -> (TempDir, DaemonHandle) {
    let tmp = TempDir::new().expect("daemon tempdir");
    let state_dir = tmp.path().join("state");
    let worktree_dir = tmp.path().join("worktrees");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&worktree_dir).unwrap();
    let cfg_path = state_dir.join("config.toml");
    let db_path = state_dir.join("ledger.db");

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.max_global_concurrency = 6;
    cfg.policy.max_writer_concurrency = Some(4);
    cfg.policy.default_hedge_after_ms = Some(0);
    cfg.policy.host_guard_enabled = false;
    cfg.policy.max_http_writer_turns = 8;
    cfg.endpoints = endpoints;
    axon_pool::config::save_config(&cfg_path, &cfg).expect("save config");
    let ledger = PoolLedger::open(&db_path).expect("open ledger");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("scheduler"));

    let opts = DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir,
        worktree_dir,
        config_path: cfg_path,
        db_path,
        allow_writer,
        probe_on_start: false,
        inline_utf16_limit: 16_000,
        mcp_token: None,
    };
    let hardening = DaemonHardeningConfig {
        restricted_scopes: Vec::new(),
        enforce_sandbox_probe: false,
        sandbox_probe_hook: None,
    };
    let handle = spawn_daemon_with_hardening(
        opts,
        scheduler,
        axon_pool::DaemonHooks::default(),
        hardening,
    )
    .expect("spawn daemon");
    (tmp, handle)
}

fn mcp_call_tool(port: u16, id: u64, name: &str, args: Value) -> (bool, Value) {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let body = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": name, "arguments": args }
    }))
    .unwrap();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).expect("write mcp");
    let raw_body = read_http_body(&mut stream);
    let env: Value = serde_json::from_str(&raw_body).expect("parse mcp json");
    let is_err = env["result"]["isError"].as_bool().unwrap_or(true);
    let text = env["result"]["content"][0]["text"].as_str().unwrap_or("{}");
    let parsed: Value = serde_json::from_str(text).expect("parse tool payload");
    (is_err, parsed)
}

fn tool_call_msg(id: &str, name: &str, args: Value) -> Value {
    json!({
        "id": id,
        "type": "function",
        "function": {
            "name": name,
            "arguments": serde_json::to_string(&args).unwrap()
        }
    })
}

fn completion_text(model: &str, content: &str) -> Value {
    json!({
        "model": model,
        "choices": [{
            "finish_reason": "stop",
            "message": { "role": "assistant", "content": content }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
    })
}

fn completion_tools(model: &str, calls: Vec<Value>) -> Value {
    json!({
        "model": model,
        "choices": [{
            "finish_reason": "tool_calls",
            "message": { "role": "assistant", "content": Value::Null, "tool_calls": calls }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
    })
}

fn last_tool_result(req: &Value, call_id: &str) -> Value {
    req["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool" && m["tool_call_id"] == call_id)
        .and_then(|m| serde_json::from_str(m["content"].as_str()?).ok())
        .unwrap_or(Value::Null)
}

#[test]
fn explorer_readonly_search_no_disk_write_and_tiered_redact() {
    let real_pem_prefix = [
        "-----BEGIN ",
        "RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEArealhighconfidencekeymaterial\n-----END ",
        "RSA PRIVATE KEY-----\n",
    ]
    .concat();
    let placeholder_fixture = "let api_key = \"test_key\";\n";
    let (repo_tmp, _head) = init_temp_repo(&[
        ("src/lib.rs", "pub fn find_me() -> i32 { 42 }\n"),
        ("tests/fixture.rs", placeholder_fixture),
        ("secrets/id_rsa", real_pem_prefix.as_str()),
    ]);
    let repo_str = repo_tmp.path().to_string_lossy().to_string();

    let (base_url, captured) = spawn_mock_openai(|turn, req| match turn {
        0 => completion_tools(
            "mock-explorer",
            vec![
                tool_call_msg("c1", "list_files", json!({})),
                tool_call_msg("c2", "search_text", json!({"query": "find_me"})),
                tool_call_msg("c3", "read_file", json!({"path": "tests/fixture.rs"})),
                tool_call_msg("c4", "read_file", json!({"path": "secrets/id_rsa"})),
                tool_call_msg(
                    "c5",
                    "edit_file",
                    json!({"path": "src/lib.rs", "mode": "write", "content": "hacked"}),
                ),
            ],
        ),
        _ => {
            let r_list = last_tool_result(req, "c1");
            let r_search = last_tool_result(req, "c2");
            let r_fixture = last_tool_result(req, "c3");
            let r_secret = last_tool_result(req, "c4");
            let r_edit = last_tool_result(req, "c5");
            assert_eq!(r_list["ok"], true, "list_files failed: {r_list}");
            assert_eq!(
                r_search["matchCount"], 1,
                "search_text mismatch: {r_search}"
            );
            assert_eq!(
                r_fixture["ok"], true,
                "low-confidence placeholder should be redacted, not blocked: {r_fixture}"
            );
            assert!(
                r_fixture["content"]
                    .as_str()
                    .unwrap()
                    .contains("REDACTED_PLACEHOLDER"),
                "expected placeholder redaction marker: {r_fixture}"
            );
            assert_eq!(
                r_secret["ok"], false,
                "high-confidence private key must remain hard-blocked: {r_secret}"
            );
            assert_eq!(r_edit["ok"], false, "edit_file must be disabled: {r_edit}");
            assert!(
                r_edit["error"]
                    .as_str()
                    .unwrap()
                    .contains("disabled in readonly explorer mode"),
                "unexpected edit_file error: {r_edit}"
            );
            completion_text(
                "mock-explorer",
                "Found find_me at src/lib.rs:1 (read-only).",
            )
        }
    });

    let ep = EndpointConfig {
        id: "ep-explorer".into(),
        enabled: true,
        family: "mock".into(),
        base_url,
        model: "mock-explorer".into(),
        cost_tier: CostTier::FreePool,
        rank: 1,
        max_concurrency: 2,
        supports_tools: true,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let (daemon_tmp, daemon) = spawn_test_daemon(vec![ep], true);
    let (is_err, resp) = mcp_call_tool(
        daemon.port(),
        1,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "enableReadonlyTools": true,
            "workspaceKey": repo_str,
            "maxTurns": 6,
            "async": false,
            "prompt": "Find find_me and inspect fixtures safely."
        }),
    );
    assert!(!is_err, "dispatch failed: {resp}");
    assert_eq!(resp["ok"], true);
    assert!(
        resp.get("warnings").is_none(),
        "explorer must suppress no-disk warnings: {resp}"
    );
    let res = &resp["job"]["result"];
    assert_eq!(res["readonlyDiskTools"], true);
    assert_eq!(res["explorerMode"], true);
    assert_eq!(res["explorerTurns"], 2);
    assert!(res["fullText"].as_str().unwrap().contains("src/lib.rs:1"));

    // Verify exposed tool list never includes edit_file or run_verify.
    let req0 = &captured.lock().unwrap()[0];
    let tool_names: Vec<&str> = req0["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["function"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(tool_names, vec!["read_file", "search_text", "list_files"]);

    // Verify zero worktrees created and repo stayed completely clean.
    let wt_entries: Vec<_> = std::fs::read_dir(daemon_tmp.path().join("worktrees"))
        .unwrap()
        .collect();
    assert!(wt_entries.is_empty(), "explorer must not create worktrees");
    assert_eq!(git(repo_tmp.path(), &["status", "--porcelain"]), "");
    daemon.stop();
}

#[test]
fn output_schema_invalid_json_auto_rotates_slot_and_retries_once() {
    let (bad_url, _cap_bad) = spawn_mock_openai(|_idx, _req| {
        completion_text("bad-model", "Sorry, here is plain prose instead of JSON.")
    });
    let (good_url, _cap_good) = spawn_mock_openai(|_idx, _req| {
        completion_text("good-model", r#"{"summary":"ok","count":2}"#)
    });
    let (bad2_url, _cap_bad2) =
        spawn_mock_openai(|_idx, _req| completion_text("bad2-model", "still not json"));

    let schema = json!({
        "type": "object",
        "required": ["summary", "count"],
        "additionalProperties": false,
        "properties": {
            "summary": { "type": "string", "minLength": 1 },
            "count": { "type": "integer" }
        }
    });

    let ep_bad = EndpointConfig {
        id: "slot-bad".into(),
        enabled: true,
        family: "mock-a".into(),
        base_url: bad_url,
        model: "bad-model".into(),
        cost_tier: CostTier::FreePool,
        rank: 1,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let ep_good = EndpointConfig {
        id: "slot-good".into(),
        enabled: true,
        family: "mock-b".into(),
        base_url: good_url,
        model: "good-model".into(),
        cost_tier: CostTier::FreePool,
        rank: 2,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let (_tmp, daemon) = spawn_test_daemon(vec![ep_bad, ep_good], false);
    let (is_err, resp) = mcp_call_tool(
        daemon.port(),
        1,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "outputSchema": schema,
            "async": false,
            "prompt": "Return summary and count as JSON."
        }),
    );
    assert!(!is_err, "expected schema retry to succeed: {resp}");
    assert_eq!(
        resp["job"]["status"], "completed",
        "schema retry job failed: {resp}"
    );
    let res = &resp["job"]["result"];
    assert_eq!(res["slotId"], "slot-good", "unexpected resp: {resp}");
    assert_eq!(res["schemaValidated"], true);
    assert_eq!(res["schemaRetryCount"], 1);
    assert_eq!(res["parsedOutput"], json!({"summary": "ok", "count": 2}));
    daemon.stop();

    // When both slots emit invalid JSON, job fails cleanly after 1 retry.
    let ep_b1 = EndpointConfig {
        id: "slot-b1".into(),
        enabled: true,
        family: "mock-a".into(),
        base_url: bad2_url.clone(),
        model: "bad2-model".into(),
        cost_tier: CostTier::FreePool,
        rank: 1,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let ep_b2 = EndpointConfig {
        id: "slot-b2".into(),
        enabled: true,
        family: "mock-b".into(),
        base_url: bad2_url,
        model: "bad2-model".into(),
        cost_tier: CostTier::FreePool,
        rank: 2,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let (_tmp2, daemon2) = spawn_test_daemon(vec![ep_b1, ep_b2], false);
    let (_is_err2, resp2) = mcp_call_tool(
        daemon2.port(),
        2,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "outputSchema": schema,
            "async": false,
            "prompt": "Return JSON."
        }),
    );
    assert_eq!(resp2["job"]["status"], "failed");
    assert!(
        resp2["job"]["error"]
            .as_str()
            .unwrap()
            .contains("outputSchema validation failed after 1 retry"),
        "unexpected error: {resp2}"
    );
    daemon2.stop();
}

#[test]
fn task_kind_min_capability_and_reference_files_line_ranges() {
    let (repo_tmp, _head) = init_temp_repo(&[(
        "src/lib.rs",
        "line-one\nline-two\nline-three\nline-four\nline-five\n",
    )]);
    let repo_str = repo_tmp.path().to_string_lossy().to_string();

    let (light_url, _cap_light) =
        spawn_mock_openai(|_idx, _req| completion_text("qwen-7b", "from light"));
    let (deep_url, cap_deep) =
        spawn_mock_openai(|_idx, _req| completion_text("gemini-2.5-pro", "from deep"));

    let ep_light = EndpointConfig {
        id: "slot-light".into(),
        enabled: true,
        family: "local".into(),
        base_url: light_url,
        model: "qwen-7b".into(),
        capabilities: vec!["fast-bulk".into()],
        cost_tier: CostTier::FreePool,
        rank: 1,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let ep_deep = EndpointConfig {
        id: "slot-deep".into(),
        enabled: true,
        family: "deep".into(),
        base_url: deep_url,
        model: "gemini-2.5-pro".into(),
        capabilities: vec!["deep".into()],
        cost_tier: CostTier::FreePool,
        rank: 2,
        max_concurrency: 2,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let (_tmp, daemon) = spawn_test_daemon(vec![ep_light, ep_deep], false);

    // Invalid referenceFiles line range rejected immediately.
    let (is_err_bad, bad_resp) = mcp_call_tool(
        daemon.port(),
        1,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "workspaceKey": repo_str,
            "referenceFiles": ["src/lib.rs:20-5"],
            "async": false,
            "prompt": "Inspect."
        }),
    );
    assert!(is_err_bad, "expected invalid line range error: {bad_resp}");

    // Valid taskKind=architect + minCapability=deep routes to deep slot with sliced reference lines 2-4.
    let (is_err_ok, resp) = mcp_call_tool(
        daemon.port(),
        2,
        "axon_dispatch",
        json!({
            "role": "readonly",
            "workspaceKey": repo_str,
            "taskKind": "architect",
            "minCapability": "deep",
            "referenceFiles": ["src/lib.rs:2-4"],
            "async": false,
            "prompt": "Analyze the sliced lines."
        }),
    );
    assert!(!is_err_ok, "expected deep dispatch ok: {resp}");
    assert_eq!(resp["job"]["result"]["slotId"], "slot-deep");
    let sent_prompt = cap_deep.lock().unwrap()[0]["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(sent_prompt.contains("2: line-two"), "{sent_prompt}");
    assert!(sent_prompt.contains("4: line-four"), "{sent_prompt}");
    assert!(!sent_prompt.contains("line-one"), "{sent_prompt}");
    assert!(!sent_prompt.contains("line-five"), "{sent_prompt}");
    daemon.stop();
}

#[test]
fn batch_fanout_wait_diff_retry_completed_and_apply_batch_e2e() {
    let (repo_tmp, head) = init_temp_repo(&[
        ("src/a.rs", "pub fn a() -> i32 { 1 }\n"),
        ("src/b.rs", "pub fn b() -> i32 { 2 }\n"),
    ]);
    let repo_str = repo_tmp.path().to_string_lossy().to_string();

    let (writer_url, _cap) = spawn_mock_openai(|_idx, req| {
        let messages = req["messages"].as_array().unwrap();
        let has_tool_result = messages.iter().any(|m| m["role"] == "tool");
        if has_tool_result {
            return completion_text("mock-writer", "Updated file.");
        }
        let user_prompt = messages
            .iter()
            .filter(|m| m["role"] == "user")
            .map(|m| m["content"].as_str().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        if user_prompt.contains("REFINE_COMMENT") {
            completion_tools(
                "mock-writer",
                vec![tool_call_msg(
                    "w_refine",
                    "edit_file",
                    json!({
                        "path": "src/a.rs",
                        "mode": "write",
                        "content": "// refined\npub fn a() -> i32 { 10 }\n"
                    }),
                )],
            )
        } else if user_prompt.contains("EDIT_A") {
            completion_tools(
                "mock-writer",
                vec![tool_call_msg(
                    "w_a",
                    "edit_file",
                    json!({
                        "path": "src/a.rs",
                        "mode": "write",
                        "content": "pub fn a() -> i32 { 10 }\n"
                    }),
                )],
            )
        } else {
            completion_tools(
                "mock-writer",
                vec![tool_call_msg(
                    "w_b",
                    "edit_file",
                    json!({
                        "path": "src/b.rs",
                        "mode": "write",
                        "content": "pub fn b() -> i32 { 20 }\n"
                    }),
                )],
            )
        }
    });

    let ep = EndpointConfig {
        id: "ep-writer".into(),
        enabled: true,
        family: "mock".into(),
        base_url: writer_url,
        model: "mock-writer".into(),
        cost_tier: CostTier::FreePool,
        rank: 1,
        max_concurrency: 4,
        supports_tools: true,
        allow_private_network: true,
        ..EndpointConfig::default()
    };
    let (_tmp, daemon) = spawn_test_daemon(vec![ep], true);

    let (is_err, batch_resp) = mcp_call_tool(
        daemon.port(),
        1,
        "axon_dispatch_batch",
        json!({
            "workspaceKey": repo_str,
            "swarmId": "swarm-w2z",
            "maxCostTier": "free_pool",
            "role": "writer",
            "keepWorktree": true,
            "tasks": [
                { "label": "slice-a", "ownedFiles": ["src/a.rs"], "prompt": "EDIT_A change a() to 10" },
                { "label": "slice-b", "ownedFiles": ["src/b.rs"], "prompt": "EDIT_B change b() to 20" }
            ]
        }),
    );
    assert!(!is_err, "axon_dispatch_batch failed: {batch_resp}");
    assert_eq!(batch_resp["dispatchedCount"], 2);
    let job_a = batch_resp["results"][0]["jobId"]
        .as_str()
        .unwrap()
        .to_string();
    let job_b = batch_resp["results"][1]["jobId"]
        .as_str()
        .unwrap()
        .to_string();

    // Rolling harvest via axon_wait(mode="any").
    let mut pending = vec![job_a.clone(), job_b.clone()];
    let mut done = std::collections::BTreeMap::new();
    while !pending.is_empty() {
        let (wait_err, wait_resp) = mcp_call_tool(
            daemon.port(),
            2,
            "axon_wait",
            json!({ "jobIds": pending, "mode": "any", "timeoutMs": 15000 }),
        );
        assert!(!wait_err, "axon_wait failed: {wait_resp}");
        for j in wait_resp["ready"].as_array().unwrap() {
            let jid = j["jobId"].as_str().unwrap().to_string();
            assert_eq!(j["status"], "completed", "job {jid} failed: {j}");
            pending.retain(|p| p != &jid);
            done.insert(jid, j.clone());
        }
    }

    // Inspect retained diff via axon_read_diff.
    let (diff_err, diff_resp) = mcp_call_tool(
        daemon.port(),
        3,
        "axon_read_diff",
        json!({ "jobId": job_a }),
    );
    assert!(!diff_err, "axon_read_diff failed: {diff_resp}");
    assert!(
        diff_resp["diff"]
            .as_str()
            .unwrap()
            .contains("pub fn a() -> i32 { 10 }"),
        "unexpected diff: {diff_resp}"
    );

    // Refine completed worktree via axon_retry(allowCompleted=true).
    let (retry_err, retry_resp) = mcp_call_tool(
        daemon.port(),
        4,
        "axon_retry",
        json!({
            "jobId": job_a,
            "allowCompleted": true,
            "hint": "REFINE_COMMENT add // refined comment",
            "async": false
        }),
    );
    assert!(
        !retry_err,
        "axon_retry(allowCompleted=true) failed: {retry_resp}"
    );
    assert_eq!(retry_resp["job"]["status"], "completed");
    let wt_a_refined = retry_resp["job"]["result"]["worktree"]["worktreePath"]
        .as_str()
        .unwrap()
        .to_string();
    let wt_b = done[&job_b]["result"]["worktree"]["worktreePath"]
        .as_str()
        .unwrap()
        .to_string();

    // Batch apply both slices into the real repo.
    let (apply_err, apply_resp) = mcp_call_tool(
        daemon.port(),
        5,
        "axon_apply_batch",
        json!({
            "workspaceKey": repo_str,
            "expectedRepoHead": head,
            "items": [
                { "worktreePath": wt_a_refined, "ownedFiles": ["src/a.rs"] },
                { "worktreePath": wt_b, "ownedFiles": ["src/b.rs"] }
            ]
        }),
    );
    assert!(!apply_err, "axon_apply_batch failed: {apply_resp}");
    assert_eq!(apply_resp["ok"], true);
    let a_disk = std::fs::read_to_string(repo_tmp.path().join("src/a.rs")).unwrap();
    let b_disk = std::fs::read_to_string(repo_tmp.path().join("src/b.rs")).unwrap();
    assert_eq!(a_disk, "// refined\npub fn a() -> i32 { 10 }\n");
    assert_eq!(b_disk, "pub fn b() -> i32 { 20 }\n");
    daemon.stop();
}
