//! Integration tests for W1-A MCP control plane closure (`axon_read_diff`, `axon_cancel`,
//! `axon_discard_worktree`) and `axon_status` alignment (`writerEnabled`, role profiles,
//! compact capability metadata, and <=3KB default payload budget).

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::config::PoolTier;
use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonHardeningConfig, DaemonOptions, DispatchFinish,
    DispatchStart, EndpointConfig, PoolConfig, PoolLedger, PoolScheduler, StageTimings,
    spawn_daemon_with_hardening, wall_now_ms,
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn make_opts(dir: &Path, allow_writer: bool) -> DaemonOptions {
    DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: dir.join("state"),
        worktree_dir: dir.join("wts"),
        config_path: dir.join("config.toml"),
        db_path: dir.join("pool.db"),
        allow_writer,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    }
}

fn spawn_test_daemon(
    dir: &Path,
    cfg: PoolConfig,
    ledger: PoolLedger,
    allow_writer: bool,
) -> axon_pool::DaemonHandle {
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    spawn_daemon_with_hardening(
        make_opts(dir, allow_writer),
        sched,
        Default::default(),
        DaemonHardeningConfig {
            restricted_scopes: vec![],
            enforce_sandbox_probe: false,
            sandbox_probe_hook: None,
        },
    )
    .unwrap()
}

fn mcp_rpc(port: u16, method: &str, params: Value) -> Value {
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params
    }))
    .unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(&body).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let raw_str = String::from_utf8_lossy(&raw);
    let (_, resp_body) = raw_str.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(resp_body.trim()).unwrap()
}

fn mcp_call(port: u16, name: &str, arguments: Value) -> (bool, Value) {
    let env = mcp_rpc(
        port,
        "tools/call",
        json!({ "name": name, "arguments": arguments }),
    );
    let res = &env["result"];
    let is_err = res["isError"].as_bool().unwrap_or(true);
    let text = res["content"][0]["text"].as_str().unwrap_or("{}");
    let parsed: Value = serde_json::from_str(text).unwrap();
    (is_err, parsed)
}

fn run_git(repo: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(dir: &Path) {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "axon-test"]);
    run_git(dir, &["config", "user.email", "axon-test@local.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
    fs::write(dir.join("src/b.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
    fs::write(dir.join("sentinel.txt"), "main-repo-intact\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
}

fn read_http_request(stream: &mut TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                    let cl = hdr
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if buf.len() >= pos + 4 + cl {
                        break;
                    }
                }
            }
            Err(_) => return None,
        }
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
}

fn write_json_response(stream: &mut TcpStream, body: &Value) {
    let bytes = serde_json::to_vec(body).unwrap();
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.write_all(&bytes);
}

fn spawn_mock_llm(
    stop: Arc<AtomicBool>,
    handler: impl Fn(&str, usize) -> Value + Send + Sync + 'static,
) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let counter = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(handler);
    let handle = thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let stop_c = Arc::clone(&stop);
            let counter_c = Arc::clone(&counter);
            let handler_c = Arc::clone(&handler);
            thread::spawn(move || {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                let Some(req) = read_http_request(&mut stream) else {
                    return;
                };
                if stop_c.load(Ordering::Acquire) {
                    return;
                }
                let seq = counter_c.fetch_add(1, Ordering::Relaxed);
                let body = handler_c(&req, seq);
                write_json_response(&mut stream, &body);
            });
        }
    });
    (port, handle)
}

fn mock_tool_calls_response(calls: Vec<(&str, Value)>) -> Value {
    let tool_calls: Vec<Value> = calls
        .into_iter()
        .enumerate()
        .map(|(i, (name, args))| {
            json!({
                "id": format!("call_{i}"),
                "type": "function",
                "function": {
                    "name": name,
                    "arguments": serde_json::to_string(&args).unwrap()
                }
            })
        })
        .collect();
    json!({
        "id": "chatcmpl_tc",
        "object": "chat.completion",
        "model": "mock-m",
        "choices": [{
            "index": 0,
            "finish_reason": "tool_calls",
            "message": { "role": "assistant", "content": "", "tool_calls": tool_calls }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
    })
}

fn mock_text_response(text: &str) -> Value {
    json!({
        "id": "chatcmpl_done",
        "object": "chat.completion",
        "model": "mock-m",
        "choices": [{
            "index": 0,
            "finish_reason": "stop",
            "message": { "role": "assistant", "content": text }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
    })
}

fn make_endpoint(
    id: &str,
    base_url: String,
    supports_tools: bool,
    tier: PoolTier,
) -> EndpointConfig {
    EndpointConfig {
        id: id.into(),
        enabled: true,
        family: format!("fam-{id}"),
        base_url,
        api_key_env: None,
        model: format!("model-{id}"),
        cost_tier: CostTier::FreePool,
        supports_tools,
        allow_private_network: true,
        max_concurrency: 4,
        pool_tier: Some(tier),
        ..EndpointConfig::default()
    }
}

fn create_dir_link(link: &Path, target: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).is_ok()
    }
    #[cfg(windows)]
    {
        if std::os::windows::fs::symlink_dir(target, link).is_ok() {
            return true;
        }
        let status = Command::new("cmd")
            .args([
                "/C",
                "mklink",
                "/J",
                &link.to_string_lossy(),
                &target.to_string_lossy(),
            ])
            .output();
        status.is_ok_and(|o| o.status.success())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (link, target);
        false
    }
}

#[allow(clippy::too_many_arguments)]
fn seed_ledger_row(
    ledger: &PoolLedger,
    req_id: &str,
    slot_id: &str,
    backend_kind: &str,
    task_profile: &str,
    status: &str,
    latency_ms: u64,
    finished_at_ms: u64,
    error_code: Option<&str>,
) {
    ledger
        .record_start(&DispatchStart {
            request_id: req_id,
            backend_kind,
            slot_id,
            family: "openai",
            model: "m1",
            cost_tier: "free_pool",
            created_at_ms: finished_at_ms.saturating_sub(latency_ms),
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
            task_profile_key: Some(task_profile),
        })
        .unwrap();
    ledger
        .record_finish(&DispatchFinish {
            request_id: req_id,
            status,
            prompt_tokens: Some(10),
            completion_tokens: Some(10),
            total_tokens: Some(20),
            cached_prompt_tokens: Some(0),
            finish_reason: Some("stop"),
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code,
            finished_at_ms,
            empty_output: false,
            failure_class: None,
            failure_reason: error_code,
            timings: StageTimings::default(),
            redaction_hits: Some(0),
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
}

#[test]
fn mcp_tools_list_and_instructions_expose_control_closure_tools() {
    let tmp = tempdir().unwrap();
    let cfg = PoolConfig::default();
    let daemon = spawn_test_daemon(
        tmp.path(),
        cfg,
        PoolLedger::open_in_memory().unwrap(),
        false,
    );
    let port = daemon.port();

    let init = mcp_rpc(
        port,
        "initialize",
        json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}),
    );
    let instructions = init["result"]["instructions"].as_str().unwrap();
    for kw in ["axon_read_diff", "axon_cancel", "axon_discard_worktree"] {
        assert!(instructions.contains(kw), "instructions missing `{kw}`");
    }

    let list = mcp_rpc(port, "tools/list", json!({}));
    let tools = list["result"]["tools"].as_array().unwrap();
    for name in ["axon_read_diff", "axon_cancel", "axon_discard_worktree"] {
        let spec = tools
            .iter()
            .find(|t| t["name"] == name)
            .unwrap_or_else(|| panic!("missing `{name}` in tools/list"));
        assert_eq!(spec["inputSchema"]["type"], "object");
        assert_eq!(spec["outputSchema"]["type"], "object");
    }
    daemon.stop();
}

#[test]
fn axon_read_diff_pagination_file_filter_and_path_guards() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);

    let stop = Arc::new(AtomicBool::new(false));
    let (mock_port, mock_h) = spawn_mock_llm(Arc::clone(&stop), |req, _| {
        if req.contains("\"role\":\"tool\"") || req.contains("\"role\": \"tool\"") {
            mock_text_response("updated a, b, and created new_file")
        } else {
            mock_tool_calls_response(vec![
                (
                    "edit_file",
                    json!({"path": "src/a.rs", "mode": "write", "content": "pub fn a() -> i32 { 101 }\npub fn a_extra() -> &'static str { \"padding-for-pagination-alpha-beta-gamma\" }\n"}),
                ),
                (
                    "edit_file",
                    json!({"path": "src/b.rs", "mode": "write", "content": "pub fn b() -> i32 { 202 }\npub fn b_extra() -> &'static str { \"padding-for-pagination-delta-epsilon\" }\n"}),
                ),
                (
                    "edit_file",
                    json!({"path": "src/new_file.rs", "mode": "write", "content": "pub fn created() -> bool { true }\n"}),
                ),
            ])
        }
    });

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(make_endpoint(
        "ep-w",
        format!("http://127.0.0.1:{mock_port}/v1"),
        true,
        PoolTier::Workhorse,
    ));
    let daemon = spawn_test_daemon(tmp.path(), cfg, PoolLedger::open_in_memory().unwrap(), true);
    let port = daemon.port();

    let (d_err, disp) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "prompt": "edit src/a.rs, src/b.rs, and create src/new_file.rs",
            "role": "writer",
            "ownedFiles": ["src/a.rs", "src/b.rs", "src/new_file.rs"],
            "keepWorktree": true,
            "async": true,
            "hedgeAfterMs": 0
        }),
    );
    assert!(!d_err, "dispatch failed: {disp}");
    let job_id = disp["jobId"].as_str().unwrap().to_string();
    let (w_err, waited) = mcp_call(
        port,
        "axon_wait",
        json!({"jobIds": [job_id], "mode": "all", "timeoutMs": 15000}),
    );
    assert!(!w_err, "wait failed: {waited}");
    assert_eq!(waited["ready"][0]["status"], "completed", "{waited}");

    let (f_err, full) = mcp_call(port, "axon_read_diff", json!({"jobId": job_id}));
    assert!(!f_err, "full diff failed: {full}");
    let full_diff = full["diff"].as_str().unwrap().to_string();
    let total_chars = full["totalChars"].as_u64().unwrap();
    assert_eq!(total_chars, full_diff.encode_utf16().count() as u64);
    assert_eq!(full["truncated"], false);
    let files: Vec<&str> = full["files"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(files, vec!["src/a.rs", "src/b.rs", "src/new_file.rs"]);

    // Paginate through the full diff verbatim.
    let mut assembled = String::new();
    let mut offset = 0u64;
    let mut pages = 0usize;
    loop {
        let (p_err, page) = mcp_call(
            port,
            "axon_read_diff",
            json!({"jobId": job_id, "offset": offset, "limit": 80}),
        );
        assert!(!p_err, "page failed at offset {offset}: {page}");
        if pages == 0 {
            assert_eq!(page["truncated"], true);
        }
        assembled.push_str(page["diff"].as_str().unwrap());
        pages += 1;
        if !page["hasMore"].as_bool().unwrap() {
            assert!(page["nextOffset"].is_null());
            break;
        }
        offset = page["nextOffset"].as_u64().unwrap();
    }
    assert!(pages > 1);
    assert_eq!(assembled, full_diff);

    // Relative file filter for tracked file and untracked file.
    let (b_err, b_diff) = mcp_call(
        port,
        "axon_read_diff",
        json!({"jobId": job_id, "file": "src/b.rs"}),
    );
    assert!(!b_err, "file filter failed: {b_diff}");
    assert_eq!(b_diff["files"], json!(["src/b.rs"]));
    let b_text = b_diff["diff"].as_str().unwrap();
    assert!(b_text.contains("src/b.rs"));
    assert!(!b_text.contains("src/a.rs"));

    let (u_err, u_diff) = mcp_call(
        port,
        "axon_read_diff",
        json!({"jobId": job_id, "file": "src/new_file.rs"}),
    );
    assert!(!u_err, "untracked file diff failed: {u_diff}");
    assert_eq!(u_diff["files"], json!(["src/new_file.rs"]));
    assert!(u_diff["diff"].as_str().unwrap().contains("created()"));

    // Out-of-range offset and traversal guards.
    let (oob_err, _) = mcp_call(
        port,
        "axon_read_diff",
        json!({"jobId": job_id, "offset": total_chars + 100}),
    );
    assert!(oob_err);
    for bad in ["../secret.txt", "/etc/passwd", "C:\\Windows\\win.ini"] {
        let (bad_err, resp) = mcp_call(
            port,
            "axon_read_diff",
            json!({"jobId": job_id, "file": bad}),
        );
        assert!(bad_err, "expected rejection for `{bad}`, got {resp}");
    }

    stop.store(true, Ordering::Release);
    let _ = mock_h.join();
    daemon.stop();
}

#[test]
fn axon_cancel_single_job_and_swarm_with_idempotency() {
    let tmp = tempdir().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (mock_port, mock_h) = spawn_mock_llm(Arc::clone(&stop), |_, _| {
        thread::sleep(Duration::from_millis(1200));
        mock_text_response("delayed ok")
    });

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.host_guard_enabled = false;
    cfg.policy.max_global_concurrency = 4;
    cfg.endpoints.push(make_endpoint(
        "ep-slow",
        format!("http://127.0.0.1:{mock_port}/v1"),
        false,
        PoolTier::Workhorse,
    ));
    let daemon = spawn_test_daemon(
        tmp.path(),
        cfg,
        PoolLedger::open_in_memory().unwrap(),
        false,
    );
    let port = daemon.port();

    // Input validation: XOR between jobId and swarmId.
    assert!(mcp_call(port, "axon_cancel", json!({})).0);
    assert!(mcp_call(port, "axon_cancel", json!({"jobId": "a", "swarmId": "b"})).0);

    // Single job cancel + idempotency.
    let (d_err, d1) = mcp_call(
        port,
        "axon_dispatch",
        json!({"prompt": "slow job 1", "role": "readonly", "async": true}),
    );
    assert!(!d_err, "{d1}");
    let j1 = d1["jobId"].as_str().unwrap().to_string();

    let (c_err, c1) = mcp_call(port, "axon_cancel", json!({"jobId": j1}));
    assert!(!c_err, "{c1}");
    assert_eq!(c1["ok"], true);
    assert!(
        c1["cancelledJobIds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some(j1.as_str())),
        "expected {j1} in cancelledJobIds: {c1}"
    );
    let (_, w1) = mcp_call(
        port,
        "axon_wait",
        json!({"jobIds": [j1], "mode": "all", "timeoutMs": 5000}),
    );
    let term_status = w1["ready"][0]["status"].as_str().unwrap();
    assert_ne!(term_status, "running");

    let (c2_err, c2) = mcp_call(port, "axon_cancel", json!({"jobId": j1}));
    assert!(!c2_err, "{c2}");
    assert_eq!(c2["ok"], true);
    assert_eq!(c2["alreadyTerminal"], true);
    assert_eq!(c2["cancelledJobIds"], json!([]));

    // Swarm cancel + idempotency + retired swarm guard.
    let (_, s1) = mcp_call(
        port,
        "axon_dispatch",
        json!({"prompt": "swarm job 1", "role": "readonly", "async": true, "swarmId": "swarm-w1a"}),
    );
    let (_, s2) = mcp_call(
        port,
        "axon_dispatch",
        json!({"prompt": "swarm job 2", "role": "readonly", "async": true, "swarmId": "swarm-w1a"}),
    );
    let sj1 = s1["jobId"].as_str().unwrap().to_string();
    let sj2 = s2["jobId"].as_str().unwrap().to_string();

    let (sc_err, sc) = mcp_call(port, "axon_cancel", json!({"swarmId": "swarm-w1a"}));
    assert!(!sc_err, "{sc}");
    assert_eq!(sc["ok"], true);
    let mut cancelled_ids: Vec<&str> = sc["cancelledJobIds"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    cancelled_ids.sort();
    let mut expected = vec![sj1.as_str(), sj2.as_str()];
    expected.sort();
    assert_eq!(cancelled_ids, expected, "{sc}");

    let _ = mcp_call(
        port,
        "axon_wait",
        json!({"jobIds": [sj1, sj2], "mode": "all", "timeoutMs": 5000}),
    );
    let (sc2_err, sc2) = mcp_call(port, "axon_cancel", json!({"swarmId": "swarm-w1a"}));
    assert!(!sc2_err, "{sc2}");
    assert_eq!(sc2["ok"], true);
    assert_eq!(sc2["alreadyTerminal"], true);
    assert_eq!(sc2["cancelledJobIds"], json!([]));

    // Retired swarm rejects new dispatches.
    let (ret_err, ret_resp) = mcp_call(
        port,
        "axon_dispatch",
        json!({"prompt": "orphan", "role": "readonly", "async": true, "swarmId": "swarm-w1a"}),
    );
    assert!(ret_err, "expected retired swarm rejection: {ret_resp}");

    stop.store(true, Ordering::Release);
    let _ = mock_h.join();
    daemon.stop();
}

#[test]
fn axon_discard_worktree_cleanup_and_security_boundaries() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&outside).unwrap();
    let outside_sentinel = outside.join("keep.txt");
    fs::write(&outside_sentinel, "do-not-delete").unwrap();

    let slow_flag = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let slow_c = Arc::clone(&slow_flag);
    let (mock_port, mock_h) = spawn_mock_llm(Arc::clone(&stop), move |req, _| {
        if slow_c.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(1200));
        }
        if req.contains("\"role\":\"tool\"") || req.contains("\"role\": \"tool\"") {
            mock_text_response("done")
        } else {
            let target = if req.contains("edit src/b.rs") {
                "src/b.rs"
            } else {
                "src/a.rs"
            };
            mock_tool_calls_response(vec![(
                "edit_file",
                json!({"path": target, "mode": "write", "content": "pub fn updated() -> i32 { 77 }\n"}),
            )])
        }
    });

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(make_endpoint(
        "ep-w",
        format!("http://127.0.0.1:{mock_port}/v1"),
        true,
        PoolTier::Workhorse,
    ));
    let daemon = spawn_test_daemon(tmp.path(), cfg, PoolLedger::open_in_memory().unwrap(), true);
    let port = daemon.port();
    let wt_dir = tmp.path().join("wts");

    // Helper closure to run one completed writer job.
    let run_writer = |file: &str| -> (String, String) {
        let (err, d) = mcp_call(
            port,
            "axon_dispatch",
            json!({
                "workspaceKey": repo.to_string_lossy(),
                "prompt": format!("edit {file}"),
                "role": "writer",
                "ownedFiles": [file],
                "keepWorktree": true,
                "async": true,
                "hedgeAfterMs": 0
            }),
        );
        assert!(!err, "{d}");
        let jid = d["jobId"].as_str().unwrap().to_string();
        let (_, w) = mcp_call(
            port,
            "axon_wait",
            json!({"jobIds": [jid], "mode": "all", "timeoutMs": 15000}),
        );
        let wt_path = w["ready"][0]["result"]["worktree"]["worktreePath"]
            .as_str()
            .unwrap()
            .to_string();
        (jid, wt_path)
    };

    let (jid1, wt1) = run_writer("src/a.rs");
    let (jid2, wt2) = run_writer("src/b.rs");
    assert!(Path::new(&wt1).is_dir());
    assert!(Path::new(&wt2).is_dir());

    // Security rejections: traversal, main repo root, worktree base dir, symlink/junction escape.
    let traversal = wt_dir.join("..").join("outside");
    assert!(
        mcp_call(
            port,
            "axon_discard_worktree",
            json!({"worktreePath": traversal.to_string_lossy()})
        )
        .0
    );
    assert!(
        mcp_call(
            port,
            "axon_discard_worktree",
            json!({"worktreePath": repo.to_string_lossy()})
        )
        .0
    );
    assert!(
        mcp_call(
            port,
            "axon_discard_worktree",
            json!({"worktreePath": wt_dir.to_string_lossy()})
        )
        .0
    );

    let link_path = wt_dir.join("escape_link");
    if create_dir_link(&link_path, &outside) {
        let (l_err, l_resp) = mcp_call(
            port,
            "axon_discard_worktree",
            json!({"worktreePath": link_path.to_string_lossy()}),
        );
        assert!(l_err, "expected symlink/junction rejection: {l_resp}");
        assert!(outside_sentinel.exists());
    }

    // Active running writer job cannot be discarded.
    slow_flag.store(true, Ordering::Release);
    let (_, d_active) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "prompt": "slow active writer",
            "role": "writer",
            "ownedFiles": ["src/a.rs"],
            "keepWorktree": true,
            "async": true,
            "hedgeAfterMs": 0
        }),
    );
    let active_jid = d_active["jobId"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        let (_, st) = mcp_call(port, "axon_job_status", json!({"jobId": active_jid}));
        if st["job"]["status"] == "running" {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(mcp_call(port, "axon_discard_worktree", json!({"jobId": active_jid})).0);
    let _ = mcp_call(port, "axon_cancel", json!({"jobId": active_jid}));
    let _ = mcp_call(
        port,
        "axon_wait",
        json!({"jobIds": [active_jid], "mode": "all", "timeoutMs": 5000}),
    );

    // Valid discard by jobId and by worktreePath.
    let (dc1_err, dc1) = mcp_call(port, "axon_discard_worktree", json!({"jobId": jid1}));
    assert!(!dc1_err, "discard by jobId failed: {dc1}");
    assert_eq!(dc1["discarded"], true);
    assert!(!dc1["cleanedPath"].as_str().unwrap().is_empty());
    assert!(!Path::new(&wt1).exists());

    let (dc2_err, dc2) = mcp_call(port, "axon_discard_worktree", json!({"worktreePath": wt2}));
    assert!(!dc2_err, "discard by worktreePath failed: {dc2}");
    assert_eq!(dc2["discarded"], true);
    assert!(!Path::new(&wt2).exists());

    // Discarding again fails cleanly; main repo & outside remain intact.
    assert!(mcp_call(port, "axon_discard_worktree", json!({"jobId": jid2})).0);
    assert!(repo.join("sentinel.txt").exists());
    assert!(outside_sentinel.exists());

    stop.store(true, Ordering::Release);
    let _ = mock_h.join();
    daemon.stop();
}

#[test]
fn axon_status_writer_enabled_role_profiles_and_compact_budget() {
    let tmp = tempdir().unwrap();
    let now = wall_now_ms();

    // 1. writerEnabled == false when allow_writer is false.
    let d_ro = spawn_test_daemon(
        &tmp.path().join("ro"),
        PoolConfig::default(),
        PoolLedger::open_in_memory().unwrap(),
        false,
    );
    let (_, st_ro) = mcp_call(d_ro.port(), "axon_status", json!({}));
    assert_eq!(st_ro["pool"]["summary"]["writerEnabled"], false);
    let (_, st_ro_v) = mcp_call(d_ro.port(), "axon_status", json!({"verbose": true}));
    assert_eq!(st_ro_v["pool"]["summary"]["writerEnabled"], false);
    d_ro.stop();

    // 2. writerEnabled == true, role-split slotProfiles, readySlots.meta, and <=3KB budget with 25 endpoints.
    let ledger = PoolLedger::open_in_memory().unwrap();
    seed_ledger_row(
        &ledger,
        "w1",
        "ep-00",
        "openai_http_writer",
        "writer_rust",
        "completed",
        200,
        now - 1000,
        None,
    );
    seed_ledger_row(
        &ledger,
        "w2",
        "ep-00",
        "openai_http_writer",
        "writer_rust",
        "timeout",
        400,
        now - 900,
        Some("timeout"),
    );
    seed_ledger_row(
        &ledger,
        "r1",
        "ep-00",
        "openai_http",
        "readonly",
        "completed",
        100,
        now - 800,
        None,
    );
    seed_ledger_row(
        &ledger,
        "r2",
        "ep-00",
        "openai_http",
        "readonly",
        "completed",
        150,
        now - 700,
        None,
    );

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    for i in 0..25 {
        let id = format!("ep-{i:02}");
        cfg.endpoints.push(make_endpoint(
            &id,
            "http://127.0.0.1:9/v1".into(),
            i % 2 == 0,
            if i == 0 {
                PoolTier::Reasoning
            } else {
                PoolTier::Workhorse
            },
        ));
    }
    let daemon = spawn_test_daemon(&tmp.path().join("rw"), cfg, ledger, true);
    let (err, compact) = mcp_call(daemon.port(), "axon_status", json!({}));
    assert!(!err, "{compact}");
    let encoded = serde_json::to_string(&compact).unwrap();
    assert!(
        encoded.len() <= 3072,
        "compact axon_status exceeded 3KB: {} bytes",
        encoded.len()
    );
    assert_eq!(compact["pool"]["summary"]["writerEnabled"], true);
    assert!(compact["pool"]["readySlots"]["writer"].is_array());
    assert!(compact["pool"]["readySlots"]["readonly"].is_array());
    let ep00_meta = &compact["pool"]["readySlots"]["meta"]["ep-00"];
    assert_eq!(ep00_meta["model"], "model-ep-00");
    assert_eq!(ep00_meta["supportsTools"], true);
    assert_eq!(ep00_meta["capabilityTier"], "reasoning");

    let (_, verbose) = mcp_call(daemon.port(), "axon_status", json!({"verbose": true}));
    assert_eq!(verbose["pool"]["summary"]["writerEnabled"], true);
    let p0 = &verbose["pool"]["slotProfiles"][0];
    assert_eq!(p0["slotId"], "ep-00");
    assert_eq!(p0["samples"], 4);
    assert_eq!(p0["writer"]["samples"], 2);
    assert!((p0["writer"]["successRate"].as_f64().unwrap() - 0.5).abs() < 1e-6);
    assert!((p0["writer"]["timeoutRate"].as_f64().unwrap() - 0.5).abs() < 1e-6);
    assert_eq!(p0["writer"]["p50Ms"], 200);
    assert_eq!(p0["writer"]["p95Ms"], 400);
    assert_eq!(p0["readonly"]["samples"], 2);
    assert!((p0["readonly"]["successRate"].as_f64().unwrap() - 1.0).abs() < 1e-6);
    assert_eq!(p0["readonly"]["p50Ms"], 100);
    assert_eq!(p0["readonly"]["p95Ms"], 150);

    daemon.stop();
}
