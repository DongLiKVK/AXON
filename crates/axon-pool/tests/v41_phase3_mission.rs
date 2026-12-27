use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::config::{BillingKind, MissionConfig, PoolTier, RunMode};
use axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT;
use axon_pool::{
    AuditNextStep, AuditVerdict, CostTier, DaemonHandle, DaemonOptions, EndpointConfig,
    FastPathDecision, MAX_AUDIT_ROUNDS, PoolConfig, PoolLedger, PoolPolicy, PoolScheduler,
    audit_test_anti_dilution, decide_audit_next_step, evaluate_direct_fast_path,
    extract_seed_patch, parse_audit_verdict, save_config, spawn_daemon,
    validate_mission_verify_command, verify_public_api_guard,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn git_cmd(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args);
    let out = cmd.output().expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} failed in {}:\nstdout: {}\nstderr: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn write_rel(root: &Path, rel: &str, content: &str) {
    let full = root.join(rel);
    if let Some(parent) = full.parent() {
        fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::write(full, content).expect("write file");
}

fn init_git_repo(files: &[(&str, &str)]) -> (TempDir, PathBuf, String) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo_root = tmp.path().join("repo");
    fs::create_dir_all(&repo_root).expect("create repo dir");
    git_cmd(&repo_root, &["init", "-b", "main"]);
    git_cmd(&repo_root, &["config", "core.autocrlf", "false"]);
    for (rel, content) in files {
        write_rel(&repo_root, rel, content);
    }
    git_cmd(&repo_root, &["add", "-A"]);
    git_cmd(&repo_root, &["commit", "-m", "initial commit"]);
    let head = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    (tmp, repo_root, head)
}

struct MockOpenAiServer {
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

type MockHandler = Arc<dyn Fn(&str, usize) -> (u16, String) + Send + Sync>;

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

fn mock_tool_call_body(path: &str, old_text: &str, new_text: &str) -> String {
    let args = json!({
        "path": path,
        "mode": "replace",
        "old_text": old_text,
        "new_text": new_text
    });
    json!({
        "id": "cmpl-tool-1",
        "object": "chat.completion",
        "model": "mock-apex",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": "edit_file", "arguments": args.to_string() }
                }]
            },
            "finish_reason": "tool_calls"
        }]
    })
    .to_string()
}

fn mock_assistant_text_body(text: &str) -> String {
    json!({
        "id": "cmpl-text-2",
        "object": "chat.completion",
        "model": "mock-apex",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": text },
            "finish_reason": "stop"
        }]
    })
    .to_string()
}

fn spawn_test_daemon(cfg: PoolConfig) -> (TempDir, PathBuf, DaemonHandle) {
    let tmp = tempfile::tempdir().expect("daemon tempdir");
    let state_dir = tmp.path().join("state");
    let worktree_dir = tmp.path().join("worktrees");
    fs::create_dir_all(&state_dir).expect("create state_dir");
    fs::create_dir_all(&worktree_dir).expect("create worktree_dir");
    let config_path = state_dir.join("pool.toml");
    let db_path = state_dir.join("ledger.sqlite");
    save_config(&config_path, &cfg).expect("save pool config");
    let ledger = PoolLedger::open(&db_path).expect("open pool ledger");
    let allow_paid = cfg.policy.max_cost_tier > CostTier::FreePool;
    let mut scheduler = PoolScheduler::new(cfg, ledger).expect("create scheduler");
    if allow_paid {
        scheduler = scheduler.with_online_policy(axon_router::OnlineRoutingPolicy {
            allow_paid_escalation: true,
            ..Default::default()
        });
    }
    let scheduler = Arc::new(scheduler);
    let opts = DaemonOptions {
        host: "127.0.0.1".to_string(),
        port: 0,
        state_dir,
        worktree_dir,
        config_path,
        db_path: db_path.clone(),
        allow_writer: true,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    };
    let handle = spawn_daemon(opts, scheduler).expect("spawn daemon");
    (tmp, db_path, handle)
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set read timeout");
    let payload = body.unwrap_or("");
    let req = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        )
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
    };
    stream.write_all(req.as_bytes()).expect("write request");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("valid http response");
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .expect("http status code");
    (status, head.to_string(), resp_body.to_string())
}

fn mcp_post(addr: SocketAddr, method: &str, params: Value) -> Value {
    let req = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let (status, _, body) = http_request(addr, "POST", "/mcp", Some(&req.to_string()));
    assert_eq!(status, 200, "MCP {method} failed with body: {body}");
    serde_json::from_str(&body).expect("parse mcp json")
}

fn mcp_call_tool(addr: SocketAddr, name: &str, args: Value) -> Value {
    let resp = mcp_post(
        addr,
        "tools/call",
        json!({ "name": name, "arguments": args }),
    );
    let result = resp.get("result").expect("mcp result");
    assert_eq!(
        result.get("isError").and_then(Value::as_bool),
        Some(false),
        "tool {name} returned error: {resp}"
    );
    result
        .get("structuredContent")
        .cloned()
        .expect("structuredContent object")
}

#[test]
fn direct_fast_path_gate_latency_fanout_blacklist_and_seed_patch() {
    let (_tmp, repo_root, _head) = init_git_repo(&[
        ("src/leaf.rs", "pub fn lonely_fn(x: i32) -> i32 { x + 1 }\n"),
        (
            "src/util.rs",
            "pub fn shared_calc(a: i32) -> i32 { a * 2 }\n",
        ),
        ("src/use_a.rs", "fn a() { let _ = shared_calc(1); }\n"),
        ("src/use_b.rs", "fn b() { let _ = shared_calc(2); }\n"),
        ("src/core.rs", "pub fn hot_symbol() {}\n"),
        ("src/c0.rs", "fn c0() { hot_symbol(); }\n"),
        ("src/c1.rs", "fn c1() { hot_symbol(); }\n"),
        ("src/c2.rs", "fn c2() { hot_symbol(); }\n"),
        ("src/c3.rs", "fn c3() { hot_symbol(); }\n"),
        ("src/lib.rs", "pub mod leaf;\n"),
        ("Cargo.toml", "[package]\nname = \"demo\"\n"),
        ("migrations/001.sql", "CREATE TABLE t(id INT);\n"),
    ]);

    match evaluate_direct_fast_path(&repo_root, "update `src/leaf.rs`", &[]) {
        FastPathDecision::Direct {
            fan_out,
            api_guard,
            elapsed_ms,
            ..
        } => {
            assert_eq!(fan_out, 0);
            assert!(api_guard.is_none());
            assert!(
                elapsed_ms < 250,
                "fast-path latency {elapsed_ms}ms >= 250ms"
            );
        }
        other => panic!("expected Direct(fan_out=0), got {other:?}"),
    }

    let guard = match evaluate_direct_fast_path(&repo_root, "tweak src/util.rs", &[]) {
        FastPathDecision::Direct {
            fan_out,
            api_guard: Some(g),
            elapsed_ms,
            ..
        } => {
            assert!((1..=3).contains(&fan_out));
            assert!(
                elapsed_ms < 250,
                "fast-path latency {elapsed_ms}ms >= 250ms"
            );
            g
        }
        other => panic!("expected Direct with PublicApiGuard, got {other:?}"),
    };
    assert!(verify_public_api_guard(&repo_root, &guard).expect("verify unchanged"));

    write_rel(
        &repo_root,
        "src/util.rs",
        "pub fn shared_calc(a: i32, b: i32) -> i32 { a + b }\n",
    );
    assert!(!verify_public_api_guard(&repo_root, &guard).expect("verify changed"));

    let handoff =
        extract_seed_patch(&repo_root, "src/util.rs", "public_api_changed", 64).expect("seed");
    assert!(!handoff.seed_patch.is_empty());
    assert!(handoff.seed_patch.len() <= 64);

    assert!(matches!(
        evaluate_direct_fast_path(&repo_root, "edit src/core.rs", &[]),
        FastPathDecision::RouteToPlanner { ref reason, fan_out: Some(n), .. }
            if reason == "high_fan_out" && n > 3
    ));

    for blocked in ["src/lib.rs", "Cargo.toml", "migrations/001.sql"] {
        let decision = evaluate_direct_fast_path(&repo_root, "update", &[blocked.to_string()]);
        assert!(
            matches!(decision, FastPathDecision::RouteToPlanner { ref reason, .. } if reason == "high_radiation_blacklist"),
            "expected blacklist rejection for {blocked}, got {decision:?}"
        );
    }
}

#[test]
fn test_anti_dilution_guard_and_verify_whitelist() {
    let base_rs = "#[test]\nfn t1() { assert_eq!(1, 1); }\n#[test]\nfn t2() { assert!(true); }\n";
    let base_ts = "it('ok', () => { expect(1).toBe(1); });\n";
    let (_tmp, repo_root, _head) =
        init_git_repo(&[("tests/core.rs", base_rs), ("tests/ui.spec.ts", base_ts)]);

    write_rel(
        &repo_root,
        "tests/core.rs",
        "#[test]\n#[ignore]\nfn t1() {}\n",
    );
    write_rel(
        &repo_root,
        "tests/ui.spec.ts",
        "it.skip('ok', () => { expect(1).toBe(1); });\n",
    );
    let bad = audit_test_anti_dilution(
        &repo_root,
        "HEAD",
        &repo_root,
        &["tests/core.rs".into(), "tests/ui.spec.ts".into()],
    )
    .expect("audit diluted");
    assert!(!bad.passed);
    let kinds: Vec<&str> = bad.violations.iter().map(|v| v.kind.as_str()).collect();
    assert!(kinds.contains(&"test_count_decreased"));
    assert!(kinds.contains(&"assertion_count_decreased"));
    assert_eq!(
        kinds.iter().filter(|&&k| k == "skip_marker_added").count(),
        2
    );

    let expanded = format!("{base_rs}#[test]\nfn t3() {{ assert_ne!(2, 3); }}\n");
    write_rel(&repo_root, "tests/core.rs", &expanded);
    let good = audit_test_anti_dilution(&repo_root, "HEAD", &repo_root, &["tests/core.rs".into()])
        .expect("audit expanded");
    assert!(good.passed);
    assert!(good.touched_existing_tests);
    assert!(good.violations.is_empty());

    for ok_cmd in [
        "cargo test -p axon-pool",
        "npm test",
        "pytest tests/",
        "go test ./...",
    ] {
        assert!(
            validate_mission_verify_command(ok_cmd).is_ok(),
            "expected allow for `{ok_cmd}`"
        );
    }
    for bad_cmd in [
        "cargo test && echo pwn",
        "cargo test | cat",
        "cargo test; id",
        "cargo test curl",
    ] {
        assert!(
            validate_mission_verify_command(bad_cmd).is_err(),
            "expected reject for `{bad_cmd}`"
        );
    }
}

#[test]
fn daemon_mcp_exposes_8_tools_and_preserves_legacy_status() {
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    let (_tmp, _db_path, daemon) = spawn_test_daemon(cfg);

    let list_resp = mcp_post(daemon.addr(), "tools/list", json!({}));
    let tools = list_resp["result"]["tools"]
        .as_array()
        .expect("tools array");
    let names: Vec<&str> = tools
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str))
        .collect();
    assert_eq!(names.len(), 14, "expected 14 MCP tools, got {names:?}");
    for expected in [
        "axon_status",
        "axon_dispatch",
        "axon_dispatch_batch",
        "axon_job_status",
        "axon_wait",
        "axon_read_output",
        "axon_read_diff",
        "axon_cancel",
        "axon_discard_worktree",
        "axon_apply_worktree",
        "axon_retry",
        "axon_apply_batch",
        "axon_mission",
        "axon_mission_watch",
    ] {
        assert!(
            names.contains(&expected),
            "missing tool `{expected}` in {names:?}"
        );
    }

    let status = mcp_call_tool(daemon.addr(), "axon_status", json!({}));
    assert_eq!(status["ok"], true);
    daemon.stop();
}

fn make_apex_payg_config(base_url: String) -> PoolConfig {
    let mut cfg = PoolConfig {
        mission: MissionConfig {
            run_mode: RunMode::Auto,
            ..MissionConfig::default()
        },
        policy: PoolPolicy {
            max_cost_tier: CostTier::PaidHigh,
            allow_external_writer: true,
            host_guard_enabled: false,
            ..PoolPolicy::default()
        },
        ..PoolConfig::default()
    };
    cfg.endpoints.push(EndpointConfig {
        id: "mock-apex".into(),
        display_name: "Mock Apex".into(),
        enabled: true,
        family: "openai".into(),
        base_url,
        api_key_env: None,
        model: "mock-apex".into(),
        cost_tier: CostTier::PaidHigh,
        max_concurrency: 2,
        timeout_ms: 10_000,
        allow_private_network: true,
        supports_tools: true,
        headers: BTreeMap::new(),
        pool_tier: Some(PoolTier::Apex),
        billing: Some(BillingKind::Payg),
        ..Default::default()
    });
    cfg
}

#[test]
fn daemon_mcp_mission_cost_gate_resume_merge_and_safe_undo() {
    let orig_leaf = "pub fn leaf_value() -> i32 {\n    1\n}\n";
    let new_leaf = "pub fn leaf_value() -> i32 {\n    42\n}\n";
    let (_repo_tmp, repo_root, initial_head) = init_git_repo(&[("src/leaf.rs", orig_leaf)]);
    let mock = MockOpenAiServer::start(Arc::new(move |_body, hit| {
        if hit == 0 {
            (200, mock_tool_call_body("src/leaf.rs", orig_leaf, new_leaf))
        } else {
            (200, mock_assistant_text_body("updated src/leaf.rs"))
        }
    }));
    let (_daemon_tmp, db_path, daemon) = spawn_test_daemon(make_apex_payg_config(mock.base_url()));

    let run = mcp_call_tool(
        daemon.addr(),
        "axon_mission",
        json!({
            "action": "run",
            "sessionId": "s1",
            "workspaceKey": repo_root.to_string_lossy(),
            "focusFiles": ["src/leaf.rs"],
            "prompt": "update src/leaf.rs"
        }),
    );
    assert_eq!(run["state"], "needs_action");
    let mission_id = run["missionId"].as_str().expect("missionId").to_string();

    let ledger = PoolLedger::open(&db_path).expect("open daemon ledger");
    assert!(
        ledger
            .list_active_leases(Some(&repo_root))
            .expect("list leases")
            .is_empty(),
        "active wave leases must be empty at cost-gate checkpoint"
    );

    let t0 = Instant::now();
    let watch = mcp_call_tool(
        daemon.addr(),
        "axon_mission_watch",
        json!({ "missionId": mission_id, "sessionId": "s1", "timeoutMs": 2000 }),
    );
    assert_eq!(watch["state"], "needs_action");
    assert!(
        t0.elapsed() < Duration::from_millis(1000),
        "watch did not return immediately"
    );

    let resumed = mcp_call_tool(
        daemon.addr(),
        "axon_mission",
        json!({ "action": "resume", "missionId": mission_id, "sessionId": "s1", "approval": "once" }),
    );
    assert_eq!(resumed["state"], "running");

    let terminal = poll_mission_terminal(daemon.addr(), &mission_id, "s1");
    assert_eq!(
        terminal["outcome"], "merged",
        "expected merged terminal: {terminal}"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("src/leaf.rs")).unwrap(),
        new_leaf
    );
    assert!(git_cmd(&repo_root, &["diff", "--cached", "--name-only"]).is_empty());
    let landing_ref = terminal["landingRef"]
        .as_str()
        .expect("landingRef")
        .to_string();
    assert_eq!(landing_ref.len(), 40);
    assert_eq!(
        git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]),
        landing_ref
    );

    let undone = mcp_call_tool(
        daemon.addr(),
        "axon_mission",
        json!({ "action": "undo", "missionId": mission_id, "sessionId": "s1" }),
    );
    assert_eq!(undone["ok"], true);
    assert_eq!(
        fs::read_to_string(repo_root.join("src/leaf.rs")).unwrap(),
        orig_leaf
    );
    let head_after_undo = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    assert_ne!(head_after_undo, landing_ref);
    assert_ne!(head_after_undo, initial_head);
    assert_eq!(
        git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^"]),
        landing_ref
    );

    daemon.stop();
}

fn poll_mission_terminal(addr: SocketAddr, mission_id: &str, session_id: &str) -> Value {
    for _ in 0..10 {
        let resp = mcp_call_tool(
            addr,
            "axon_mission_watch",
            json!({ "missionId": mission_id, "sessionId": session_id, "timeoutMs": 3000 }),
        );
        if resp["state"] == "terminal" {
            return resp;
        }
    }
    panic!("mission `{mission_id}` did not reach terminal state in time");
}

#[test]
fn review_audit_same_slot_fix_and_diverged_cap() {
    let approved = parse_audit_verdict(r#"{"verdict":"approve","findings":"","summary":"clean"}"#);
    assert_eq!(
        approved,
        AuditVerdict::Approved {
            summary: "clean".into()
        }
    );
    assert_eq!(
        decide_audit_next_step(&approved, false, 0, false),
        AuditNextStep::CommitToStaging
    );

    let req = parse_audit_verdict(
        "```json\n{\"verdict\":\"changes_requested\",\"findings\":\"missing check\",\"summary\":\"needs fix\"}\n```",
    );
    assert!(matches!(req, AuditVerdict::ChangesRequested { .. }));
    assert!(matches!(
        decide_audit_next_step(&req, false, 0, false),
        AuditNextStep::SameSlotFix { .. }
    ));
    assert!(matches!(
        decide_audit_next_step(&req, true, 1, false),
        AuditNextStep::Escalate { .. }
    ));
    assert!(matches!(
        decide_audit_next_step(&req, true, MAX_AUDIT_ROUNDS, true),
        AuditNextStep::LandOnBranchDiverged { .. }
    ));
}

#[test]
fn mission_http_list_and_sse_snapshot() {
    let mut cfg = PoolConfig::default();
    cfg.policy.host_guard_enabled = false;
    let (_tmp, _db_path, daemon) = spawn_test_daemon(cfg);

    let (status, _, body) = http_request(daemon.addr(), "GET", "/api/missions", None);
    assert_eq!(status, 200);
    let list_json: Value = serde_json::from_str(&body).expect("parse /api/missions");
    assert_eq!(list_json["ok"], true);
    assert!(list_json["missions"].is_array());

    let mut stream =
        TcpStream::connect_timeout(&daemon.addr(), Duration::from_secs(3)).expect("sse");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("sse timeout");
    let req = format!(
        "GET /api/missions/events HTTP/1.1\r\nHost: {}\r\nAccept: text/event-stream\r\n\r\n",
        daemon.addr()
    );
    stream.write_all(req.as_bytes()).expect("write sse req");

    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    let text = loop {
        let n = stream.read(&mut chunk).expect("read sse snapshot");
        assert!(n > 0, "SSE closed before snapshot frame");
        buf.extend_from_slice(&chunk[..n]);
        let s = String::from_utf8_lossy(&buf);
        if s.contains("event: snapshot\n")
            && s.contains("data:")
            && let Some(after_head) = s.split_once("\r\n\r\n").map(|(_, b)| b)
            && after_head.contains("\n\n")
        {
            break s.into_owned();
        }
    };
    drop(stream);

    let (head, frames) = text.split_once("\r\n\r\n").expect("sse headers");
    assert!(
        head.starts_with("HTTP/1.1 200 OK"),
        "unexpected SSE status: {head}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: text/event-stream")
    );
    let data_line = frames
        .lines()
        .find_map(|l| l.strip_prefix("data:"))
        .expect("snapshot data line")
        .trim();
    let snap: Value = serde_json::from_str(data_line).expect("parse snapshot json");
    assert!(snap["missions"].is_array());
    assert!(snap["lastSeq"].is_u64());

    daemon.stop();
}
