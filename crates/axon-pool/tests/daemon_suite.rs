//! Offline integration tests for `cli_driver`, `worktree`, and pure-Rust `axon daemon`.
//!
//! Uses a temporary mock `dispatch.mjs` script, temporary loopback servers, and temporary Git repos.
//! Zero external network traffic, zero real credentials, standalone pure-Rust daemon.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::{
    CliAccountConfig, CliBudgetState, CliDriver, CostTier, DEFAULT_INLINE_UTF16_LIMIT,
    DaemonOptions, DispatchRequest, EndpointConfig, PoolConfig, PoolLedger, PoolPolicy,
    PoolScheduler, query_daemon_health, query_daemon_status, resolve_node_exe, spawn_daemon,
    wait_daemon_jobs, wall_now_ms,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn write_mock_dispatch_script(dir: &Path) -> PathBuf {
    let script = dir.join("mock_dispatch.mjs");
    let body = r#"
import fs from 'node:fs';
import path from 'node:path';

const [action, account, model, workspace] = process.argv.slice(2);
const readStdinJson = () => {
  const raw = fs.readFileSync(0, 'utf8');
  return raw.trim() ? JSON.parse(raw) : '';
};

if (action === 'report') {
  const mode = process.env.MOCK_REPORT_MODE || 'normal';
  if (mode === 'partial') {
    const accounts = [
      { account: 'worker-a', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.8, 'gemini-weekly': 0.7 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } },
      { account: 'worker-b', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.2, 'gemini-weekly': 0.5 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'conserve' } },
      { account: 'worker-c', ok: false, signedIn: true, remaining: { 'gemini-5h': 0.05, 'gemini-weekly': 0.4 }, models: ['gemini-4-neon-low'], error: 'QUOTA_RESERVE', stage: 'usage', budget: { state: 'hold' } },
      { account: 'authbad', ok: false, signedIn: false, error: 'AUTH_REQUIRED', stage: 'status' }
    ];
    process.stdout.write(JSON.stringify({ action: 'report', ok: false, accounts }) + '\n');
    process.exit(1);
  }
  const accounts = [
    { account: 'worker-a', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.8 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } },
    { account: 'worker-b', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.6, 'gemini-weekly': 0.6 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  const prompt = readStdinJson();
  if (prompt.includes('FORCE_LONG_UTF16')) {
    const text = 'HEAD-' + '中文😀测试🚀'.repeat(12) + '-TAIL';
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: text, truncated: false, elapsedMs: 5 }) + '\n');
    process.exit(0);
  }
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: `CLI_OK:${account}:${model}`, truncated: false, elapsedMs: 4 }) + '\n');
  process.exit(0);
}

if (action === 'write') {
  const prompt = readStdinJson();
  if (prompt.includes('OUT_OF_SCOPE')) {
    fs.writeFileSync(path.join(workspace, 'outside.rs'), '// unauthorized\n');
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'wrote outside', toolCalls: 1, elapsedMs: 6 }) + '\n');
    process.exit(0);
  }
  if (prompt.includes('NO_OP')) {
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'did nothing', toolCalls: 0, elapsedMs: 2 }) + '\n');
    process.exit(0);
  }
  const target = path.join(workspace, 'src', 'lib.rs');
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, 'pub fn hello() -> i32 { 42 }\n');
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: `WROTE:${account}:${model}`, toolCalls: 1, elapsedMs: 7 }) + '\n');
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();
    script
}

fn init_temp_git_repo(dir: &Path) {
    let run = |args: &[&str]| {
        let st = Command::new("git")
            .current_dir(dir)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?} failed");
    };
    run(&["init", "-q"]);
    run(&["config", "user.name", "Axon Test"]);
    run(&["config", "user.email", "test@example.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn hello() -> i32 { 1 }\n").unwrap();
    fs::write(dir.join("outside.rs"), "// untouched\n").unwrap();
    run(&["add", "."]);
    run(&["commit", "--no-gpg-sign", "-qm", "initial"]);
}

fn http_req(
    port: u16,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&Value>,
) -> (u16, Value) {
    use std::net::TcpStream;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if !payload.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    if let Some(tok) = auth {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(&payload).unwrap();
    }
    stream.flush().unwrap();

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).unwrap();
    let split = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status_line = std::str::from_utf8(&resp[..split])
        .unwrap()
        .lines()
        .next()
        .unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json_body: Value = serde_json::from_slice(&resp[split + 4..]).unwrap();
    (code, json_body)
}

fn mcp_call_raw(port: u16, token: Option<&str>, name: &str, args: Value) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": "t1",
        "method": "tools/call",
        "params": { "name": name, "arguments": args }
    });
    let (code, resp) = http_req(port, "POST", "/mcp", token, Some(&body));
    assert_eq!(code, 200);
    resp
}

fn mcp_call(port: u16, auth: Option<&str>, tool: &str, args: Value) -> (bool, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": "t1",
        "method": "tools/call",
        "params": { "name": tool, "arguments": args }
    });
    let (code, resp) = http_req(port, "POST", "/mcp", auth, Some(&body));
    assert_eq!(code, 200);
    let is_err = resp["result"]["isError"].as_bool().unwrap_or(true);
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    (is_err, serde_json::from_str(text).unwrap())
}

fn poll_job_done(port: u16, job_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (is_err, val) = mcp_call(port, None, "axon_job_status", json!({"jobId": job_id}));
        assert!(!is_err, "job status error: {val}");
        let status = val["job"]["status"].as_str().unwrap();
        if !matches!(status, "running" | "queued") {
            return val["job"].clone();
        }
        assert!(Instant::now() < deadline, "timed out waiting for {job_id}");
        thread::sleep(Duration::from_millis(25));
    }
}

fn make_daemon_opts(
    tmp: &Path,
    allow_writer: bool,
    inline_utf16_limit: usize,
    mcp_token: Option<String>,
) -> DaemonOptions {
    DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: tmp.join("state"),
        worktree_dir: tmp.join("state").join("worktrees"),
        config_path: tmp.join("pool.toml"),
        db_path: tmp.join("pool.db"),
        allow_writer,
        probe_on_start: false,
        inline_utf16_limit,
        mcp_token,
    }
}

#[test]
fn cli_driver_parses_partial_failure_report_and_classifies_states() {
    let tmp = TempDir::new().unwrap();
    let script = write_mock_dispatch_script(tmp.path());
    // Wrapper script forces MOCK_REPORT_MODE=partial cleanly without mutating process env.
    let wrapper = tmp.path().join("partial_report.mjs");
    fs::write(
        &wrapper,
        format!(
            "import {{ pathToFileURL }} from 'node:url'; process.env.MOCK_REPORT_MODE='partial'; await import(pathToFileURL('{}').href);",
            script.to_string_lossy().replace('\\', "/")
        ),
    )
    .unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(wrapper));
    let probes = driver.probe_all(&AtomicBool::new(false)).unwrap();
    assert_eq!(probes["worker-a"].budget_state, CliBudgetState::Normal);
    assert_eq!(probes["worker-b"].budget_state, CliBudgetState::Conserve);
    assert_eq!(probes["worker-c"].budget_state, CliBudgetState::Hold);
    assert_eq!(probes["authbad"].budget_state, CliBudgetState::BlockedHuman);
}

#[test]
fn daemon_http_health_status_auth_and_shutdown() {
    let tmp = TempDir::new().unwrap();
    let script = write_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let mcp_tok = "TEST_MCP_TOKEN_987654".to_string();
    let handle = spawn_daemon(
        make_daemon_opts(
            tmp.path(),
            false,
            DEFAULT_INLINE_UTF16_LIMIT,
            Some(mcp_tok.clone()),
        ),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let health = query_daemon_health(port).unwrap();
    assert_eq!(health["ok"], true);
    assert_eq!(health["mode"], "rust_daemon");
    assert_eq!(health["writerEnabled"], false);

    let status = query_daemon_status(port).unwrap();
    assert_eq!(status["ok"], true);
    assert!(!status.to_string().contains(handle.control_token()));
    assert!(!status.to_string().contains(&mcp_tok));

    // /mcp enforces bearer auth when AXON_MCP_TOKEN is configured.
    let (code_unauth, _) = http_req(
        port,
        "POST",
        "/mcp",
        Some("WRONG_TOKEN"),
        Some(&json!({"jsonrpc":"2.0","id":"1","method":"ping"})),
    );
    assert_eq!(code_unauth, 401);
    let (code_ok, ping) = http_req(
        port,
        "POST",
        "/mcp",
        Some(&mcp_tok),
        Some(&json!({"jsonrpc":"2.0","id":"1","method":"ping"})),
    );
    assert_eq!(code_ok, 200);
    assert!(ping.get("result").is_some());

    // /shutdown rejects missing/wrong token and stops cleanly with valid token.
    let (code_bad_stop, _) = http_req(port, "POST", "/shutdown", Some("BAD"), Some(&json!({})));
    assert_eq!(code_bad_stop, 401);
    let (code_stop, stop_resp) = http_req(
        port,
        "POST",
        "/shutdown",
        Some(handle.control_token()),
        Some(&json!({})),
    );
    assert_eq!(code_stop, 200);
    assert_eq!(stop_resp["stopping"], true);
    thread::sleep(Duration::from_millis(150));
    assert!(query_daemon_health(port).is_err());
    handle.stop();
}

#[test]
fn daemon_mcp_readonly_failover_and_cost_cap() {
    let tmp = TempDir::new().unwrap();
    let script = write_mock_dispatch_script(tmp.path());

    // Failing free OpenAI endpoint -> failover to CLI account; paid endpoint must never be hit.
    let fail_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fail_port = fail_listener.local_addr().unwrap().port();
    let fail_hits = Arc::new(AtomicUsize::new(0));
    let fail_hits_bg = Arc::clone(&fail_hits);
    let _fail_t = thread::spawn(move || {
        if let Ok((mut s, _)) = fail_listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            fail_hits_bg.fetch_add(1, Ordering::AcqRel);
            let body = r#"{"error":"rate_limit"}"#;
            let resp = format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
            let _ = s.shutdown(std::net::Shutdown::Write);
            let mut d = [0u8; 64];
            while s.read(&mut d).is_ok_and(|n| n > 0) {}
        }
    });
    let paid_hits = Arc::new(AtomicUsize::new(0));

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            ..PoolPolicy::default()
        },
        endpoints: vec![
            EndpointConfig {
                id: "free-fail".into(),
                display_name: "Fail".into(),
                enabled: true,
                family: "openai".into(),
                base_url: format!("http://127.0.0.1:{fail_port}"),
                api_key_env: None,
                model: "m".into(),
                allowed_models: vec![],
                cost_tier: CostTier::FreePool,
                capabilities: vec![],
                rank: 0,
                max_concurrency: 1,
                timeout_ms: 3_000,
                allow_private_network: false,
                supports_tools: false,
                max_output_tokens: None,
                headers: BTreeMap::new(),
                ..Default::default()
            },
            EndpointConfig {
                id: "paid-blocked".into(),
                display_name: "Paid".into(),
                enabled: true,
                family: "openai".into(),
                base_url: "http://127.0.0.1:9".into(),
                api_key_env: None,
                model: "m".into(),
                allowed_models: vec![],
                cost_tier: CostTier::PaidLow,
                capabilities: vec![],
                rank: 0,
                max_concurrency: 1,
                timeout_ms: 3_000,
                allow_private_network: false,
                supports_tools: false,
                max_output_tokens: None,
                headers: BTreeMap::new(),
                ..Default::default()
            },
        ],
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 1,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };

    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (is_err, st) = mcp_call(port, None, "axon_status", json!({}));
    assert!(!is_err);
    assert_eq!(st["pool"]["summary"]["readyForDispatch"], true);
    assert!(st["pool"]["summary"]["freeReadonlyIdle"].as_u64().unwrap() >= 1);

    // Explicitly requesting paid tier above ceiling must be rejected.
    let (paid_err, _) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "hi", "role": "readonly", "maxCostTier": "paid_low"}),
    );
    assert!(paid_err);

    // Free readonly dispatch fails over from 429 OpenAI endpoint to CLI worker-a.
    let (disp_err, disp) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "summarize", "role": "readonly", "maxCostTier": "free_pool", "async": true}),
    );
    assert!(!disp_err);
    let job = poll_job_done(port, disp["jobId"].as_str().unwrap());
    assert_eq!(job["status"], "completed");
    assert_eq!(job["result"]["slotId"], "cli:worker-a");
    assert_eq!(fail_hits.load(Ordering::Acquire), 1);
    assert_eq!(paid_hits.load(Ordering::Acquire), 0);
    handle.stop();
}

#[test]
fn daemon_mcp_writer_worktree_and_scope_enforcement() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo);

    let script = write_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "auto".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), true, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    // 1. Valid edit inside ownedFiles retains isolated worktree, leaves main repo untouched.
    let (e1, d1) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "update hello to return 42",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "async": true
        }),
    );
    assert!(!e1, "dispatch failed: {d1}");
    let j1 = poll_job_done(port, d1["jobId"].as_str().unwrap());
    assert_eq!(j1["status"], "completed", "job1: {j1}");
    let wt_path = PathBuf::from(j1["result"]["worktree"]["worktreePath"].as_str().unwrap());
    assert_eq!(j1["result"]["worktree"]["ok"], true);
    assert_eq!(j1["result"]["worktree"]["hasChanges"], true);
    assert_eq!(
        j1["result"]["worktree"]["changedFiles"],
        json!(["src/lib.rs"])
    );
    assert_eq!(
        fs::read_to_string(wt_path.join("src/lib.rs")).unwrap(),
        "pub fn hello() -> i32 { 42 }\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("src/lib.rs")).unwrap(),
        "pub fn hello() -> i32 { 1 }\n"
    );

    // 2. Out-of-scope edit fails and removes tainted worktree.
    let (e2, d2) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "OUT_OF_SCOPE edit",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "async": true
        }),
    );
    assert!(!e2);
    let j2 = poll_job_done(port, d2["jobId"].as_str().unwrap());
    assert_eq!(j2["status"], "failed");
    assert!(j2["error"].as_str().unwrap().contains("out-of-scope"));

    // 3. No-op writer fails cleanly.
    let (e3, d3) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "NO_OP edit",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "async": true
        }),
    );
    assert!(!e3);
    let j3 = poll_job_done(port, d3["jobId"].as_str().unwrap());
    assert_eq!(j3["status"], "failed");
    assert!(j3["error"].as_str().unwrap().contains("no changes"));

    // Only the 1 valid retained job worktree should remain under worktrees/ (plus at most 3 standby).
    let wt_dir = tmp.path().join("state").join("worktrees");
    let mut job_wts = Vec::new();
    let mut standby_wts = Vec::new();
    let mut unknown = Vec::new();
    for entry in fs::read_dir(&wt_dir).unwrap().filter_map(Result::ok) {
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
    assert!(
        unknown.is_empty(),
        "unexpected non-worktree entries in worktrees dir: {unknown:?}"
    );
    assert_eq!(
        job_wts.len(),
        1,
        "expected only 1 retained job worktree; got {job_wts:?}"
    );
    assert!(
        standby_wts.len() <= 3,
        "standby worktrees exceed TARGET_STANDBY_PER_REPO (3): {standby_wts:?}"
    );
    let sibling_standby = tmp.path().join("state").join(".worktrees-standby");
    if sibling_standby.exists() {
        let entries: Vec<_> = fs::read_dir(&sibling_standby)
            .unwrap()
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

    // Main repo working tree stays 100% clean.
    let status = Command::new("git")
        .current_dir(&repo)
        .args(["status", "--porcelain"])
        .output()
        .unwrap();
    assert!(status.stdout.is_empty());
    handle.stop();
}

#[test]
fn daemon_utf16_output_pagination_reassembles_exact_text() {
    let tmp = TempDir::new().unwrap();
    let script = write_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(make_daemon_opts(tmp.path(), false, 19, None), scheduler).unwrap();
    let port = handle.port();

    let (e, disp) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "FORCE_LONG_UTF16", "role": "readonly", "async": true}),
    );
    assert!(!e);
    let job = poll_job_done(port, disp["jobId"].as_str().unwrap());
    assert_eq!(job["status"], "completed");
    let res = &job["result"];
    assert_eq!(res["fullTextTruncated"], true);

    let expected = format!("HEAD-{}-TAIL", "中文😀测试🚀".repeat(12));
    let expected_utf16 = expected.encode_utf16().count() as u64;
    assert_eq!(res["fullTextChars"].as_u64(), Some(expected_utf16));
    assert_eq!(res["output"]["totalChars"].as_u64(), Some(expected_utf16));
    let out_handle = res["output"]["handle"].as_str().unwrap();

    let mut offset = 0u64;
    let mut joined = String::new();
    let mut pages = 0;
    loop {
        let (pe, page) = mcp_call(
            port,
            None,
            "axon_read_output",
            json!({"handle": out_handle, "offset": offset, "limit": 17}),
        );
        assert!(!pe, "page error: {page}");
        joined.push_str(page["chunk"].as_str().unwrap());
        pages += 1;
        if page["hasMore"] == false {
            assert!(page["nextOffset"].is_null());
            break;
        }
        offset = page["nextOffset"].as_u64().unwrap();
    }
    assert!(pages > 3);
    assert_eq!(joined, expected);
    handle.stop();
}

fn http_raw_req(
    port: u16,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, String, Vec<u8>) {
    use std::net::TcpStream;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    if !payload.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(&payload).unwrap();
    }
    stream.flush().unwrap();

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).unwrap();
    let split = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let header_block = std::str::from_utf8(&resp[..split]).unwrap().to_string();
    let code: u16 = header_block
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (code, header_block, resp[split + 4..].to_vec())
}

#[test]
fn daemon_mcp_streamable_http_handshake_and_schemas() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(PoolConfig::default(), ledger).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    // 1. initialize returns serverInfo
    let (init_code, _, init_body) = http_raw_req(
        port,
        "POST",
        "/mcp",
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-11-25" }
        })),
    );
    assert_eq!(init_code, 200);
    let init_json: Value = serde_json::from_slice(&init_body).unwrap();
    assert_eq!(
        init_json["result"]["serverInfo"]["name"],
        "axon-pool-daemon"
    );
    let instructions = init_json["result"]["instructions"]
        .as_str()
        .expect("initialize result.instructions should be a string");
    for kw in [
        "axon_status",
        "axon_dispatch",
        "free_pool",
        "worktree",
        "recursion",
    ] {
        assert!(
            instructions.contains(kw),
            "daemon instructions missing `{kw}`: {instructions}"
        );
    }

    // 2. notifications/initialized (no id) returns 202 Accepted with empty body
    let (notif_code, _, notif_body) = http_raw_req(
        port,
        "POST",
        "/mcp",
        Some(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })),
    );
    assert_eq!(notif_code, 202);
    assert!(notif_body.is_empty());

    // 3. tools/list returns 6 tools with complete object inputSchema and outputSchema
    let (list_code, _, list_body) = http_raw_req(
        port,
        "POST",
        "/mcp",
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        })),
    );
    assert_eq!(list_code, 200);
    let list_json: Value = serde_json::from_slice(&list_body).unwrap();
    let tools = list_json["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 14);
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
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
            "axon_mission_watch"
        ]
    );
    for tool in tools {
        assert!(!tool["description"].as_str().unwrap_or("").is_empty());
        assert_eq!(tool["inputSchema"]["type"], "object");
        let name = tool["name"].as_str().unwrap();
        let output_schema = &tool["outputSchema"];
        assert_eq!(output_schema["type"], "object", "{name} outputSchema.type");
        assert!(
            output_schema["properties"].is_object(),
            "{name} outputSchema.properties"
        );
        let required = output_schema["required"]
            .as_array()
            .unwrap_or_else(|| panic!("{name} outputSchema.required should be array"));
        assert!(
            !required.is_empty(),
            "{name} outputSchema.required should be non-empty"
        );
        assert!(
            output_schema.get("additionalProperties").is_none(),
            "{name} outputSchema should not have top-level additionalProperties"
        );
        let ann = &tool["annotations"];
        match name {
            "axon_status" | "axon_job_status" | "axon_wait" | "axon_read_output"
            | "axon_read_diff" | "axon_mission_watch" => {
                assert_eq!(ann["readOnlyHint"], true, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["idempotentHint"], true, "{name}");
                assert_eq!(ann["openWorldHint"], false, "{name}");
            }
            "axon_dispatch" | "axon_dispatch_batch" | "axon_retry" | "axon_mission" => {
                assert_eq!(ann["readOnlyHint"], false, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["idempotentHint"], false, "{name}");
                assert_eq!(ann["openWorldHint"], true, "{name}");
            }
            "axon_cancel" => {
                assert_eq!(ann["readOnlyHint"], false, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["idempotentHint"], true, "{name}");
                assert_eq!(ann["openWorldHint"], false, "{name}");
            }
            "axon_discard_worktree" => {
                assert_eq!(ann["readOnlyHint"], false, "{name}");
                assert_eq!(ann["destructiveHint"], true, "{name}");
                assert_eq!(ann["idempotentHint"], false, "{name}");
                assert_eq!(ann["openWorldHint"], false, "{name}");
            }
            "axon_apply_worktree" | "axon_apply_batch" => {
                assert_eq!(ann["readOnlyHint"], false, "{name}");
                assert_eq!(ann["destructiveHint"], false, "{name}");
                assert_eq!(ann["idempotentHint"], false, "{name}");
                assert_eq!(ann["openWorldHint"], false, "{name}");
            }
            other => panic!("unexpected daemon tool {other}"),
        }
    }

    // 4. GET /mcp and DELETE /mcp return 405 Method Not Allowed with Allow: POST
    for method in ["GET", "DELETE"] {
        let (code, headers, _) = http_raw_req(port, method, "/mcp", None);
        assert_eq!(code, 405, "{method} /mcp expected 405");
        assert!(
            headers
                .lines()
                .any(|l| l.eq_ignore_ascii_case("Allow: POST")),
            "missing Allow: POST for {method}: {headers}"
        );
    }

    handle.stop();
}

#[test]
fn daemon_startup_reaps_abandoned_worktree_and_preserves_retained_completed() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("worktrees");
    fs::create_dir_all(&repo).unwrap();
    fs::create_dir_all(&wt_base).unwrap();
    init_temp_git_repo(&repo);

    let db_path = tmp.path().join("pool.db");
    let owned = vec!["src/lib.rs".to_string()];

    // Create abandoned worktree with foreign dead owner PID, dispatched=true, and expired lease.
    let mut abandoned = axon_pool::IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &owned,
        "ltask_abandoned",
        "att_abandoned",
        Some("run_abandoned"),
        Some("res_abandoned"),
        Some("cli:worker-a"),
        1_000,
    )
    .unwrap();
    abandoned.set_stamp_task_id("task_abandoned").unwrap();
    abandoned.mark_dispatched(Some("cli:worker-a")).unwrap();
    let ab_stamp_path = abandoned
        .parent_dir()
        .join(axon_pool::WORKTREE_OWNER_STAMP_FILE);
    let mut ab_stamp: axon_pool::WorktreeOwnerStamp =
        serde_json::from_slice(&fs::read(&ab_stamp_path).unwrap()).unwrap();
    ab_stamp.owner_pid = 999_999_991;
    fs::write(
        &ab_stamp_path,
        serde_json::to_vec_pretty(&ab_stamp).unwrap(),
    )
    .unwrap();
    let ab_parent = abandoned.parent_dir().to_path_buf();

    // Create retained completed worktree with foreign PID and retained_completed=true.
    let mut retained = axon_pool::IsolatedWorktree::create_for_attempt(
        &repo,
        &wt_base,
        &owned,
        "ltask_retained",
        "att_retained",
        Some("run_retained"),
        None,
        Some("cli:worker-a"),
        1_000,
    )
    .unwrap();
    retained.mark_retained_completed().unwrap();
    let ret_stamp_path = retained
        .parent_dir()
        .join(axon_pool::WORKTREE_OWNER_STAMP_FILE);
    let mut ret_stamp: axon_pool::WorktreeOwnerStamp =
        serde_json::from_slice(&fs::read(&ret_stamp_path).unwrap()).unwrap();
    ret_stamp.owner_pid = 999_999_992;
    fs::write(
        &ret_stamp_path,
        serde_json::to_vec_pretty(&ret_stamp).unwrap(),
    )
    .unwrap();
    let ret_parent = retained.parent_dir().to_path_buf();

    // Seed unified store with active reservation and expired lease for abandoned task.
    {
        let mut store = axon_store::SqliteStore::open(&db_path).unwrap();
        store
            .execute_command(
                "run_abandoned",
                None,
                1_000,
                axon_core::Command::InitializeRun {
                    budgets: vec![axon_core::BudgetUnitSpec {
                        unit: "pool_logical_units".into(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )
            .unwrap();
        store
            .execute_command(
                "run_abandoned",
                None,
                1_010,
                axon_core::Command::CreateTask {
                    task_id: "task_abandoned".into(),
                    title: "abandoned".into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                "run_abandoned",
                None,
                1_020,
                axon_core::Command::ReserveBudget {
                    reservation_id: "res_abandoned".into(),
                    task_id: "task_abandoned".into(),
                    unit: "pool_logical_units".into(),
                    amount: 10,
                },
            )
            .unwrap();
        store
            .execute_command(
                "run_abandoned",
                None,
                1_030,
                axon_core::Command::DispatchAttempt {
                    task_id: "task_abandoned".into(),
                    attempt_id: "att_abandoned".into(),
                    reservation_id: "res_abandoned".into(),
                    baseline_commit: abandoned.base_head().into(),
                },
            )
            .unwrap();
        store
            .enqueue_task("run_abandoned", "task_abandoned", 0, 1, None, 1_000)
            .unwrap();
        let lease = store
            .claim_next_task("run_abandoned", "dead-daemon", 1_030, 500, 1)
            .unwrap()
            .unwrap();
        let _ = store
            .mark_lease_dispatched(&lease, Some("res_abandoned"), 1_040)
            .unwrap();
    }

    let cfg = PoolConfig::default();
    let ledger = PoolLedger::open(&db_path).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: wt_base,
            config_path: tmp.path().join("pool.toml"),
            db_path: db_path.clone(),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        scheduler,
    )
    .unwrap();

    let (code, status) = http_req(handle.port(), "GET", "/api/status", None, None);
    assert_eq!(code, 200);
    assert_eq!(status["startupReapedWorktrees"], 1);
    assert!(
        !ab_parent.exists(),
        "abandoned writer worktree should be reaped on startup"
    );
    assert!(
        ret_parent.exists(),
        "retained completed candidate worktree must be preserved on startup"
    );
    handle.stop();

    let ro = axon_store::SqliteStore::open_read_only(&db_path).unwrap();
    let events = ro.load_events("run_abandoned", 0).unwrap();
    let state = axon_core::replay_events(None, &events).unwrap();
    assert!(matches!(
        state.reservations["res_abandoned"].status,
        axon_core::ReservationStatus::UnknownPending { held: 10, .. }
    ));
    retained.cleanup();
}

#[test]
fn verify_feedback_endpoint_requires_control_token_and_preserves_cost_and_status() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("vf.db");
    let ledger = PoolLedger::open(&db_path).unwrap();
    let now = axon_pool::wall_now_ms();
    ledger
        .record_start(&axon_pool::DispatchStart::minimal(
            "req_vf_1",
            "openai_compat",
            "slot-a",
            "test",
            "mock",
            "free_pool",
            now - 50,
        ))
        .unwrap();
    let mut fin = axon_pool::DispatchFinish::minimal("req_vf_1", "completed", 37, now - 13);
    fin.cost_known = true;
    fin.cost_unit = Some("pool_logical_units");
    fin.cost_amount = Some(9);
    ledger.record_finish(&fin).unwrap();

    let scheduler = Arc::new(PoolScheduler::new(PoolConfig::default(), ledger).unwrap());
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wts"),
            config_path: tmp.path().join("pool.toml"),
            db_path: db_path.clone(),
            allow_writer: false,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        scheduler,
    )
    .unwrap();

    let body = json!({
        "requestId": "req_vf_1",
        "outcome": "verified_ok",
        "testsRun": 12,
        "baselineTestsRun": 10,
        "verifyMs": 45,
    });
    // 1. Unauthenticated rejected (401)
    let (code_unauth, _) = http_req(
        handle.port(),
        "POST",
        "/api/verify-feedback",
        None,
        Some(&body),
    );
    assert_eq!(code_unauth, 401);

    // 2. Invalid outcome rejected (400)
    let bad_body = json!({
        "requestId": "req_vf_1",
        "outcome": "not_a_real_outcome",
    });
    let (code_bad, _) = http_req(
        handle.port(),
        "POST",
        "/api/verify-feedback",
        Some(handle.control_token()),
        Some(&bad_body),
    );
    assert_eq!(code_bad, 400);

    // 3. Valid authenticated update succeeds (200)
    let (code_ok, resp_ok) = http_req(
        handle.port(),
        "POST",
        "/api/verify-feedback",
        Some(handle.control_token()),
        Some(&body),
    );
    assert_eq!(code_ok, 200);
    assert_eq!(resp_ok["ok"], true);
    assert_eq!(resp_ok["updated"], true);
    assert_eq!(resp_ok["outcome"], "verified_ok");

    handle.stop();

    let ro = axon_store::SqliteStore::open_read_only(&db_path).unwrap();
    let rows = ro.query_dispatch_logs(None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].verification_outcome, "verified_ok");
    assert_eq!(rows[0].tests_run, Some(12));
    assert_eq!(rows[0].baseline_tests_run, Some(10));
    assert_eq!(rows[0].timings.verify_ms, 45);
    assert_eq!(rows[0].status, "completed");
    assert_eq!(rows[0].cost_amount, Some(9));
    assert_eq!(rows[0].latency_ms, 37);
}

#[test]
fn mcp_apply_worktree_applies_mod_add_del_and_enforces_safety_guards() {
    fn run_git(dir: &std::path::Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn call_apply(port: u16, id: u64, args: Value) -> (bool, Value) {
        let (code, _, body) = http_raw_req(
            port,
            "POST",
            "/mcp",
            Some(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "axon_apply_worktree",
                    "arguments": args
                }
            })),
        );
        assert_eq!(code, 200);
        let env: Value = serde_json::from_slice(&body).unwrap();
        let is_err = env["result"]["isError"].as_bool().unwrap_or(true);
        let text = env["result"]["content"][0]["text"].as_str().unwrap_or("{}");
        let inner: Value = serde_json::from_str(text).unwrap();
        (is_err, inner)
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wts");
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::create_dir_all(&wt_base).unwrap();

    run_git(&repo, &["init"]);
    run_git(&repo, &["config", "user.name", "Axon Test"]);
    run_git(&repo, &["config", "user.email", "test@axon.invalid"]);
    std::fs::write(repo.join("src/mod.rs"), "pub fn a() -> u32 { 1 }\n").unwrap();
    std::fs::write(repo.join("src/old.rs"), "pub fn old() {}\n").unwrap();
    run_git(&repo, &["add", "."]);
    run_git(&repo, &["commit", "-m", "init"]);
    let head = run_git(&repo, &["rev-parse", "HEAD"]);

    let ledger = PoolLedger::open(&tmp.path().join("apply.db")).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(PoolConfig::default(), ledger).unwrap());
    let handle = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: wt_base.clone(),
            config_path: tmp.path().join("pool.toml"),
            db_path: tmp.path().join("apply.db"),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        scheduler,
    )
    .unwrap();

    // 1. Reject worktreePath outside daemon worktree_dir
    let outside = tmp.path().join("outside");
    std::fs::create_dir_all(&outside).unwrap();
    let (err_out, out_val) = call_apply(
        handle.port(),
        1,
        json!({
            "workspaceKey": repo,
            "worktreePath": outside,
            "ownedFiles": ["src/mod.rs"],
            "expectedRepoHead": head,
        }),
    );
    assert!(err_out, "expected escape rejection: {out_val}");

    // 2. Create real candidate worktree inside daemon worktree_dir
    let wt = axon_pool::IsolatedWorktree::create_for_owned(
        &repo,
        &wt_base,
        &[
            "src/mod.rs".into(),
            "src/new.rs".into(),
            "src/old.rs".into(),
        ],
    )
    .unwrap();
    std::fs::write(
        wt.worktree_path().join("src/mod.rs"),
        "pub fn a() -> u32 { 2 }\n",
    )
    .unwrap();
    std::fs::write(
        wt.worktree_path().join("src/new.rs"),
        "pub fn added() -> bool { true }\n",
    )
    .unwrap();
    std::fs::remove_file(wt.worktree_path().join("src/old.rs")).unwrap();
    std::fs::write(wt.worktree_path().join("src/extra.rs"), "// out of scope\n").unwrap();

    // 3. Reject out-of-scope candidate edit
    let (err_scope, scope_val) = call_apply(
        handle.port(),
        2,
        json!({
            "workspaceKey": repo,
            "worktreePath": wt.worktree_path(),
            "ownedFiles": ["src/mod.rs", "src/new.rs", "src/old.rs"],
            "expectedRepoHead": head,
        }),
    );
    assert!(err_scope, "expected out-of-scope rejection: {scope_val}");
    std::fs::remove_file(wt.worktree_path().join("src/extra.rs")).unwrap();

    // 4. Reject expectedRepoHead mismatch without mutating target repo
    let (err_head, head_val) = call_apply(
        handle.port(),
        3,
        json!({
            "workspaceKey": repo,
            "worktreePath": wt.worktree_path(),
            "ownedFiles": ["src/mod.rs", "src/new.rs", "src/old.rs"],
            "expectedRepoHead": "deadbeefdeadbeef",
        }),
    );
    assert!(err_head, "expected HEAD mismatch rejection: {head_val}");
    assert_eq!(
        std::fs::read_to_string(repo.join("src/mod.rs")).unwrap(),
        "pub fn a() -> u32 { 1 }\n"
    );

    // 5. Reject dirty target ownedFiles without clobbering user WIP
    std::fs::write(repo.join("src/mod.rs"), "// user wip\n").unwrap();
    let (err_dirty, dirty_val) = call_apply(
        handle.port(),
        4,
        json!({
            "workspaceKey": repo,
            "worktreePath": wt.worktree_path(),
            "ownedFiles": ["src/mod.rs", "src/new.rs", "src/old.rs"],
            "expectedRepoHead": head,
        }),
    );
    assert!(err_dirty, "expected dirty target rejection: {dirty_val}");
    assert_eq!(
        std::fs::read_to_string(repo.join("src/mod.rs")).unwrap(),
        "// user wip\n"
    );
    run_git(&repo, &["checkout", "--", "src/mod.rs"]);

    // 6. Clean apply succeeds (modify + add + delete), reports verified:false, cleans up worktree
    let (err_ok, ok_val) = call_apply(
        handle.port(),
        5,
        json!({
            "workspaceKey": repo,
            "worktreePath": wt.worktree_path(),
            "ownedFiles": ["src/mod.rs", "src/new.rs", "src/old.rs"],
            "expectedRepoHead": &head[..10],
            "cleanupWorktree": true,
        }),
    );
    assert!(!err_ok, "expected clean apply ok: {ok_val}");
    assert_eq!(ok_val["ok"], true);
    assert_eq!(ok_val["verified"], false);
    assert_eq!(ok_val["cleanedUp"], true);
    assert_eq!(ok_val["appliedFiles"], json!(["src/mod.rs", "src/new.rs"]));
    assert_eq!(ok_val["deletedFiles"], json!(["src/old.rs"]));
    assert_eq!(
        std::fs::read_to_string(repo.join("src/mod.rs")).unwrap(),
        "pub fn a() -> u32 { 2 }\n"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("src/new.rs")).unwrap(),
        "pub fn added() -> bool { true }\n"
    );
    assert!(!repo.join("src/old.rs").exists());
    assert!(!wt.worktree_path().exists());

    handle.stop();
}

fn write_concurrency_mock_dispatch_script(dir: &Path) -> PathBuf {
    let script = dir.join("mock_concurrency_dispatch.mjs");
    let body = r#"
import fs from 'node:fs';
import path from 'node:path';

const [action, account, model, workspace] = process.argv.slice(2);
const readStdinJson = () => {
  const raw = fs.readFileSync(0, 'utf8');
  return raw.trim() ? JSON.parse(raw) : '';
};

const sleepMs = async (prompt) => {
  const m = /SLEEP_MS:(\d+)/.exec(prompt);
  if (m) {
    const ms = Number(m[1]);
    if (ms > 0) {
      await new Promise((r) => setTimeout(r, ms));
    }
  }
};

const maybeLog = (prompt, entry) => {
  const m = /LOG_FILE:([^\r\n]+)/.exec(prompt);
  if (m) {
    const logPath = m[1].trim();
    fs.mkdirSync(path.dirname(logPath), { recursive: true });
    fs.appendFileSync(logPath, JSON.stringify(entry) + '\n');
  }
};

if (action === 'report') {
  const rawNames = process.env.MOCK_ACCOUNTS || 'acc-a,acc-b,worker-a';
  const accounts = rawNames
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean)
    .map((name) => ({
      account: name,
      ok: true,
      signedIn: true,
      remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.9 },
      models: ['gemini-4-neon-low', 'gemini-4-neon-medium'],
      budget: { state: 'normal' },
    }));
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  const prompt = String(readStdinJson());
  if (prompt.includes('FORCE_TIMEOUT')) {
    process.stdout.write(
      JSON.stringify({
        ok: false,
        submitted: true,
        model,
        error: 'TIMEOUT',
        stage: 'task',
        elapsedMs: 10,
      }) + '\n',
    );
    process.exit(1);
  }
  if (prompt.includes('FORCE_RATE_LIMIT')) {
    process.stdout.write(
      JSON.stringify({
        ok: false,
        submitted: true,
        model,
        error: 'QUOTA_OR_RATE',
        stage: 'task',
        elapsedMs: 10,
      }) + '\n',
    );
    process.exit(1);
  }
  const start = Date.now();
  await sleepMs(prompt);
  const end = Date.now();
  const tagMatch = /TAG:([^\s\r\n]+)/.exec(prompt);
  maybeLog(prompt, {
    account,
    action: 'task',
    startMs: start,
    endMs: end,
    promptTag: tagMatch ? tagMatch[1] : null,
  });
  process.stdout.write(
    JSON.stringify({
      ok: true,
      submitted: true,
      model,
      response: `CLI_OK:${account}:${model}`,
      truncated: false,
      elapsedMs: Math.max(0, end - start),
    }) + '\n',
  );
  process.exit(0);
}

if (action === 'write') {
  const prompt = String(readStdinJson());
  const start = Date.now();
  await sleepMs(prompt);
  const targetMatch = /TARGET:([^\s\r\n]+)/.exec(prompt);
  if (targetMatch) {
    const target = path.join(workspace, targetMatch[1]);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, 'pub fn updated() -> i32 { 42 }\n');
  } else {
    const target = path.join(workspace, 'src', 'lib.rs');
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, 'pub fn hello() -> i32 { 42 }\n');
  }
  const end = Date.now();
  maybeLog(prompt, {
    account,
    action: 'write',
    startMs: start,
    endMs: end,
  });
  process.stdout.write(
    JSON.stringify({
      ok: true,
      submitted: true,
      model,
      response: `WROTE:${account}:${model}`,
      toolCalls: 1,
      elapsedMs: Math.max(0, end - start),
    }) + '\n',
  );
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();
    script
}

fn peak_overlap(intervals: &[(u64, u64)]) -> usize {
    let mut events: Vec<(u64, i32)> = Vec::with_capacity(intervals.len() * 2);
    for &(start, end) in intervals {
        events.push((start, 1));
        events.push((end, -1));
    }
    events.sort_by_key(|&(t, delta)| (t, delta));
    let mut active = 0i32;
    let mut peak = 0usize;
    for (_, delta) in events {
        active += delta;
        if active > 0 {
            peak = peak.max(active as usize);
        }
    }
    peak
}

#[test]
fn cli_single_account_multi_concurrency_runs_in_parallel() {
    let tmp = TempDir::new().unwrap();
    let script = write_concurrency_mock_dispatch_script(tmp.path());
    let log_file = tmp.path().join("parallel_log.jsonl");
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_cli_concurrency: 2,
            max_global_concurrency: 2,
            allow_external_writer: true,
            host_guard_enabled: false,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), true, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (st_err, st) = mcp_call(port, None, "axon_status", json!({"verbose": true}));
    assert!(!st_err, "axon_status failed: {st}");
    assert_eq!(st["pool"]["cliAccounts"][0]["maxConcurrency"], 2);
    assert_eq!(st["pool"]["summary"]["freeReadonlyIdle"], 2);
    assert_eq!(st["pool"]["summary"]["freeWriterIdle"], 2);
    assert_eq!(st["pool"]["summary"]["maxCliConcurrency"], 2);
    assert_eq!(st["pool"]["summary"]["maxGlobalConcurrency"], 2);

    let prompt_1 = format!("SLEEP_MS:800 TAG:job1\nLOG_FILE:{}", log_file.display());
    let prompt_2 = format!("SLEEP_MS:800 TAG:job2\nLOG_FILE:{}", log_file.display());

    let (e1, d1) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": prompt_1, "role": "readonly", "async": true}),
    );
    let (e2, d2) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": prompt_2, "role": "readonly", "async": true}),
    );
    assert!(!e1, "dispatch 1 failed: {d1}");
    assert!(!e2, "dispatch 2 failed: {d2}");

    let j1 = poll_job_done(port, d1["jobId"].as_str().unwrap());
    let j2 = poll_job_done(port, d2["jobId"].as_str().unwrap());
    assert_eq!(j1["status"], "completed", "job1: {j1}");
    assert_eq!(j2["status"], "completed", "job2: {j2}");

    let raw = fs::read_to_string(&log_file).unwrap();
    let intervals: Vec<(u64, u64)> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let v: Value = serde_json::from_str(line).unwrap();
            (v["startMs"].as_u64().unwrap(), v["endMs"].as_u64().unwrap())
        })
        .collect();
    assert_eq!(intervals.len(), 2, "expected 2 logged runs: {raw}");
    assert_eq!(
        peak_overlap(&intervals),
        2,
        "expected parallel overlap of 2, got intervals={intervals:?}"
    );

    handle.stop();
}

#[test]
fn cli_multi_account_least_loaded_spreads_across_accounts() {
    let tmp = TempDir::new().unwrap();
    let script = write_concurrency_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_cli_concurrency: 4,
            max_global_concurrency: 4,
            host_guard_enabled: false,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![
            CliAccountConfig {
                account: "acc-a".into(),
                display_name: "Account A".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 1,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
            CliAccountConfig {
                account: "acc-b".into(),
                display_name: "Account B".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 2,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
        ],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (e1, d1) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "SLEEP_MS:1500 TAG:spread1", "role": "readonly", "async": true}),
    );
    assert!(!e1, "dispatch 1 failed: {d1}");

    // Wait for job 1's worker thread to acquire its CLI permit before submitting job 2,
    // avoiding a startup check-then-act race on slower cloud CI VMs.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut job1_in_flight = false;
    while Instant::now() < deadline {
        let (st_err, st) = mcp_call(port, None, "axon_status", json!({"verbose": true}));
        let any_cli_in_flight = st["pool"]["cliAccounts"].as_array().is_some_and(|accs| {
            accs.iter()
                .any(|a| a["inFlight"].as_u64().unwrap_or(0) >= 1)
        });
        if !st_err && any_cli_in_flight {
            job1_in_flight = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        job1_in_flight,
        "timed out waiting for job 1 to enter cliInFlight"
    );

    let (e2, d2) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "SLEEP_MS:800 TAG:spread2", "role": "readonly", "async": true}),
    );
    assert!(!e2, "dispatch 2 failed: {d2}");

    let j1 = poll_job_done(port, d1["jobId"].as_str().unwrap());
    let j2 = poll_job_done(port, d2["jobId"].as_str().unwrap());
    assert_eq!(j1["status"], "completed", "job1: {j1}");
    assert_eq!(j2["status"], "completed", "job2: {j2}");

    let slots: BTreeSet<String> = [
        j1["result"]["slotId"].as_str().unwrap().to_string(),
        j2["result"]["slotId"].as_str().unwrap().to_string(),
    ]
    .into_iter()
    .collect();
    let expected: BTreeSet<String> = ["cli:acc-a".to_string(), "cli:acc-b".to_string()]
        .into_iter()
        .collect();
    assert_eq!(
        slots, expected,
        "expected concurrent jobs to spread across both accounts"
    );

    handle.stop();
}

#[test]
fn daemon_fifo_queue_waits_for_slots_and_defers_writer_worktrees() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo);

    let script = write_concurrency_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_cli_concurrency: 1,
            max_global_concurrency: 1,
            max_queue_depth: 2,
            queue_wait_ms: 10_000,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 1,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), true, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    // Job 1: writer on src/lib.rs runs immediately.
    let (e1, d1) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "SLEEP_MS:900 TARGET:src/lib.rs",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "async": true
        }),
    );
    assert!(!e1, "job 1 dispatch failed: {d1}");
    assert_eq!(d1["status"], "running", "job 1 should start running: {d1}");

    // Job 2: disjoint writer queues at position 1 and defers worktree creation.
    let (e2, d2) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "SLEEP_MS:100 TARGET:src/other.rs",
            "role": "writer",
            "ownedFiles": ["src/other.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "async": true
        }),
    );
    assert!(!e2, "job 2 dispatch failed: {d2}");
    assert_eq!(d2["status"], "queued", "job 2 should be queued: {d2}");
    assert_eq!(d2["queuePosition"], 1);

    // Wait briefly for job 1's worktree directory to materialize, while job 2 stays queued.
    let wt_dir = tmp.path().join("state").join("worktrees");
    let wt_deadline = Instant::now() + Duration::from_millis(3_000);
    let mut wt_count = 0usize;
    while Instant::now() < wt_deadline {
        wt_count = fs::read_dir(&wt_dir).unwrap().count();
        if wt_count >= 1 {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        wt_count, 1,
        "expected exactly 1 worktree while job 2 is queued"
    );

    let (st_code, api_st) = http_req(port, "GET", "/api/status", None, None);
    assert_eq!(st_code, 200);
    assert_eq!(api_st["runningJobs"], 1);
    assert_eq!(api_st["queuedJobs"], 1);
    assert_eq!(api_st["activeJobs"], 2);
    assert_eq!(api_st["maxQueueDepth"], 2);

    // Job 3: readonly queues at position 2.
    let (e3, d3) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "TAG:queued_ro", "role": "readonly", "async": true}),
    );
    assert!(!e3, "job 3 dispatch failed: {d3}");
    assert_eq!(d3["status"], "queued", "job 3 should be queued: {d3}");
    assert_eq!(d3["queuePosition"], 2);

    // Job 4: rejected immediately because queue is full (2/2).
    let (e4, d4) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "TAG:overflow_ro", "role": "readonly", "async": true}),
    );
    assert!(e4, "job 4 should fail when queue is full: {d4}");
    assert!(
        d4["error"].as_str().unwrap_or("").contains("queue is full"),
        "expected queue-full error, got: {d4}"
    );

    let j1 = poll_job_done(port, d1["jobId"].as_str().unwrap());
    let j2 = poll_job_done(port, d2["jobId"].as_str().unwrap());
    let j3 = poll_job_done(port, d3["jobId"].as_str().unwrap());
    assert_eq!(j1["status"], "completed", "job1: {j1}");
    assert_eq!(j2["status"], "completed", "job2: {j2}");
    assert_eq!(j3["status"], "completed", "job3: {j3}");
    assert!(
        j2["result"]["queueWaitMs"].as_u64().unwrap_or(0) > 0,
        "job2 should record positive queueWaitMs: {j2}"
    );
    assert!(
        j3["result"]["queueWaitMs"].as_u64().unwrap_or(0) > 0,
        "job3 should record positive queueWaitMs: {j3}"
    );

    handle.stop();
}

#[test]
fn daemon_queue_wait_timeout_fails_cleanly_without_leaking_queue() {
    let tmp = TempDir::new().unwrap();
    let script = write_concurrency_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_cli_concurrency: 1,
            max_global_concurrency: 1,
            max_queue_depth: 2,
            queue_wait_ms: 150,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 1,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (e1, d1) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "SLEEP_MS:650 TAG:holder", "role": "readonly", "async": true}),
    );
    assert!(!e1, "job 1 dispatch failed: {d1}");
    assert_eq!(d1["status"], "running");

    let (e2, d2) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({"prompt": "TAG:waiter", "role": "readonly", "async": true}),
    );
    assert!(!e2, "job 2 dispatch failed: {d2}");
    assert_eq!(d2["status"], "queued");

    let j2 = poll_job_done(port, d2["jobId"].as_str().unwrap());
    assert_eq!(j2["status"], "failed", "job2 should time out: {j2}");
    assert!(
        j2["error"]
            .as_str()
            .unwrap_or("")
            .contains("queue wait timeout"),
        "expected queue wait timeout error: {j2}"
    );

    let (st_code, api_st) = http_req(port, "GET", "/api/status", None, None);
    assert_eq!(st_code, 200);
    assert_eq!(api_st["queuedJobs"], 0);

    let j1 = poll_job_done(port, d1["jobId"].as_str().unwrap());
    assert_eq!(j1["status"], "completed", "job1 should complete: {j1}");

    handle.stop();
}

#[test]
fn cli_multi_concurrency_isolated_timeout_does_not_cooldown_entire_account() {
    let make_scheduler = |dir: &Path| {
        let script = write_concurrency_mock_dispatch_script(dir);
        let cfg = PoolConfig {
            policy: PoolPolicy {
                max_cost_tier: CostTier::FreePool,
                max_cli_concurrency: 2,
                max_global_concurrency: 2,
                ..PoolPolicy::default()
            },
            cli_accounts: vec![CliAccountConfig {
                account: "worker-a".into(),
                display_name: "Worker A".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 0,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            }],
            ..PoolConfig::default()
        };
        let ledger = PoolLedger::open(&dir.join("pool.db")).unwrap();
        let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
        PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap()
    };

    let tmp1 = TempDir::new().unwrap();
    let scheduler = make_scheduler(tmp1.path());
    let cancel = AtomicBool::new(false);

    // 1st isolated timeout does NOT freeze the multi-concurrency account.
    let err1 = scheduler.dispatch_readonly(
        &DispatchRequest::simple("FORCE_TIMEOUT", CostTier::FreePool),
        &cancel,
    );
    assert!(err1.is_err(), "1st timeout should return Err");
    let st1 = scheduler.status(wall_now_ms()).unwrap();
    assert_ne!(st1.cli_accounts[0].driver_state, "cooldown");
    assert_eq!(st1.eligible_cli_readonly_slots, 2);

    // 2nd consecutive timeout trips cooldown on the account.
    let err2 = scheduler.dispatch_readonly(
        &DispatchRequest::simple("FORCE_TIMEOUT", CostTier::FreePool),
        &cancel,
    );
    assert!(err2.is_err(), "2nd timeout should return Err");
    let st2 = scheduler.status(wall_now_ms()).unwrap();
    assert_eq!(st2.cli_accounts[0].driver_state, "cooldown");
    assert_eq!(st2.eligible_cli_readonly_slots, 0);

    // Fresh scheduler: 1st rate-limit error immediately trips cooldown.
    let tmp2 = TempDir::new().unwrap();
    let scheduler2 = make_scheduler(tmp2.path());
    let err3 = scheduler2.dispatch_readonly(
        &DispatchRequest::simple("FORCE_RATE_LIMIT", CostTier::FreePool),
        &cancel,
    );
    assert!(err3.is_err(), "rate limit should return Err");
    let st3 = scheduler2.status(wall_now_ms()).unwrap();
    assert_eq!(st3.cli_accounts[0].driver_state, "cooldown");
    assert_eq!(st3.eligible_cli_readonly_slots, 0);
}

#[test]
fn daemon_jobs_wait_wakes_immediately_on_any_all_unknown_and_timeout() {
    let tmp = TempDir::new().unwrap();
    let script = tmp.path().join("mock_wait_dispatch.mjs");
    let body = r#"
import fs from 'node:fs';

const [action, _account, model] = process.argv.slice(2);
const readStdinJson = () => {
  const raw = fs.readFileSync(0, 'utf8');
  return raw.trim() ? JSON.parse(raw) : '';
};

if (action === 'report') {
  const accounts = [
    { account: 'worker-a', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.8 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } },
    { account: 'worker-b', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.8 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  const prompt = String(readStdinJson());
  const waitMatch = /WAIT_FILE=([^\r\n]+)/.exec(prompt);
  if (waitMatch) {
    const waitFile = waitMatch[1].trim();
    const deadline = Date.now() + 15000;
    while (!fs.existsSync(waitFile) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'DONE:WAIT', truncated: false, elapsedMs: 0 }) + '\n');
    process.exit(0);
  }
  const match = /DELAY_MS=(\d+)/.exec(prompt);
  const delayMs = match ? Number(match[1]) : 0;
  await new Promise((r) => setTimeout(r, delayMs));
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'DONE:' + delayMs, truncated: false, elapsedMs: delayMs }) + '\n');
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 4,
            max_cli_concurrency: 4,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![
            CliAccountConfig {
                account: "worker-a".into(),
                display_name: "Worker A".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 0,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
            CliAccountConfig {
                account: "worker-b".into(),
                display_name: "Worker B".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 1,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
        ],
        ..PoolConfig::default()
    };

    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let gate1 = tmp.path().join("slow1.release");
    let (e_fast, d_fast) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": "DELAY_MS=20 fast",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_fast, "fast dispatch failed: {d_fast}");
    let job_fast = d_fast["jobId"].as_str().unwrap().to_string();

    let (e_slow, d_slow) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": format!("WAIT_FILE={}", gate1.display()),
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_slow, "slow dispatch failed: {d_slow}");
    let job_slow = d_slow["jobId"].as_str().unwrap().to_string();

    // Test 1 (--any): wakes as soon as job_fast finishes while job_slow is still pending.
    let started_any = Instant::now();
    let resp_any =
        wait_daemon_jobs(port, &[job_fast.clone(), job_slow.clone()], false, 15_000).unwrap();
    let elapsed_any = started_any.elapsed();
    assert!(
        elapsed_any < Duration::from_secs(10),
        "expected --any to wake before slow job finished, took {elapsed_any:?}: {resp_any}"
    );
    assert_eq!(resp_any["ok"], true);
    assert_eq!(resp_any["mode"], "any");
    assert_eq!(resp_any["timedOut"], false);
    assert_eq!(resp_any["shuttingDown"], false);
    let ready_any = resp_any["ready"].as_array().unwrap();
    assert!(
        ready_any.iter().any(|item| {
            item["jobId"].as_str() == Some(job_fast.as_str())
                && item["status"].as_str() == Some("completed")
        }),
        "expected {job_fast} completed in ready: {resp_any}"
    );
    let pending_any = resp_any["pending"].as_array().unwrap();
    assert!(
        pending_any.iter().any(|item| {
            item.as_str() == Some(job_slow.as_str())
                || item["jobId"].as_str() == Some(job_slow.as_str())
        }),
        "expected {job_slow} in pending: {resp_any}"
    );

    // Test 2 (--all): waits until both jobs are ready.
    let gate1_release = gate1.clone();
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(80));
        fs::write(&gate1_release, "go").unwrap();
    });
    let resp_all =
        wait_daemon_jobs(port, &[job_fast.clone(), job_slow.clone()], true, 15_000).unwrap();
    releaser.join().unwrap();
    assert_eq!(resp_all["mode"], "all");
    assert_eq!(resp_all["timedOut"], false);
    assert_eq!(resp_all["ready"].as_array().unwrap().len(), 2);
    assert!(resp_all["pending"].as_array().unwrap().is_empty());

    // Test 3 (unknown): returns immediately when all requested jobs are unknown.
    let started_unknown = Instant::now();
    let resp_unknown = wait_daemon_jobs(port, &["job_missing".to_string()], false, 5_000).unwrap();
    let elapsed_unknown = started_unknown.elapsed();
    assert!(
        elapsed_unknown < Duration::from_secs(2),
        "expected unknown wait to return immediately, took {elapsed_unknown:?}: {resp_unknown}"
    );
    assert_eq!(resp_unknown["timedOut"], false);
    assert_eq!(resp_unknown["unknown"], json!(["job_missing"]));

    // Test 4 (timeout): returns timedOut=true when timeout expires before job completes.
    let gate2 = tmp.path().join("slow2.release");
    let (e_timeout, d_timeout) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": format!("WAIT_FILE={}", gate2.display()),
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_timeout, "timeout dispatch failed: {d_timeout}");
    let job_timeout = d_timeout["jobId"].as_str().unwrap().to_string();

    let resp_timeout = wait_daemon_jobs(port, &[job_timeout], false, 120).unwrap();
    assert_eq!(resp_timeout["timedOut"], true);
    assert!(resp_timeout["ready"].as_array().unwrap().is_empty());
    assert_eq!(resp_timeout["pending"].as_array().unwrap().len(), 1);
    let _ = fs::write(&gate2, "go");

    handle.stop();
}

#[test]
fn daemon_mcp_structured_content_matches_output_schema() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("state").join("worktrees");
    fs::create_dir_all(&repo).unwrap();
    fs::create_dir_all(&wt_base).unwrap();
    init_temp_git_repo(&repo);
    let head_out = Command::new("git")
        .current_dir(&repo)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head_out.status.success());
    let head = String::from_utf8_lossy(&head_out.stdout).trim().to_string();

    let script = write_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), true, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (list_code, list_json) = http_req(
        port,
        "POST",
        "/mcp",
        None,
        Some(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list"
        })),
    );
    assert_eq!(list_code, 200);
    let mut required_by_tool: HashMap<String, Vec<String>> = HashMap::new();
    for tool in list_json["result"]["tools"].as_array().unwrap() {
        let name = tool["name"].as_str().unwrap().to_string();
        let req: Vec<String> = tool["outputSchema"]["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert!(!req.is_empty(), "{name} outputSchema.required empty");
        required_by_tool.insert(name, req);
    }
    assert_eq!(required_by_tool.len(), 14);

    let assert_structured_ok = |tool: &str, env: &Value| -> Value {
        let result = &env["result"];
        assert_eq!(
            result["isError"], false,
            "{tool} expected isError=false: {env}"
        );
        let text = result["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("{tool} missing content[0].text: {env}"));
        let parsed: Value = serde_json::from_str(text)
            .unwrap_or_else(|e| panic!("{tool} text not valid JSON ({e}): {text}"));
        let structured = result
            .get("structuredContent")
            .unwrap_or_else(|| panic!("{tool} missing structuredContent: {env}"));
        assert_eq!(
            structured, &parsed,
            "{tool} structuredContent != parsed content[0].text"
        );
        let obj = structured
            .as_object()
            .unwrap_or_else(|| panic!("{tool} structuredContent not object: {structured}"));
        let req_keys = required_by_tool
            .get(tool)
            .unwrap_or_else(|| panic!("missing outputSchema.required for {tool}"));
        for key in req_keys {
            assert!(
                obj.contains_key(key),
                "{tool} structuredContent missing required key `{key}`: {structured}"
            );
        }
        parsed
    };

    // 1. axon_status
    let status_env = mcp_call_raw(port, None, "axon_status", json!({}));
    assert_structured_ok("axon_status", &status_env);

    // 2. axon_dispatch
    let disp_env = mcp_call_raw(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": "hello",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    let disp = assert_structured_ok("axon_dispatch", &disp_env);
    let job_id = disp["jobId"].as_str().unwrap().to_string();

    // 3. axon_wait
    let wait_env = mcp_call_raw(
        port,
        None,
        "axon_wait",
        json!({
            "jobIds": [&job_id],
            "mode": "all",
            "timeoutMs": 5_000
        }),
    );
    let wait_val = assert_structured_ok("axon_wait", &wait_env);
    assert_eq!(wait_val["timedOut"], false);

    // 4. axon_job_status
    let job_env = mcp_call_raw(port, None, "axon_job_status", json!({ "jobId": &job_id }));
    let job_val = assert_structured_ok("axon_job_status", &job_env);
    assert_eq!(job_val["job"]["status"], "completed");
    let out_handle = job_val["job"]["result"]["output"]["handle"]
        .as_str()
        .unwrap()
        .to_string();

    // 5. axon_read_output
    let read_env = mcp_call_raw(
        port,
        None,
        "axon_read_output",
        json!({
            "handle": out_handle,
            "offset": 0,
            "limit": 100
        }),
    );
    assert_structured_ok("axon_read_output", &read_env);

    // 6. axon_apply_worktree
    let wt = axon_pool::IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()])
        .unwrap();
    fs::write(
        wt.worktree_path().join("src/lib.rs"),
        "pub fn hello() -> i32 { 99 }\n",
    )
    .unwrap();
    let apply_env = mcp_call_raw(
        port,
        None,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo,
            "worktreePath": wt.worktree_path(),
            "ownedFiles": ["src/lib.rs"],
            "expectedRepoHead": head,
            "cleanupWorktree": true
        }),
    );
    let apply_val = assert_structured_ok("axon_apply_worktree", &apply_env);
    assert_eq!(apply_val["ok"], true);

    // Error response must set isError=true and omit structuredContent.
    let err_env = mcp_call_raw(
        port,
        None,
        "axon_job_status",
        json!({ "jobId": "job_missing_structured" }),
    );
    assert_eq!(
        err_env["result"]["isError"], true,
        "expected isError=true for unknown job: {err_env}"
    );
    assert!(
        err_env["result"].get("structuredContent").is_none(),
        "isError=true response must omit structuredContent: {err_env}"
    );

    handle.stop();
}

#[test]
fn daemon_mcp_axon_wait_wakes_and_validates_args() {
    let tmp = TempDir::new().unwrap();
    let script = tmp.path().join("mock_mcp_wait_dispatch.mjs");
    let body = r#"
import fs from 'node:fs';

const [action, _account, model] = process.argv.slice(2);
const readStdinJson = () => {
  const raw = fs.readFileSync(0, 'utf8');
  return raw.trim() ? JSON.parse(raw) : '';
};

if (action === 'report') {
  const accounts = [
    { account: 'worker-a', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.8 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } },
    { account: 'worker-b', ok: true, signedIn: true, remaining: { 'gemini-5h': 0.9, 'gemini-weekly': 0.8 }, models: ['gemini-4-neon-low', 'gemini-4-neon-medium'], budget: { state: 'normal' } }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  const prompt = String(readStdinJson());
  const waitMatch = /WAIT_FILE=([^\r\n]+)/.exec(prompt);
  if (waitMatch) {
    const waitFile = waitMatch[1].trim();
    const deadline = Date.now() + 15000;
    while (!fs.existsSync(waitFile) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'DONE:WAIT', truncated: false, elapsedMs: 0 }) + '\n');
    process.exit(0);
  }
  const match = /DELAY_MS=(\d+)/.exec(prompt);
  const delayMs = match ? Number(match[1]) : 0;
  await new Promise((r) => setTimeout(r, delayMs));
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'DONE:' + delayMs, truncated: false, elapsedMs: delayMs }) + '\n');
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();

    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 4,
            max_cli_concurrency: 4,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![
            CliAccountConfig {
                account: "worker-a".into(),
                display_name: "Worker A".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 0,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
            CliAccountConfig {
                account: "worker-b".into(),
                display_name: "Worker B".into(),
                enabled: true,
                model: "gemini-4-neon-low".into(),
                rank: 1,
                isolation: "worktree".into(),
                max_concurrency: 2,
                max_output_tokens: None,
                ..Default::default()
            },
        ],
        ..PoolConfig::default()
    };

    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let assert_wait_ok = |env: &Value| -> Value {
        let result = &env["result"];
        assert_eq!(result["isError"], false, "axon_wait error: {env}");
        let text = result["content"][0]["text"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(
            result.get("structuredContent"),
            Some(&parsed),
            "axon_wait structuredContent mismatch: {env}"
        );
        parsed
    };

    let gate1 = tmp.path().join("slow1.release");
    let (e_fast, d_fast) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": "DELAY_MS=20 fast",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_fast, "fast dispatch failed: {d_fast}");
    let job_fast = d_fast["jobId"].as_str().unwrap().to_string();

    let (e_slow, d_slow) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": format!("WAIT_FILE={}", gate1.display()),
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_slow, "slow dispatch failed: {d_slow}");
    let job_slow = d_slow["jobId"].as_str().unwrap().to_string();

    // 1. mode="any" wakes before slow job finishes.
    let started_any = Instant::now();
    let env_any = mcp_call_raw(
        port,
        None,
        "axon_wait",
        json!({
            "jobIds": [&job_fast, &job_slow],
            "mode": "any",
            "timeoutMs": 15_000
        }),
    );
    let elapsed_any = started_any.elapsed();
    let resp_any = assert_wait_ok(&env_any);
    assert!(
        elapsed_any < Duration::from_secs(10),
        "expected mode=any to wake before slow job finished, took {elapsed_any:?}: {resp_any}"
    );
    assert_eq!(resp_any["ok"], true);
    assert_eq!(resp_any["mode"], "any");
    assert_eq!(resp_any["timedOut"], false);
    assert_eq!(resp_any["shuttingDown"], false);
    let ready_any = resp_any["ready"].as_array().unwrap();
    assert!(
        ready_any.iter().any(|item| {
            item["jobId"].as_str() == Some(job_fast.as_str())
                && item["status"].as_str() == Some("completed")
        }),
        "expected {job_fast} completed in ready: {resp_any}"
    );
    let pending_any = resp_any["pending"].as_array().unwrap();
    assert!(
        pending_any.iter().any(|item| {
            item.as_str() == Some(job_slow.as_str())
                || item["jobId"].as_str() == Some(job_slow.as_str())
        }),
        "expected {job_slow} in pending: {resp_any}"
    );

    // 2. mode="all" waits for both jobs.
    let gate1_release = gate1.clone();
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(80));
        fs::write(&gate1_release, "go").unwrap();
    });
    let env_all = mcp_call_raw(
        port,
        None,
        "axon_wait",
        json!({
            "jobIds": [&job_fast, &job_slow],
            "mode": "all",
            "timeoutMs": 15_000
        }),
    );
    releaser.join().unwrap();
    let resp_all = assert_wait_ok(&env_all);
    assert_eq!(resp_all["mode"], "all");
    assert_eq!(resp_all["timedOut"], false);
    assert_eq!(resp_all["ready"].as_array().unwrap().len(), 2);
    assert!(resp_all["pending"].as_array().unwrap().is_empty());

    // 3. timeoutMs=0 with a new slow job returns immediately with timedOut=true.
    let gate2 = tmp.path().join("slow2.release");
    let (e_zero, d_zero) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": format!("WAIT_FILE={}", gate2.display()),
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e_zero, "slow2 dispatch failed: {d_zero}");
    let job_zero = d_zero["jobId"].as_str().unwrap().to_string();

    let started_zero = Instant::now();
    let env_zero = mcp_call_raw(
        port,
        None,
        "axon_wait",
        json!({
            "jobIds": [&job_zero],
            "mode": "any",
            "timeoutMs": 0
        }),
    );
    let elapsed_zero = started_zero.elapsed();
    let resp_zero = assert_wait_ok(&env_zero);
    assert!(
        elapsed_zero < Duration::from_secs(2),
        "expected timeoutMs=0 to return immediately, took {elapsed_zero:?}: {resp_zero}"
    );
    assert_eq!(resp_zero["timedOut"], true);
    assert!(resp_zero["ready"].as_array().unwrap().is_empty());
    assert_eq!(resp_zero["pending"].as_array().unwrap().len(), 1);
    let _ = fs::write(&gate2, "go");

    // 4. Unknown ID returns immediately with timedOut=false and unknown=["job_missing"].
    let started_unknown = Instant::now();
    let env_unknown = mcp_call_raw(
        port,
        None,
        "axon_wait",
        json!({
            "jobIds": ["job_missing"],
            "mode": "any",
            "timeoutMs": 5_000
        }),
    );
    let elapsed_unknown = started_unknown.elapsed();
    let resp_unknown = assert_wait_ok(&env_unknown);
    assert!(
        elapsed_unknown < Duration::from_secs(2),
        "expected unknown wait to return immediately, took {elapsed_unknown:?}: {resp_unknown}"
    );
    assert_eq!(resp_unknown["timedOut"], false);
    assert_eq!(resp_unknown["unknown"], json!(["job_missing"]));

    // 5. Invalid inputs return isError=true and omit structuredContent.
    let invalid_cases = [
        json!({}),
        json!({"jobIds": []}),
        json!({"jobIds": "j1"}),
        json!({"jobIds": [123]}),
        json!({"jobIds": ["j1"], "mode": "some"}),
        json!({"jobIds": ["j1"], "timeoutMs": -1}),
        json!({"jobIds": ["j1"], "timeoutMs": 1.5}),
        json!({"jobIds": ["j1"], "timeoutMs": "10"}),
        json!({"jobIds": ["j1"], "timeoutMs": true}),
    ];
    for args in invalid_cases {
        let env = mcp_call_raw(port, None, "axon_wait", args.clone());
        assert_eq!(
            env["result"]["isError"], true,
            "expected isError=true for invalid axon_wait args {args}: {env}"
        );
        assert!(
            env["result"].get("structuredContent").is_none(),
            "expected no structuredContent for invalid axon_wait args {args}: {env}"
        );
    }

    handle.stop();
}

fn http_req_raw(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> (u16, String, String) {
    use std::net::TcpStream;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let payload = body.unwrap_or("").as_bytes();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        payload.len()
    );
    let has_content_type = headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
    if !payload.is_empty() && !has_content_type {
        req.push_str("Content-Type: application/json\r\n");
    }
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(payload).unwrap();
    }
    stream.flush().unwrap();

    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).unwrap();
    let split = resp.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let header_block = std::str::from_utf8(&resp[..split]).unwrap();
    let status_line = header_block.lines().next().unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let body_str = String::from_utf8_lossy(&resp[split + 4..]).into_owned();
    (code, header_block.to_ascii_lowercase(), body_str)
}

fn extract_ui_token(html: &str) -> String {
    let marker = "token:\"";
    let start = html
        .find(marker)
        .expect("dashboard html missing ui token marker")
        + marker.len();
    let mut out = String::new();
    let mut escaped = false;
    for ch in html[start..].chars() {
        if escaped {
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return out;
        } else {
            out.push(ch);
        }
    }
    panic!("unterminated ui token in dashboard html");
}

fn write_streaming_mock_dispatch_script(dir: &Path) -> PathBuf {
    let script = dir.join("mock_streaming_dispatch.mjs");
    let body = r#"
import fs from 'node:fs';
import path from 'node:path';

const [action, account, model, workspace] = process.argv.slice(2);
const readStdinJson = () => {
  const raw = fs.readFileSync(0, 'utf8');
  return raw.trim() ? JSON.parse(raw) : '';
};

if (action === 'report') {
  const accounts = [
    {
      account: 'worker-a',
      ok: true,
      signedIn: true,
      remaining: { 'gemini-5h': 0.85, 'gemini-weekly': 0.85 },
      models: ['gemini-4-neon-low', 'gemini-4-neon-medium'],
      budget: { state: 'normal' }
    }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  if (process.env.AXON_PROGRESS_STDERR !== '1') {
    process.stdout.write(JSON.stringify({ ok: false, error: 'MISSING_PROGRESS_ENV', submitted: false }) + '\n');
    process.exit(1);
  }
  const prompt = readStdinJson();
  if (prompt.includes('SLOW_CANCEL')) {
    process.stderr.write('@@AXON_PROGRESS ' + JSON.stringify({ stage: 'running', model: 'gemini-4-neon-low' }) + '\n');
    await new Promise((r) => setTimeout(r, 15000));
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'SLOW_CANCEL_FINISHED', truncated: false, elapsedMs: 15000 }) + '\n');
    process.exit(0);
  }
  if (prompt.includes('STREAM_LIVE')) {
    process.stderr.write('@@AXON_PROGRESS ' + JSON.stringify({ stage: 'models' }) + '\n');
    process.stderr.write('@@AXON_PROGRESS ' + JSON.stringify({ stage: 'running', model: 'gemini-4-neon-low' }) + '\n');
    process.stderr.write('@@AXON_PROGRESS ' + JSON.stringify({ stage: 'tool', toolCalls: 1, toolName: 'read_file', stepState: 'DONE', bytes: 512 }) + '\n');
    await new Promise((r) => setTimeout(r, 800));
    process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'STREAM_DONE:' + 'x'.repeat(200), truncated: false, elapsedMs: 800 }) + '\n');
    process.exit(0);
  }
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: `CLI_OK:${account}:${model}`, truncated: false, elapsedMs: 5 }) + '\n');
  process.exit(0);
}

if (action === 'write') {
  const target = path.join(workspace, 'src', 'lib.rs');
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, 'pub fn hello() -> i32 { 99 }\n');
  process.stdout.write(JSON.stringify({ ok: true, submitted: true, model, response: 'WROTE_DIFF_OK', toolCalls: 1, elapsedMs: 10 }) + '\n');
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();
    script
}

#[test]
fn daemon_dashboard_html_headers_and_token_isolation() {
    let tmp = TempDir::new().unwrap();
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let scheduler = Arc::new(PoolScheduler::new(PoolConfig::default(), ledger).unwrap());
    let mcp_marker = "TEST_MCP_MARKER_9911";
    let handle = spawn_daemon(
        make_daemon_opts(
            tmp.path(),
            false,
            DEFAULT_INLINE_UTF16_LIMIT,
            Some(mcp_marker.into()),
        ),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    for path in ["/", "/dashboard"] {
        let (code, headers, html) = http_req_raw(port, "GET", path, &[], None);
        assert_eq!(code, 200, "GET {path} returned {code}");
        assert!(
            headers.contains("content-type: text/html"),
            "missing content-type on {path}: {headers}"
        );
        assert!(
            headers.contains("cache-control: no-store"),
            "missing cache-control on {path}: {headers}"
        );
        assert!(
            headers.contains("x-frame-options: deny"),
            "missing x-frame-options on {path}: {headers}"
        );
        assert!(
            headers.contains("x-content-type-options: nosniff"),
            "missing x-content-type-options on {path}: {headers}"
        );
        let csp_line = headers
            .lines()
            .find(|line| line.starts_with("content-security-policy:"))
            .unwrap_or_else(|| panic!("missing content-security-policy on {path}: {headers}"));
        assert!(
            csp_line.contains("frame-ancestors 'none'"),
            "CSP missing frame-ancestors 'none' on {path}: {csp_line}"
        );
        assert!(
            !html.contains(handle.control_token()),
            "HTML on {path} leaked control token"
        );
        assert!(
            !html.contains(mcp_marker),
            "HTML on {path} leaked MCP token"
        );
        let ui_token = extract_ui_token(&html);
        assert!(!ui_token.is_empty(), "empty ui token on {path}");
        assert_ne!(ui_token, handle.control_token());
        assert_ne!(ui_token, mcp_marker);
    }

    let (st_code, status) = http_req(port, "GET", "/api/status", None, None);
    assert_eq!(st_code, 200);
    assert_eq!(
        status["dashboardUrl"].as_str(),
        Some(format!("http://127.0.0.1:{port}/").as_str())
    );

    handle.stop();
}

#[test]
fn daemon_live_streaming_progress_and_jobs_api() {
    let tmp = TempDir::new().unwrap();
    let script = write_streaming_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), false, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (disp_err, disp) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": "STREAM_LIVE   inspect\n  crates/axon-pool",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!disp_err, "dispatch failed: {disp}");
    let job_id = disp["jobId"].as_str().unwrap().to_string();

    let deadline = Instant::now() + Duration::from_secs(4);
    let live_job = loop {
        let (code, body) = http_req(port, "GET", "/api/jobs", None, None);
        assert_eq!(code, 200);
        if let Some(found) = body["active"].as_array().and_then(|arr| {
            arr.iter()
                .find(|j| j["jobId"].as_str() == Some(job_id.as_str()))
        }) {
            let tool_calls = found["toolCalls"].as_u64().unwrap_or(0);
            let heartbeats = found["heartbeatCount"].as_u64().unwrap_or(0);
            if tool_calls >= 1 && heartbeats >= 2 {
                break found.clone();
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for live streaming progress on {job_id}: {body}"
        );
        thread::sleep(Duration::from_millis(25));
    };
    assert_eq!(live_job["slotId"].as_str(), Some("cli:worker-a"));
    assert_eq!(live_job["lastToolName"].as_str(), Some("read_file"));
    assert_eq!(live_job["activityState"].as_str(), Some("active"));
    let title = live_job["title"].as_str().unwrap();
    assert!(
        !title.contains('\n'),
        "title must collapse newlines into single line: {title:?}"
    );
    assert!(
        !title.contains("  "),
        "title must collapse repeated whitespace: {title:?}"
    );

    let done = poll_job_done(port, &job_id);
    assert_eq!(done["status"].as_str(), Some("completed"), "job: {done}");

    let (jobs_code, jobs_body) = http_req(port, "GET", "/api/jobs?limit=20", None, None);
    assert_eq!(jobs_code, 200);
    let recent_job = jobs_body["recent"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|j| j["jobId"].as_str() == Some(job_id.as_str()))
        })
        .unwrap_or_else(|| panic!("expected {job_id} in recent: {jobs_body}"));
    assert_eq!(recent_job["source"].as_str(), Some("memory"));
    assert!(
        recent_job["summaryPreview"]
            .as_str()
            .unwrap_or("")
            .starts_with("STREAM_DONE:"),
        "unexpected summaryPreview: {recent_job}"
    );

    let (out_code, out_body) = http_req(
        port,
        "GET",
        &format!("/api/jobs/{job_id}/output?offset=0&limit=100"),
        None,
        None,
    );
    assert_eq!(out_code, 200, "output error: {out_body}");
    assert!(
        out_body["chunk"]
            .as_str()
            .unwrap_or("")
            .starts_with("STREAM_DONE:"),
        "unexpected output chunk: {out_body}"
    );

    handle.stop();
}

#[test]
fn daemon_writer_diff_endpoint_and_cancel_csrf_guard() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_temp_git_repo(&repo);

    let script = write_streaming_mock_dispatch_script(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            allow_external_writer: true,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "worker-a".into(),
            display_name: "Worker A".into(),
            enabled: true,
            model: "gemini-4-neon-low".into(),
            rank: 0,
            isolation: "worktree".into(),
            max_concurrency: 2,
            max_output_tokens: None,
            ..Default::default()
        }],
        ..PoolConfig::default()
    };
    let ledger = PoolLedger::open(&tmp.path().join("pool.db")).unwrap();
    let driver = CliDriver::with_paths(resolve_node_exe(), Some(script));
    let scheduler = Arc::new(PoolScheduler::with_cli_driver(cfg, ledger, driver).unwrap());
    scheduler
        .probe_cli_if_needed(true, &AtomicBool::new(false))
        .unwrap();
    let handle = spawn_daemon(
        make_daemon_opts(tmp.path(), true, DEFAULT_INLINE_UTF16_LIMIT, None),
        scheduler,
    )
    .unwrap();
    let port = handle.port();

    let (w_err, w_disp) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "workspaceKey": repo.display().to_string(),
            "prompt": "update hello to return 99",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "async": true
        }),
    );
    assert!(!w_err, "writer dispatch failed: {w_disp}");
    let writer_job_id = w_disp["jobId"].as_str().unwrap().to_string();
    let writer_done = poll_job_done(port, &writer_job_id);
    assert_eq!(
        writer_done["status"].as_str(),
        Some("completed"),
        "writer job: {writer_done}"
    );

    let (diff_code, diff_body) = http_req(
        port,
        "GET",
        &format!("/api/jobs/{writer_job_id}/diff"),
        None,
        None,
    );
    assert_eq!(diff_code, 200, "diff failed: {diff_body}");
    assert!(
        diff_body["changedFiles"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("src/lib.rs"))),
        "changedFiles missing src/lib.rs: {diff_body}"
    );
    assert!(
        diff_body["diff"]
            .as_str()
            .unwrap_or("")
            .contains("+pub fn hello() -> i32 { 99 }"),
        "diff missing expected change: {diff_body}"
    );

    let (s_err, s_disp) = mcp_call(
        port,
        None,
        "axon_dispatch",
        json!({
            "prompt": "SLOW_CANCEL wait",
            "role": "readonly",
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!s_err, "slow dispatch failed: {s_disp}");
    let slow_id = s_disp["jobId"].as_str().unwrap().to_string();

    let running_deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let (code, body) = http_req(port, "GET", "/api/jobs", None, None);
        assert_eq!(code, 200);
        let is_running = body["active"].as_array().is_some_and(|arr| {
            arr.iter().any(|j| {
                j["jobId"].as_str() == Some(slow_id.as_str())
                    && j["status"].as_str() == Some("running")
            })
        });
        if is_running {
            break;
        }
        assert!(
            Instant::now() < running_deadline,
            "timed out waiting for {slow_id} to enter running: {body}"
        );
        thread::sleep(Duration::from_millis(25));
    }

    let cancel_path = format!("/api/jobs/{slow_id}/cancel");
    let (code_no_tok, _, _) = http_req_raw(port, "POST", &cancel_path, &[], Some("{}"));
    assert_eq!(code_no_tok, 401);

    let (dash_code, _, dash_html) = http_req_raw(port, "GET", "/", &[], None);
    assert_eq!(dash_code, 200);
    let ui_token = extract_ui_token(&dash_html);

    let (code_evil, _, _) = http_req_raw(
        port,
        "POST",
        &cancel_path,
        &[
            ("X-Axon-Ui-Token", ui_token.as_str()),
            ("Origin", "https://evil.example"),
        ],
        Some("{}"),
    );
    assert_eq!(code_evil, 403);

    let good_origin = format!("http://127.0.0.1:{port}");
    let (code_ok, _, ok_body_str) = http_req_raw(
        port,
        "POST",
        &cancel_path,
        &[
            ("X-Axon-Ui-Token", ui_token.as_str()),
            ("Origin", good_origin.as_str()),
        ],
        Some("{}"),
    );
    assert_eq!(code_ok, 200, "cancel failed: {ok_body_str}");
    let ok_json: Value = serde_json::from_str(&ok_body_str).unwrap();
    assert_eq!(ok_json["cancelled"], true, "cancel resp: {ok_json}");

    let cancel_deadline = Instant::now() + Duration::from_secs(4);
    let cancelled_job = loop {
        let (is_err, val) = mcp_call(port, None, "axon_job_status", json!({"jobId": slow_id}));
        assert!(!is_err, "job status error: {val}");
        let status = val["job"]["status"].as_str().unwrap();
        if !matches!(status, "running" | "queued") {
            break val["job"].clone();
        }
        assert!(
            Instant::now() < cancel_deadline,
            "timed out waiting for cancelled job {slow_id} to terminate: {val}"
        );
        thread::sleep(Duration::from_millis(25));
    };
    assert_eq!(
        cancelled_job["status"].as_str(),
        Some("cancelled"),
        "expected cancelled job: {cancelled_job}"
    );

    let (st_code, status) = http_req(port, "GET", "/api/status", None, None);
    assert_eq!(st_code, 200);
    assert_eq!(status["activeJobs"].as_u64(), Some(0), "status: {status}");

    handle.stop();
}
