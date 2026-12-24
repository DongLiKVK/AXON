//! End-to-end integration test driving the real `axon mcp` stdio binary against the pure-Rust
//! `axon-pool` loopback daemon (zero dependency on legacy `dsh-axon`).

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::{
    CliAccountConfig, CliDriver, CostTier, DaemonOptions, PoolConfig, PoolLedger, PoolPolicy,
    PoolScheduler, resolve_node_exe, spawn_daemon,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn write_mock_dispatch(dir: &Path) -> PathBuf {
    let script = dir.join("bridge_dispatch.mjs");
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
      account: 'md',
      ok: true,
      signedIn: true,
      remaining: { 'gemini-5h': 0.85, 'gemini-weekly': 0.75 },
      models: ['gemini-4-neon-low', 'gemini-4-neon-medium'],
      budget: { state: 'normal' }
    }
  ];
  process.stdout.write(JSON.stringify({ action: 'report', ok: true, accounts }) + '\n');
  process.exit(0);
}

if (action === 'task') {
  const prompt = readStdinJson();
  let ev = '';
  if (prompt.includes('PARITY_MISUSE')) {
    ev = 'Evidence: upstream.rs:1:     let 上游中文 = 1;\n';
  } else if (prompt.includes('PARITY_BLANK')) {
    ev = 'Evidence:\n';
  } else {
    const downMatch = prompt.match(/^(downstream\.rs:2: .+)$/m);
    const upMatch = prompt.match(/^(upstream\.rs:1: .+)$/m);
    const libMatch = prompt.match(/^(src\/lib\.rs:\d+: .+)$/m);
    const picked = downMatch || upMatch || libMatch;
    ev = picked ? `Evidence: ${picked[1]}\n` : '';
  }
  const response = ev + 'Analysis ' + '中文😀边界🚀'.repeat(12) + ' DONE';
  process.stdout.write(JSON.stringify({
    ok: true,
    submitted: true,
    model,
    response,
    truncated: false,
    elapsedMs: 3
  }) + '\n');
  process.exit(0);
}

if (action === 'write') {
  readStdinJson();
  const target = path.join(workspace, 'src', 'lib.rs');
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, 'pub fn answer() -> i32 { 42 }\n');
  process.stdout.write(JSON.stringify({
    ok: true,
    submitted: true,
    model,
    response: `Updated by ${account} using ${model}`,
    toolCalls: 1,
    elapsedMs: 5
  }) + '\n');
  process.exit(0);
}

process.stdout.write(JSON.stringify({ ok: false, error: 'BAD_REQUEST', submitted: false }) + '\n');
process.exit(1);
"#;
    fs::write(&script, body).unwrap();
    script
}

fn init_repo(dir: &Path) {
    let git = |args: &[&str]| {
        let st = Command::new("git")
            .current_dir(dir)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?} failed");
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Axon Bridge Test"]);
    git(&["config", "user.email", "bridge@example.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn answer() -> i32 { 1 }\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "--no-gpg-sign", "-qm", "initial"]);
}

struct McpClient {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

impl McpClient {
    fn spawn(repo: &Path, port: u16) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
            .args(["mcp", "--workspace"])
            .arg(repo)
            .args(["--pool-port", &port.to_string(), "--allow-writer"])
            .env_remove("AXON_MCP_TOKEN")
            .env_remove("AXON_WORKER")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            next_id: 1,
        }
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        serde_json::to_writer(&mut self.stdin, &payload).unwrap();
        writeln!(self.stdin).unwrap();
        self.stdin.flush().unwrap();

        let mut line = String::new();
        let n = self.stdout.read_line(&mut line).unwrap();
        assert!(n > 0, "unexpected EOF from axon mcp");
        let resp: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(resp["id"], id);
        resp
    }

    fn call_tool(&mut self, name: &str, args: Value) -> (bool, Value) {
        let resp = self.request("tools/call", json!({"name": name, "arguments": args}));
        let result = &resp["result"];
        let is_err = result["isError"].as_bool().unwrap_or(true);
        let text = result["content"][0]["text"].as_str().unwrap();
        let parsed = serde_json::from_str(text).unwrap_or_else(|_| json!({"raw": text}));
        if is_err {
            assert!(
                result.get("structuredContent").is_none(),
                "{name} error response must omit structuredContent: {result}"
            );
        } else {
            assert_eq!(
                result["structuredContent"], parsed,
                "{name} structuredContent must equal parsed content[0].text"
            );
        }
        (is_err, parsed)
    }

    fn poll_until_done(&mut self, job_id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let (is_err, val) = self.call_tool("axon_job_status", json!({"jobId": job_id}));
            assert!(!is_err, "axon_job_status failed: {val}");
            if !matches!(val["status"].as_str(), Some("running" | "queued")) {
                return val;
            }
            assert!(Instant::now() < deadline, "timed out polling {job_id}");
            thread::sleep(Duration::from_millis(30));
        }
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn real_axon_mcp_drives_pure_rust_daemon_end_to_end() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);

    let script = write_mock_dispatch(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            allow_external_writer: true,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "md".into(),
            display_name: "Md".into(),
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
    // Force inline_utf16_limit = 24 so axon mcp exercises multi-page UTF-16 axon_read_output.
    let daemon = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("state").join("worktrees"),
            config_path: tmp.path().join("pool.toml"),
            db_path: tmp.path().join("pool.db"),
            allow_writer: true,
            probe_on_start: true,
            inline_utf16_limit: 24,
            mcp_token: None,
        },
        scheduler,
    )
    .unwrap();

    let mut mcp = McpClient::spawn(&repo, daemon.port());
    let init = mcp.request(
        "initialize",
        json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}),
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "axon-rs");

    // 1. axon_status
    let (e, st) = mcp.call_tool("axon_status", json!({}));
    assert!(!e, "status error: {st}");
    assert_eq!(st["mode"], "free_pool");
    assert_eq!(st["readyForDispatch"], true);
    assert_eq!(st["writerEnabled"], true);
    assert!(st["freeReadonlyIdle"].as_u64().unwrap() >= 1);
    assert!(st["freeWriterIdle"].as_u64().unwrap() >= 1);

    // 2. axon_dispatch readonly with verbatim evidence + truncated UTF-16 pagination
    let (e, disp_r) = mcp.call_tool(
        "axon_dispatch",
        json!({
            "prompt": "Inspect answer()",
            "role": "readonly",
            "files": ["src/lib.rs"]
        }),
    );
    assert!(!e, "dispatch readonly failed: {disp_r}");
    let done_r = mcp.poll_until_done(disp_r["jobId"].as_str().unwrap());
    assert_eq!(done_r["status"], "completed", "readonly job: {done_r}");
    assert_eq!(done_r["truncated"], false);
    let out_text = done_r["output"].as_str().unwrap();
    assert!(out_text.contains("Evidence: src/lib.rs:1: pub fn answer() -> i32 { 1 }"));
    assert!(out_text.ends_with("DONE"));

    // 3. axon_dispatch isolated writer
    let (e, disp_w) = mcp.call_tool(
        "axon_dispatch",
        json!({
            "prompt": "Update answer() to return 42",
            "role": "writer",
            "ownedFiles": ["src/lib.rs"]
        }),
    );
    assert!(!e, "dispatch writer failed: {disp_w}");
    let done_w = mcp.poll_until_done(disp_w["jobId"].as_str().unwrap());
    assert_eq!(done_w["status"], "completed", "writer job: {done_w}");
    assert_eq!(done_w["verified"], false);
    let wt_path = PathBuf::from(done_w["worktreePath"].as_str().unwrap());
    assert_eq!(
        fs::read_to_string(wt_path.join("src/lib.rs")).unwrap(),
        "pub fn answer() -> i32 { 42 }\n"
    );
    assert_eq!(
        fs::read_to_string(repo.join("src/lib.rs")).unwrap(),
        "pub fn answer() -> i32 { 1 }\n"
    );

    // 4. axon_phase (explicit 2-task DAG: readonly -> writer)
    let (e, phase_res) = mcp.call_tool(
        "axon_phase",
        json!({
            "maxCostTier": "free_pool",
            "maxRetries": 0,
            "tasks": [
                {
                    "taskId": "inspect",
                    "role": "readonly",
                    "prompt": "Check answer() signature",
                    "dependsOn": [],
                    "files": ["src/lib.rs"],
                    "ownedFiles": [],
                    "costTier": "free_pool"
                },
                {
                    "taskId": "implement",
                    "role": "writer",
                    "prompt": "Return 42 from answer()",
                    "dependsOn": ["inspect"],
                    "files": ["src/lib.rs"],
                    "ownedFiles": ["src/lib.rs"],
                    "costTier": "free_pool"
                }
            ]
        }),
    );
    assert!(!e, "axon_phase failed: {phase_res}");
    assert_eq!(phase_res["status"], "completed", "phase: {phase_res}");
    assert_eq!(phase_res["planningMode"], "provided");
    assert_eq!(phase_res["tasks"].as_array().unwrap().len(), 2);

    // Main repository must stay completely untouched.
    let git_status = Command::new("git")
        .current_dir(&repo)
        .args(["status", "--porcelain"])
        .output()
        .unwrap();
    assert!(git_status.stdout.is_empty());

    drop(mcp);
    daemon.stop();
}

#[test]
fn round4_real_daemon_repeat_review_zero_settlement_and_session_isolation() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    fs::write(repo.join("upstream.rs"), "    let 上游中文 = 1;\n").unwrap();
    fs::write(
        repo.join("downstream.rs"),
        "fn check() {\n    let 下游中文 = 42;\n}\n",
    )
    .unwrap();

    let script = write_mock_dispatch(tmp.path());
    let cfg = PoolConfig {
        policy: PoolPolicy {
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 2,
            max_cli_concurrency: 2,
            allow_external_writer: false,
            ..PoolPolicy::default()
        },
        cli_accounts: vec![CliAccountConfig {
            account: "md".into(),
            display_name: "Md".into(),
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
    let daemon = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("state").join("worktrees"),
            config_path: tmp.path().join("pool.toml"),
            db_path: tmp.path().join("pool.db"),
            allow_writer: false,
            probe_on_start: true,
            inline_utf16_limit: 24,
            mcp_token: None,
        },
        scheduler,
    )
    .unwrap();

    let mut session_a = McpClient::spawn(&repo, daemon.port());
    let mut session_b = McpClient::spawn(&repo, daemon.port());
    let init_params = json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "parity", "version": "1"}});
    session_a.request("initialize", init_params.clone());
    session_b.request("initialize", init_params);

    let ledger_snapshot = |port: u16| -> Value {
        let status = axon_pool::query_daemon_status(port).expect("query daemon status");
        status["pool"]["ledger"].clone()
    };

    // 1. Direct readonly job with indented CJK excerpt.
    let (err, disp) = session_a.call_tool(
        "axon_dispatch",
        json!({"prompt": "parity-direct", "role": "readonly", "files": ["downstream.rs"]}),
    );
    assert!(!err, "{disp}");
    let direct_id = disp["jobId"].as_str().unwrap().to_owned();
    let done = session_a.poll_until_done(&direct_id);
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["receiptState"], "fresh");
    assert_eq!(done["verified"], false);
    assert_eq!(done["truncated"], false);

    let before_direct_review = ledger_snapshot(daemon.port());
    for expected in 1..=3u64 {
        let (e, replay) = session_a.call_tool("axon_job_status", json!({"jobId": direct_id}));
        assert!(!e, "{replay}");
        assert_eq!(replay["status"], "completed");
        assert_eq!(replay["receiptState"], "claimed");
        assert_eq!(replay["reviewCount"], expected);
        assert_eq!(replay["verified"], false);
        assert!(replay.get("output").is_none());
    }
    let after_direct_review = ledger_snapshot(daemon.port());
    assert_eq!(
        before_direct_review, after_direct_review,
        "repeat reviews must not change SQLite ledger: before={before_direct_review}, after={after_direct_review}"
    );

    // 2. Session B connected to the SAME daemon cannot read session A's real jobId.
    let (cross_err, cross_val) =
        session_b.call_tool("axon_job_status", json!({"jobId": direct_id}));
    assert!(cross_err, "cross-session read must fail: {cross_val}");
    assert_eq!(ledger_snapshot(daemon.port()), after_direct_review);

    // 3. Whole-phase 2-task DAG -> internal jobIds reviewable 3 times with 0 ledger delta.
    let (e, phase) = session_a.call_tool(
        "axon_phase",
        json!({
            "maxCostTier": "free_pool",
            "maxRetries": 0,
            "tasks": [
                {"taskId": "up", "role": "readonly", "prompt": "parity-up", "files": ["upstream.rs"]},
                {"taskId": "down", "role": "readonly", "prompt": "parity-down", "dependsOn": ["up"], "files": ["downstream.rs"]}
            ]
        }),
    );
    assert!(!e, "{phase}");
    assert_eq!(phase["status"], "completed", "{phase}");
    let before_phase_review = ledger_snapshot(daemon.port());
    for idx in 0..2 {
        let jid = phase["tasks"][idx]["receipt"]["jobId"].as_str().unwrap();
        for expected in 1..=3u64 {
            let (re, replay) = session_a.call_tool("axon_job_status", json!({"jobId": jid}));
            assert!(!re, "{replay}");
            assert_eq!(replay["status"], "completed");
            assert_eq!(replay["receiptState"], "claimed");
            assert_eq!(replay["reviewCount"], expected);
            assert!(replay.get("output").is_none());
        }
    }
    let after_phase_review = ledger_snapshot(daemon.port());
    assert_eq!(before_phase_review, after_phase_review);

    // 4. Upstream misuse & blank Evidence return needs_evidence over real daemon bridge.
    for prompt in ["PARITY_MISUSE", "PARITY_BLANK"] {
        let (de, d) = session_a.call_tool(
            "axon_dispatch",
            json!({"prompt": prompt, "role": "readonly", "files": ["downstream.rs"]}),
        );
        assert!(!de, "{d}");
        let jid = d["jobId"].as_str().unwrap().to_owned();
        let done_ev = session_a.poll_until_done(&jid);
        assert_eq!(done_ev["status"], "needs_evidence", "{prompt}: {done_ev}");
        assert_eq!(done_ev["verified"], false);
        let before_ev_review = ledger_snapshot(daemon.port());
        for expected in 1..=3u64 {
            let (re, replay) = session_a.call_tool("axon_job_status", json!({"jobId": jid}));
            assert!(!re, "{replay}");
            assert_eq!(replay["status"], "needs_evidence");
            assert_eq!(replay["receiptState"], "claimed");
            assert_eq!(replay["reviewCount"], expected);
            assert_eq!(replay["verified"], false);
        }
        assert_eq!(ledger_snapshot(daemon.port()), before_ev_review);
    }

    let final_ledger = ledger_snapshot(daemon.port());
    assert_eq!(final_ledger["totalDispatches"], 5);
    assert_eq!(final_ledger["completed"], 5);
    assert_eq!(final_ledger["failed"], 0);
    assert_eq!(final_ledger["running"], 0);
    println!("R4 real daemon SQLite ledger: {final_ledger}");

    drop(session_a);
    drop(session_b);
    daemon.stop();
}
