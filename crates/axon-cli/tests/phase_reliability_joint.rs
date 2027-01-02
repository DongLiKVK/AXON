//! Joint end-to-end acceptance tests for Axon phase budget control and planner fault recovery.
//!
//! Spawns real `axon mcp --native-writer` subprocesses against controlled `127.0.0.1:0` loopback
//! HTTP servers. Never contacts external endpoints or modifies the host repository.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
enum StubReply {
    JsonOk(Value),
    RawHttp {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
    },
    RawWire(String),
    DropAfterRead,
}

struct StubServer {
    port: u16,
    requests: Arc<Mutex<Vec<Value>>>,
    req_count: Arc<AtomicUsize>,
    done: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StubServer {
    fn start(replies: Vec<StubReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
        listener.set_nonblocking(true).expect("set nonblocking");
        let port = listener.local_addr().expect("local addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let req_count = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let reqs_bg = Arc::clone(&requests);
        let count_bg = Arc::clone(&req_count);
        let done_bg = Arc::clone(&done);
        let queue = Arc::new(Mutex::new(std::collections::VecDeque::from(replies)));
        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !done_bg.load(Ordering::Relaxed) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Some(body) = read_http_body(&mut stream) {
                            reqs_bg.lock().unwrap().push(body);
                            count_bg.fetch_add(1, Ordering::Relaxed);
                        }
                        let reply = queue.lock().unwrap().pop_front();
                        match reply {
                            Some(StubReply::JsonOk(val)) => {
                                let text = val.to_string();
                                let _ = write!(
                                    stream,
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    text.len(),
                                    text
                                );
                                let _ = stream.flush();
                            }
                            Some(StubReply::RawHttp {
                                status,
                                headers,
                                body,
                            }) => {
                                let mut resp = format!("HTTP/1.1 {status} Stub\r\n");
                                for (k, v) in headers {
                                    resp.push_str(&format!("{k}: {v}\r\n"));
                                }
                                resp.push_str(&format!(
                                    "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                    body.len()
                                ));
                                let _ = stream.write_all(resp.as_bytes());
                                let _ = stream.flush();
                            }
                            Some(StubReply::RawWire(raw)) => {
                                let _ = stream.write_all(raw.as_bytes());
                                let _ = stream.flush();
                                let _ = stream.shutdown(std::net::Shutdown::Write);
                            }
                            Some(StubReply::DropAfterRead) | None => {
                                drop(stream);
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            port,
            requests,
            req_count,
            done,
            handle: Some(handle),
        }
    }

    fn count(&self) -> usize {
        self.req_count.load(Ordering::SeqCst)
    }

    fn recorded(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for StubServer {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_body(stream: &mut TcpStream) -> Option<Value> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut content_len = 0usize;
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    loop {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_len = v.trim().parse().unwrap_or(0);
        }
    }
    let mut buf = vec![0u8; content_len];
    reader.read_exact(&mut buf).ok()?;
    serde_json::from_slice(&buf).ok()
}

struct McpProc {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
    next_id: usize,
}

impl McpProc {
    fn start(ws: &Path, port: u16, model: &str) -> Self {
        Self::start_inner(ws, port, model, false)
    }

    fn start_with_writer(ws: &Path, port: u16, model: &str) -> Self {
        Self::start_inner(ws, port, model, true)
    }

    fn start_inner(ws: &Path, port: u16, model: &str, native_writer: bool) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
        cmd.args([
            "mcp",
            "--workspace",
            &ws.display().to_string(),
            "--free-model",
            &format!("{port}/{model}"),
        ]);
        if native_writer {
            cmd.arg("--native-writer");
        }
        let mut child = cmd
            .env_remove("AXON_MCP_TOKEN")
            .env_remove("AXON_WORKER")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn axon mcp");
        let mut stdin = child.stdin.take().expect("stdin");
        let stdout = child.stdout.take().expect("stdout");
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let mut r = BufReader::new(stdout);
            let mut buf = String::new();
            while r.read_line(&mut buf).unwrap_or(0) > 0
                && tx.send(std::mem::take(&mut buf)).is_ok()
            {}
        });
        let init = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "joint", "version": "1" } }
        });
        writeln!(stdin, "{init}").expect("write init");
        stdin.flush().expect("flush init");
        let _ = rx.recv_timeout(TIMEOUT).expect("init reply");
        Self {
            child,
            stdin: Some(stdin),
            rx,
            next_id: 2,
        }
    }

    fn call_phase(&mut self, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": { "name": "axon_phase", "arguments": args }
        });
        let stdin = self.stdin.as_mut().expect("stdin open");
        writeln!(stdin, "{req}").expect("write call");
        stdin.flush().expect("flush call");
        let line = self.rx.recv_timeout(TIMEOUT).expect("call reply");
        let rpc: Value = serde_json::from_str(&line).expect("parse rpc");
        assert_eq!(
            rpc["result"]["isError"], false,
            "unexpected tool error: {rpc}"
        );
        let text = rpc["result"]["content"][0]["text"]
            .as_str()
            .expect("text content");
        serde_json::from_str(text).expect("parse phase report json")
    }
}

impl Drop for McpProc {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn chat_ok(model: &str, content: &str, prompt: u64, completion: u64) -> StubReply {
    StubReply::JsonOk(json!({
        "model": model,
        "choices": [{
            "finish_reason": "stop",
            "message": { "role": "assistant", "content": content }
        }],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion
        }
    }))
}

fn init_ws() -> tempfile::TempDir {
    let ws = tempfile::tempdir().expect("tempdir");
    fs::write(
        ws.path().join("sample.rs"),
        "pub fn answer() -> i32 { 42 }\n",
    )
    .unwrap();
    ws
}

#[test]
fn scenario1_budget_cap_overrun_wire_max_tokens_and_hard_cap_block() {
    let ws = init_ws();
    let model = "local-test";

    // Sub-case A: tight cap where planner consumes 1100 of 1105 -> 0 execution requests.
    let plan_json = json!({
        "tasks": [
            { "taskId": "t1", "prompt": "analyze sample.rs carefully", "files": [] },
            { "taskId": "t2", "prompt": "follow up task", "dependsOn": ["t1"], "files": [] }
        ],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let srv_insufficient = StubServer::start(vec![chat_ok(model, &plan_json, 700, 400)]);
    let mut proc_ins = McpProc::start(ws.path(), srv_insufficient.port, model);
    let rep_ins = proc_ins.call_phase(json!({
        "mode": "plan",
        "goal": "check sample",
        "acceptanceCriteria": ["return findings"],
        "maxTotalTokens": 1105,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_insufficient.count(), 1, "must stop before task 1");
    assert_eq!(rep_ins["status"], "stopped");
    assert_eq!(rep_ins["totalTokensUsed"], 1100);
    assert_eq!(rep_ins["budget"]["remainingAvailable"], 5);
    assert_eq!(rep_ins["tasks"][0]["status"], "stopped");
    assert_eq!(rep_ins["tasks"][0]["attempts"], 0);
    assert_eq!(rep_ins["verified"], false);
    drop(proc_ins);

    // Sub-case B: canonical 10,000 cap -> planner 1,100 -> task 1 gets wire max_tokens < 8,900
    // and returns actual 9,200 -> totalTokensUsed=10,300, overrunTokens=300, task 2 NOT called.
    let srv_canon = StubServer::start(vec![
        chat_ok(model, &plan_json, 700, 400),
        chat_ok(model, "task 1 done", 2000, 7200),
    ]);
    let mut proc_canon = McpProc::start(ws.path(), srv_canon.port, model);
    let rep_canon = proc_canon.call_phase(json!({
        "mode": "plan",
        "goal": "canonical budget check",
        "acceptanceCriteria": ["report exact overrun"],
        "maxTotalTokens": 10000,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(
        srv_canon.count(),
        2,
        "task 2 must not be sent after overrun"
    );
    let recorded = srv_canon.recorded();
    assert!(
        recorded[0]["max_tokens"]
            .as_u64()
            .is_some_and(|n| n > 0 && n < 10000),
        "planner must receive max_tokens: {:?}",
        recorded[0]
    );
    let task1_max = recorded[1]["max_tokens"]
        .as_u64()
        .expect("task 1 max_tokens");
    assert!(
        task1_max > 0 && task1_max < 8900,
        "expected task 1 max_tokens < 8900, got {task1_max}"
    );
    assert_eq!(rep_canon["status"], "stopped");
    assert_eq!(rep_canon["totalTokensUsed"], 10300);
    assert_eq!(rep_canon["budget"]["overrunTokens"], 300);
    assert_eq!(rep_canon["budget"]["remainingAvailable"], 0);
    assert_eq!(
        rep_canon["terminationReason"],
        "budget_token_limit_exceeded"
    );
    assert_eq!(rep_canon["tasks"][1]["status"], "stopped");
    assert_eq!(rep_canon["tasks"][1]["attempts"], 0);
    drop(proc_canon);

    // Sub-case C: requireHardTokenCap=true blocks before ANY HTTP request.
    let srv_hard = StubServer::start(vec![]);
    let mut proc_hard = McpProc::start(ws.path(), srv_hard.port, model);
    let rep_hard = proc_hard.call_phase(json!({
        "mode": "plan",
        "goal": "must hard cap",
        "acceptanceCriteria": ["block unsupported"],
        "maxTotalTokens": 5000,
        "requireHardTokenCap": true,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_hard.count(), 0);
    assert_eq!(rep_hard["status"], "stopped");
    assert_eq!(rep_hard["plannerFault"]["reasonCode"], "budget_blocked");
}

#[test]
fn scenario2_unknown_acceptance_and_secret_redaction_never_retry() {
    let ws = init_ws();
    let model = "local-test";

    // A: post-send TCP drop with maxRetries=2 -> exactly 1 request, usage unknown.
    let srv_drop = StubServer::start(vec![StubReply::DropAfterRead]);
    let mut proc_drop = McpProc::start(ws.path(), srv_drop.port, model);
    let rep_drop = proc_drop.call_phase(json!({
        "mode": "plan",
        "goal": "drop test",
        "acceptanceCriteria": ["detect drop"],
        "maxRetries": 2,
        "plannerModel": model
    }));
    assert_eq!(
        srv_drop.count(),
        1,
        "unknown acceptance must never auto-retry"
    );
    assert_eq!(rep_drop["terminationReason"], "disconnected_after_send");
    assert_eq!(rep_drop["usageComplete"], false);
    assert_eq!(rep_drop["plannerFault"]["acceptanceState"], "unknown");
    assert_eq!(rep_drop["plannerFault"]["usageState"], "unknown");
    assert_eq!(rep_drop["retryStopReason"], "acceptance_unknown_no_retry");
    assert_eq!(
        rep_drop["reconciliation"]["jobId"], rep_drop["plannerJobId"],
        "reconciliation jobId must match real session jobId (never fabricated)"
    );
    drop(proc_drop);

    // B: HTTP 500 containing simulated secrets -> redacted, 1 request, no retry.
    let fake_sk = ["sk", "-", "1234567890abcdef1234567890"].concat();
    let leaky = format!("AXON_TEST_SECRET_999 {fake_sk} Bearer secret_tok_abc X-Api-Key: hidden");
    let srv_500 = StubServer::start(vec![StubReply::RawHttp {
        status: 500,
        headers: vec![],
        body: format!("{{\"error\":\"{leaky}\"}}"),
    }]);
    let mut proc_500 = McpProc::start(ws.path(), srv_500.port, model);
    let rep_500 = proc_500.call_phase(json!({
        "mode": "plan",
        "goal": "redact test",
        "acceptanceCriteria": ["no secret leak"],
        "maxRetries": 2,
        "plannerModel": model
    }));
    let serialized = rep_500.to_string();
    assert_eq!(srv_500.count(), 1);
    assert_eq!(rep_500["terminationReason"], "service_unavailable");
    assert_eq!(rep_500["plannerFault"]["httpStatus"], 500);
    assert_eq!(rep_500["retryStopReason"], "acceptance_unknown_no_retry");
    for forbidden in [
        "AXON_TEST_SECRET_999",
        fake_sk.as_str(),
        "secret_tok_abc",
        "X-Api-Key",
        &format!("127.0.0.1:{}", srv_500.port),
    ] {
        assert!(
            !serialized.contains(forbidden),
            "leaked `{forbidden}` in {serialized}"
        );
    }
}

#[test]
fn scenario3_retry_respects_max_retries_zero_and_succeeds_after_429() {
    let ws = init_ws();
    let model = "local-test";

    // A: 429 with maxRetries=0 -> 1 request, preserves both original and stop reasons.
    let srv_zero = StubServer::start(vec![StubReply::RawHttp {
        status: 429,
        headers: vec![("Retry-After".into(), "0".into())],
        body: "{\"error\":\"rate limited\"}".into(),
    }]);
    let mut proc_zero = McpProc::start(ws.path(), srv_zero.port, model);
    let rep_zero = proc_zero.call_phase(json!({
        "mode": "plan",
        "goal": "zero retry test",
        "acceptanceCriteria": ["stop on 429"],
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_zero.count(), 1);
    assert_eq!(rep_zero["plannerFault"]["reasonCode"], "rate_limited");
    assert_eq!(rep_zero["plannerFault"]["usageState"], "zero_confirmed");
    assert_eq!(rep_zero["originalFailureReason"], "rate_limited");
    assert_eq!(rep_zero["retryStopReason"], "max_retries_zero");
    assert_eq!(rep_zero["usageComplete"], true);
    assert_eq!(rep_zero["totalTokensUsed"], 0);
    drop(proc_zero);

    // B: 429 -> 200 with maxRetries=1 -> 2 requests, succeeds!
    let plan_json = json!({
        "tasks": [{ "taskId": "only", "prompt": "finish", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let srv_recover = StubServer::start(vec![
        StubReply::RawHttp {
            status: 429,
            headers: vec![("Retry-After".into(), "0".into())],
            body: "{\"error\":\"slow down\"}".into(),
        },
        chat_ok(model, &plan_json, 200, 100),
        chat_ok(model, "recovered output", 50, 50),
    ]);
    let mut proc_recover = McpProc::start(ws.path(), srv_recover.port, model);
    let rep_recover = proc_recover.call_phase(json!({
        "mode": "plan",
        "goal": "recover after 429",
        "acceptanceCriteria": ["succeed on retry"],
        "maxRetries": 1,
        "plannerModel": model
    }));
    assert_eq!(srv_recover.count(), 3, "2 planner calls + 1 task call");
    assert_eq!(rep_recover["status"], "completed");
    assert_eq!(rep_recover["verified"], false);
    assert_eq!(rep_recover["totalTokensUsed"], 400);
    drop(proc_recover);

    // C: retry allowed (maxRetries=1) but budget insufficient -> 0 requests, both reasons kept.
    let srv_budget = StubServer::start(vec![]);
    let mut proc_budget = McpProc::start(ws.path(), srv_budget.port, model);
    let rep_budget = proc_budget.call_phase(json!({
        "mode": "plan",
        "goal": "budget exhausted before retry",
        "acceptanceCriteria": ["stop with both reasons"],
        "maxTotalTokens": 10,
        "maxRetries": 1,
        "plannerModel": model
    }));
    assert_eq!(srv_budget.count(), 0);
    assert_eq!(rep_budget["status"], "stopped");
    assert_eq!(
        rep_budget["originalFailureReason"],
        "budget_insufficient_for_next_call"
    );
    assert_eq!(rep_budget["retryStopReason"], "budget_exceeded");
}

fn git_cmd(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

#[test]
fn scenario4_restart_replay_binding_mismatch_and_corrupt_receipt() {
    let ws = init_ws();
    git_cmd(ws.path(), &["init"]);
    git_cmd(ws.path(), &["config", "user.email", "test@axon.local"]);
    git_cmd(ws.path(), &["config", "user.name", "Axon Test"]);
    git_cmd(ws.path(), &["add", "."]);
    git_cmd(ws.path(), &["commit", "-m", "initial"]);

    let model = "local-test";
    let phase_id = "joint-replay-001";
    let plan_json = json!({
        "tasks": [{ "taskId": "only", "prompt": "summarize", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let srv = StubServer::start(vec![
        chat_ok(model, &plan_json, 100, 50),
        chat_ok(model, "summary ready", 40, 20),
    ]);
    let req = json!({
        "mode": "plan",
        "phaseId": phase_id,
        "goal": "durable phase",
        "acceptanceCriteria": ["produce receipt"],
        "maxTotalTokens": 2000,
        "maxRetries": 0,
        "plannerModel": model
    });

    // Run 1: executes and persists receipt under .git/axon-phase-journals (no working tree dirt).
    let mut p1 = McpProc::start(ws.path(), srv.port, model);
    let r1 = p1.call_phase(req.clone());
    assert_eq!(r1["status"], "completed");
    assert_eq!(r1["verified"], false);
    assert_eq!(r1["replayed"], false);
    assert_eq!(srv.count(), 2);
    assert_eq!(git_cmd(ws.path(), &["status", "--short"]), "");
    let sha = r1["receiptSha256"]
        .as_str()
        .expect("receiptSha256")
        .to_owned();
    drop(p1);

    // Run 2 (fresh process): replays receipt with 0 new HTTP requests.
    let mut p2 = McpProc::start(ws.path(), srv.port, model);
    let r2 = p2.call_phase(req.clone());
    assert_eq!(r2["status"], "completed");
    assert_eq!(r2["verified"], false);
    assert_eq!(r2["replayed"], true);
    assert_eq!(r2["newTokensUsed"], 0);
    assert_eq!(r2["receiptSha256"], sha);
    assert_eq!(srv.count(), 2, "replay must issue zero new HTTP requests");
    drop(p2);

    // Run 3 (goal binding mismatch): blocked with 0 new HTTP requests.
    let mut mismatch_req = req.clone();
    mismatch_req["goal"] = json!("different goal");
    let mut p3 = McpProc::start(ws.path(), srv.port, model);
    let r3 = p3.call_phase(mismatch_req);
    assert_eq!(r3["status"], "stopped");
    assert_eq!(r3["terminationReason"], "recovery_blocked");
    assert_eq!(srv.count(), 2);
    drop(p3);

    // Run 4 (baseHead mismatch after new commit): blocked with 0 new HTTP requests.
    fs::write(ws.path().join("extra.txt"), "new baseline\n").unwrap();
    git_cmd(ws.path(), &["add", "extra.txt"]);
    git_cmd(ws.path(), &["commit", "-m", "advance head"]);
    let mut p4 = McpProc::start(ws.path(), srv.port, model);
    let r4 = p4.call_phase(req.clone());
    assert_eq!(r4["status"], "stopped");
    assert_eq!(r4["terminationReason"], "recovery_blocked");
    assert_eq!(srv.count(), 2);
    drop(p4);

    // Run 5 (corrupt/truncated receipt): blocked with 0 new HTTP requests.
    let receipt_path = ws
        .path()
        .join(".git")
        .join("axon-phase-journals")
        .join(format!("{phase_id}.receipt.json"));
    assert!(
        receipt_path.exists(),
        "journal receipt should exist in .git"
    );
    fs::write(&receipt_path, "{truncated").unwrap();
    let mut p5 = McpProc::start(ws.path(), srv.port, model);
    let r5 = p5.call_phase(req);
    assert_eq!(r5["status"], "stopped");
    assert_eq!(r5["terminationReason"], "recovery_blocked");
    assert_eq!(srv.count(), 2);
}

#[test]
fn scenario5_legacy_client_compatibility_and_verified_stays_false() {
    let ws = init_ws();
    let model = "local-test";
    let srv = StubServer::start(vec![chat_ok(model, "legacy task ok", 10, 5)]);
    let mut proc = McpProc::start(ws.path(), srv.port, model);
    let rep = proc.call_phase(json!({
        "tasks": [{ "taskId": "legacy", "prompt": "run legacy" }],
        "maxRetries": 0
    }));
    assert_eq!(rep["status"], "completed");
    assert_eq!(rep["verified"], false);
    assert_eq!(rep["costTier"], "free_pool");
    assert_eq!(rep["planningMode"], "provided");
    assert_eq!(rep["totalTokensUsed"], 15);
    assert_eq!(rep["usageComplete"], true);
    assert!(rep["plan"].is_array());
    assert!(rep["tasks"].is_array());
    assert_eq!(srv.count(), 1);
}

fn estimate_ascii_or_utf8_tokens(prompt: &str) -> u64 {
    let mut ascii_bytes = 0u64;
    let mut non_ascii_bytes = 0u64;
    for ch in prompt.chars() {
        if ch.is_ascii() {
            ascii_bytes += 1;
        } else {
            non_ascii_bytes += ch.len_utf8() as u64;
        }
    }
    ascii_bytes
        .div_ceil(4)
        .saturating_add(non_ascii_bytes.div_ceil(2))
        .max(1)
}

#[test]
fn r2_p0_1_budget_preflight_counts_full_outbound_excerpts_and_planner_prefix() {
    let ws = tempfile::tempdir().expect("tempdir");
    // ~1.4 KiB ASCII file so full outbound message content exceeds 320 estimated tokens.
    let big_content = (0..45)
        .map(|i| format!("pub fn sample_line_{i:02}() -> i32 {{ {i} }}\n"))
        .collect::<String>();
    fs::write(ws.path().join("sample.rs"), &big_content).unwrap();
    let model = "local-test";

    // A: without files -> 1 request, wire max_tokens <= 320 - estimate(wire_content).
    let srv_no_file = StubServer::start(vec![chat_ok(model, "ok without file", 34, 10)]);
    let mut p_no = McpProc::start(ws.path(), srv_no_file.port, model);
    let r_no = p_no.call_phase(json!({
        "maxTotalTokens": 320,
        "maxRetries": 0,
        "tasks": [{ "taskId": "plain", "prompt": "Read input." }]
    }));
    assert_eq!(srv_no_file.count(), 1);
    assert_eq!(r_no["status"], "completed");
    assert_eq!(r_no["verified"], false);
    let no_file_req = &srv_no_file.recorded()[0];
    let no_file_content = no_file_req["messages"][0]["content"].as_str().unwrap();
    let no_file_est = estimate_ascii_or_utf8_tokens(no_file_content);
    let no_file_max = no_file_req["max_tokens"].as_u64().expect("max_tokens");
    assert!(
        no_file_max <= 320u64.saturating_sub(no_file_est),
        "wire max_tokens={no_file_max} exceeded 320 - est({no_file_est}) for len={}",
        no_file_content.len()
    );
    drop(p_no);

    // B: with sample.rs -> full outbound excerpt exceeds cap 320 -> 0 requests!
    let srv_with_file = StubServer::start(vec![]);
    let mut p_with = McpProc::start(ws.path(), srv_with_file.port, model);
    let r_with = p_with.call_phase(json!({
        "maxTotalTokens": 320,
        "maxRetries": 1,
        "tasks": [{ "taskId": "excerpt", "prompt": "Read input.", "files": ["sample.rs"] }]
    }));
    assert_eq!(
        srv_with_file.count(),
        0,
        "excerpts exceeding cap must send zero HTTP requests (including retries)"
    );
    assert_eq!(r_with["status"], "stopped");
    assert_eq!(
        r_with["terminationReason"],
        "budget_insufficient_for_next_call"
    );
    assert_eq!(r_with["tasks"][0]["attempts"], 0);
    drop(p_with);

    // C: planner with cap 10,000 -> wire max_tokens <= 10,000 - estimate(wire_planner_content).
    let plan_json = json!({
        "tasks": [{ "taskId": "t1", "prompt": "done", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let srv_plan = StubServer::start(vec![
        chat_ok(model, &plan_json, 480, 50),
        chat_ok(model, "ok", 40, 10),
    ]);
    let mut p_plan = McpProc::start(ws.path(), srv_plan.port, model);
    let r_plan = p_plan.call_phase(json!({
        "mode": "plan",
        "goal": "verify planner wire estimate",
        "acceptanceCriteria": ["match full wire prefix"],
        "maxTotalTokens": 10000,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_plan.count(), 2);
    assert_eq!(r_plan["status"], "completed");
    let plan_req = &srv_plan.recorded()[0];
    let plan_content = plan_req["messages"][0]["content"].as_str().unwrap();
    let plan_est = estimate_ascii_or_utf8_tokens(plan_content);
    let plan_max = plan_req["max_tokens"].as_u64().expect("planner max_tokens");
    assert!(
        plan_max <= 10000u64.saturating_sub(plan_est),
        "planner max_tokens={plan_max} exceeded 10000 - est({plan_est}) for len={}",
        plan_content.len()
    );
}

#[test]
fn r2_p0_2_conflicting_and_incomplete_usage_blocks_next_call_across_processes() {
    let ws = init_ws();
    let model = "local-test";
    let plan_json = json!({
        "tasks": [{ "taskId": "after", "prompt": "follow up", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();

    let blocked_cases = [
        ("prompt_only_87", json!({ "prompt_tokens": 87 }), 87u64),
        (
            "total_0_prompt_87",
            json!({ "total_tokens": 0, "prompt_tokens": 87 }),
            87u64,
        ),
        (
            "total_0_cached_87_no_prompt",
            json!({ "total_tokens": 0, "prompt_tokens_details": { "cached_tokens": 87 } }),
            87u64,
        ),
        (
            "total_25_cached_87_no_prompt",
            json!({ "total_tokens": 25, "prompt_tokens_details": { "cached_tokens": 87 } }),
            87u64,
        ),
        (
            "total_0_explicit_false",
            json!({ "total_tokens": 0, "usageKnown": false, "usageComplete": false }),
            0u64,
        ),
        (
            "total_87_explicit_false",
            json!({ "total_tokens": 87, "usageKnown": false, "usageComplete": false }),
            87u64,
        ),
        ("missing_usage", Value::Null, 0u64),
    ];

    for (label, usage_val, expected_floor) in blocked_cases {
        let mut reply_body = json!({
            "model": model,
            "choices": [{
                "finish_reason": "stop",
                "message": { "role": "assistant", "content": &plan_json }
            }]
        });
        if !usage_val.is_null() {
            reply_body["usage"] = usage_val;
        }
        let srv = StubServer::start(vec![
            StubReply::JsonOk(reply_body),
            chat_ok(model, "should never run", 10, 10),
        ]);
        let mut proc = McpProc::start(ws.path(), srv.port, model);
        let rep = proc.call_phase(json!({
            "mode": "plan",
            "goal": format!("case {label}"),
            "acceptanceCriteria": ["halt on invalid usage"],
            "maxTotalTokens": 5000,
            "maxRetries": 0,
            "plannerModel": model
        }));
        assert_eq!(srv.count(), 1, "{label}: task must not run -> {rep}");
        assert_eq!(rep["status"], "stopped", "{label}: {rep}");
        assert_eq!(
            rep["terminationReason"], "budget_usage_unknown",
            "{label}: {rep}"
        );
        assert_eq!(rep["usageComplete"], false, "{label}: {rep}");
        assert_eq!(rep["totalTokensUsed"], expected_floor, "{label}: {rep}");
        assert_eq!(rep["tasks"][0]["attempts"], 0, "{label}: {rep}");
    }

    // Positive control 1: confirmed zero (prompt=0, completion=0, total=0) allows next call.
    let srv_zero = StubServer::start(vec![
        chat_ok(model, &plan_json, 0, 0),
        chat_ok(model, "after zero ok", 12, 8),
    ]);
    let mut p_zero = McpProc::start(ws.path(), srv_zero.port, model);
    let r_zero = p_zero.call_phase(json!({
        "mode": "plan",
        "goal": "confirmed zero control",
        "acceptanceCriteria": ["continue after zero"],
        "maxTotalTokens": 5000,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_zero.count(), 2);
    assert_eq!(r_zero["status"], "completed");
    assert_eq!(r_zero["usageComplete"], true);
    assert_eq!(r_zero["totalTokensUsed"], 20);
    drop(p_zero);

    // Positive control 2: valid cached (prompt=90, cached=87, completion=15, total=105) no double-count.
    let srv_cached = StubServer::start(vec![
        StubReply::JsonOk(json!({
            "model": model,
            "choices": [{
                "finish_reason": "stop",
                "message": { "role": "assistant", "content": &plan_json }
            }],
            "usage": {
                "prompt_tokens": 90,
                "completion_tokens": 15,
                "total_tokens": 105,
                "prompt_tokens_details": { "cached_tokens": 87 }
            }
        })),
        chat_ok(model, "after cached ok", 12, 8),
    ]);
    let mut p_cached = McpProc::start(ws.path(), srv_cached.port, model);
    let r_cached = p_cached.call_phase(json!({
        "mode": "plan",
        "goal": "valid cached control",
        "acceptanceCriteria": ["do not double count cached"],
        "maxTotalTokens": 5000,
        "maxRetries": 0,
        "plannerModel": model
    }));
    assert_eq!(srv_cached.count(), 2);
    assert_eq!(r_cached["status"], "completed");
    assert_eq!(r_cached["usageComplete"], true);
    assert_eq!(r_cached["totalTokensUsed"], 125);
}

#[test]
fn r2_p1_1_plan_mode_file_drift_blocks_replay_and_writer_restart_is_idempotent() {
    // Sub-test A: Plan mode with tasks[].files & query binds file contents and detects drift/deletion.
    let ws = init_ws();
    git_cmd(ws.path(), &["init"]);
    git_cmd(ws.path(), &["config", "user.email", "test@axon.local"]);
    git_cmd(ws.path(), &["config", "user.name", "Axon Test"]);
    git_cmd(ws.path(), &["add", "."]);
    git_cmd(ws.path(), &["commit", "-m", "initial"]);

    let model = "local-test";
    let srv = StubServer::start(vec![chat_ok(
        model,
        "analysis ok\nEvidence: sample.rs:1: pub fn answer() -> i32 { 42 }",
        80,
        20,
    )]);
    let plan_req = json!({
        "phaseId": "plan-bind-001",
        "maxTotalTokens": 2000,
        "maxRetries": 0,
        "tasks": [{
            "taskId": "inspect",
            "prompt": "inspect answer",
            "files": ["sample.rs"],
            "query": "answer"
        }]
    });

    let mut p1 = McpProc::start(ws.path(), srv.port, model);
    let r1 = p1.call_phase(plan_req.clone());
    assert_eq!(r1["status"], "completed", "{r1}");
    assert_eq!(r1["verified"], false);
    assert_eq!(r1["replayed"], false);
    assert_eq!(srv.count(), 1);
    drop(p1);

    // Unchanged file & HEAD -> replays with 0 new requests.
    let mut p2 = McpProc::start(ws.path(), srv.port, model);
    let r2 = p2.call_phase(plan_req.clone());
    assert_eq!(r2["status"], "completed");
    assert_eq!(r2["replayed"], true);
    assert_eq!(r2["newTokensUsed"], 0);
    assert_eq!(srv.count(), 1);
    drop(p2);

    // Modify sample.rs WITHOUT moving HEAD -> recovery_blocked, 0 new requests.
    fs::write(
        ws.path().join("sample.rs"),
        "pub fn answer() -> i32 { 99 }\n",
    )
    .unwrap();
    let mut p3 = McpProc::start(ws.path(), srv.port, model);
    let r3 = p3.call_phase(plan_req.clone());
    assert_eq!(r3["status"], "stopped", "{r3}");
    assert_eq!(r3["terminationReason"], "recovery_blocked", "{r3}");
    assert_eq!(srv.count(), 1);
    drop(p3);

    // Delete sample.rs -> recovery_blocked, 0 new requests.
    fs::remove_file(ws.path().join("sample.rs")).unwrap();
    let mut p4 = McpProc::start(ws.path(), srv.port, model);
    let r4 = p4.call_phase(plan_req);
    assert_eq!(r4["status"], "stopped", "{r4}");
    assert_eq!(r4["terminationReason"], "recovery_blocked", "{r4}");
    assert_eq!(srv.count(), 1);
    drop(p4);

    // Sub-test B: controlled native writer completes once; restart replays same worktree with 0 new requests.
    let ws_w = init_ws();
    git_cmd(ws_w.path(), &["init"]);
    git_cmd(ws_w.path(), &["config", "user.email", "test@axon.local"]);
    git_cmd(ws_w.path(), &["config", "user.name", "Axon Test"]);
    git_cmd(ws_w.path(), &["add", "."]);
    git_cmd(ws_w.path(), &["commit", "-m", "initial"]);

    let writer_json = json!({
        "files": [{ "path": "sample.rs", "content": "pub fn answer() -> i32 { 7 }\n" }]
    })
    .to_string();
    let srv_w = StubServer::start(vec![chat_ok(model, &writer_json, 120, 40)]);
    let writer_req = json!({
        "phaseId": "writer-replay-001",
        "maxTotalTokens": 2000,
        "maxRetries": 0,
        "tasks": [{
            "taskId": "edit",
            "role": "writer",
            "prompt": "change answer to 7",
            "ownedFiles": ["sample.rs"]
        }]
    });
    let mut pw1 = McpProc::start_with_writer(ws_w.path(), srv_w.port, model);
    let rw1 = pw1.call_phase(writer_req.clone());
    assert_eq!(rw1["status"], "completed", "{rw1}");
    assert_eq!(rw1["verified"], false);
    assert_eq!(rw1["replayed"], false);
    assert_eq!(srv_w.count(), 1);
    assert_eq!(git_cmd(ws_w.path(), &["status", "--short"]), "");
    let wt1 = rw1["tasks"][0]["receipt"]["worktreePath"]
        .as_str()
        .expect("worktreePath")
        .to_owned();
    let sha1 = rw1["receiptSha256"]
        .as_str()
        .expect("receiptSha256")
        .to_owned();
    assert!(Path::new(&wt1).is_dir());
    drop(pw1);

    let mut pw2 = McpProc::start_with_writer(ws_w.path(), srv_w.port, model);
    let rw2 = pw2.call_phase(writer_req);
    assert_eq!(rw2["status"], "completed", "{rw2}");
    assert_eq!(rw2["verified"], false);
    assert_eq!(rw2["replayed"], true);
    assert_eq!(rw2["newTokensUsed"], 0);
    assert_eq!(rw2["receiptSha256"], sha1);
    assert_eq!(rw2["tasks"][0]["receipt"]["worktreePath"], wt1);
    assert_eq!(srv_w.count(), 1, "writer restart must not re-dispatch");
}

#[test]
fn r3_p0_a_rate_limit_429_usage_contradiction_blocks_retry_and_preserves_privacy() {
    let ws = init_ws();
    let model = "local-test";
    let secret = ["sk", "-", "r3secret429leakguard987654321"].concat();
    let bearer_tok = ["Bearer", " ", "r3-top-secret-token-xyz"].concat();
    let plan_json = json!({
        "tasks": [{ "taskId": "exec1", "prompt": "follow up task", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();

    let make_429 = |usage: Value| StubReply::RawHttp {
        status: 429,
        headers: vec![
            ("Content-Type".into(), "application/json".into()),
            ("Retry-After".into(), "0".into()),
        ],
        body: json!({
            "error": {
                "message": format!("rate limit hit; leaked={secret}; auth={bearer_tok}"),
                "type": "rate_limit_error"
            },
            "usage": usage
        })
        .to_string(),
    };

    // Case 1: confirmed-zero usage on 429 keeps zero_confirmed at 0 retries and bounded retry at 1 retry.
    for max_retries in [0u8, 1u8] {
        let srv = StubServer::start(vec![
            make_429(json!({ "total_tokens": 0, "usageKnown": true })),
            chat_ok(model, &plan_json, 100, 20),
            chat_ok(model, "done", 15, 5),
        ]);
        let mut proc = McpProc::start(ws.path(), srv.port, model);
        let rep = proc.call_phase(json!({
            "mode": "plan",
            "goal": format!("429 zero retries={max_retries}"),
            "acceptanceCriteria": ["allow bounded retry only on confirmed zero"],
            "maxTotalTokens": 1000,
            "maxRetries": max_retries,
            "plannerModel": model
        }));
        let serialized = rep.to_string();
        assert!(!serialized.contains(&secret), "secret leaked: {serialized}");
        assert!(
            !serialized.contains(&bearer_tok),
            "bearer leaked: {serialized}"
        );
        if max_retries == 0 {
            assert_eq!(srv.count(), 1, "{rep}");
            assert_eq!(rep["status"], "stopped", "{rep}");
            assert_eq!(rep["plannerFault"]["usageState"], "zero_confirmed", "{rep}");
            assert_eq!(rep["usageComplete"], true, "{rep}");
            assert_eq!(rep["totalTokensUsed"], 0, "{rep}");
            assert_eq!(rep["budget"]["remainingAvailable"], 1000, "{rep}");
        } else {
            assert_eq!(srv.count(), 3, "{rep}");
            assert_eq!(rep["status"], "completed", "{rep}");
            assert_eq!(rep["usageComplete"], true, "{rep}");
            assert_eq!(rep["totalTokensUsed"], 140, "{rep}");
        }
    }

    // Cases 2 & 3: non-zero (900/100/1000) and explicit incomplete (87 + false/false) MUST block retry.
    let blocked_cases = [
        (
            "nonzero_1000",
            json!({ "prompt_tokens": 900, "completion_tokens": 100, "total_tokens": 1000 }),
            1000u64,
            0u64,
            "budget_token_limit_exceeded",
        ),
        (
            "incomplete_87",
            json!({ "total_tokens": 87, "usageKnown": false, "usageComplete": false }),
            87u64,
            913u64,
            "budget_usage_unknown",
        ),
    ];

    for (label, usage, expected_floor, expected_rem, expected_term) in blocked_cases {
        for max_retries in [0u8, 1u8] {
            let srv = StubServer::start(vec![
                make_429(usage.clone()),
                chat_ok(model, &plan_json, 100, 20),
                chat_ok(model, "should never execute", 15, 5),
            ]);
            let mut proc = McpProc::start(ws.path(), srv.port, model);
            let rep = proc.call_phase(json!({
                "mode": "plan",
                "goal": format!("429 {label} retries={max_retries}"),
                "acceptanceCriteria": ["block retry on contradictory 429 usage"],
                "maxTotalTokens": 1000,
                "maxRetries": max_retries,
                "plannerModel": model
            }));
            let serialized = rep.to_string();
            assert!(!serialized.contains(&secret), "{label}: secret leaked");
            assert!(!serialized.contains(&bearer_tok), "{label}: bearer leaked");
            assert_eq!(srv.count(), 1, "{label} retries={max_retries}: {rep}");
            assert_eq!(
                rep["status"], "stopped",
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["terminationReason"], expected_term,
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["usageComplete"], false,
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["totalTokensUsed"], expected_floor,
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["budget"]["remainingAvailable"], expected_rem,
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["originalFailureReason"], "rate_limited",
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["usageState"], "unknown",
                "{label} retries={max_retries}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["acceptanceState"], "unknown",
                "{label} retries={max_retries}: {rep}"
            );
            let expected_stop = if max_retries == 0 {
                "max_retries_zero"
            } else {
                "acceptance_unknown_no_retry"
            };
            assert_eq!(
                rep["retryStopReason"], expected_stop,
                "{label} retries={max_retries}: {rep}"
            );
        }
    }
}

#[test]
fn r3_p0_b_duplicate_and_conflicting_usage_aliases_order_independent() {
    let ws = init_ws();
    let model = "local-test";
    let plan_json = json!({
        "tasks": [{ "taskId": "after", "prompt": "second call", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();

    let cases: Vec<(&str, Value, bool, u64)> = vec![
        (
            "nested_cached_75_only",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "prompt_tokens_details": { "cached_tokens": 75 }
            }),
            true,
            120,
        ),
        (
            "identical_duplicates_valid",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "cached_tokens": 75,
                "prompt_tokens_details": { "cached_tokens": 75 },
                "usageComplete": true,
                "usage_complete": true
            }),
            true,
            120,
        ),
        (
            "top_cached_120_only",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "cached_tokens": 120
            }),
            false,
            140,
        ),
        (
            "nested_75_top_120",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "prompt_tokens_details": { "cached_tokens": 75 },
                "cached_tokens": 120
            }),
            false,
            140,
        ),
        (
            "nested_120_top_75",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "prompt_tokens_details": { "cached_tokens": 120 },
                "cached_tokens": 75
            }),
            false,
            140,
        ),
        (
            "complete_true_snake_false",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "usageComplete": true,
                "usage_complete": false
            }),
            false,
            100,
        ),
        (
            "complete_false_snake_true",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "usageComplete": false,
                "usage_complete": true
            }),
            false,
            100,
        ),
        (
            "negative_cached_count",
            json!({
                "prompt_tokens": 80,
                "completion_tokens": 20,
                "total_tokens": 100,
                "cached_tokens": -5
            }),
            false,
            100,
        ),
    ];

    for (label, usage, should_complete, expected_total) in cases {
        // Path A: planner response carries the usage aliases.
        let srv_plan = StubServer::start(vec![
            StubReply::JsonOk(json!({
                "model": model,
                "choices": [{
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": &plan_json }
                }],
                "usage": usage.clone()
            })),
            chat_ok(model, "second ok", 15, 5),
        ]);
        let mut p_plan = McpProc::start(ws.path(), srv_plan.port, model);
        let r_plan = p_plan.call_phase(json!({
            "mode": "plan",
            "goal": format!("alias planner {label}"),
            "acceptanceCriteria": ["strict alias consistency"],
            "maxTotalTokens": 2000,
            "maxRetries": 0,
            "plannerModel": model
        }));
        if should_complete {
            assert_eq!(srv_plan.count(), 2, "planner {label}: {r_plan}");
            assert_eq!(r_plan["status"], "completed", "planner {label}: {r_plan}");
            assert_eq!(r_plan["usageComplete"], true, "planner {label}: {r_plan}");
        } else {
            assert_eq!(srv_plan.count(), 1, "planner {label}: {r_plan}");
            assert_eq!(r_plan["status"], "stopped", "planner {label}: {r_plan}");
            assert_eq!(
                r_plan["terminationReason"], "budget_usage_unknown",
                "planner {label}: {r_plan}"
            );
            assert_eq!(r_plan["usageComplete"], false, "planner {label}: {r_plan}");
        }
        assert_eq!(
            r_plan["totalTokensUsed"], expected_total,
            "planner {label}: {r_plan}"
        );
        drop(p_plan);

        // Path B: first execution task response carries the usage aliases.
        let srv_exec = StubServer::start(vec![
            StubReply::JsonOk(json!({
                "model": model,
                "choices": [{
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": "first ok" }
                }],
                "usage": usage
            })),
            chat_ok(model, "second ok", 15, 5),
        ]);
        let mut p_exec = McpProc::start(ws.path(), srv_exec.port, model);
        let r_exec = p_exec.call_phase(json!({
            "maxTotalTokens": 2000,
            "maxRetries": 0,
            "tasks": [
                { "taskId": "t1", "prompt": "first task", "files": [] },
                { "taskId": "t2", "prompt": "second task", "dependsOn": ["t1"], "files": [] }
            ]
        }));
        if should_complete {
            assert_eq!(srv_exec.count(), 2, "exec {label}: {r_exec}");
            assert_eq!(r_exec["status"], "completed", "exec {label}: {r_exec}");
            assert_eq!(r_exec["usageComplete"], true, "exec {label}: {r_exec}");
        } else {
            assert_eq!(srv_exec.count(), 1, "exec {label}: {r_exec}");
            assert_eq!(r_exec["status"], "stopped", "exec {label}: {r_exec}");
            assert_eq!(
                r_exec["terminationReason"], "budget_usage_unknown",
                "exec {label}: {r_exec}"
            );
            assert_eq!(r_exec["usageComplete"], false, "exec {label}: {r_exec}");
        }
        assert_eq!(
            r_exec["totalTokensUsed"], expected_total,
            "exec {label}: {r_exec}"
        );
    }
}

#[test]
fn r3_bonus_writer_replay_blocks_when_candidate_file_tampered_or_deleted() {
    let ws = init_ws();
    git_cmd(ws.path(), &["init"]);
    git_cmd(ws.path(), &["config", "user.email", "test@axon.local"]);
    git_cmd(ws.path(), &["config", "user.name", "Axon Test"]);
    git_cmd(ws.path(), &["add", "."]);
    git_cmd(ws.path(), &["commit", "-m", "initial"]);

    let model = "local-test";
    let writer_json = json!({
        "files": [{ "path": "sample.rs", "content": "pub fn answer() -> i32 { 77 }\n" }]
    })
    .to_string();
    let srv = StubServer::start(vec![chat_ok(model, &writer_json, 120, 40)]);
    let req = json!({
        "phaseId": "writer-digest-001",
        "maxTotalTokens": 2000,
        "maxRetries": 0,
        "tasks": [{
            "taskId": "edit",
            "role": "writer",
            "prompt": "change answer to 77",
            "ownedFiles": ["sample.rs"]
        }]
    });

    let mut p1 = McpProc::start_with_writer(ws.path(), srv.port, model);
    let r1 = p1.call_phase(req.clone());
    assert_eq!(r1["status"], "completed", "{r1}");
    assert_eq!(r1["verified"], false);
    assert_eq!(r1["replayed"], false);
    assert_eq!(srv.count(), 1);
    let wt = r1["tasks"][0]["receipt"]["worktreePath"]
        .as_str()
        .expect("worktreePath")
        .to_owned();
    let candidate_file = Path::new(&wt).join("sample.rs");
    assert!(candidate_file.exists());
    drop(p1);

    // Unchanged candidate file inside intact worktree replays with 0 new requests.
    let mut p2 = McpProc::start_with_writer(ws.path(), srv.port, model);
    let r2 = p2.call_phase(req.clone());
    assert_eq!(r2["status"], "completed", "{r2}");
    assert_eq!(r2["replayed"], true);
    assert_eq!(r2["newTokensUsed"], 0);
    assert_eq!(srv.count(), 1);
    drop(p2);

    // Tamper candidate file bytes while keeping worktree directory intact -> recovery_blocked.
    fs::write(&candidate_file, "pub fn answer() -> i32 { 999 }\n").unwrap();
    let mut p3 = McpProc::start_with_writer(ws.path(), srv.port, model);
    let r3 = p3.call_phase(req.clone());
    assert_eq!(r3["status"], "stopped", "{r3}");
    assert_eq!(r3["terminationReason"], "recovery_blocked", "{r3}");
    assert_eq!(srv.count(), 1);
    drop(p3);

    // Delete candidate file while keeping worktree directory intact -> recovery_blocked.
    fs::remove_file(&candidate_file).unwrap();
    let mut p4 = McpProc::start_with_writer(ws.path(), srv.port, model);
    let r4 = p4.call_phase(req);
    assert_eq!(r4["status"], "stopped", "{r4}");
    assert_eq!(r4["terminationReason"], "recovery_blocked", "{r4}");
    assert_eq!(srv.count(), 1);
}

fn chunked_wire(status: u16, body: &str, with_terminator: bool) -> String {
    let end = if with_terminator { "0\r\n\r\n" } else { "" };
    format!(
        "HTTP/1.1 {status} Stub\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n{end}",
        body.len()
    )
}

#[test]
fn r4_p0_non_200_incomplete_chunked_truncated_and_invalid_json_never_retry() {
    let ws = init_ws();
    let model = "local-test";
    let secret = ["sk", "-", "r4secret429truncguard987654321"].concat();
    let body_full = json!({
        "error": { "message": format!("rate limit; leaked={secret}") },
        "usage": { "prompt_tokens": 900, "completion_tokens": 100, "total_tokens": 1000 }
    })
    .to_string();
    let body_zero = json!({
        "error": { "message": format!("rate limit; leaked={secret}") },
        "usage": { "total_tokens": 0, "usageKnown": true }
    })
    .to_string();
    let plan_json = json!({
        "tasks": [{ "taskId": "exec1", "prompt": "follow up task", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();

    let len = body_full.len();
    let cut = &body_full[..len - 8];
    let blocked_cases: Vec<(&str, String, u64, u64, &str)> = vec![
        (
            "fixed_full_1000",
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {len}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{body_full}"
            ),
            1000,
            0,
            "budget_token_limit_exceeded",
        ),
        (
            "fixed_declared_plus30_sent_full",
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{body_full}",
                len + 30
            ),
            0,
            1000,
            "budget_usage_unknown",
        ),
        (
            "chunked_full_1000",
            chunked_wire(429, &body_full, true),
            1000,
            0,
            "budget_token_limit_exceeded",
        ),
        (
            "chunked_missing_terminator",
            chunked_wire(429, &body_full, false),
            0,
            1000,
            "budget_usage_unknown",
        ),
        (
            "fixed_declared_full_sent_minus8",
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {len}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{cut}"
            ),
            0,
            1000,
            "budget_usage_unknown",
        ),
        (
            "fixed_exact_truncated_json",
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{cut}",
                cut.len()
            ),
            0,
            1000,
            "budget_usage_unknown",
        ),
    ];

    for (label, wire, expected_tokens, expected_rem, expected_term) in blocked_cases {
        for max_retries in [0u8, 1u8] {
            let srv = StubServer::start(vec![
                StubReply::RawWire(wire.clone()),
                chat_ok(model, &plan_json, 100, 20),
                chat_ok(model, "should never run", 15, 5),
            ]);
            let mut proc = McpProc::start(ws.path(), srv.port, model);
            let rep = proc.call_phase(json!({
                "mode": "plan",
                "goal": format!("r4 {label} retries={max_retries}"),
                "acceptanceCriteria": ["never treat incomplete 429 as zero"],
                "maxTotalTokens": 1000,
                "maxRetries": max_retries,
                "plannerModel": model
            }));
            let raw = rep.to_string();
            assert!(!raw.contains(&secret), "{label}: secret leaked");
            assert_eq!(srv.count(), 1, "{label} retries={max_retries}: {rep}");
            assert_eq!(rep["status"], "stopped", "{label}: {rep}");
            assert_eq!(rep["terminationReason"], expected_term, "{label}: {rep}");
            assert_eq!(rep["usageComplete"], false, "{label}: {rep}");
            assert_eq!(rep["totalTokensUsed"], expected_tokens, "{label}: {rep}");
            assert_eq!(rep["budget"]["reservedTokens"], 0, "{label}: {rep}");
            assert_eq!(
                rep["budget"]["remainingAvailable"], expected_rem,
                "{label}: {rep}"
            );
            assert_eq!(
                rep["originalFailureReason"], "rate_limited",
                "{label}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["reasonCode"], "rate_limited",
                "{label}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["acceptanceState"], "unknown",
                "{label}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["usageState"], "unknown",
                "{label}: {rep}"
            );
            assert_eq!(
                rep["plannerFault"]["recommendedAction"], "reconcile",
                "{label}: {rep}"
            );
            let expected_stop = if max_retries == 0 {
                "max_retries_zero"
            } else {
                "acceptance_unknown_no_retry"
            };
            assert_eq!(rep["retryStopReason"], expected_stop, "{label}: {rep}");
            assert!(
                rep["budget"]["events"]
                    .as_array()
                    .is_some_and(|e| e.len() >= 2),
                "{label}: expected reserve+settle events"
            );
        }
    }

    // Positive controls: complete fixed-length and complete chunked 429 with explicit zero usage.
    let zero_wires = [
        (
            "zero_fixed",
            format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{body_zero}",
                body_zero.len()
            ),
        ),
        ("zero_chunked", chunked_wire(429, &body_zero, true)),
    ];
    for (label, wire) in zero_wires {
        for max_retries in [0u8, 1u8] {
            let srv = StubServer::start(vec![
                StubReply::RawWire(wire.clone()),
                chat_ok(model, &plan_json, 100, 20),
                chat_ok(model, "done", 15, 5),
            ]);
            let mut proc = McpProc::start(ws.path(), srv.port, model);
            let rep = proc.call_phase(json!({
                "mode": "plan",
                "goal": format!("r4 {label} retries={max_retries}"),
                "acceptanceCriteria": ["allow bounded retry on explicit zero"],
                "maxTotalTokens": 1000,
                "maxRetries": max_retries,
                "plannerModel": model
            }));
            assert!(!rep.to_string().contains(&secret), "{label}: secret leaked");
            if max_retries == 0 {
                assert_eq!(srv.count(), 1, "{label}: {rep}");
                assert_eq!(
                    rep["plannerFault"]["usageState"], "zero_confirmed",
                    "{label}: {rep}"
                );
                assert_eq!(rep["usageComplete"], true, "{label}: {rep}");
                assert_eq!(rep["budget"]["remainingAvailable"], 1000, "{label}: {rep}");
            } else {
                assert_eq!(srv.count(), 3, "{label}: {rep}");
                assert_eq!(rep["status"], "completed", "{label}: {rep}");
                assert_eq!(rep["usageComplete"], true, "{label}: {rep}");
                assert_eq!(rep["totalTokensUsed"], 140, "{label}: {rep}");
            }
        }
    }
}

fn fixed_wire(status: u16, reason: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: 0\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[test]
fn r5_p0_duplicate_json_keys_in_raw_wire_block_both_orders_across_all_paths() {
    let ws = init_ws();
    let model = "local-test";
    let secret = ["sk", "-", "r5secretdupkeyguard987654321"].concat();
    let plan_obj = json!({
        "tasks": [{ "taskId": "exec1", "prompt": "follow up task", "files": [] }],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let plan_esc = serde_json::to_string(&plan_obj).unwrap();

    let usage_shapes: Vec<(&str, String)> = vec![
        (
            "dup_total_1000_then_0",
            r#"{"prompt_tokens":0,"completion_tokens":0,"total_tokens":1000,"total_tokens":0,"usageKnown":true}"#.into(),
        ),
        (
            "dup_total_0_then_1000",
            r#"{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"total_tokens":1000,"usageKnown":true}"#.into(),
        ),
        (
            "dup_complete_false_then_true",
            r#"{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageComplete":false,"usageComplete":true}"#.into(),
        ),
        (
            "dup_complete_true_then_false",
            r#"{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageComplete":true,"usageComplete":false}"#.into(),
        ),
    ];

    let dup_usage_bodies: Vec<(&str, String, String)> = vec![
        (
            "dup_usage_1000_then_0",
            format!(
                r#"{{"error":"limit {secret}","usage":{{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}},"usage":{{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageKnown":true}}}}"#
            ),
            format!(
                r#"{{"model":"{model}","choices":[{{"finish_reason":"stop","message":{{"role":"assistant","content":{plan_esc}}}}}],"usage":{{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}},"usage":{{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageKnown":true}}}}"#
            ),
        ),
        (
            "dup_usage_0_then_1000",
            format!(
                r#"{{"error":"limit {secret}","usage":{{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageKnown":true}},"usage":{{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}}}"#
            ),
            format!(
                r#"{{"model":"{model}","choices":[{{"finish_reason":"stop","message":{{"role":"assistant","content":{plan_esc}}}}}],"usage":{{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"usageKnown":true}},"usage":{{"prompt_tokens":900,"completion_tokens":100,"total_tokens":1000}}}}"#
            ),
        ),
    ];

    let mut all_cases: Vec<(String, String, String, String)> = usage_shapes
        .into_iter()
        .map(|(label, usage_json)| {
            let b429 = format!(r#"{{"error":"limit {secret}","usage":{usage_json}}}"#);
            let b200_plan = format!(
                r#"{{"model":"{model}","choices":[{{"finish_reason":"stop","message":{{"role":"assistant","content":{plan_esc}}}}}],"usage":{usage_json}}}"#
            );
            let b200_exec = format!(
                r#"{{"model":"{model}","choices":[{{"finish_reason":"stop","message":{{"role":"assistant","content":"first ok {secret}"}}}}],"usage":{usage_json}}}"#
            );
            (label.to_string(), b429, b200_plan, b200_exec)
        })
        .collect();
    for (label, b429, b200_plan) in dup_usage_bodies {
        let b200_exec = b200_plan.replace(&plan_esc, &format!(r#""first ok {secret}""#));
        all_cases.push((label.to_string(), b429, b200_plan, b200_exec));
    }

    for (label, b429, b200_plan, b200_exec) in all_cases {
        // Paths 1 & 2: 429 fixed-length and 429 chunked (complete) at maxRetries = 0 and 1.
        for (kind, wire) in [
            ("429_fixed", fixed_wire(429, "Too Many Requests", &b429)),
            ("429_chunked", chunked_wire(429, &b429, true)),
        ] {
            for max_retries in [0u8, 1u8] {
                let srv = StubServer::start(vec![
                    StubReply::RawWire(wire.clone()),
                    chat_ok(model, &plan_obj, 100, 20),
                    chat_ok(model, "should never run", 15, 5),
                ]);
                let mut proc = McpProc::start(ws.path(), srv.port, model);
                let rep = proc.call_phase(json!({
                    "mode": "plan",
                    "goal": format!("r5 {label} {kind} r={max_retries}"),
                    "acceptanceCriteria": ["reject duplicate keys in both orders"],
                    "maxTotalTokens": 1000,
                    "maxRetries": max_retries,
                    "plannerModel": model
                }));
                assert!(!rep.to_string().contains(&secret), "{label} {kind}: leaked");
                assert_eq!(srv.count(), 1, "{label} {kind} r={max_retries}: {rep}");
                assert_eq!(rep["status"], "stopped", "{label} {kind}: {rep}");
                assert_eq!(
                    rep["terminationReason"], "budget_usage_unknown",
                    "{label} {kind}: {rep}"
                );
                assert_eq!(rep["usageComplete"], false, "{label} {kind}: {rep}");
                assert_eq!(rep["totalTokensUsed"], 0, "{label} {kind}: {rep}");
                assert_eq!(rep["budget"]["reservedTokens"], 0, "{label} {kind}: {rep}");
                assert_eq!(
                    rep["budget"]["remainingAvailable"], 1000,
                    "{label} {kind}: {rep}"
                );
                assert_eq!(
                    rep["originalFailureReason"], "rate_limited",
                    "{label} {kind}: {rep}"
                );
                assert_eq!(
                    rep["plannerFault"]["reasonCode"], "rate_limited",
                    "{label} {kind}: {rep}"
                );
                assert_eq!(
                    rep["plannerFault"]["acceptanceState"], "unknown",
                    "{label} {kind}: {rep}"
                );
                assert_eq!(
                    rep["plannerFault"]["usageState"], "unknown",
                    "{label} {kind}: {rep}"
                );
                assert_eq!(
                    rep["plannerFault"]["recommendedAction"], "reconcile",
                    "{label} {kind}: {rep}"
                );
                let exp_stop = if max_retries == 0 {
                    "max_retries_zero"
                } else {
                    "acceptance_unknown_no_retry"
                };
                assert_eq!(rep["retryStopReason"], exp_stop, "{label} {kind}: {rep}");
            }
        }

        // Path 3: 200 planner response.
        let srv_plan = StubServer::start(vec![
            StubReply::RawWire(fixed_wire(200, "OK", &b200_plan)),
            chat_ok(model, "should never run", 15, 5),
        ]);
        let mut p_plan = McpProc::start(ws.path(), srv_plan.port, model);
        let r_plan = p_plan.call_phase(json!({
            "mode": "plan",
            "goal": format!("r5 {label} 200_plan"),
            "acceptanceCriteria": ["reject duplicate keys in planner 200"],
            "maxTotalTokens": 1000,
            "maxRetries": 1,
            "plannerModel": model
        }));
        assert!(
            !r_plan.to_string().contains(&secret),
            "{label} 200_plan: leaked"
        );
        assert_eq!(srv_plan.count(), 1, "{label} 200_plan: {r_plan}");
        assert_eq!(r_plan["status"], "stopped", "{label} 200_plan: {r_plan}");
        assert_eq!(
            r_plan["terminationReason"], "budget_usage_unknown",
            "{label} 200_plan: {r_plan}"
        );
        assert_eq!(r_plan["usageComplete"], false, "{label} 200_plan: {r_plan}");
        assert_eq!(r_plan["totalTokensUsed"], 0, "{label} 200_plan: {r_plan}");
        assert_eq!(
            r_plan["budget"]["reservedTokens"], 0,
            "{label} 200_plan: {r_plan}"
        );
        assert_eq!(
            r_plan["originalFailureReason"], "invalid_response",
            "{label} 200_plan: {r_plan}"
        );
        assert_eq!(
            r_plan["plannerFault"]["usageState"], "unknown",
            "{label} 200_plan: {r_plan}"
        );
        assert_eq!(
            r_plan["plannerFault"]["recommendedAction"], "reconcile",
            "{label} 200_plan: {r_plan}"
        );
        drop(p_plan);

        // Path 4: 200 execution node with downstream dependency.
        let srv_exec = StubServer::start(vec![
            StubReply::RawWire(fixed_wire(200, "OK", &b200_exec)),
            chat_ok(model, "should never run", 15, 5),
        ]);
        let mut p_exec = McpProc::start(ws.path(), srv_exec.port, model);
        let r_exec = p_exec.call_phase(json!({
            "maxTotalTokens": 1000,
            "maxRetries": 0,
            "tasks": [
                { "taskId": "t1", "prompt": "first", "files": [] },
                { "taskId": "t2", "prompt": "second", "dependsOn": ["t1"], "files": [] }
            ]
        }));
        assert!(
            !r_exec.to_string().contains(&secret),
            "{label} 200_exec: leaked"
        );
        assert_eq!(srv_exec.count(), 1, "{label} 200_exec: {r_exec}");
        assert_eq!(r_exec["status"], "stopped", "{label} 200_exec: {r_exec}");
        assert_eq!(
            r_exec["terminationReason"], "budget_usage_unknown",
            "{label} 200_exec: {r_exec}"
        );
        assert_eq!(r_exec["usageComplete"], false, "{label} 200_exec: {r_exec}");
        assert_eq!(r_exec["totalTokensUsed"], 0, "{label} 200_exec: {r_exec}");
        assert_eq!(
            r_exec["budget"]["reservedTokens"], 0,
            "{label} 200_exec: {r_exec}"
        );
        assert_eq!(
            r_exec["tasks"][1]["attempts"], 0,
            "{label} 200_exec: {r_exec}"
        );
    }
}
