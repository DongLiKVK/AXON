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
        let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
            .args([
                "mcp",
                "--workspace",
                &ws.display().to_string(),
                "--free-model",
                &format!("{port}/{model}"),
            ])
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
