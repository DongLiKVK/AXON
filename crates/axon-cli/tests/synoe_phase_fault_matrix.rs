//! Wave 3 QA fault matrix tests for Synoe Phase Reliability, Idempotency, and Budget Persistence.
//!
//! Drives real `axon mcp` subprocesses against isolated temp Git repos and countable `127.0.0.1:0`
//! loopback stubs. Optionally writes redacted JSON-RPC transcripts when `AXON_TEST_TRANSCRIPT_DIR`
//! is set (never fails if unset).

use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
enum StubReply {
    JsonOk(Value),
    DelayedJsonOk(Duration, Value),
    DropAfterRead,
}

struct OpenAiStub {
    port: u16,
    req_count: Arc<AtomicUsize>,
    done: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl OpenAiStub {
    fn start(replies: Vec<StubReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("addr").port();
        let req_count = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let (cnt, dn) = (Arc::clone(&req_count), Arc::clone(&done));
        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(45);
            while !dn.load(Ordering::Relaxed) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if read_http_body(&mut stream).is_some() {
                            cnt.fetch_add(1, Ordering::SeqCst);
                        }
                        match queue.lock().unwrap().pop_front() {
                            Some(StubReply::JsonOk(v)) => write_http_json(&mut stream, &v),
                            Some(StubReply::DelayedJsonOk(delay, v)) => {
                                thread::sleep(delay);
                                write_http_json(&mut stream, &v);
                            }
                            Some(StubReply::DropAfterRead) | None => drop(stream),
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Self { port, req_count, done, handle: Some(handle) }
    }

    fn count(&self) -> usize {
        self.req_count.load(Ordering::SeqCst)
    }
}

impl Drop for OpenAiStub {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

struct PoolStub {
    port: u16,
    done: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl PoolStub {
    fn start(mut respond: impl FnMut(&Value) -> Option<Value> + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind pool stub");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("addr").port();
        let done = Arc::new(AtomicBool::new(false));
        let dn = Arc::clone(&done);
        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(45);
            while !dn.load(Ordering::Relaxed) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        let Some(req) = read_http_body(&mut stream) else { continue };
                        if let Some(payload) = respond(&req) {
                            let env = json!({
                                "jsonrpc": "2.0", "id": req["id"],
                                "result": { "content": [{ "type": "text", "text": payload.to_string() }] }
                            });
                            write_http_json(&mut stream, &env);
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Self { port, done, handle: Some(handle) }
    }
}

impl Drop for PoolStub {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_body(stream: &mut TcpStream) -> Option<Value> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let (mut content_len, mut line) = (0usize, String::new());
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

fn write_http_json(stream: &mut TcpStream, val: &Value) {
    let text = val.to_string();
    let _ = write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        text.len(),
        text
    );
    let _ = stream.flush();
}

fn chat_ok(model: &str, content: &str, prompt: u64, completion: u64) -> StubReply {
    StubReply::JsonOk(json!({
        "model": model,
        "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": content } }],
        "usage": { "prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion }
    }))
}

fn init_git_ws() -> (TempDir, String) {
    let dir = TempDir::new().expect("ws tempdir");
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.name", "QA"][..],
        &["config", "user.email", "qa@local"][..],
    ] {
        assert!(Command::new("git").current_dir(dir.path()).args(args).status().unwrap().success());
    }
    fs::write(dir.path().join("sample.rs"), "pub fn v() -> i32 { 42 }\n").unwrap();
    assert!(Command::new("git").current_dir(dir.path()).args(["add", "."]).status().unwrap().success());
    assert!(Command::new("git").current_dir(dir.path()).args(["commit", "-m", "init"]).status().unwrap().success());
    let out = Command::new("git").current_dir(dir.path()).args(["rev-parse", "HEAD"]).output().unwrap();
    let head = String::from_utf8(out.stdout).unwrap().trim().to_owned();
    (dir, head)
}

fn append_redacted_transcript(file_name: &str, marker: &str, req: &Value, resp: &Value, redact_paths: &[&Path]) {
    let Ok(dir) = std::env::var("AXON_TEST_TRANSCRIPT_DIR") else { return };
    if dir.trim().is_empty() {
        return;
    }
    let _ = fs::create_dir_all(&dir);
    let entry = json!({ "marker": marker, "request": req, "response": resp });
    let mut line = entry.to_string();
    for p in redact_paths {
        let raw = p.display().to_string();
        line = line.replace(&raw, "<REDACTED_PATH>");
        line = line.replace(&raw.replace('\\', "/"), "<REDACTED_PATH>");
        line = line.replace(&raw.replace('\\', "\\\\"), "<REDACTED_PATH>");
    }
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(PathBuf::from(dir).join(file_name)) {
        line.push('\n');
        let _ = f.write_all(line.as_bytes());
    }
}

struct McpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
    next_id: usize,
    transcript_file: Option<String>,
    redact_paths: Vec<PathBuf>,
}

impl McpClient {
    fn spawn_native(ws: &Path, jdir: &Path, port: u16, model: &str, transcript: Option<&str>) -> Self {
        Self::spawn_args(
            &[
                "--workspace".into(), ws.display().to_string(),
                "--free-model".into(), format!("{port}/{model}"),
                "--require-git-root".into(),
                "--journal-dir".into(), jdir.display().to_string(),
            ],
            transcript,
            vec![ws.to_path_buf(), jdir.to_path_buf()],
        )
    }

    fn spawn_args(args: &[String], transcript: Option<&str>, redact_paths: Vec<PathBuf>) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_axon"))
            .arg("mcp")
            .args(args)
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
            let (mut r, mut buf) = (BufReader::new(stdout), String::new());
            while r.read_line(&mut buf).unwrap_or(0) > 0 && tx.send(std::mem::take(&mut buf)).is_ok() {}
        });
        let init = json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "fault-qa", "version": "1" } }
        });
        writeln!(stdin, "{init}").unwrap();
        stdin.flush().unwrap();
        let _ = rx.recv_timeout(TIMEOUT).expect("init reply");
        Self {
            child, stdin: Some(stdin), rx, next_id: 2,
            transcript_file: transcript.map(str::to_owned),
            redact_paths,
        }
    }

    fn call_raw_marked(&mut self, marker: &str, name: &str, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": args } });
        let stdin = self.stdin.as_mut().expect("stdin");
        writeln!(stdin, "{req}").unwrap();
        stdin.flush().unwrap();
        let rpc: Value = serde_json::from_str(&self.rx.recv_timeout(TIMEOUT).expect("rpc")).unwrap();
        if let Some(ref fname) = self.transcript_file {
            let refs: Vec<&Path> = self.redact_paths.iter().map(PathBuf::as_path).collect();
            append_redacted_transcript(fname, marker, &req, &rpc, &refs);
        }
        rpc
    }

    fn call_json_marked(&mut self, marker: &str, name: &str, args: Value) -> Value {
        let rpc = self.call_raw_marked(marker, name, args);
        assert_eq!(rpc["result"]["isError"], false, "unexpected tool error: {rpc}");
        serde_json::from_str(rpc["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    fn call_json(&mut self, name: &str, args: Value) -> Value {
        self.call_json_marked(name, name, args)
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn poll_async_to_terminal(mcp: &mut McpClient, job_id: &str) -> (bool, Value) {
    let mut saw_running = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let poll = mcp.call_json_marked("async_poll", "axon_job_status", json!({ "jobId": job_id }));
        match poll["status"].as_str() {
            Some("accepted" | "running") => {
                saw_running = true;
                thread::sleep(Duration::from_millis(40));
            }
            Some(_) => return (saw_running, poll),
            None => panic!("missing status: {poll}"),
        }
    }
    panic!("timed out waiting for async job {job_id}");
}

#[test]
fn fault01_same_key_concurrent_requests_dispatch_once() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f1";
    let stub = OpenAiStub::start(vec![
        StubReply::DelayedJsonOk(Duration::from_millis(450), json!({
            "model": model,
            "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": "once" } }],
            "usage": { "prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20 }
        })),
        chat_ok(model, "must_never_run", 10, 10),
    ]);
    let barrier = Arc::new(Barrier::new(2));
    let payload = json!({
        "tasks": [{ "taskId": "t1", "prompt": "concurrent test" }],
        "idempotencyKey": "idem:fault01:race"
    });
    let mut handles = Vec::new();
    for _ in 0..2 {
        let (ws_p, j_p, b, p, port) = (
            ws.path().to_path_buf(), jdir.path().to_path_buf(),
            Arc::clone(&barrier), payload.clone(), stub.port,
        );
        handles.push(thread::spawn(move || {
            let mut mcp = McpClient::spawn_native(&ws_p, &j_p, port, model, None);
            b.wait();
            mcp.call_json("axon_phase", p)
        }));
    }
    let r1 = handles.remove(0).join().unwrap();
    let r2 = handles.remove(0).join().unwrap();
    assert_eq!(stub.count(), 1, "concurrent same-key calls must hit backend EXACTLY once! r1={r1}, r2={r2}");
    let statuses = [r1["status"].as_str().unwrap_or(""), r2["status"].as_str().unwrap_or("")];
    assert!(statuses.contains(&"completed"), "one caller must complete: r1={r1}, r2={r2}");
}

#[test]
fn fault02_same_key_same_digest_replay_direct_and_async_across_restart() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f2";
    let stub = OpenAiStub::start(vec![
        chat_ok(model, "sync result", 20, 10),
        chat_ok(model, "async result", 25, 15),
    ]);

    // Direct-return replay in-process and across restart.
    let sync_req = json!({
        "tasks": [{ "taskId": "t1", "prompt": "sync replay" }],
        "idempotencyKey": "idem:fault02:sync"
    });
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let first = p1.call_json_marked("sync_fresh", "axon_phase", sync_req.clone());
        assert_eq!(first["status"], "completed");
        assert_eq!(stub.count(), 1);
        let rep_same = p1.call_json_marked("sync_replay_same_proc", "axon_phase", sync_req.clone());
        assert_eq!(rep_same["replayed"], true);
        assert_eq!(rep_same["newTokensUsed"], 0);
        assert_eq!(stub.count(), 1);
    }
    {
        let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let rep_restart = p2.call_json_marked("sync_replay_after_restart", "axon_phase", sync_req);
        assert_eq!(rep_restart["replayed"], true);
        assert_eq!(rep_restart["newTokensUsed"], 0);
        assert_eq!(stub.count(), 1);
    }

    // Async replay across restart.
    let async_req = json!({
        "tasks": [{ "taskId": "t1", "prompt": "async replay" }],
        "idempotencyKey": "idem:fault02:async",
        "async": true
    });
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_async.jsonl"));
        let acc = p1.call_json_marked("async_accept", "axon_phase", async_req.clone());
        assert_eq!(acc["status"], "accepted");
        let jid = acc["jobId"].as_str().unwrap().to_owned();
        let (_, term) = poll_async_to_terminal(&mut p1, &jid);
        assert_eq!(term["status"], "completed_unverified");
        assert_eq!(stub.count(), 2);
    }
    {
        let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_async.jsonl"));
        let rep_async = p2.call_json_marked("async_replay_after_restart", "axon_phase", async_req);
        assert_eq!(rep_async["replayed"], true);
        assert_eq!(rep_async["newTokensUsed"], 0);
        assert_eq!(stub.count(), 2);
    }
}

#[test]
fn fault03_same_key_different_digest_conflict_rejected_pre_send() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f3";
    let stub = OpenAiStub::start(vec![chat_ok(model, "original", 10, 5)]);
    let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
    let ok = p1.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "original prompt" }],
        "idempotencyKey": "idem:fault03:conflict"
    }));
    assert_eq!(ok["status"], "completed");
    assert_eq!(stub.count(), 1);

    let conflict = p1.call_json_marked("fault_idempotency_conflict", "axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "mutated prompt" }],
        "idempotencyKey": "idem:fault03:conflict"
    }));
    assert_eq!(conflict["terminationReason"], "idempotency_key_conflict");
    assert_eq!(conflict["newTokensUsed"], 0);
    assert_eq!(stub.count(), 1);
}

#[test]
fn fault04_direct_return_never_fabricates_job_id_and_reconciles() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f4";
    let stub = OpenAiStub::start(vec![chat_ok(model, "direct ok", 15, 5)]);
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let rep = p1.call_json_marked("direct_return_call", "axon_phase", json!({
            "tasks": [{ "taskId": "t1", "prompt": "direct" }],
            "idempotencyKey": "idem:fault04:direct"
        }));
        assert_eq!(rep["executionPath"], "direct_return");
        assert!(rep["jobId"].is_null(), "direct_return must NEVER fabricate jobId: {rep}");
        assert!(rep["synoeProjection"]["reconciliation"]["jobId"].is_null());
    }
    let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
    let st = p2.call_json_marked("direct_return_reconcile", "axon_status", json!({
        "reconcile": { "idempotencyKey": "idem:fault04:direct" }
    }));
    assert_eq!(st["synoeProjection"]["state"], "completed_unverified");
    assert_eq!(st["reconciliation"]["executionPath"], "direct_return");
    assert!(st["reconciliation"]["jobId"].is_null());
    assert_eq!(stub.count(), 1);
}

#[test]
fn fault05_async_path_lifecycle_and_persistence_across_restart() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f5";
    let stub = OpenAiStub::start(vec![
        StubReply::DelayedJsonOk(Duration::from_millis(350), json!({
            "model": model,
            "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": "async done" } }],
            "usage": { "prompt_tokens": 18, "completion_tokens": 7, "total_tokens": 25 }
        })),
        chat_ok(model, "async phaseId done", 10, 5),
    ]);
    let job_id = {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_async.jsonl"));
        let acc = p1.call_json_marked("async_start", "axon_phase", json!({
            "tasks": [{ "taskId": "t1", "prompt": "async lifecycle" }],
            "idempotencyKey": "idem:fault05:life",
            "async": true
        }));
        assert_eq!(acc["status"], "accepted");
        assert_eq!(acc["executionPath"], "async");
        let jid = acc["jobId"].as_str().expect("real jobId").to_owned();
        assert!(!jid.is_empty());
        let (saw_running, term) = poll_async_to_terminal(&mut p1, &jid);
        assert!(saw_running, "expected to observe running state before terminal");
        assert_eq!(term["status"], "completed_unverified");
        assert_eq!(term["synoeProjection"]["state"], "completed_unverified");
        jid
    };
    let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_async.jsonl"));
    let persisted = p2.call_json_marked("async_poll_after_restart", "axon_job_status", json!({ "jobId": job_id }));
    assert_eq!(persisted["status"], "completed_unverified");
    assert_eq!(persisted["replayed"], true);
    assert_eq!(persisted["synoeProjection"]["state"], "completed_unverified");
    assert_eq!(stub.count(), 1);

    // Also verify async with phaseId (and no idempotencyKey) persists cleanly without wedging.
    let acc2 = p2.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "async phaseId only" }],
        "phaseId": "phase_async_only",
        "async": true
    }));
    let jid2 = acc2["jobId"].as_str().unwrap().to_owned();
    let (_, term2) = poll_async_to_terminal(&mut p2, &jid2);
    assert_eq!(term2["status"], "completed_unverified");
    let rep2 = p2.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "async phaseId only" }],
        "phaseId": "phase_async_only",
        "async": true
    }));
    assert_eq!(rep2["replayed"], true, "phaseId-only async must not wedge in recovery_blocked: {rep2}");
    assert_eq!(stub.count(), 2);
}

#[test]
fn fault06_pre_send_disconnect_confirmed_not_accepted_zero_spend() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let closed_port = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let mut mcp = McpClient::spawn_native(ws.path(), jdir.path(), closed_port, "local-f6", Some("transcript_sync.jsonl"));
    let rep = mcp.call_json_marked("fault_presend_connect_refused", "axon_phase", json!({
        "mode": "plan", "goal": "connect refused", "acceptanceCriteria": ["ok"],
        "maxRetries": 0, "idempotencyKey": "idem:fault06:refused"
    }));
    assert_eq!(rep["plannerFault"]["acceptanceState"], "confirmed_not_accepted", "rep: {rep}");
    assert_eq!(rep["synoeProjection"]["reconciliation"]["acceptanceState"], "confirmed_not_accepted", "proj: {}", rep["synoeProjection"]);
    assert_eq!(rep["usageComplete"], true);
    assert_eq!(rep["totalTokensUsed"], 0);
}

#[test]
fn fault07_post_acceptance_lost_response_persists_dispatch_unknown() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f7";
    let stub = OpenAiStub::start(vec![StubReply::DropAfterRead, StubReply::DropAfterRead]);

    // Case A: planner mode DropAfterRead -> persisted dispatch_unknown, 0 calls on restart replay.
    let plan_req = json!({
        "mode": "plan", "goal": "drop after read", "acceptanceCriteria": ["ok"],
        "maxRetries": 1, "idempotencyKey": "idem:fault07:plan_drop"
    });
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let rep = p1.call_json_marked("fault_post_accept_drop_plan", "axon_phase", plan_req.clone());
        assert_eq!(rep["synoeProjection"]["state"], "dispatch_unknown", "rep: {rep}");
        assert_eq!(stub.count(), 1);
    }
    {
        let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let replay = p2.call_json_marked("fault_post_accept_replay", "axon_phase", plan_req);
        assert_eq!(replay["terminationReason"], "dispatch_unknown", "replay: {replay}");
        assert_eq!(replay["synoeProjection"]["state"], "dispatch_unknown");
        assert_eq!(replay["newTokensUsed"], 0);
        assert_eq!(stub.count(), 1, "restart replay of dispatch_unknown must make 0 new backend calls");
    }

    // Case B: direct tasks mode DropAfterRead -> must NOT retry and must persist dispatch_unknown!
    let task_req = json!({
        "tasks": [{ "taskId": "t1", "prompt": "drop task" }],
        "maxRetries": 1, "idempotencyKey": "idem:fault07:task_drop"
    });
    {
        let mut p3 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, None);
        let rep = p3.call_json("axon_phase", task_req.clone());
        assert_eq!(stub.count(), 2, "must not retry unknown-acceptance task drop");
        assert_eq!(rep["synoeProjection"]["state"], "dispatch_unknown", "task drop rep: {rep}");
    }
    {
        let mut p4 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, None);
        let replay = p4.call_json("axon_phase", task_req);
        assert_eq!(replay["terminationReason"], "dispatch_unknown", "task replay: {replay}");
        assert_eq!(stub.count(), 2);
    }
}

#[test]
fn fault08_poll_disconnect_after_external_job_acceptance_degrades_and_recovers() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let poll_calls = Arc::new(AtomicUsize::new(0));
    let poll_bg = Arc::clone(&poll_calls);
    let pool_stub = PoolStub::start(move |req| {
        match req["params"]["name"].as_str().unwrap_or("") {
            "axon_status" => Some(json!({ "ok": true, "pool": { "summary": { "readyForDispatch": true, "freeReadonlyIdle": 1, "freeWriterIdle": 0 } } })),
            "axon_dispatch" => Some(json!({ "ok": true, "jobId": "ext_job_42" })),
            "axon_job_status" => {
                let n = poll_bg.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    None // drop TCP connection on first poll!
                } else {
                    Some(json!({ "ok": true, "job": { "jobId": "ext_job_42", "status": "completed", "result": { "ok": true, "fullText": "recovered ok" } } }))
                }
            }
            _ => None,
        }
    });
    let mut mcp = McpClient::spawn_args(
        &[
            "--workspace".into(), ws.path().display().to_string(),
            "--pool-port".into(), pool_stub.port.to_string(),
            "--journal-dir".into(), jdir.path().display().to_string(),
        ],
        Some("transcript_async.jsonl"),
        vec![ws.path().to_path_buf(), jdir.path().to_path_buf()],
    );
    let disp = mcp.call_json_marked("ext_dispatch", "axon_dispatch", json!({ "prompt": "run job" }));
    assert_eq!(disp["jobId"], "ext_job_42");

    let degraded = mcp.call_json_marked("fault_poll_disconnect", "axon_job_status", json!({ "jobId": "ext_job_42" }));
    assert_eq!(degraded["observationDegraded"], true, "degraded: {degraded}");
    assert_eq!(degraded["acceptanceState"], "accepted", "must preserve accepted state: {degraded}");
    assert_eq!(degraded["status"], "running", "must NOT downgrade to failed: {degraded}");

    let recovered = mcp.call_json_marked("poll_recovered", "axon_job_status", json!({ "jobId": "ext_job_42" }));
    assert_eq!(recovered["status"], "completed", "recovered: {recovered}");
    assert_eq!(recovered["output"], "recovered ok");
}

#[test]
fn fault09_terminal_record_immutability_and_late_arrival_guard() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f9";
    let stub = OpenAiStub::start(vec![chat_ok(model, "terminal ok", 12, 8)]);
    let req = json!({
        "tasks": [{ "taskId": "t1", "prompt": "immutable terminal" }],
        "idempotencyKey": "idem:fault09:term"
    });
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, None);
        let ok = p1.call_json("axon_phase", req.clone());
        assert_eq!(ok["status"], "completed");
    }
    let rec_files: Vec<PathBuf> = fs::read_dir(jdir.path().join("records"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .collect();
    assert_eq!(rec_files.len(), 1);
    let persisted: Value = serde_json::from_str(&fs::read_to_string(&rec_files[0]).unwrap()).unwrap();
    assert_eq!(persisted["state"], "completed_unverified");
    assert_eq!(persisted["lateEvents"], json!([]));

    // Restarted process cannot overwrite or re-execute an already-terminal record.
    // (Late terminal arrival appending to `late_events` without overwriting terminal state is
    // additionally unit-tested in `harness::phase_reconcile::tests::begin_replay_conflict_and_unknown_guard`.)
    let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, None);
    let rep = p2.call_json("axon_phase", req);
    assert_eq!(rep["replayed"], true);
    assert_eq!(rep["status"], "completed");
    assert_eq!(stub.count(), 1);
}

#[test]
fn fault10_persistent_budget_across_restart_blocks_insufficient_call() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f10";
    // Attempt 1 fails (wrong model) after consuming 140 tokens out of 160 cap.
    let stub = OpenAiStub::start(vec![
        chat_ok("wrong-model", "fail but billed", 90, 50),
        chat_ok(model, "must never run", 10, 10),
    ]);
    {
        let mut p1 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
        let r1 = p1.call_json_marked("budget_failed_attempt", "axon_phase", json!({
            "tasks": [{ "taskId": "t1", "prompt": "consume tokens then fail" }],
            "runId": "run_budget01",
            "idempotencyKey": "idem:fault10:a1",
            "maxTotalTokens": 160,
            "maxRetries": 0
        }));
        assert_eq!(r1["totalTokensUsed"], 140, "r1: {r1}");
        assert_eq!(r1["budget"]["failedAttemptsTokens"], 140, "r1 budget: {}", r1["budget"]);
        assert_eq!(stub.count(), 1);
    }
    // Restart with same runId & journal-dir, new idempotencyKey, even trying to raise cap to 5000.
    let mut p2 = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
    let r2 = p2.call_json_marked("fault_budget_persist_block", "axon_phase", json!({
        "tasks": [{ "taskId": "t2", "prompt": "should be blocked by persisted budget" }],
        "runId": "run_budget01",
        "idempotencyKey": "idem:fault10:a2",
        "maxTotalTokens": 5000,
        "maxRetries": 0
    }));
    assert_eq!(r2["status"], "stopped", "r2: {r2}");
    assert_eq!(r2["budget"]["maxTotalTokens"], 160, "restart must not raise cap: {r2}");
    assert_eq!(r2["budget"]["knownSpentFloor"], 140, "restart must not reset spent floor: {r2}");
    assert_eq!(r2["budget"]["failedAttemptsTokens"], 140, "restart must keep failed attempts tokens: {r2}");
    assert_eq!(stub.count(), 1, "remaining budget (20) insufficient for 1 call -> 0 new HTTP requests!");
}

#[test]
fn fault11_zero_claimed_without_complete_metering_stops_subsequent_tasks() {
    let (ws, _) = init_git_ws();
    let jdir = TempDir::new().unwrap();
    let model = "local-f11";
    let stub = OpenAiStub::start(vec![
        StubReply::JsonOk(json!({
            "model": model,
            "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": "non-empty output claiming zero" } }],
            "usage": { "total_tokens": 0 }
        })),
        chat_ok(model, "must not execute", 10, 10),
    ]);
    let mut mcp = McpClient::spawn_native(ws.path(), jdir.path(), stub.port, model, Some("transcript_sync.jsonl"));
    let rep = mcp.call_json_marked("fault_zero_claimed_metering", "axon_phase", json!({
        "tasks": [
            { "taskId": "t1", "prompt": "first task" },
            { "taskId": "t2", "prompt": "second task must stop" }
        ],
        "maxRetries": 0
    }));
    assert_eq!(rep["usageComplete"], false, "rep: {rep}");
    assert_eq!(rep["budget"]["unknownReason"], "zero_claimed_without_complete_metering", "budget: {}", rep["budget"]);
    assert_eq!(rep["synoeProjection"]["usage"]["unknownReason"], "zero_claimed_without_complete_metering");
    assert_eq!(rep["tasks"][1]["status"], "stopped");
    assert_eq!(stub.count(), 1, "t2 must never be dispatched after zero-claimed incomplete metering");
}

#[test]
fn fault12_foreign_workspace_reconcile_and_job_query_isolated() {
    let (ws_a, _) = init_git_ws();
    let (ws_b, _) = init_git_ws();
    let shared_jdir = TempDir::new().unwrap();
    let model = "local-f12";
    let stub = OpenAiStub::start(vec![chat_ok(model, "workspace A secret output", 10, 5)]);

    let job_id = {
        let mut mcp_a = McpClient::spawn_native(ws_a.path(), shared_jdir.path(), stub.port, model, None);
        let acc = mcp_a.call_json("axon_phase", json!({
            "tasks": [{ "taskId": "t1", "prompt": "ws A task" }],
            "idempotencyKey": "idem:fault12:ws_a",
            "async": true
        }));
        let jid = acc["jobId"].as_str().unwrap().to_owned();
        let (_, term) = poll_async_to_terminal(&mut mcp_a, &jid);
        assert_eq!(term["status"], "completed_unverified");
        jid
    };

    let mut mcp_b = McpClient::spawn_native(ws_b.path(), shared_jdir.path(), stub.port, model, None);
    let rec_key = mcp_b.call_json("axon_status", json!({
        "reconcile": { "idempotencyKey": "idem:fault12:ws_a" }
    }));
    assert!(rec_key["reconciliation"].is_null(), "foreign key lookup leaked: {rec_key}");
    assert!(rec_key.get("synoeProjection").is_none() || rec_key["synoeProjection"].is_null());

    let rec_job = mcp_b.call_raw_marked("foreign_reconcile_job", "axon_status", json!({
        "reconcile": { "jobId": job_id }
    }));
    assert_eq!(rec_job["result"]["isError"], true, "foreign jobId reconcile must fail: {rec_job}");
    assert!(!rec_job.to_string().contains("workspace A secret output"));

    let poll_job = mcp_b.call_raw_marked("foreign_poll_job", "axon_job_status", json!({ "jobId": job_id }));
    assert_eq!(poll_job["result"]["isError"], true, "foreign axon_job_status must fail: {poll_job}");
    assert!(!poll_job.to_string().contains("workspace A secret output"));
}
