//! Wave 3 QA contract tests for Synoe Phase Execution (A1, A2, A4, A5).
//!
//! Drives real `axon mcp` subprocesses against isolated temporary Git repos / linked worktrees
//! and countable `127.0.0.1:0` loopback HTTP stubs. Zero external endpoints, zero host mutations.

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "QA")
        .env("GIT_AUTHOR_EMAIL", "qa@local")
        .env("GIT_COMMITTER_NAME", "QA")
        .env("GIT_COMMITTER_EMAIL", "qa@local")
        .args(args)
        .output()
        .expect("git run");
    assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).expect("utf8").trim().to_owned()
}

struct GitFixture {
    repo: TempDir,
    _wt_parent: TempDir,
    wt_path: PathBuf,
    head: String,
}

impl GitFixture {
    fn new() -> Self {
        let repo = TempDir::new().expect("repo tempdir");
        run_git(repo.path(), &["init", "-b", "main"]);
        fs::write(repo.path().join("a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        fs::write(repo.path().join("b.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
        fs::write(repo.path().join("other.rs"), "pub fn o() -> i32 { 0 }\n").unwrap();
        run_git(repo.path(), &["add", "."]);
        run_git(repo.path(), &["commit", "-m", "init"]);
        let head = run_git(repo.path(), &["rev-parse", "HEAD"]);
        let _wt_parent = TempDir::new().expect("wt parent");
        let wt_path = _wt_parent.path().join("linked-wt");
        run_git(repo.path(), &["worktree", "add", "-b", "wt-qa", wt_path.to_str().unwrap()]);
        Self { repo, _wt_parent, wt_path, head }
    }

    fn commit_in_wt(&self, rel: &str, body: &str) -> String {
        fs::write(self.wt_path.join(rel), body).unwrap();
        run_git(&self.wt_path, &["add", rel]);
        run_git(&self.wt_path, &["commit", "-m", "drift"]);
        run_git(&self.wt_path, &["rev-parse", "HEAD"])
    }
}

impl Drop for GitFixture {
    fn drop(&mut self) {
        let _ = Command::new("git")
            .current_dir(self.repo.path())
            .args(["worktree", "remove", "--force", self.wt_path.to_str().unwrap_or("")])
            .output();
    }
}

struct McpClient {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
    next_id: usize,
}

impl McpClient {
    fn spawn(extra_args: &[String]) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
        cmd.arg("mcp").args(extra_args);
        let mut child = cmd
            .env_remove("AXON_MCP_TOKEN")
            .env_remove("AXON_WORKER")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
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
            "params": { "protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": { "name": "qa", "version": "1" } }
        });
        writeln!(stdin, "{init}").expect("write init");
        stdin.flush().expect("flush init");
        let reply: Value = serde_json::from_str(&rx.recv_timeout(TIMEOUT).expect("init reply")).unwrap();
        assert_eq!(reply["result"]["protocolVersion"], "2025-11-25");
        Self { child, stdin: Some(stdin), rx, next_id: 2 }
    }

    fn call_raw(&mut self, name: &str, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call", "params": { "name": name, "arguments": args } });
        self.send_raw_line(&req.to_string())
    }

    fn call_json(&mut self, name: &str, args: Value) -> Value {
        let rpc = self.call_raw(name, args);
        assert_eq!(rpc["result"]["isError"], false, "unexpected tool error: {rpc}");
        let text = rpc["result"]["content"][0]["text"].as_str().expect("text");
        serde_json::from_str(text).expect("parse tool text json")
    }

    fn send_raw_line(&mut self, line: &str) -> Value {
        let stdin = self.stdin.as_mut().expect("stdin open");
        writeln!(stdin, "{line}").expect("write line");
        stdin.flush().expect("flush line");
        let resp = self.rx.recv_timeout(TIMEOUT).expect("rpc reply");
        serde_json::from_str(&resp).expect("parse rpc reply")
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_expect_startup_fail(extra_args: &[String]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_axon"))
        .arg("mcp")
        .args(extra_args)
        .env_remove("AXON_MCP_TOKEN")
        .env_remove("AXON_WORKER")
        .stdin(Stdio::null())
        .output()
        .expect("run axon mcp");
    assert!(!out.status.success(), "expected startup failure for {extra_args:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn now_sec() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn assert_no_host_path_or_secret(val: &Value, forbidden: &[&Path]) {
    let text = val.to_string();
    let lower = text.to_ascii_lowercase();
    for p in forbidden {
        let raw = p.display().to_string();
        let norm = raw.replace('\\', "/");
        assert!(!text.contains(&raw), "leaked raw host path `{raw}` in {text}");
        assert!(!text.contains(&norm), "leaked normalized host path `{norm}` in {text}");
    }
    for marker in ["sk-", "bearer ", "secret_", "x-api-key"] {
        assert!(!lower.contains(marker), "leaked secret marker `{marker}` in {text}");
    }
}

fn assert_handoff_invariants(proj: &Value, forbidden: &[&Path]) {
    assert_eq!(proj["schemaVersion"], "axon.handoff/1", "bad schemaVersion: {proj}");
    assert_eq!(proj["verified"], false, "verified must stay false: {proj}");
    assert_eq!(proj["independentReviewIssued"], false, "review must stay false: {proj}");
    assert_eq!(proj["autoMerged"], false, "autoMerged must stay false: {proj}");
    assert_no_host_path_or_secret(proj, forbidden);
}

#[test]
fn a1_status_binding_and_umbrella_worktree_startup_gates() {
    let umbrella = TempDir::new().unwrap();
    fs::create_dir_all(umbrella.path().join(".synoe")).unwrap();
    fs::write(umbrella.path().join(".synoe/projects.json"), r#"{"projects":[]}"#).unwrap();
    let umb_str = umbrella.path().display().to_string();
    let err1 = spawn_expect_startup_fail(&["--workspace".into(), umb_str.clone(), "--require-git-root".into()]);
    assert!(err1.contains("umbrella_root_forbidden"), "stderr: {err1}");
    let err2 = spawn_expect_startup_fail(&["--workspace".into(), umb_str, "--project".into(), "demo".into()]);
    assert!(err2.contains("umbrella_root_forbidden"), "stderr: {err2}");

    let fix = GitFixture::new();
    let err_main = spawn_expect_startup_fail(&[
        "--workspace".into(), fix.repo.path().display().to_string(), "--worktree-only".into(),
    ]);
    assert!(err_main.contains("worktree_required"), "stderr: {err_main}");

    let stub = OpenAiStub::start(vec![]);
    let jdir = TempDir::new().unwrap();
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/local-qa", stub.port),
        "--native-writer".into(), "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);
    let status = mcp.call_json("axon_status", json!({}));
    assert_no_host_path_or_secret(&status, &[fix.repo.path(), &fix.wt_path, jdir.path()]);
    let sb = &status["sessionBinding"];
    assert_eq!(sb["project"], "demo");
    assert_eq!(sb["gitRootVerified"], true);
    assert_eq!(sb["isUmbrellaRoot"], false);
    assert_eq!(sb["isLinkedWorktree"], true);
    assert_eq!(sb["rootFingerprint"].as_str().map(str::len), Some(64));
    assert_eq!(sb["commonDirFingerprint"].as_str().map(str::len), Some(64));
    assert_eq!(sb["initialHead"], fix.head);
    assert_eq!(sb["currentHead"], fix.head, "missing live currentHead: {sb}");
    assert_eq!(sb["headDrifted"], false, "missing live headDrifted: {sb}");
    assert_eq!(sb["workingTreeClean"], true, "missing live workingTreeClean: {sb}");
    assert!(!sb["authorizationScope"].is_null(), "missing authorizationScope: {sb}");
    assert_eq!(status["capabilities"]["contractVersion"], "axon.checked.phase/1");

    let new_head = fix.commit_in_wt("b.rs", "pub fn b() -> i32 { 22 }\n");
    let after = mcp.call_json("axon_status", json!({}));
    assert_eq!(after["sessionBinding"]["currentHead"], new_head);
    assert_eq!(after["sessionBinding"]["headDrifted"], true);
    assert_eq!(stub.count(), 0);
}

#[test]
fn a1_head_drift_expired_auth_and_root_override_stop_before_send() {
    let fix = GitFixture::new();
    let stub = OpenAiStub::start(vec![]);
    let jdir = TempDir::new().unwrap();
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/local-qa", stub.port),
        "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);

    // Caller root override fields must be rejected pre-send on both axon_phase and axon_dispatch.
    for key in ["workspaceKey", "repoRoot", "cwd", "worktreePath"] {
        let rep = mcp.call_json("axon_phase", json!({
            "tasks": [{ "taskId": "t1", "prompt": "check" }],
            key: "/tmp/other"
        }));
        assert_eq!(rep["reasonCode"], "root_override_forbidden", "key={key}: {rep}");
        assert_eq!(rep["synoeProjection"]["state"], "rejected_preflight");
        let disp = mcp.call_raw("axon_dispatch", json!({ "prompt": "check", key: "/tmp/other" }));
        assert_eq!(disp["result"]["isError"], true, "dispatch should reject {key}: {disp}");
    }

    // Expired request expiresAt <= now stops pre-send.
    let exp_rep = mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "check" }],
        "expiresAt": 1
    }));
    assert_eq!(exp_rep["reasonCode"], "authorization_expired");
    assert_eq!(exp_rep["synoeProjection"]["state"], "rejected_preflight");

    // HEAD drift after session start stops axon_phase and axon_dispatch pre-send.
    let _ = fix.commit_in_wt("b.rs", "pub fn b() -> i32 { 99 }\n");
    let drift_phase = mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "check" }]
    }));
    assert_eq!(drift_phase["reasonCode"], "baseline_head_mismatch");
    assert_eq!(drift_phase["synoeProjection"]["state"], "rejected_preflight");
    let drift_disp = mcp.call_raw("axon_dispatch", json!({ "prompt": "check" }));
    assert_eq!(drift_disp["result"]["isError"], true);
    assert!(drift_disp["result"]["content"][0]["text"].as_str().unwrap().contains("baseline_head_mismatch"));

    // Expired session --auth-expires-at stops pre-send.
    let fix2 = GitFixture::new();
    let mut expired_mcp = McpClient::spawn(&[
        "--workspace".into(), fix2.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/local-qa", stub.port),
        "--require-git-root".into(), "--auth-expires-at".into(), "1".into(),
    ]);
    let st = expired_mcp.call_json("axon_status", json!({}));
    assert_eq!(st["sessionBinding"]["authExpired"], true);
    let p_exp = expired_mcp.call_json("axon_phase", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }] }));
    assert_eq!(p_exp["reasonCode"], "authorization_expired");
    let d_exp = expired_mcp.call_raw("axon_dispatch", json!({ "prompt": "hi" }));
    assert_eq!(d_exp["result"]["isError"], true);
    assert_eq!(stub.count(), 0, "zero backend HTTP requests allowed across all preflight rejections");
}

#[test]
fn a2_contract_accepts_synoe_binding_and_auto_plan_enforces_free_pool() {
    let fix = GitFixture::new();
    let jdir = TempDir::new().unwrap();
    let model = "local-plan";
    let plan_out = json!({
        "tasks": [
            { "taskId": "w1", "role": "writer", "ownedFiles": ["a.rs"], "prompt": "update a.rs" },
            { "taskId": "w2", "role": "writer", "ownedFiles": ["b.rs"], "prompt": "update b.rs" }
        ],
        "maxCostTier": "free_pool",
        "maxRetries": 0
    })
    .to_string();
    let edit_a = json!({ "files": [{ "path": "a.rs", "content": "pub fn a() -> i32 { 10 }\n" }] }).to_string();
    let edit_b = json!({ "files": [{ "path": "b.rs", "content": "pub fn b() -> i32 { 20 }\n" }] }).to_string();
    let stub = OpenAiStub::start(vec![
        chat_ok(model, &plan_out, 50, 40),
        chat_ok(model, &edit_a, 30, 20),
        chat_ok(model, &edit_b, 30, 20),
    ]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--native-writer".into(), "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);
    let rep = mcp.call_json("axon_phase", json!({
        "mode": "plan",
        "goal": "update a.rs and b.rs independently",
        "acceptanceCriteria": ["both files updated cleanly"],
        "writableFiles": ["a.rs", "b.rs"],
        "maxCostTier": "free_pool",
        "project": "demo",
        "goalId": "goal_01",
        "runId": "run_abcd1234",
        "attemptId": "att-1",
        "epoch": 1,
        "expectedHead": fix.head,
        "idempotencyKey": "idem:a2:autoplan",
        "expiresAt": now_sec() + 3600,
        "async": false,
        "executionSource": "fixture"
    }));
    assert_eq!(rep["status"], "completed", "report: {rep}");
    assert_eq!(rep["planningMode"], "axon");
    assert_eq!(rep["costTier"], "free_pool");
    assert_eq!(rep["verified"], false);
    assert_eq!(rep["executionPath"], "direct_return");
    assert!(rep["jobId"].is_null());
    assert_eq!(rep["candidate"]["acceptableForPreaccept"], true, "candidate: {}", rep["candidate"]);
    assert_eq!(rep["candidate"]["assemblyMode"], "multi_worktree_assembled");
    assert_eq!(rep["candidate"]["branches"].as_array().unwrap().len(), 2);
    assert_eq!(rep["candidate"]["changedFiles"], json!(["a.rs", "b.rs"]));
    let proj = &rep["synoeProjection"];
    assert_handoff_invariants(proj, &[fix.repo.path(), &fix.wt_path, jdir.path()]);
    assert_eq!(proj["binding"]["project"], "demo");
    assert_eq!(proj["binding"]["goalId"], "goal_01");
    assert_eq!(proj["binding"]["runId"], "run_abcd1234");
    assert_eq!(proj["binding"]["attemptId"], "att-1");
    assert_eq!(proj["binding"]["epoch"], 1);
    assert_eq!(stub.count(), 3);
    assert!(run_git(&fix.wt_path, &["status", "--porcelain"]).is_empty());
    assert!(run_git(fix.repo.path(), &["status", "--porcelain"]).is_empty());
}

#[test]
fn a2_strict_preflight_refusals_and_raw_frame_validation() {
    let fix = GitFixture::new();
    let stub = OpenAiStub::start(vec![]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/local-ro", stub.port),
        "--require-git-root".into(), "--project".into(), "demo".into(),
    ]);

    let cases: &[(&str, Value, &str, Option<&str>)] = &[
        ("unknown", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "mysteryField": 1 }), "unknown_field", Some("mysteryField")),
        ("paid", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "maxCostTier": "paid" }), "cost_tier_forbidden", Some("maxCostTier")),
        ("hardcap", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "requireHardTokenCap": true }), "hard_token_cap_unsupported", Some("requireHardTokenCap")),
        ("writer_off", json!({ "mode": "plan", "goal": "g", "acceptanceCriteria": ["c"], "writableFiles": ["a.rs"] }), "writer_capability_disabled", None),
        ("bad_goal", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "goalId": "_bad" }), "invalid_field_value", Some("goalId")),
        ("bad_run", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "runId": "bad_1234" }), "invalid_field_value", Some("runId")),
        ("bad_att", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "attemptId": "a.b" }), "invalid_field_value", Some("attemptId")),
        ("bad_epoch", json!({ "tasks": [{ "taskId": "t1", "prompt": "hi" }], "epoch": 0 }), "invalid_field_value", Some("epoch")),
    ];
    for (label, payload, code, expected_field) in cases {
        let rep = mcp.call_json("axon_phase", payload.clone());
        assert_eq!(rep["reasonCode"], *code, "case {label}: {rep}");
        assert_eq!(rep["synoeProjection"]["state"], "rejected_preflight", "case {label}: {rep}");
        assert_eq!(rep["acceptableForPreaccept"], false);
        if let Some(f) = expected_field {
            let fields = rep["rejectedFields"].as_array().expect("rejectedFields");
            assert!(fields.iter().any(|v| v == f), "case {label} missing {f}: {rep}");
        } else {
            let unsup = rep["unsupportedConstraints"].as_array().expect("unsupportedConstraints");
            assert!(!unsup.is_empty(), "case {label} empty unsupportedConstraints: {rep}");
        }
    }

    // Duplicate JSON key in raw JSON-RPC frame -> -32600.
    let dup = mcp.send_raw_line(
        r#"{"jsonrpc":"2.0","id":900,"method":"tools/call","params":{"name":"axon_phase","arguments":{"tasks":[{"taskId":"t1","prompt":"x"}],"maxCostTier":"free_pool","maxCostTier":"paid"}}}"#,
    );
    assert_eq!(dup["error"]["code"], -32600, "dup key frame: {dup}");

    // Non-finite number and malformed JSON -> -32700.
    let nan = mcp.send_raw_line(
        r#"{"jsonrpc":"2.0","id":901,"method":"tools/call","params":{"name":"axon_phase","arguments":{"epoch":NaN}}}"#,
    );
    assert_eq!(nan["error"]["code"], -32700, "NaN frame: {nan}");
    let malformed = mcp.send_raw_line("{not valid json");
    assert_eq!(malformed["error"]["code"], -32700, "malformed frame: {malformed}");
    assert_eq!(stub.count(), 0, "all strict contract & framing rejections must make 0 backend calls");
}

#[test]
fn a4_native_writer_candidate_evidence_and_no_repo_mutation() {
    let fix = GitFixture::new();
    let jdir = TempDir::new().unwrap();
    let model = "local-writer";
    let main_idx_before = fs::read(fix.repo.path().join(".git").join("index")).unwrap();
    let wt_idx_path = PathBuf::from(run_git(&fix.wt_path, &["rev-parse", "--git-path", "index"]));
    let wt_idx_abs = if wt_idx_path.is_absolute() { wt_idx_path } else { fix.wt_path.join(wt_idx_path) };
    let wt_idx_before = fs::read(&wt_idx_abs).unwrap();

    let edit = json!({ "files": [{ "path": "a.rs", "content": "pub fn a() -> i32 { 777 }\n" }] }).to_string();
    let stub = OpenAiStub::start(vec![chat_ok(model, &edit, 45, 25)]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--native-writer".into(), "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);
    let rep = mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "w1", "role": "writer", "ownedFiles": ["a.rs"], "prompt": "set a() to 777" }],
        "project": "demo", "goalId": "goal_a4", "runId": "run_a4test", "attemptId": "att-1",
        "epoch": 1, "expectedHead": fix.head, "idempotencyKey": "idem:a4:writer"
    }));
    assert_eq!(rep["status"], "completed", "report: {rep}");
    assert_eq!(rep["acceptableForPreaccept"], true, "report: {rep}");
    let cand = &rep["candidate"];
    assert_eq!(cand["baseHead"], fix.head);
    assert_eq!(cand["candidateCommit"].as_str().map(str::len), Some(40));
    assert_eq!(cand["candidateTree"].as_str().map(str::len), Some(40));
    assert_eq!(cand["diffSha256"].as_str().map(str::len), Some(64));
    assert!(cand["diffBytes"].as_u64().unwrap_or(0) > 0);
    assert_eq!(cand["changedFiles"], json!(["a.rs"]));
    assert_eq!(cand["worktreeFingerprint"].as_str().map(str::len), Some(64));
    assert_eq!(cand["acceptableForPreaccept"], true);

    assert_eq!(rep["executorSummary"]["workerModels"], json!([model]));
    let attempts = rep["attempts"].as_array().expect("attempts");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0]["model"], model);
    assert_eq!(attempts[0]["status"], "completed");
    assert_eq!(attempts[0]["tokens"], 70);

    let ev = &rep["testEvidence"];
    assert_eq!(ev["allPassed"], true, "evidence: {ev}");
    assert_eq!(ev["phaseChecksPassed"], true, "evidence: {ev}");
    assert_eq!(ev["projectTestsExecuted"], false, "evidence: {ev}");
    assert!(ev["projectTestsPassed"].is_null(), "evidence: {ev}");
    assert_eq!(ev["hasUnverifiedItems"], true, "evidence: {ev}");
    let ev_items = ev["items"].as_array().unwrap();
    assert!(ev_items.iter().any(|i| i["name"] == "writer_scope_and_candidate" && i["evidenceKind"] == "phase_check" && i["status"] == "passed"));
    assert!(ev_items.iter().any(|i| i["name"] == "project_tests" && i["evidenceKind"] == "project_test" && i["status"] == "not_run" && i["source"] == "not_run"));

    assert_eq!(main_idx_before, fs::read(fix.repo.path().join(".git").join("index")).unwrap());
    assert_eq!(wt_idx_before, fs::read(&wt_idx_abs).unwrap());
    assert!(run_git(fix.repo.path(), &["status", "--porcelain"]).is_empty());
    assert!(run_git(&fix.wt_path, &["status", "--porcelain"]).is_empty());

    // Reconciling completed writer phase via axon_status preserves candidate & acceptableForPreaccept.
    let rec_status = mcp.call_json("axon_status", json!({ "reconcile": { "idempotencyKey": "idem:a4:writer" } }));
    let rec_proj = &rec_status["synoeProjection"];
    assert_handoff_invariants(rec_proj, &[fix.repo.path(), &fix.wt_path, jdir.path()]);
    assert_eq!(rec_proj["candidate"]["acceptableForPreaccept"], true, "reconciled proj: {rec_proj}");
    assert_eq!(rec_proj["acceptableForPreaccept"], true, "reconciled proj: {rec_proj}");
}

#[test]
fn a4_fail_closed_acceptability_counterexamples() {
    let fix = GitFixture::new();
    let model = "local-writer";

    // 1) Native: truncated (finish_reason=length), model mismatch, empty/no-op edit, out-of-bounds edit.
    let noop_edit = json!({ "files": [{ "path": "a.rs", "content": "pub fn a() -> i32 { 1 }\n" }] }).to_string();
    let oob_edit = json!({ "files": [{ "path": "other.rs", "content": "pub fn o() -> i32 { 9 }\n" }] }).to_string();
    let stub = OpenAiStub::start(vec![
        StubReply::JsonOk(json!({
            "model": model,
            "choices": [{ "finish_reason": "length", "message": { "role": "assistant", "content": "cut" } }],
            "usage": { "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15 }
        })),
        chat_ok("wrong-model", "ok text", 10, 5),
        chat_ok(model, &noop_edit, 10, 5),
        chat_ok(model, &oob_edit, 10, 5),
    ]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--native-writer".into(),
    ]);
    for (label, task) in [
        ("truncated", json!({ "taskId": "t1", "prompt": "hi" })),
        ("model_mismatch", json!({ "taskId": "t2", "prompt": "hi" })),
        ("empty_worktree", json!({ "taskId": "t3", "role": "writer", "ownedFiles": ["a.rs"], "prompt": "edit" })),
        ("out_of_bounds", json!({ "taskId": "t4", "role": "writer", "ownedFiles": ["a.rs"], "prompt": "edit" })),
    ] {
        let rep = mcp.call_json("axon_phase", json!({ "tasks": [task], "maxRetries": 0 }));
        assert_eq!(rep["acceptableForPreaccept"], false, "{label}: {rep}");
        assert!(!rep["rejectionReasons"].as_array().unwrap().is_empty(), "{label}: {rep}");
    }

    // 2) External pool: wrong role & truncated fullTextTruncated receipt.
    let seq = Arc::new(AtomicUsize::new(0));
    let seq_bg = Arc::clone(&seq);
    let pool_stub = PoolStub::start(move |req| {
        let tool = req["params"]["name"].as_str().unwrap_or("");
        match tool {
            "axon_status" => Some(json!({ "ok": true, "pool": { "summary": { "readyForDispatch": true, "freeReadonlyIdle": 1, "freeWriterIdle": 1, "exactModelLock": true } } })),
            "axon_dispatch" => {
                let n = seq_bg.fetch_add(1, Ordering::SeqCst);
                Some(json!({ "ok": true, "jobId": format!("ext_{n}") }))
            }
            "axon_job_status" => {
                let jid = req["params"]["arguments"]["jobId"].as_str().unwrap_or("");
                let result = if jid == "ext_0" {
                    json!({ "ok": true, "role": "readonly", "fullText": "wrong role", "worktree": { "ok": true, "hasChanges": true, "worktreePath": "wt", "changedFiles": ["a.rs"] } })
                } else {
                    json!({ "ok": true, "role": "readonly", "fullText": "cut", "fullTextTruncated": true })
                };
                Some(json!({ "ok": true, "job": { "jobId": jid, "status": "completed", "result": result } }))
            }
            _ => None,
        }
    });
    let mut ext_mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--pool-port".into(), pool_stub.port.to_string(),
        "--allow-writer".into(),
    ]);
    let wrong_role = ext_mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "w1", "role": "writer", "ownedFiles": ["a.rs"], "prompt": "edit" }],
        "maxRetries": 0
    }));
    assert_eq!(wrong_role["acceptableForPreaccept"], false, "wrong_role: {wrong_role}");
    assert!(!wrong_role["rejectionReasons"].as_array().unwrap().is_empty());

    let trunc_ext = ext_mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "r1", "prompt": "read" }],
        "maxRetries": 0
    }));
    assert_eq!(trunc_ext["acceptableForPreaccept"], false, "trunc_ext: {trunc_ext}");
    assert!(!trunc_ext["rejectionReasons"].as_array().unwrap().is_empty());
}

#[test]
fn a5_handoff_projection_lifecycle_and_redaction() {
    let fix = GitFixture::new();
    let jdir = TempDir::new().unwrap();
    let model = "local-a5";
    let stub = OpenAiStub::start(vec![
        StubReply::DelayedJsonOk(Duration::from_millis(600), json!({
            "model": model,
            "choices": [{ "finish_reason": "stop", "message": { "role": "assistant", "content": "analysis complete" } }],
            "usage": { "prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30 }
        })),
        StubReply::DropAfterRead,
    ]);
    let mut mcp = McpClient::spawn(&[
        "--workspace".into(), fix.wt_path.display().to_string(),
        "--free-model".into(), format!("{}/{model}", stub.port),
        "--require-git-root".into(), "--worktree-only".into(),
        "--project".into(), "demo".into(), "--expected-head".into(), fix.head.clone(),
        "--journal-dir".into(), jdir.path().display().to_string(),
    ]);
    let forbidden = [fix.repo.path(), fix.wt_path.as_path(), jdir.path()];

    // 1. accepted state from async axon_phase
    let acc = mcp.call_json("axon_phase", json!({
        "tasks": [{ "taskId": "t1", "prompt": "inspect code" }],
        "async": true, "idempotencyKey": "idem:a5:async", "project": "demo", "goalId": "goal_a5"
    }));
    assert_eq!(acc["status"], "accepted");
    let job_id = acc["jobId"].as_str().expect("real jobId").to_owned();
    assert_eq!(acc["synoeProjection"]["state"], "accepted");
    assert_handoff_invariants(&acc["synoeProjection"], &forbidden);

    // 2. running state from axon_job_status and axon_status({ reconcile })
    thread::sleep(Duration::from_millis(80));
    let running_job = mcp.call_json("axon_job_status", json!({ "jobId": job_id }));
    assert!(matches!(running_job["status"].as_str(), Some("accepted" | "running")), "running_job: {running_job}");
    assert!(running_job.get("synoeProjection").is_some_and(Value::is_object), "running axon_job_status missing synoeProjection: {running_job}");
    assert_handoff_invariants(&running_job["synoeProjection"], &forbidden);

    let running_rec = mcp.call_json("axon_status", json!({ "reconcile": { "idempotencyKey": "idem:a5:async" } }));
    assert!(matches!(running_rec["synoeProjection"]["state"].as_str(), Some("accepted" | "running")), "running_rec: {running_rec}");
    assert_handoff_invariants(&running_rec["synoeProjection"], &forbidden);

    // 3. completed_unverified state once finished
    let mut final_job = Value::Null;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let poll = mcp.call_json("axon_job_status", json!({ "jobId": job_id }));
        if poll["status"] == "completed_unverified" {
            final_job = poll;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(final_job["status"], "completed_unverified", "timed out waiting for async completion");
    assert_eq!(final_job["synoeProjection"]["state"], "completed_unverified");
    assert_handoff_invariants(&final_job["synoeProjection"], &forbidden);

    let done_rec = mcp.call_json("axon_status", json!({ "reconcile": { "jobId": job_id } }));
    assert_eq!(done_rec["synoeProjection"]["state"], "completed_unverified");
    assert_handoff_invariants(&done_rec["synoeProjection"], &forbidden);

    // 4. dispatch_unknown state via DropAfterRead
    let unk = mcp.call_json("axon_phase", json!({
        "mode": "plan", "goal": "drop test", "acceptanceCriteria": ["ok"],
        "maxRetries": 0, "idempotencyKey": "idem:a5:unknown"
    }));
    assert_eq!(unk["synoeProjection"]["state"], "dispatch_unknown", "unk: {unk}");
    assert_handoff_invariants(&unk["synoeProjection"], &forbidden);
    let unk_rec = mcp.call_json("axon_status", json!({ "reconcile": { "idempotencyKey": "idem:a5:unknown" } }));
    assert_eq!(unk_rec["synoeProjection"]["state"], "dispatch_unknown", "unk_rec: {unk_rec}");
    assert_handoff_invariants(&unk_rec["synoeProjection"], &forbidden);
}
