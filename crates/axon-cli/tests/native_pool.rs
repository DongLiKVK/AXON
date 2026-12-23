//! End-to-end black-box integration test for `axon mcp` native free-model pool.

use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::TempDir;

const MOCK_REPLY: &str = r#"{"choices":[{"message":{"content":"fixture answer\nEvidence: sample.rs:1: pub const SENTINEL: &str = \"marker-123\";"},"finish_reason":"stop"}]}"#;

struct RecordedRequest {
    method: String,
    path: String,
    raw: String,
    body: String,
}

struct MockModelServer {
    port: u16,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockModelServer {
    fn start() -> Self {
        Self::start_with_replies(vec![MOCK_REPLY.to_owned()])
    }

    fn start_with_replies(replies: Vec<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock model listener");
        listener
            .set_nonblocking(true)
            .expect("set listener nonblocking");
        let port = listener.local_addr().expect("listener local_addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let replies = Arc::new(Mutex::new(VecDeque::from(replies)));
        let stop = Arc::new(AtomicBool::new(false));
        let reqs_bg = Arc::clone(&requests);
        let replies_bg = Arc::clone(&replies);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(20);
            while !stop_bg.load(Ordering::Acquire) && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let reply = replies_bg
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(|| MOCK_REPLY.to_owned());
                        if let Some(req) = handle_client(&mut stream, &reply) {
                            reqs_bg.lock().unwrap().push(req);
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> Vec<RecordedRequest> {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        self.requests.lock().unwrap().drain(..).collect()
    }
}

impl Drop for MockModelServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_client(stream: &mut TcpStream, mock_reply: &str) -> Option<RecordedRequest> {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let mut header_end = None;
    let mut content_len = 0usize;
    let mut chunked = false;

    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if header_end.is_none()
                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let end = pos + 4;
                    header_end = Some(end);
                    let headers = String::from_utf8_lossy(&buf[..pos]);
                    for line in headers.lines().skip(1) {
                        if let Some((k, v)) = line.split_once(':') {
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                content_len = v.trim().parse::<usize>().unwrap_or(0);
                            } else if k.trim().eq_ignore_ascii_case("transfer-encoding")
                                && v.to_ascii_lowercase().contains("chunked")
                            {
                                chunked = true;
                            }
                        }
                    }
                }
                if let Some(end) = header_end {
                    if chunked {
                        if buf[end..].windows(5).any(|w| w == b"0\r\n\r\n") {
                            break;
                        }
                    } else if buf.len() >= end + content_len {
                        break;
                    }
                }
            }
            Err(err)
                if err.kind() == ErrorKind::WouldBlock || err.kind() == ErrorKind::TimedOut =>
            {
                break;
            }
            Err(_) => return None,
        }
    }

    let end = header_end?;
    let raw = String::from_utf8_lossy(&buf).into_owned();
    let header_str = String::from_utf8_lossy(&buf[..end]);
    let mut parts = header_str.lines().next()?.split_whitespace();
    let method = parts.next()?.to_owned();
    let path = parts.next()?.to_owned();
    let body_slice = if chunked {
        &buf[end..]
    } else {
        &buf[end..buf.len().min(end + content_len)]
    };
    let body = String::from_utf8_lossy(body_slice).into_owned();

    let response = if method == "POST" && path == "/v1/chat/completions" {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            mock_reply.len(),
            mock_reply
        )
    } else {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
    };
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();

    Some(RecordedRequest {
        method,
        path,
        raw,
        body,
    })
}

struct ChildGuard(Child);

impl ChildGuard {
    fn wait_with_timeout(&mut self, timeout: Duration) -> ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.0.try_wait().expect("poll axon mcp exit") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "axon mcp did not exit after stdin EOF"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn rpc_call(
    stdin: &mut impl Write,
    lines: &mpsc::Receiver<String>,
    id: u64,
    method: &str,
    params: Value,
) -> Value {
    let req = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    writeln!(stdin, "{req}").expect("write json-rpc request");
    stdin.flush().expect("flush json-rpc request");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .expect("timed out waiting for json-rpc response");
        let line = lines
            .recv_timeout(remaining)
            .expect("json-rpc stdout closed or timed out");
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: Value = serde_json::from_str(trimmed).expect("parse json-rpc response");
        if msg.get("id") == Some(&json!(id)) {
            assert!(
                msg.get("error").is_none() || msg["error"].is_null(),
                "unexpected json-rpc error for {method}: {msg}"
            );
            return msg;
        }
    }
}

fn tool_call(
    stdin: &mut impl Write,
    lines: &mpsc::Receiver<String>,
    id: u64,
    name: &str,
    arguments: Value,
) -> Value {
    let resp = rpc_call(
        stdin,
        lines,
        id,
        "tools/call",
        json!({ "name": name, "arguments": arguments }),
    );
    assert_ne!(
        resp["result"].get("isError"),
        Some(&Value::Bool(true)),
        "tool {name} returned isError=true: {resp}"
    );
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .expect("result.content[0].text string");
    serde_json::from_str(text).expect("parse result.content[0].text JSON")
}

#[test]
fn native_pool_mcp_end_to_end() {
    let server = MockModelServer::start();
    let workspace = TempDir::new().expect("create workspace tempdir");
    let board_dir = TempDir::new().expect("create board tempdir");

    fs::write(
        workspace.path().join("sample.rs"),
        "pub const SENTINEL: &str = \"marker-123\";\n",
    )
    .expect("write sample.rs");

    let child = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args([
            "mcp",
            "--workspace",
            workspace.path().to_str().unwrap(),
            "--free-model",
            &format!("{}/local-test", server.port),
            "--board-dir",
            board_dir.path().to_str().unwrap(),
        ])
        .env_remove("AXON_WORKER")
        .env("AXON_MCP_TOKEN", "do-not-forward")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn axon mcp");
    let mut guard = ChildGuard(child);

    let mut stdin = guard.0.stdin.take().expect("take stdin");
    let stdout = guard.0.stdout.take().expect("take stdout");
    let stderr = guard.0.stderr.take().expect("take stderr");

    let (tx, rx) = mpsc::channel();
    let stdout_handle = thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let stderr_handle = thread::spawn(move || {
        let mut buf = String::new();
        let _ = BufReader::new(stderr).read_to_string(&mut buf);
        buf
    });

    let init = rpc_call(
        &mut stdin,
        &rx,
        1,
        "initialize",
        json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": { "name": "native-pool-test", "version": "0.1.0" }
        }),
    );
    assert!(
        init["result"].is_object(),
        "expected initialize result: {init}"
    );

    let status = tool_call(&mut stdin, &rx, 2, "axon_status", json!({}));
    assert_eq!(status["mode"], "native", "unexpected axon_status: {status}");
    assert_eq!(status["configuredSlots"], 1);
    assert_eq!(status["freeWriterIdle"], 0);
    let page = fs::read_dir(board_dir.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let initial = fs::read_to_string(&page).unwrap();
    assert!(initial.contains("会话监控") && initial.contains("http-equiv=\"refresh\""));

    let dispatch = tool_call(
        &mut stdin,
        &rx,
        3,
        "axon_dispatch",
        json!({
            "prompt": "review-sentinel",
            "query": "marker-123",
            "files": ["sample.rs"]
        }),
    );
    let job_id = dispatch["jobId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .expect("non-empty jobId")
        .to_owned();
    let live = fs::read_to_string(&page).unwrap();
    assert!(live.contains("执行中") && live.contains("本机模型"));
    assert!(!live.contains("review-sentinel") && !live.contains("marker-123"));
    let busy = tool_call(&mut stdin, &rx, 100, "axon_status", json!({}));
    assert_eq!(busy["freeReadonlyIdle"], 0);
    assert_eq!(busy["readyForDispatch"], false);

    let poll_deadline = Instant::now() + Duration::from_secs(10);
    let mut req_id = 4u64;
    let completed = loop {
        let job = tool_call(
            &mut stdin,
            &rx,
            req_id,
            "axon_job_status",
            json!({ "jobId": job_id }),
        );
        req_id += 1;
        match job["status"].as_str() {
            Some("completed") => break job,
            Some("failed" | "error" | "cancelled" | "needs_evidence") => {
                panic!("job terminated unexpectedly: {job}")
            }
            _ => {
                assert!(
                    Instant::now() < poll_deadline,
                    "timed out polling axon_job_status: {job}"
                );
                thread::sleep(Duration::from_millis(25));
            }
        }
    };

    assert_eq!(completed["status"], "completed");
    assert_eq!(
        completed["verified"], false,
        "expected verified:false: {completed}"
    );
    assert!(
        completed["output"]
            .as_str()
            .is_some_and(|s| s.contains("fixture answer")),
        "unexpected output: {completed}"
    );
    assert_eq!(
        completed["usage"]["costKnown"], false,
        "expected usage.costKnown=false: {completed}"
    );

    let done = tool_call(&mut stdin, &rx, req_id, "axon_status", json!({}));
    assert_eq!(done["freeReadonlyIdle"], 1);
    for expected_review in 1..=3u64 {
        let replay = tool_call(
            &mut stdin,
            &rx,
            req_id + expected_review,
            "axon_job_status",
            json!({"jobId": job_id}),
        );
        assert_eq!(replay["jobId"], job_id);
        assert_eq!(replay["status"], "completed");
        assert_eq!(replay["verified"], false);
        assert_eq!(replay["receiptState"], "claimed");
        assert_eq!(replay["alreadyClaimed"], true);
        assert_eq!(replay["outputOmitted"], true);
        assert_eq!(replay["reviewCount"], expected_review);
        assert!(
            replay.get("output").is_none(),
            "replay must omit full output: {replay}"
        );
    }
    let unknown = rpc_call(
        &mut stdin,
        &rx,
        req_id + 4,
        "tools/call",
        json!({"name":"axon_job_status","arguments":{"jobId":"foreign-job-id"}}),
    );
    assert_eq!(unknown["result"]["isError"], true);
    assert!(
        unknown["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("never submitted in this session")
    );
    drop(stdin);
    let exit_status = guard.wait_with_timeout(Duration::from_secs(10));
    let _ = stdout_handle.join();
    let stderr_text = stderr_handle.join().unwrap_or_default();
    assert!(
        exit_status.success(),
        "axon mcp exited with {exit_status}, stderr={stderr_text}"
    );

    let requests = server.finish();
    assert_eq!(
        requests.len(),
        1,
        "expected exactly 1 model request, got {}",
        requests.len()
    );
    let req = &requests[0];
    assert_eq!(req.method, "POST");
    assert_eq!(req.path, "/v1/chat/completions");
    assert!(
        !req.path.contains("/mcp"),
        "request must not hit legacy /mcp: {}",
        req.path
    );
    assert!(
        !req.raw.contains("do-not-forward"),
        "AXON_MCP_TOKEN must not be forwarded"
    );
    assert!(
        req.body.contains("marker-123"),
        "model request missing source marker-123: {}",
        req.body
    );
    assert!(
        req.body.contains("review-sentinel"),
        "model request missing prompt review-sentinel: {}",
        req.body
    );

    let html_files: Vec<_> = fs::read_dir(board_dir.path())
        .expect("read board_dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.is_file() && path.extension().and_then(|ext| ext.to_str()) == Some("html")
        })
        .collect();
    assert_eq!(
        html_files.len(),
        1,
        "expected 1 .html file directly in board_dir, found {html_files:?}"
    );
    let html = fs::read_to_string(&html_files[0]).expect("read board html");
    assert!(html.contains("会话快照") && html.contains("已收回执"));
    assert!(!html.contains("http-equiv=\"refresh\"") && !html.contains(&job_id));
    assert!(!html.is_empty(), "board html must not be empty");
    assert!(
        !html.contains("review-sentinel"),
        "board html must not contain prompt"
    );
    assert!(
        !html.contains("marker-123"),
        "board html must not contain source code"
    );
    assert!(
        !html.contains("fixture answer"),
        "board html must not contain raw model reply"
    );
    assert!(
        !html.to_ascii_lowercase().contains("<script"),
        "board html must not contain <script"
    );
}

#[test]
fn native_pool_phase_goal_plans_then_runs_the_generated_dag() {
    let planner = r#"{"tasks":[{"taskId":"inspect","prompt":"native planned inspect","files":["sample.rs"]},{"taskId":"summarize","prompt":"native planned summarize","dependsOn":["inspect"]}],"maxCostTier":"free_pool","maxRetries":0}"#;
    let server = MockModelServer::start_with_replies(vec![
        format!(r#"{{"choices":[{{"message":{{"role":"assistant","content":{planner:?}}},"finish_reason":"stop"}}]}}"#),
        r#"{"choices":[{"message":{"role":"assistant","content":"native inspect\nEvidence: sample.rs:1: pub const SENTINEL: &str = \"marker-123\";"},"finish_reason":"stop"}]}"#.to_owned(),
        r#"{"choices":[{"message":{"role":"assistant","content":"native summary"},"finish_reason":"stop"}]}"#.to_owned(),
    ]);
    let workspace = TempDir::new().expect("create workspace tempdir");
    fs::write(
        workspace.path().join("sample.rs"),
        "pub const SENTINEL: &str = \"marker-123\";\n",
    )
    .expect("write sample.rs");

    let child = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args([
            "mcp",
            "--workspace",
            workspace.path().to_str().unwrap(),
            "--free-model",
            &format!("{}/local-test", server.port),
        ])
        .env_remove("AXON_WORKER")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn axon mcp");
    let mut guard = ChildGuard(child);
    let mut stdin = guard.0.stdin.take().expect("take stdin");
    let stdout = guard.0.stdout.take().expect("take stdout");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let init = rpc_call(
        &mut stdin,
        &rx,
        1,
        "initialize",
        json!({"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"native-phase","version":"1"}}),
    );
    assert!(init["result"].is_object());
    let report = tool_call(
        &mut stdin,
        &rx,
        2,
        "axon_phase",
        json!({
            "goal":"native phase goal",
            "acceptanceCriteria":["Keep marker evidence"],
            "contextFiles":["sample.rs"],
            "maxTasks":2,
            "maxRetries":0
        }),
    );
    assert_eq!(
        report["status"], "completed",
        "native phase report: {report}"
    );
    assert_eq!(report["planningMode"], "axon");
    assert_eq!(report["tasks"][1]["output"], "native summary");
    assert_eq!(report["verified"], false);
    drop(stdin);
    assert!(guard.wait_with_timeout(Duration::from_secs(10)).success());
    let requests = server.finish();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].body.contains("native phase goal"));
    assert!(requests[1].body.contains("native planned inspect"));
    assert!(requests[2].body.contains("native planned summarize"));
}

#[test]
fn slot_config_is_bounded_and_mutually_exclusive() {
    let workspace = TempDir::new().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_axon"))
            .env_remove("AXON_WORKER")
            .args(["mcp", "--workspace"])
            .arg(workspace.path())
            .arg("--config")
            .args(args)
            .output()
            .unwrap()
    };
    let valid = run(&[
        "--free-model",
        "8000/org/model",
        "--free-model",
        "8001/b",
        "--board-dir",
        ".",
    ]);
    assert!(valid.status.success());
    let config: Value = serde_json::from_slice(&valid.stdout).unwrap();
    let args = config["mcpServers"]["axon"]["args"].as_array().unwrap();
    assert!(args.contains(&json!("8000/org/model")) && args.contains(&json!("8001/b")));
    assert!(args.contains(&json!("--board-dir")));
    for bad in [
        vec!["--free-model", "8000/x", "--pool-port", "4770"],
        vec!["--free-model", "8000/x", "--worker"],
        vec!["--free-model", "8000/x", "--allow-writer"],
        vec!["--free-model", "8000/x", "--free-model", "8000/y"],
        vec!["--free-model", "4770/x"],
        vec!["--free-model", "0/x"],
        vec!["--free-model", "invalid-private-input"],
        vec!["--free-model", "8080/"],
        vec!["--free-model", "8080/invalid-private-input name"],
        vec![
            "--free-model",
            "1/x",
            "--free-model",
            "2/x",
            "--free-model",
            "3/x",
            "--free-model",
            "4/x",
            "--free-model",
            "5/x",
            "--free-model",
            "6/x",
            "--free-model",
            "7/x",
            "--free-model",
            "8/x",
            "--free-model",
            "9/x",
        ],
    ] {
        let out = run(&bad);
        assert!(!out.status.success() && out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("invalid-private-input"));
    }
}

#[test]
fn two_slots_dispatch_independently_and_reject_excess_or_writer_work() {
    let a = MockModelServer::start();
    let b = MockModelServer::start();
    let root = TempDir::new().unwrap();
    fs::write(root.path().join("sample.rs"), "fn unrelated() {}").unwrap();
    let boards = TempDir::new().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_axon"))
        .args(["mcp", "--workspace"])
        .arg(root.path())
        .arg("--board-dir")
        .arg(boards.path())
        .args([
            "--free-model",
            &format!("{}/first", a.port),
            "--free-model",
            &format!("{}/second", b.port),
        ])
        .env_remove("AXON_WORKER")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard(child);
    let mut input = guard.0.stdin.take().unwrap();
    let output = guard.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            tx.send(line.unwrap()).unwrap();
        }
    });
    rpc_call(&mut input, &rx, 1, "initialize", json!({}));
    let one = tool_call(&mut input, &rx, 2, "axon_dispatch", json!({"prompt":"one"}));
    let two = tool_call(
        &mut input,
        &rx,
        3,
        "axon_dispatch",
        json!({"prompt":"two","files":["sample.rs"]}),
    );
    assert_eq!(one["model"], "first");
    assert_eq!(two["model"], "second");
    assert_ne!(one["jobId"], two["jobId"]);
    for args in [
        json!({"prompt":"overflow"}),
        json!({"prompt":"write","role":"writer","ownedFiles":["x"]}),
    ] {
        let denial = rpc_call(
            &mut input,
            &rx,
            4,
            "tools/call",
            json!({"name":"axon_dispatch","arguments":args}),
        );
        assert_eq!(denial["result"]["isError"], true);
    }
    for (job, expected) in [(two, "needs_evidence"), (one, "completed")] {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let receipt = tool_call(
                &mut input,
                &rx,
                5,
                "axon_job_status",
                json!({"jobId":job["jobId"]}),
            );
            if receipt["status"] != "running" {
                assert_eq!(receipt["status"], expected);
                assert_eq!(receipt["verified"], false);
                assert_eq!(receipt["model"], job["model"]);
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
    }
    drop(input);
    assert!(guard.wait_with_timeout(Duration::from_secs(5)).success());
    reader.join().unwrap();
    assert_eq!(a.finish().len(), 1);
    assert_eq!(b.finish().len(), 1);
    let page = fs::read_dir(boards.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let html = fs::read_to_string(page).unwrap();
    assert!(html.contains("待补证") && html.contains("引用缺失"));
    assert!(!html.contains("marker-123") && !html.contains("unrelated"));
}

#[test]
fn round4_native_parity_review_isolation_and_evidence() {
    let server = MockModelServer::start_with_replies(vec![
        r#"{"choices":[{"message":{"role":"assistant","content":"直接分析完成\nEvidence: downstream.rs:2:     let 下游中文 = 42;"},"finish_reason":"stop"}]}"#.to_owned(),
        r#"{"choices":[{"message":{"role":"assistant","content":"上游分析完成\nEvidence: upstream.rs:1:     let 上游中文 = 1;"},"finish_reason":"stop"}]}"#.to_owned(),
        r#"{"choices":[{"message":{"role":"assistant","content":"核实下游\nEvidence: downstream.rs:2:     let 下游中文 = 42;"},"finish_reason":"stop"}]}"#.to_owned(),
        r#"{"choices":[{"message":{"role":"assistant","content":"复用上游\nEvidence: upstream.rs:1:     let 上游中文 = 1;"},"finish_reason":"stop"}]}"#.to_owned(),
        r#"{"choices":[{"message":{"role":"assistant","content":"空白引用\nEvidence:"},"finish_reason":"stop"}]}"#.to_owned(),
    ]);
    let workspace = TempDir::new().unwrap();
    fs::write(
        workspace.path().join("upstream.rs"),
        "    let 上游中文 = 1;\n",
    )
    .unwrap();
    fs::write(
        workspace.path().join("downstream.rs"),
        "fn check() {\n    let 下游中文 = 42;\n}\n",
    )
    .unwrap();

    let spawn_session = |port: u16, ws: &std::path::Path| {
        let child = Command::new(env!("CARGO_BIN_EXE_axon"))
            .args([
                "mcp",
                "--workspace",
                ws.to_str().unwrap(),
                "--free-model",
                &format!("{port}/local-parity"),
            ])
            .env_remove("AXON_WORKER")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut guard = ChildGuard(child);
        let stdin = guard.0.stdin.take().unwrap();
        let stdout = guard.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        (guard, stdin, rx)
    };

    let (mut guard_a, mut stdin_a, rx_a) = spawn_session(server.port, workspace.path());
    let (mut guard_b, mut stdin_b, rx_b) = spawn_session(server.port, workspace.path());
    rpc_call(&mut stdin_a, &rx_a, 1, "initialize", json!({}));
    rpc_call(&mut stdin_b, &rx_b, 1, "initialize", json!({}));

    let wait_done = |stdin: &mut std::process::ChildStdin,
                     rx: &mpsc::Receiver<String>,
                     job_id: &str,
                     id_base: u64| {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut next = id_base;
        loop {
            let v = tool_call(stdin, rx, next, "axon_job_status", json!({"jobId": job_id}));
            next += 1;
            if v["status"] != "running" {
                return (v, next);
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(15));
        }
    };

    // 1. Direct task with indented CJK excerpt -> fresh + 3 claimed reviews.
    let disp = tool_call(
        &mut stdin_a,
        &rx_a,
        2,
        "axon_dispatch",
        json!({"prompt": "parity-direct", "files": ["downstream.rs"]}),
    );
    let direct_id = disp["jobId"].as_str().unwrap().to_owned();
    let (fresh, mut req_id) = wait_done(&mut stdin_a, &rx_a, &direct_id, 3);
    assert_eq!(fresh["status"], "completed");
    assert_eq!(fresh["receiptState"], "fresh");
    assert_eq!(fresh["verified"], false);
    for expected in 1..=3u64 {
        let replay = tool_call(
            &mut stdin_a,
            &rx_a,
            req_id,
            "axon_job_status",
            json!({"jobId": direct_id}),
        );
        req_id += 1;
        assert_eq!(replay["status"], "completed");
        assert_eq!(replay["receiptState"], "claimed");
        assert_eq!(replay["reviewCount"], expected);
        assert_eq!(replay["verified"], false);
        assert!(replay.get("output").is_none());
    }

    // 2. Cross-session query from session B must fail without exposing session A data.
    let cross = rpc_call(
        &mut stdin_b,
        &rx_b,
        2,
        "tools/call",
        json!({"name": "axon_job_status", "arguments": {"jobId": direct_id}}),
    );
    assert_eq!(cross["result"]["isError"], true);

    // 3. Two-task axon_phase -> both internal jobIds reviewable 3 times with consistent state.
    let phase = tool_call(
        &mut stdin_a,
        &rx_a,
        req_id,
        "axon_phase",
        json!({
            "maxRetries": 0,
            "tasks": [
                {"taskId": "up", "prompt": "parity-up", "files": ["upstream.rs"]},
                {"taskId": "down", "prompt": "parity-down", "dependsOn": ["up"], "files": ["downstream.rs"]}
            ]
        }),
    );
    req_id += 1;
    assert_eq!(phase["status"], "completed", "{phase}");
    assert_eq!(phase["verified"], false);
    for idx in 0..2 {
        let id = phase["tasks"][idx]["receipt"]["jobId"].as_str().unwrap();
        for expected in 1..=3u64 {
            let replay = tool_call(
                &mut stdin_a,
                &rx_a,
                req_id,
                "axon_job_status",
                json!({"jobId": id}),
            );
            req_id += 1;
            assert_eq!(replay["status"], "completed");
            assert_eq!(replay["receiptState"], "claimed");
            assert_eq!(replay["reviewCount"], expected);
            assert!(replay.get("output").is_none());
        }
    }

    // 4. Upstream misuse & blank Evidence return needs_evidence and stay consistent on repeat.
    for tag in ["misuse", "blank"] {
        let d = tool_call(
            &mut stdin_a,
            &rx_a,
            req_id,
            "axon_dispatch",
            json!({"prompt": format!("parity-{tag}"), "files": ["downstream.rs"]}),
        );
        req_id += 1;
        let jid = d["jobId"].as_str().unwrap().to_owned();
        let (first, next) = wait_done(&mut stdin_a, &rx_a, &jid, req_id);
        req_id = next;
        assert_eq!(first["status"], "needs_evidence", "{tag}: {first}");
        assert_eq!(first["verified"], false);
        for expected in 1..=3u64 {
            let replay = tool_call(
                &mut stdin_a,
                &rx_a,
                req_id,
                "axon_job_status",
                json!({"jobId": jid}),
            );
            req_id += 1;
            assert_eq!(replay["status"], "needs_evidence");
            assert_eq!(replay["receiptState"], "claimed");
            assert_eq!(replay["reviewCount"], expected);
            assert_eq!(replay["verified"], false);
            assert!(replay.get("reason").is_some());
        }
    }

    drop(stdin_a);
    drop(stdin_b);
    assert!(guard_a.wait_with_timeout(Duration::from_secs(5)).success());
    assert!(guard_b.wait_with_timeout(Duration::from_secs(5)).success());
    let requests = server.finish();
    assert_eq!(requests.len(), 5, "repeat reviews must add 0 model calls");
}
