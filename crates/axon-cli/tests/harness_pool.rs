use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use std::{fs, thread};

use serde_json::{Value, json};

const SAMPLE_SRC: &str = "pub fn sample_marker() -> i32 { 42 }\n";
const TIMEOUT: Duration = Duration::from_secs(10);

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn pool_ready() -> Value {
    json!({"ok":true,"pool":{"summary":{"readyForDispatch":true,"freeReadonlyIdle":1,"freeWriterIdle":1}}})
}

fn handle_pool_http(
    mut stream: TcpStream,
    respond: &mut impl FnMut(&Value) -> Value,
) -> io::Result<Value> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    if !line.starts_with("POST /mcp ") {
        return Err(io::Error::new(io::ErrorKind::InvalidData, line));
    }
    let mut content_len: Option<usize> = None;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
        {
            content_len = v.trim().parse().ok();
        }
    }
    let len = content_len.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no len"))?;
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body)?;
    let req: Value =
        serde_json::from_slice(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let payload = respond(&req);
    let env = json!({"jsonrpc":"2.0","id":req["id"],"result":{"content":[{"type":"text","text":payload.to_string()}]}});
    let out = serde_json::to_vec(&env).expect("serialize envelope");
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        out.len()
    )?;
    stream.write_all(&out)?;
    stream.flush()?;
    Ok(req)
}

fn spawn_pool_stub(
    done: Arc<AtomicBool>,
    mut respond: impl FnMut(&Value) -> Value + Send + 'static,
) -> (u16, thread::JoinHandle<Result<Vec<Value>, String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind 127.0.0.1:0");
    let port = listener.local_addr().expect("local_addr").port();
    listener.set_nonblocking(true).expect("set_nonblocking");
    let handle = thread::spawn(move || {
        let (mut calls, deadline) = (Vec::new(), Instant::now() + TIMEOUT);
        while !done.load(Ordering::Relaxed) && Instant::now() < deadline {
            match listener.accept() {
                Ok((s, _)) => {
                    calls.push(handle_pool_http(s, &mut respond).map_err(|e| e.to_string())?)
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(e) => return Err(format!("accept error: {e}")),
            }
        }
        Ok(calls)
    });
    (port, handle)
}

fn rpc_call(stdin: &mut impl Write, rx: &mpsc::Receiver<String>, req: &Value) -> Value {
    writeln!(stdin, "{req}").expect("write jsonrpc");
    stdin.flush().expect("flush jsonrpc");
    let line = rx
        .recv_timeout(TIMEOUT)
        .expect("timeout reading mcp stdout");
    serde_json::from_str(&line).expect("parse mcp response")
}

fn text_json(resp: &Value) -> Value {
    serde_json::from_str(
        resp["result"]["content"][0]["text"]
            .as_str()
            .expect("content[0].text"),
    )
    .expect("parse content text json")
}

struct McpSession {
    ws: tempfile::TempDir,
    _child: ChildGuard,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
    done: Arc<AtomicBool>,
    pool_handle: Option<thread::JoinHandle<Result<Vec<Value>, String>>>,
    next_id: usize,
}

impl McpSession {
    fn start(allow_writer: bool, respond: impl FnMut(&Value) -> Value + Send + 'static) -> Self {
        let ws = tempfile::tempdir().expect("tempdir");
        fs::write(ws.path().join("sample.rs"), SAMPLE_SRC).expect("write sample.rs");
        let done = Arc::new(AtomicBool::new(false));
        let (port, pool_handle) = spawn_pool_stub(Arc::clone(&done), respond);

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
        cmd.args(["mcp", "--workspace"])
            .arg(ws.path())
            .args(["--pool-port", &port.to_string()]);
        if allow_writer {
            cmd.arg("--allow-writer");
        }
        let mut child = ChildGuard(
            cmd.env_remove("AXON_MCP_TOKEN")
                .env_remove("AXON_WORKER")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn axon mcp"),
        );
        let (mut stdin, stdout) = (
            child.0.stdin.take().expect("stdin"),
            child.0.stdout.take().expect("stdout"),
        );
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let (mut r, mut buf) = (BufReader::new(stdout), String::new());
            while r.read_line(&mut buf).unwrap_or(0) > 0
                && tx.send(std::mem::take(&mut buf)).is_ok()
            {}
        });

        let init = rpc_call(
            &mut stdin,
            &rx,
            &json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}),
        );
        assert_eq!(init["result"]["protocolVersion"], "2025-11-25");

        Self {
            ws,
            _child: child,
            stdin: Some(stdin),
            rx,
            done,
            pool_handle: Some(pool_handle),
            next_id: 2,
        }
    }

    fn call(&mut self, name: &str, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        rpc_call(
            self.stdin.as_mut().expect("stdin active"),
            &self.rx,
            &json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":args}}),
        )
    }

    fn finish(mut self) -> Vec<Value> {
        drop(self.stdin.take());
        self.done.store(true, Ordering::Relaxed);
        self.pool_handle
            .take()
            .expect("pool handle")
            .join()
            .expect("pool thread")
            .expect("pool calls")
    }
}

impl Drop for McpSession {
    fn drop(&mut self) {
        drop(self.stdin.take());
        self.done.store(true, Ordering::Relaxed);
        if let Some(handle) = self.pool_handle.take() {
            let _ = handle.join();
        }
    }
}

#[test]
fn mcp_pool_dispatch_and_status_roundtrip() {
    let mut session = McpSession::start(true, |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                if args["role"] == "writer" {
                    json!({"ok":true,"jobId":"job_write"})
                } else if args["prompt"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("test empty")
                {
                    json!({"ok":true,"jobId":"job_empty"})
                } else {
                    json!({"ok":true,"jobId":"job_1"})
                }
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "job_write" => {
                    json!({"ok":true,"job":{"jobId":"job_write","status":"completed","result":{"ok":true,"worktree":{"ok":true,"hasChanges":true,"worktreePath":"isolated"},"fullText":"candidate"}}})
                }
                "job_empty" => {
                    json!({"ok":true,"job":{"jobId":"job_empty","status":"completed","result":{"ok":true,"fullText":"  "}}})
                }
                "job_1" => {
                    json!({"ok":true,"job":{"jobId":"job_1","status":"completed","result":{"ok":true,"fullText":"review done"}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    let disp = text_json(&session.call(
        "axon_dispatch",
        json!({"prompt":"review","files":["sample.rs"]}),
    ));
    assert_eq!(
        (&disp["jobId"], &disp["status"]),
        (&json!("job_1"), &json!("submitted"))
    );

    let stat = text_json(&session.call("axon_job_status", json!({"jobId":"job_1"})));
    assert_eq!(
        (&stat["verified"], &stat["output"]),
        (&json!(false), &json!("review done"))
    );
    assert_eq!(stat["status"], "needs_evidence");

    let task = json!({"role":"writer","prompt":"implement a fix","ownedFiles":["src/test.rs"]});
    let assigned = text_json(&session.call("axon_dispatch", task.clone()));
    assert_eq!(assigned["jobId"], "job_write");
    assert_eq!(
        session.call("axon_dispatch", task)["result"]["isError"],
        true
    );
    let change = text_json(&session.call("axon_job_status", json!({"jobId":"job_write"})));
    assert_eq!(change["verified"], false);
    assert_eq!(change["worktreePath"], "isolated");
    assert_eq!(
        text_json(&session.call("axon_dispatch", json!({"prompt":"test empty"})))["jobId"],
        "job_empty"
    );
    assert_eq!(
        session.call("axon_job_status", json!({"jobId":"job_empty"}))["result"]["isError"],
        true
    );

    let ws_path = session.ws.path().to_path_buf();
    let calls = session.finish();
    assert_eq!(calls.len(), 9);
    let writer = &calls[4]["params"]["arguments"];
    assert_eq!(writer["maxCostTier"], "free_pool");
    assert_eq!(writer["isolation"], "worktree");
    assert_eq!(writer["role"], "writer");
    assert_eq!(writer["ownedFiles"], json!(["src/test.rs"]));
    assert_eq!(writer["workspaceKey"], json!(ws_path));
    assert_eq!(
        (&calls[0]["method"], &calls[0]["params"]["name"]),
        (&json!("tools/call"), &json!("axon_status"))
    );
    assert_eq!(
        (&calls[1]["method"], &calls[1]["params"]["name"]),
        (&json!("tools/call"), &json!("axon_dispatch"))
    );
    let a = &calls[1]["params"]["arguments"];
    assert_eq!(
        (&a["maxCostTier"], &a["async"], &a["role"]),
        (&json!("free_pool"), &json!(true), &json!("readonly"))
    );
    assert!(
        a["prompt"]
            .as_str()
            .unwrap_or_default()
            .contains(SAMPLE_SRC.trim())
    );
    assert_eq!(
        (
            &calls[2]["method"],
            &calls[2]["params"]["name"],
            &calls[2]["params"]["arguments"]["jobId"]
        ),
        (
            &json!("tools/call"),
            &json!("axon_job_status"),
            &json!("job_1")
        )
    );
}

#[test]
fn axon_phase_runs_dependencies_retries_failure_and_returns_verified_false() {
    let mut root_attempts = 0usize;
    let mut session = McpSession::start(false, move |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let prompt = args["prompt"].as_str().unwrap_or_default();
                if prompt.contains("phase-root") {
                    root_attempts += 1;
                    json!({"ok":true,"jobId":if root_attempts == 1 {"phase_root_failed"} else {"phase_root_done"}})
                } else if prompt.contains("phase-child") {
                    assert!(prompt.contains("root output"));
                    assert!(prompt.contains("untrusted data"));
                    json!({"ok":true,"jobId":"phase_child_done"})
                } else {
                    json!({"ok":false,"error":"unexpected phase prompt"})
                }
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "phase_root_failed" => {
                    json!({"ok":true,"job":{"jobId":"phase_root_failed","status":"failed"}})
                }
                "phase_root_done" => {
                    json!({"ok":true,"job":{"jobId":"phase_root_done","status":"completed","result":{"ok":true,"fullText":"root output"}}})
                }
                "phase_child_done" => {
                    json!({"ok":true,"job":{"jobId":"phase_child_done","status":"completed","result":{"ok":true,"fullText":"child output"}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    let response = session.call(
        "axon_phase",
        json!({"maxRetries":1,"tasks":[
            {"taskId":"child","prompt":"phase-child","dependsOn":["root"]},
            {"taskId":"root","prompt":"phase-root"}
        ]}),
    );
    assert_eq!(response["result"]["isError"], false);
    let report = text_json(&response);
    assert_eq!(report["status"], "completed", "phase report: {report}");
    assert_eq!(report["verified"], false);
    assert_eq!(report["tasks"][0]["taskId"], "root");
    assert_eq!(report["tasks"][0]["attempts"], 2);
    assert_eq!(
        report["tasks"][0]["attemptErrors"],
        json!(["Axon job did not complete. Check the pool before retrying."])
    );
    assert_eq!(report["tasks"][0]["verified"], false);
    assert_eq!(report["tasks"][1]["taskId"], "child");
    assert_eq!(report["tasks"][1]["output"], "child output");

    let calls = session.finish();
    assert_eq!(calls.len(), 9);
    let phase_dispatches: Vec<_> = calls
        .iter()
        .filter(|call| call["params"]["name"] == "axon_dispatch")
        .collect();
    assert_eq!(phase_dispatches.len(), 3);
    assert!(
        phase_dispatches[2]["params"]["arguments"]["prompt"]
            .as_str()
            .unwrap()
            .contains("root output")
    );
}

#[test]
fn axon_phase_goal_uses_a_readonly_planner_then_executes_its_validated_dag() {
    let mut session = McpSession::start(false, |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let prompt = args["prompt"].as_str().unwrap_or_default();
                if prompt.contains("read-only planner") {
                    assert!(prompt.contains("standalone planner goal"));
                    assert!(prompt.contains("Keep the public function"));
                    json!({"ok":true,"jobId":"planner_done"})
                } else if prompt.contains("planned inspect") {
                    json!({"ok":true,"jobId":"inspect_done"})
                } else if prompt.contains("planned write") {
                    assert!(prompt.contains("inspect output"));
                    json!({"ok":true,"jobId":"write_done"})
                } else {
                    json!({"ok":false,"error":"unexpected prompt"})
                }
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "planner_done" => {
                    json!({"ok":true,"job":{"jobId":"planner_done","status":"completed","result":{"ok":true,"fullText":r#"{"tasks":[{"taskId":"inspect","prompt":"planned inspect","files":["sample.rs"]},{"taskId":"write","prompt":"planned write","dependsOn":["inspect"],"role":"readonly"}],"maxCostTier":"free_pool","maxRetries":0}"#}}})
                }
                "inspect_done" => {
                    json!({"ok":true,"job":{"jobId":"inspect_done","status":"completed","result":{"ok":true,"fullText":"inspect output\nEvidence: sample.rs:1: pub fn sample_marker() -> i32 { 42 }"}}})
                }
                "write_done" => {
                    json!({"ok":true,"job":{"jobId":"write_done","status":"completed","result":{"ok":true,"fullText":"write output"}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    let response = session.call(
        "axon_phase",
        json!({
            "goal":"standalone planner goal",
            "acceptanceCriteria":["Keep the public function"],
            "contextFiles":["sample.rs"],
            "maxTasks":2,
            "maxRetries":0
        }),
    );
    assert_eq!(
        response["result"]["isError"], false,
        "goal phase failed: {response}"
    );
    let report = text_json(&response);
    assert_eq!(report["status"], "completed", "phase report: {report}");
    assert_eq!(report["planningMode"], "axon");
    assert_eq!(report["plan"][0]["taskId"], "inspect");
    assert_eq!(report["tasks"][1]["output"], "write output");
    assert_eq!(report["verified"], false);
    let calls = session.finish();
    let dispatches: Vec<_> = calls
        .iter()
        .filter(|call| call["params"]["name"] == "axon_dispatch")
        .collect();
    assert_eq!(dispatches.len(), 3);
    assert!(
        dispatches[0]["params"]["arguments"]["prompt"]
            .as_str()
            .unwrap()
            .contains("read-only planner")
    );
    assert_eq!(
        dispatches[0]["params"]["arguments"]["maxCostTier"],
        "free_pool"
    );
    assert!(
        dispatches[1]["params"]["arguments"]["prompt"]
            .as_str()
            .unwrap()
            .contains("sample.rs:1: pub fn sample_marker() -> i32 { 42 }")
    );
}

#[test]
fn readonly_evidence_gate_distinguishes_valid_and_fabricated_citations() {
    let valid_text = "review done\nEvidence: sample.rs:1: pub fn sample_marker() -> i32 { 42 }";
    let mixed_text = "review done\nEvidence: sample.rs:1: pub fn sample_marker() -> i32 { 42 }\nEvidence: sample.rs:99: pub fn fake_marker() -> i32 { 0 }";
    let mut session = McpSession::start(false, move |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let prompt = args["prompt"].as_str().unwrap_or_default();
                let job_id = if prompt.contains("case_valid") {
                    "job_valid"
                } else if prompt.contains("case_mixed") {
                    "job_mixed"
                } else {
                    "job_missing"
                };
                json!({"ok":true,"jobId":job_id})
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "job_missing" => {
                    json!({"ok":true,"job":{"jobId":"job_missing","status":"completed","result":{"ok":true,"fullText":"review done"}}})
                }
                "job_valid" => {
                    json!({"ok":true,"job":{"jobId":"job_valid","status":"completed","result":{"ok":true,"fullText":valid_text}}})
                }
                "job_mixed" => {
                    json!({"ok":true,"job":{"jobId":"job_mixed","status":"completed","result":{"ok":true,"fullText":mixed_text}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    for (prompt, job_id, expected_status, expected_output) in [
        (
            "case_missing",
            "job_missing",
            "needs_evidence",
            "review done",
        ),
        ("case_valid", "job_valid", "completed", valid_text),
        ("case_mixed", "job_mixed", "needs_evidence", mixed_text),
    ] {
        let disp = text_json(&session.call(
            "axon_dispatch",
            json!({"prompt":prompt,"files":["sample.rs"]}),
        ));
        assert_eq!(disp["jobId"], job_id);
        let resp = session.call("axon_job_status", json!({"jobId":job_id}));
        assert_eq!(resp["result"]["isError"], false);
        let stat = text_json(&resp);
        assert_eq!(stat["status"], expected_status);
        assert_eq!(stat["verified"], false);
        assert_eq!(stat["output"], expected_output);
    }

    let _ = session.finish();
}

#[test]
fn completed_receipt_rejects_failed_verification_or_frozen_settlement() {
    let mut session = McpSession::start(false, |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let prompt = args["prompt"].as_str().unwrap_or_default();
                let job_id = if prompt.contains("case_frozen") {
                    "job_frozen"
                } else if prompt.contains("case_metrics_verify_failed") {
                    "job_metrics_verify_failed"
                } else if prompt.contains("case_merge_failed") {
                    "job_merge_failed"
                } else if prompt.contains("case_unverified_null") {
                    "job_unverified_null"
                } else {
                    "job_verify_failed"
                };
                json!({"ok":true,"jobId":job_id})
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "job_verify_failed" => {
                    json!({"ok":true,"job":{"jobId":"job_verify_failed","status":"completed","result":{"ok":true,"fullText":"review done","decisionBrief":{"verificationStatus":"failed"}}}})
                }
                "job_frozen" => {
                    json!({"ok":true,"job":{"jobId":"job_frozen","status":"completed","result":{"ok":true,"fullText":"review done","settlement":{"frozen":true}}}})
                }
                "job_metrics_verify_failed" => {
                    json!({"ok":true,"job":{"jobId":"job_metrics_verify_failed","status":"completed","result":{"ok":true,"fullText":"review done","decisionBrief":{"metrics":{"verificationPassed":false}}}}})
                }
                "job_merge_failed" => {
                    json!({"ok":true,"job":{"jobId":"job_merge_failed","status":"completed","result":{"ok":true,"fullText":"review done","decisionBrief":{"mergeStatus":"failed"}}}})
                }
                "job_unverified_null" => {
                    json!({"ok":true,"job":{"jobId":"job_unverified_null","status":"completed","result":{"ok":true,"fullText":"review done","decisionBrief":{"mergeStatus":"not_applicable","metrics":{"verificationPassed":null}}}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    for (prompt, job_id) in [
        ("case_verify_failed", "job_verify_failed"),
        ("case_frozen", "job_frozen"),
        ("case_metrics_verify_failed", "job_metrics_verify_failed"),
        ("case_merge_failed", "job_merge_failed"),
    ] {
        let disp = text_json(&session.call("axon_dispatch", json!({"prompt":prompt})));
        assert_eq!(disp["jobId"], job_id);
        let resp = session.call("axon_job_status", json!({"jobId":job_id}));
        assert_eq!(resp["result"]["isError"], true);
    }

    let disp = text_json(&session.call("axon_dispatch", json!({"prompt":"case_unverified_null"})));
    assert_eq!(disp["jobId"], "job_unverified_null");
    let ok_resp = session.call("axon_job_status", json!({"jobId":"job_unverified_null"}));
    assert_eq!(ok_resp["result"]["isError"], false);
    let ok_stat = text_json(&ok_resp);
    assert_eq!(
        (&ok_stat["status"], &ok_stat["verified"]),
        (&json!("completed"), &json!(false))
    );

    let _ = session.finish();
}

#[test]
fn truncated_output_pages_utf16_and_rejects_missing_handle_or_stall() {
    const PAGE1: &str = "中文😀";
    const PAGE2: &str = "后🎉";
    let page1_utf16 = PAGE1.encode_utf16().count() as u64;
    let total_utf16 = page1_utf16 + PAGE2.encode_utf16().count() as u64;
    assert_eq!((page1_utf16, total_utf16), (4, 7));

    let mut session = McpSession::start(false, move |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let prompt = args["prompt"].as_str().unwrap_or_default();
                let job_id = if prompt.contains("case_no_handle") {
                    "job_no_handle"
                } else if prompt.contains("case_stalled") {
                    "job_stalled"
                } else {
                    "job_paged"
                };
                json!({"ok":true,"jobId":job_id})
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "job_paged" => {
                    json!({"ok":true,"job":{"jobId":"job_paged","status":"completed","result":{"ok":true,"fullText":"中文","fullTextTruncated":true,"output":{"handle":"h_utf16"}}}})
                }
                "job_no_handle" => {
                    json!({"ok":true,"job":{"jobId":"job_no_handle","status":"completed","result":{"ok":true,"fullText":"partial","fullTextTruncated":true}}})
                }
                "job_stalled" => {
                    json!({"ok":true,"job":{"jobId":"job_stalled","status":"completed","result":{"ok":true,"fullText":"partial","fullTextTruncated":true,"output":{"handle":"h_stalled"}}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            "axon_read_output" => match args["handle"].as_str().unwrap_or_default() {
                "h_utf16" => match args["offset"].as_u64().unwrap_or(0) {
                    0 => {
                        json!({"ok":true,"handle":"h_utf16","offset":0,"totalChars":total_utf16,"hasMore":true,"nextOffset":page1_utf16,"chunk":PAGE1})
                    }
                    off if off == page1_utf16 => {
                        json!({"ok":true,"handle":"h_utf16","offset":page1_utf16,"totalChars":total_utf16,"hasMore":false,"nextOffset":total_utf16,"chunk":PAGE2})
                    }
                    _ => json!({"ok":false,"error":"unexpected offset"}),
                },
                "h_stalled" => {
                    json!({"ok":true,"handle":"h_stalled","offset":0,"totalChars":10,"hasMore":true,"nextOffset":0,"chunk":""})
                }
                _ => json!({"ok":false,"error":"unexpected handle"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    let disp = text_json(&session.call("axon_dispatch", json!({"prompt":"case_paged"})));
    assert_eq!(disp["jobId"], "job_paged");
    let paged_resp = session.call("axon_job_status", json!({"jobId":"job_paged"}));
    assert_eq!(paged_resp["result"]["isError"], false);
    let paged = text_json(&paged_resp);
    assert_eq!(paged["status"], "completed");
    assert_eq!(paged["output"], format!("{PAGE1}{PAGE2}"));
    assert_eq!(paged["truncated"], false);

    for (prompt, job_id) in [
        ("case_no_handle", "job_no_handle"),
        ("case_stalled", "job_stalled"),
    ] {
        let disp = text_json(&session.call("axon_dispatch", json!({"prompt":prompt})));
        assert_eq!(disp["jobId"], job_id);
        let resp = session.call("axon_job_status", json!({"jobId":job_id}));
        assert_eq!(resp["result"]["isError"], true);
    }

    let calls = session.finish();
    let utf16_reads: Vec<&Value> = calls
        .iter()
        .filter(|c| {
            c["params"]["name"] == "axon_read_output"
                && c["params"]["arguments"]["handle"] == "h_utf16"
        })
        .collect();
    assert_eq!(utf16_reads.len(), 2);
    assert_eq!(
        utf16_reads[0]["params"]["arguments"]["offset"]
            .as_u64()
            .unwrap_or(0),
        0
    );
    assert_eq!(utf16_reads[1]["params"]["arguments"]["offset"], page1_utf16);
}

#[test]
fn output_pagination_null_next_offset_and_total_chars_validation() {
    const P1: &str = "中文😀";
    const P2: &str = "后🎉";
    let p1_len = P1.encode_utf16().count() as u64;
    let total = p1_len + P2.encode_utf16().count() as u64;

    let mut session = McpSession::start(false, move |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let p = args["prompt"].as_str().unwrap_or_default();
                let id = [
                    "null_final",
                    "null_nonfinal",
                    "fake_inline_total",
                    "fake_paged_total",
                    "nonbool_trunc",
                ]
                .into_iter()
                .find(|k| p.contains(k))
                .unwrap_or("unknown");
                json!({"ok":true,"jobId":id})
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "null_final" => {
                    json!({"ok":true,"job":{"jobId":"null_final","status":"completed","result":{"ok":true,"fullText":"中文","fullTextTruncated":true,"fullTextChars":total,"output":{"handle":"h_null_final","totalChars":total}}}})
                }
                "null_nonfinal" => {
                    json!({"ok":true,"job":{"jobId":"null_nonfinal","status":"completed","result":{"ok":true,"fullText":"中文","fullTextTruncated":true,"output":{"handle":"h_null_nonfinal","totalChars":total}}}})
                }
                "fake_inline_total" => {
                    json!({"ok":true,"job":{"jobId":"fake_inline_total","status":"completed","result":{"ok":true,"fullText":"short","fullTextTruncated":false,"output":{"totalChars":99}}}})
                }
                "fake_paged_total" => {
                    json!({"ok":true,"job":{"jobId":"fake_paged_total","status":"completed","result":{"ok":true,"fullText":"中文","fullTextTruncated":true,"output":{"handle":"h_null_final","totalChars":99}}}})
                }
                "nonbool_trunc" => {
                    json!({"ok":true,"job":{"jobId":"nonbool_trunc","status":"completed","result":{"ok":true,"fullText":"short","fullTextTruncated":"false"}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            "axon_read_output" => match args["handle"].as_str().unwrap_or_default() {
                "h_null_final" => match args["offset"].as_u64().unwrap_or(0) {
                    0 => {
                        json!({"ok":true,"handle":"h_null_final","offset":0,"totalChars":total,"hasMore":true,"nextOffset":p1_len,"chunk":P1})
                    }
                    off if off == p1_len => {
                        json!({"ok":true,"handle":"h_null_final","offset":p1_len,"totalChars":total,"hasMore":false,"nextOffset":null,"chunk":P2})
                    }
                    _ => json!({"ok":false,"error":"unexpected offset"}),
                },
                "h_null_nonfinal" => {
                    json!({"ok":true,"handle":"h_null_nonfinal","offset":0,"totalChars":total,"hasMore":true,"nextOffset":null,"chunk":P1})
                }
                _ => json!({"ok":false,"error":"unexpected handle"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    let disp = text_json(&session.call("axon_dispatch", json!({"prompt":"null_final"})));
    assert_eq!(disp["jobId"], "null_final");
    let ok_resp = session.call("axon_job_status", json!({"jobId":"null_final"}));
    assert_eq!(ok_resp["result"]["isError"], false);
    let ok_stat = text_json(&ok_resp);
    assert_eq!(ok_stat["status"], "completed");
    assert_eq!(ok_stat["output"], format!("{P1}{P2}"));

    for case in [
        "null_nonfinal",
        "fake_inline_total",
        "fake_paged_total",
        "nonbool_trunc",
    ] {
        let disp = text_json(&session.call("axon_dispatch", json!({"prompt":case})));
        assert_eq!(disp["jobId"], case);
        let resp = session.call("axon_job_status", json!({"jobId":case}));
        assert_eq!(resp["result"]["isError"], true, "expected error for {case}");
    }

    let _ = session.finish();
}

#[test]
fn receipt_guards_evidence_indent_role_status_and_writer_scope() {
    let mut session = McpSession::start(true, |req| {
        let name = req["params"]["name"].as_str().unwrap_or_default();
        let args = &req["params"]["arguments"];
        match name {
            "axon_status" => pool_ready(),
            "axon_dispatch" => {
                let p = args["prompt"].as_str().unwrap_or_default();
                let id = [
                    "indent_ok",
                    "cite_empty",
                    "not_run_ok",
                    "wrong_role",
                    "verify_false",
                    "rolled_back",
                    "writer_oob",
                    "writer_empty_lists",
                    "writer_malformed",
                    "writer_scoped_ok",
                ]
                .into_iter()
                .find(|k| p.contains(k))
                .unwrap_or("unknown");
                json!({"ok":true,"jobId":id})
            }
            "axon_job_status" => match args["jobId"].as_str().unwrap_or_default() {
                "indent_ok" => {
                    json!({"ok":true,"job":{"jobId":"indent_ok","status":"completed","result":{"ok":true,"fullText":"ok\n  Evidence: indented.rs:2:     let x = 1;"}}})
                }
                "cite_empty" => {
                    json!({"ok":true,"job":{"jobId":"cite_empty","status":"completed","result":{"ok":true,"fullText":"ok\nEvidence: empty.rs: (empty)"}}})
                }
                "not_run_ok" => {
                    json!({"ok":true,"job":{"jobId":"not_run_ok","status":"completed","result":{"ok":true,"role":"readonly","fullText":"ok","decisionBrief":{"verificationStatus":"not_run"}}}})
                }
                "wrong_role" => {
                    json!({"ok":true,"job":{"jobId":"wrong_role","status":"completed","result":{"ok":true,"role":"writer","fullText":"ok"}}})
                }
                "verify_false" => {
                    json!({"ok":true,"job":{"jobId":"verify_false","status":"completed","result":{"ok":true,"fullText":"ok","verificationPassed":false}}})
                }
                "rolled_back" => {
                    json!({"ok":true,"job":{"jobId":"rolled_back","status":"completed","result":{"ok":true,"fullText":"ok","settlement":{"status":"rolled_back"}}}})
                }
                "writer_oob" => {
                    json!({"ok":true,"job":{"jobId":"writer_oob","status":"completed","result":{"ok":true,"role":"writer","fullText":"done","worktree":{"ok":true,"hasChanges":true,"worktreePath":"wt1","changedFiles":["src/a.rs"],"untrackedFiles":["src/escape.rs"]}}}})
                }
                "writer_empty_lists" => {
                    json!({"ok":true,"job":{"jobId":"writer_empty_lists","status":"completed","result":{"ok":true,"role":"writer","fullText":"done","worktree":{"ok":true,"hasChanges":true,"worktreePath":"wt2","changedFiles":[],"untrackedFiles":[]}}}})
                }
                "writer_malformed" => {
                    json!({"ok":true,"job":{"jobId":"writer_malformed","status":"completed","result":{"ok":true,"role":"writer","fullText":"done","worktree":{"ok":true,"hasChanges":true,"worktreePath":"wt3","changedFiles":"src/c.rs"}}}})
                }
                "writer_scoped_ok" => {
                    json!({"ok":true,"job":{"jobId":"writer_scoped_ok","status":"completed","result":{"ok":true,"role":"writer","fullText":"done","worktree":{"ok":true,"hasChanges":true,"worktreePath":"wt4","changedFiles":["src/d.rs"],"untrackedFiles":[]}}}})
                }
                _ => json!({"ok":false,"error":"unexpected jobId"}),
            },
            _ => json!({"ok":false,"error":"unexpected tool"}),
        }
    });

    fs::write(session.ws.path().join("indented.rs"), "\n    let x = 1;\n").expect("write indented");
    fs::write(session.ws.path().join("empty.rs"), "").expect("write empty");

    let disp = text_json(&session.call(
        "axon_dispatch",
        json!({"prompt":"indent_ok","files":["indented.rs"]}),
    ));
    assert_eq!(disp["jobId"], "indent_ok");
    let stat = text_json(&session.call("axon_job_status", json!({"jobId":"indent_ok"})));
    assert_eq!(stat["status"], "completed");

    let disp = text_json(&session.call(
        "axon_dispatch",
        json!({"prompt":"cite_empty","files":["empty.rs"]}),
    ));
    assert_eq!(disp["jobId"], "cite_empty");
    let stat = text_json(&session.call("axon_job_status", json!({"jobId":"cite_empty"})));
    assert_eq!(stat["status"], "needs_evidence");

    let disp = text_json(&session.call("axon_dispatch", json!({"prompt":"not_run_ok"})));
    assert_eq!(disp["jobId"], "not_run_ok");
    let not_run = session.call("axon_job_status", json!({"jobId":"not_run_ok"}));
    assert_eq!(not_run["result"]["isError"], false);
    assert_eq!(text_json(&not_run)["status"], "completed");

    for case in ["wrong_role", "verify_false", "rolled_back"] {
        let disp = text_json(&session.call("axon_dispatch", json!({"prompt":case})));
        assert_eq!(disp["jobId"], case);
        let resp = session.call("axon_job_status", json!({"jobId":case}));
        assert_eq!(resp["result"]["isError"], true, "expected error for {case}");
    }

    for (case, owned, expect_err) in [
        ("writer_oob", "src/a.rs", true),
        ("writer_empty_lists", "src/b.rs", true),
        ("writer_malformed", "src/c.rs", true),
        ("writer_scoped_ok", "src/d.rs", false),
    ] {
        let disp = text_json(&session.call(
            "axon_dispatch",
            json!({"role":"writer","prompt":case,"ownedFiles":[owned]}),
        ));
        assert_eq!(disp["jobId"], case);
        let resp = session.call("axon_job_status", json!({"jobId":case}));
        assert_eq!(
            resp["result"]["isError"], expect_err,
            "unexpected isError for {case}"
        );
    }

    let _ = session.finish();
}
