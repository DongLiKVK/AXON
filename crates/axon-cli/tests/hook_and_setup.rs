//! End-to-end integration tests for `axon hook` and `axon setup` host hook integration.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

struct MockStatusServer {
    port: u16,
    status: Arc<Mutex<Value>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockStatusServer {
    fn start(initial: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock status server");
        let port = listener.local_addr().unwrap().port();
        let status = Arc::new(Mutex::new(initial));
        let stop = Arc::new(AtomicBool::new(false));
        let status_bg = Arc::clone(&status);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        if stop_bg.load(Ordering::Acquire) {
                            break;
                        }
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 4096];
                        let mut total = 0;
                        while total < buf.len() {
                            match stream.read(&mut buf[total..]) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    total += n;
                                    if buf[..total].windows(4).any(|w| w == b"\r\n\r\n") {
                                        break;
                                    }
                                }
                            }
                        }
                        let req = String::from_utf8_lossy(&buf[..total]);
                        let is_status = req.starts_with("GET /api/status ");
                        if is_status {
                            let body = status_bg.lock().unwrap().to_string();
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.flush();
                        } else {
                            let _ = stream.write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            );
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            status,
            stop,
            handle: Some(handle),
        }
    }

    fn set_status(&self, value: Value) {
        *self.status.lock().unwrap() = value;
    }
}

impl Drop for MockStatusServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

struct StallHttpServer {
    port: u16,
    stop: Arc<AtomicBool>,
    held: Arc<Mutex<Vec<TcpStream>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StallHttpServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stall server");
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = Arc::new(AtomicBool::new(false));
        let held = Arc::new(Mutex::new(Vec::new()));
        let stop_bg = Arc::clone(&stop);
        let held_bg = Arc::clone(&held);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        held_bg.lock().unwrap().push(stream);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            stop,
            held,
            handle: Some(handle),
        }
    }
}

impl Drop for StallHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.held.lock().unwrap().clear();
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn ready_status(in_flight: u64, max_conc: u64) -> Value {
    json!({
        "ok": true,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": in_flight,
            "maxGlobalConcurrency": max_conc,
        }
    })
}

fn run_hook_raw(
    args: &[&str],
    state_dir: &Path,
    envs: &[(&str, &str)],
    stdin_bytes: &[u8],
) -> (Value, String) {
    let mut cmd = Command::new(axon_bin());
    cmd.arg("hook")
        .args(args)
        .env("AXON_HOOK_STATE_DIR", state_dir)
        .env_remove("AXON_HOOK_OFF")
        .env_remove("AXON_WORKER")
        .env_remove("AXON_POOL_PORT")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn axon hook");
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(stdin_bytes);
    }
    let out = child.wait_with_output().expect("wait axon hook");
    assert!(
        out.status.success(),
        "axon hook must always exit 0 (fail-open); stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).expect("stdout utf-8");
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "expected single JSON line, got: {stdout:?}");
    let parsed: Value = serde_json::from_str(lines[0]).expect("valid JSON output");
    (parsed, lines[0].to_string())
}

fn run_hook_json(args: &[&str], state_dir: &Path, envs: &[(&str, &str)], event: &Value) -> Value {
    let bytes = serde_json::to_vec(event).unwrap();
    run_hook_raw(args, state_dir, envs, &bytes).0
}

#[test]
fn case1_unreachable_daemon_fails_open_for_all_hosts() {
    let state = tempdir().unwrap();
    let dead = closed_port().to_string();

    let (ag, _) = run_hook_raw(
        &[
            "--host",
            "antigravity",
            "--port",
            &dead,
            "--timeout-ms",
            "150",
        ],
        state.path(),
        &[],
        &serde_json::to_vec(&json!({
            "hookEventName": "PreToolUse",
            "conversationId": "conv-unreachable-ag",
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
        }))
        .unwrap(),
    );
    assert_eq!(ag, json!({ "decision": "allow" }));

    let cl = run_hook_json(
        &["--host", "claude", "--port", &dead, "--timeout-ms", "150"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": "conv-unreachable-cl",
            "tool_name": "Agent",
            "tool_input": { "prompt": "search repo" }
        }),
    );
    assert_eq!(cl, json!({}));

    let cx = run_hook_json(
        &["--host", "codex", "--port", &dead, "--timeout-ms", "150"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": "conv-unreachable-cx",
            "tool_name": "spawn_agent",
            "tool_input": { "prompt": "search repo" }
        }),
    );
    assert_eq!(cx, json!({}));

    let dsh = run_hook_json(
        &["--host", "dsh", "--port", &dead, "--timeout-ms", "150"],
        state.path(),
        &[],
        &json!({ "event": "subagent", "phase": "before", "session_id": "dsh-unreach" }),
    );
    assert_eq!(dsh, json!({ "allow": true }));
}

#[test]
fn case2_free_pool_denies_dev_subagents_and_allows_exempted_types() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 3));
    let port = server.port.to_string();

    for type_name in ["worker", "self"] {
        let res = run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": format!("conv-deny-{type_name}"),
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": type_name } }
            }),
        );
        assert_eq!(res["decision"], "deny", "expected deny for {type_name}");
        let reason = res["reason"].as_str().unwrap();
        assert!(reason.contains("axon-rs_pool"), "{reason}");
        assert!(reason.contains("axon_dispatch"), "{reason}");
        assert!(reason.contains("3/3"), "{reason}");
    }

    // W1-F1 opening grace: scout/research allow 2 calls when axon_dispatches == 0, then deny on 3rd.
    for type_name in ["scout", "research"] {
        let cid = format!("conv-grace-{type_name}");
        for i in 1..=2 {
            let allow_res = run_hook_json(
                &[
                    "--host",
                    "antigravity",
                    "--port",
                    &port,
                    "--timeout-ms",
                    "5000",
                ],
                state.path(),
                &[],
                &json!({
                    "hookEventName": "PreToolUse",
                    "conversationId": cid,
                    "toolCall": { "name": "invoke_subagent", "args": { "TypeName": type_name } }
                }),
            );
            assert_eq!(
                allow_res,
                json!({ "decision": "allow" }),
                "expected opening grace allow #{i} for {type_name}"
            );
            run_hook_json(
                &[
                    "--host",
                    "antigravity",
                    "--port",
                    &port,
                    "--timeout-ms",
                    "5000",
                ],
                state.path(),
                &[],
                &json!({
                    "hookEventName": "PostToolUse",
                    "conversationId": cid,
                    "toolCall": { "name": "invoke_subagent", "args": { "TypeName": type_name } },
                    "toolResponse": { "isError": false }
                }),
            );
        }
        let deny_res = run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": cid,
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": type_name } }
            }),
        );
        assert_eq!(
            deny_res["decision"], "deny",
            "expected 3rd {type_name} denied"
        );
        let reason = deny_res["reason"].as_str().unwrap();
        assert!(reason.contains("axon-rs_pool"), "{reason}");
        assert!(reason.contains("axon_dispatch"), "{reason}");
        assert!(reason.contains("3/3"), "{reason}");
    }

    for type_name in ["browser", "image-generator", "runner"] {
        let res = run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": format!("conv-allow-{type_name}"),
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": type_name } }
            }),
        );
        assert_eq!(
            res,
            json!({ "decision": "allow" }),
            "expected allow for {type_name}"
        );
    }
}

#[test]
fn case3_bypass_flags_and_child_conversations_always_allow() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 3));
    let port = server.port.to_string();
    let base = json!({
        "hookEventName": "PreToolUse",
        "conversationId": "conv-parent",
        "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
    });

    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000"
            ],
            state.path(),
            &[("AXON_HOOK_OFF", "1")],
            &base
        ),
        json!({ "decision": "allow" })
    );
    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000"
            ],
            state.path(),
            &[("AXON_WORKER", "1")],
            &base
        ),
        json!({ "decision": "allow" })
    );
    let mut is_sub = base.clone();
    is_sub["isSubagent"] = json!(true);
    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000"
            ],
            state.path(),
            &[],
            &is_sub
        ),
        json!({ "decision": "allow" })
    );
    let mut child_ag = base.clone();
    child_ag["parentConversationId"] = json!("other-parent");
    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000"
            ],
            state.path(),
            &[],
            &child_ag
        ),
        json!({ "decision": "allow" })
    );
    let child_snake = json!({
        "hook_event_name": "PreToolUse",
        "session_id": "child-sess",
        "parent_conversation_id": "parent-sess",
        "tool_name": "Agent",
        "tool_input": { "prompt": "hi" }
    });
    assert_eq!(
        run_hook_json(
            &["--host", "claude", "--port", &port, "--timeout-ms", "5000"],
            state.path(),
            &[],
            &child_snake
        ),
        json!({})
    );
}

#[test]
fn case4_ratio_fair_share_and_failed_dispatch_ignored() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 3));
    let port = server.port.to_string();
    let cid = "conv-ratio-test";

    // Error axon_dispatch must NOT unlock allowance.
    let err_post = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": { "ServerName": "axon-rs_pool", "ToolName": "axon_dispatch", "Arguments": {} }
            },
            "toolResponse": { "isError": true }
        }),
    );
    assert_eq!(err_post, json!({}));
    let still_denied = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": cid,
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
        }),
    );
    assert_eq!(still_denied["decision"], "deny");

    // Successful axon_dispatch unlocks 2 subagents under default 1:2 ratio.
    let post_ok = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": { "ServerName": "axon-rs_pool", "ToolName": "axon_dispatch", "Arguments": {} }
            },
            "toolResponse": { "isError": false }
        }),
    );
    assert_eq!(post_ok, json!({}));

    for i in 1..=2 {
        let pre = run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": cid,
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
            }),
        );
        assert_eq!(pre, json!({ "decision": "allow" }), "subagent #{i} allowed");
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
            }),
        );
    }

    let pre3 = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": cid,
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
        }),
    );
    assert_eq!(pre3["decision"], "deny");

    // Custom --ratio 1 blocks after 1 allowed subagent even with axon_phase credit.
    let cid2 = "conv-ratio-1";
    run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--ratio",
            "1",
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid2,
            "toolCall": { "name": "axon_phase", "args": {} },
            "toolResponse": { "isError": false }
        }),
    );
    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--ratio",
                "1",
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": cid2,
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
            }),
        ),
        json!({ "decision": "allow" })
    );
    run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--ratio",
            "1",
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid2,
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
        }),
    );
    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--ratio",
                "1",
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": cid2,
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
            }),
        )["decision"],
        "deny"
    );
}

#[test]
fn case5_busy_daemon_allows_immediately() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(3, 3));
    let port = server.port.to_string();
    let res = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "conv-busy",
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
        }),
    );
    assert_eq!(res, json!({ "decision": "allow" }));

    server.set_status(json!({ "ok": true, "pool": { "readyForDispatch": false, "globalInFlight": 0, "maxGlobalConcurrency": 3 } }));
    let not_ready = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "conv-busy",
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
        }),
    );
    assert_eq!(not_ready, json!({ "decision": "allow" }));
}

#[test]
fn case6_claude_denies_agent_before_dispatch_and_allows_after() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 3));
    let port = server.port.to_string();
    let sid = "claude-sess-1";

    let pre1 = run_hook_json(
        &["--host", "claude", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": sid,
            "tool_name": "Agent",
            "tool_input": { "description": "inspect files" }
        }),
    );
    assert_eq!(pre1["hookSpecificOutput"]["hookEventName"], "PreToolUse");
    assert_eq!(pre1["hookSpecificOutput"]["permissionDecision"], "deny");

    // Exempt subagent type allowed even without prior dispatch.
    let exempt = run_hook_json(
        &["--host", "claude", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": sid,
            "tool_name": "Task",
            "tool_input": { "subagent_type": "browser" }
        }),
    );
    assert_eq!(exempt, json!({}));

    run_hook_json(
        &["--host", "claude", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PostToolUse",
            "session_id": sid,
            "tool_name": "mcp__axon_checked__axon_dispatch",
            "tool_response": { "isError": false }
        }),
    );
    let pre2 = run_hook_json(
        &["--host", "claude", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": sid,
            "tool_name": "Agent",
            "tool_input": { "description": "inspect files" }
        }),
    );
    assert_eq!(pre2, json!({}));
}

#[test]
fn case7_end_to_end_env_port_and_codex_dsh_hosts() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 3));
    let port = server.port.to_string();

    // Case 7 equivalent: Antigravity via AXON_POOL_PORT env var
    let ag = run_hook_json(
        &["--host", "antigravity", "--timeout-ms", "5000"],
        state.path(),
        &[("AXON_POOL_PORT", &port)],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "conv-spawn-e2e",
            "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "worker" } }
        }),
    );
    assert_eq!(ag["decision"], "deny");
    assert!(ag["reason"].as_str().unwrap().contains("axon_dispatch"));

    // Codex spawn_agent / fork_thread
    let cx = run_hook_json(
        &["--host", "codex", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": "codex-1",
            "tool_name": "fork_thread",
            "tool_input": {}
        }),
    );
    assert_eq!(cx["hookSpecificOutput"]["permissionDecision"], "deny");

    run_hook_json(
        &["--host", "codex", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PostToolUse",
            "session_id": "codex-1",
            "tool_name": "mcp__axon_checked__axon_dispatch",
            "tool_response": { "isError": false }
        }),
    );
    assert_eq!(
        run_hook_json(
            &["--host", "codex", "--port", &port, "--timeout-ms", "5000"],
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PreToolUse",
                "session_id": "codex-1",
                "tool_name": "spawn_agent",
                "tool_input": {}
            }),
        ),
        json!({})
    );

    // DSH forwarded subagent event
    let dsh_deny = run_hook_json(
        &["--host", "dsh", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({ "event": "subagent", "phase": "before", "session_id": "dsh-1" }),
    );
    assert_eq!(dsh_deny["allow"], false);
    assert!(
        dsh_deny["reason"]
            .as_str()
            .unwrap()
            .contains("axon_dispatch")
    );

    run_hook_json(
        &["--host", "dsh", "--port", &port, "--timeout-ms", "5000"],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PostToolUse",
            "session_id": "dsh-1",
            "tool_name": "axon_dispatch",
            "tool_response": { "isError": false }
        }),
    );
    assert_eq!(
        run_hook_json(
            &["--host", "dsh", "--port", &port, "--timeout-ms", "5000"],
            state.path(),
            &[],
            &json!({ "event": "subagent", "phase": "before", "session_id": "dsh-1" }),
        ),
        json!({ "allow": true })
    );
}

#[test]
fn fail_open_on_bad_json_empty_oversized_and_timeout() {
    let state = tempdir().unwrap();
    let stall = StallHttpServer::start();
    let stall_port = stall.port.to_string();
    let oversized = vec![b'a'; 2 * 1024 * 1024 + 64];

    for (host, expected) in [
        ("antigravity", json!({ "decision": "allow" })),
        ("claude", json!({})),
        ("codex", json!({})),
        ("dsh", json!({ "allow": true })),
    ] {
        assert_eq!(
            run_hook_raw(&["--host", host], state.path(), &[], b"{broken json").0,
            expected
        );
        assert_eq!(
            run_hook_raw(&["--host", host], state.path(), &[], b"").0,
            expected
        );
        assert_eq!(
            run_hook_raw(&["--host", host], state.path(), &[], &oversized).0,
            expected
        );

        let started = Instant::now();
        let event = match host {
            "antigravity" => json!({
                "hookEventName": "PreToolUse",
                "conversationId": "stall-ag",
                "toolCall": { "name": "invoke_subagent", "args": { "TypeName": "scout" } }
            }),
            "dsh" => json!({ "event": "subagent", "phase": "before", "session_id": "stall-dsh" }),
            _ => json!({
                "hook_event_name": "PreToolUse",
                "session_id": "stall-s",
                "tool_name": if host == "codex" { "spawn_agent" } else { "Agent" },
                "tool_input": {}
            }),
        };
        let timed_out = run_hook_json(
            &["--host", host, "--port", &stall_port, "--timeout-ms", "120"],
            state.path(),
            &[],
            &event,
        );
        assert_eq!(timed_out, expected);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timeout hook took too long for {host}: {:?}",
            started.elapsed()
        );
    }
}

#[test]
fn strict_mode_blocks_source_edits_even_with_dispatch_credit_and_fails_open_when_down() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(ready_status(0, 2));
    let port = server.port.to_string();

    // Grant axon_dispatch credit first; strict mode must STILL block direct source edits.
    run_hook_json(
        &[
            "--host",
            "codex",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PostToolUse",
            "session_id": "strict-1",
            "tool_name": "mcp__axon_checked__axon_dispatch",
            "tool_response": { "isError": false }
        }),
    );

    let patch_deny = run_hook_json(
        &[
            "--host",
            "codex",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": "strict-1",
            "tool_name": "apply_patch",
            "tool_input": { "patch": "*** Begin Patch\n*** Update File: src/lib.rs\n" }
        }),
    );
    assert_eq!(
        patch_deny["hookSpecificOutput"]["permissionDecision"],
        "deny"
    );

    let md_allow = run_hook_json(
        &[
            "--host",
            "codex",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hook_event_name": "PreToolUse",
            "session_id": "strict-1",
            "tool_name": "apply_patch",
            "tool_input": { "patch": "*** Begin Patch\n*** Update File: README.md\n" }
        }),
    );
    assert_eq!(md_allow, json!({}));

    let shell_deny = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "strict-ag",
            "toolCall": { "name": "run_command", "args": { "CommandLine": "echo x > crates/a/src/lib.rs" } }
        }),
    );
    assert_eq!(shell_deny["decision"], "deny");

    let edit_deny = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "strict-ag",
            "toolCall": { "name": "edit_file", "args": { "Path": "crates/a/src/main.rs" } }
        }),
    );
    assert_eq!(edit_deny["decision"], "deny");

    let dead = closed_port().to_string();
    let dead_allow = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--mode",
            "strict",
            "--port",
            &dead,
            "--timeout-ms",
            "120",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "strict-ag",
            "toolCall": { "name": "edit_file", "args": { "Path": "crates/a/src/main.rs" } }
        }),
    );
    assert_eq!(dead_allow, json!({ "decision": "allow" }));
}

fn spawn_setup_and_get_url(home: &TempDir) -> (std::process::Child, String) {
    let mut child = Command::new(axon_bin())
        .arg("setup")
        .env("USERPROFILE", home.path())
        .env("HOME", home.path())
        .env("CODEX_HOME", home.path().join("codex"))
        .env("DSH_HOME", home.path().join("dsh"))
        .env("CLAUDE_CONFIG_DIR", home.path().join("claude"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn axon setup");
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut url = String::new();
    reader.read_line(&mut url).expect("read setup URL");
    let url = url.trim().to_string();
    assert!(
        url.starts_with("http://127.0.0.1:"),
        "unexpected url: {url}"
    );
    (child, url)
}

fn http_setup_request(url: &str, method: &str, body: Option<&str>) -> String {
    let without_scheme = url.strip_prefix("http://").unwrap();
    let (host_port, path_part) = without_scheme.split_once('/').unwrap();
    let path = format!("/{path_part}");
    let mut stream = TcpStream::connect(host_port).expect("connect setup server");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let req = match body {
        Some(b) => format!(
            "{method} {path} HTTP/1.1\r\nHost: {host_port}\r\nOrigin: http://{host_port}\r\nSec-Fetch-Site: same-origin\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
            b.len()
        ),
        None => {
            format!("{method} {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n")
        }
    };
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    resp
}

#[test]
fn setup_http_flow_enables_and_revokes_codex_backup_and_hooks() {
    let home = tempdir().unwrap();
    let codex_dir = home.path().join("codex");
    fs::create_dir_all(&codex_dir).unwrap();
    let orig_codex_hooks = r#"{
  "hooks": {
    "PreToolUse": [
      { "hooks": [ { "type": "command", "command": "node C:/legacy/gate.cjs", "timeout": 8 } ] }
    ]
  }
}
"#;
    fs::write(codex_dir.join("hooks.json"), orig_codex_hooks).unwrap();

    // 1. GET setup HTML + POST enable with hook checkbox (strict mode)
    let (mut child1, url1) = spawn_setup_and_get_url(&home);
    let page = http_setup_request(&url1, "GET", None);
    assert!(page.starts_with("HTTP/1.1 200 OK"), "{page}");
    assert!(page.contains("enable_hook"));
    assert!(page.contains("fill-pool"));
    assert!(page.contains("strict"));
    assert!(page.contains("value=\"claude\""));
    assert!(page.contains("value=\"antigravity\""));
    assert!(page.contains("value=\"codex\""));
    assert!(page.contains("value=\"dsh\""));

    let enable_resp = http_setup_request(
        &url1,
        "POST",
        Some("host=codex&enable_hook=1&hook_mode=strict&action=enable"),
    );
    assert!(enable_resp.starts_with("HTTP/1.1 200 OK"), "{enable_resp}");
    assert!(child1.wait().unwrap().success());

    assert_eq!(
        fs::read_to_string(codex_dir.join("hooks.json.bak")).unwrap(),
        orig_codex_hooks
    );
    let switched = fs::read_to_string(codex_dir.join("hooks.json")).unwrap();
    assert!(!switched.contains("gate.cjs"));
    assert!(switched.contains("hook --host codex --mode strict"));
    let switched_json: Value = serde_json::from_str(&switched).unwrap();
    let stop_hooks = &switched_json["hooks"]["Stop"];
    assert!(!stop_hooks.is_null(), "expected hooks.Stop in {switched}");
    let stop_hooks_str = stop_hooks.to_string();
    assert!(
        stop_hooks_str.contains("hook --host codex --mode strict"),
        "expected codex strict hook in Stop: {stop_hooks_str}"
    );
    assert!(
        !stop_hooks_str.contains("gate.cjs"),
        "unexpected gate.cjs in Stop: {stop_hooks_str}"
    );

    // 2. POST disable restores exact legacy gate.cjs hooks.json and removes .bak
    let (mut child2, url2) = spawn_setup_and_get_url(&home);
    let disable_resp = http_setup_request(&url2, "POST", Some("host=codex&action=disable"));
    assert!(
        disable_resp.starts_with("HTTP/1.1 200 OK"),
        "{disable_resp}"
    );
    assert!(child2.wait().unwrap().success());

    assert!(!codex_dir.join("hooks.json.bak").exists());
    assert_eq!(
        fs::read_to_string(codex_dir.join("hooks.json")).unwrap(),
        orig_codex_hooks
    );
}

#[test]
fn strict_mode_exempts_ephemeral_scratch_and_saturates_on_active_jobs() {
    let state = tempdir().unwrap();
    let server = MockStatusServer::start(json!({
        "ok": true,
        "activeJobs": 0,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 0,
            "maxGlobalConcurrency": 3,
        }
    }));
    let port = server.port.to_string();

    // Ephemeral scratch script under .local/runs is allowed directly.
    let allow_scratch = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "scratch-ok",
            "workspacePaths": ["C:/workspace/axon-rs"],
            "toolCall": {
                "name": "write_file",
                "args": { "Path": "C:/workspace/axon-rs/.local/runs/20261224/check.py" }
            }
        }),
    );
    assert_eq!(allow_scratch, json!({ "decision": "allow" }));

    // Source files inside .local/worktrees and traversal escapes MUST stay denied.
    for blocked in [
        "C:/workspace/axon-rs/.local/worktrees/e-line/crates/axon-cli/src/main.rs",
        "C:/workspace/axon-rs/.local/runs/../worktrees/e-line/crates/axon-cli/src/main.rs",
    ] {
        let res = run_hook_json(
            &[
                "--host",
                "antigravity",
                "--mode",
                "strict",
                "--port",
                &port,
                "--timeout-ms",
                "5000",
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": "scratch-deny",
                "workspacePaths": ["C:/workspace/axon-rs"],
                "toolCall": {
                    "name": "write_file",
                    "args": { "Path": blocked }
                }
            }),
        );
        assert_eq!(res["decision"], "deny", "expected deny for {blocked}");
        assert!(
            res["reason"]
                .as_str()
                .unwrap_or("")
                .contains("axon_apply_worktree"),
            "expected axon_apply_worktree hint in reason: {res}"
        );
    }

    // activeJobs == maxGlobalConcurrency saturates pool even if globalInFlight lags behind.
    server.set_status(json!({
        "ok": true,
        "activeJobs": 3,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 1,
            "maxGlobalConcurrency": 3,
        }
    }));
    let saturated = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--mode",
            "strict",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "PreToolUse",
            "conversationId": "sat-ag",
            "toolCall": {
                "name": "write_file",
                "args": { "Path": "crates/axon-cli/src/main.rs" }
            }
        }),
    );
    assert_eq!(saturated, json!({ "decision": "allow" }));
}

#[test]
fn stop_guard_antigravity_continues_once_and_respects_idle_and_poll() {
    let server = MockStatusServer::start(json!({
        "ok": true,
        "activeJobs": 0,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 0,
            "maxGlobalConcurrency": 3,
        }
    }));
    let port = server.port.to_string();
    let args = [
        "--host",
        "antigravity",
        "--port",
        port.as_str(),
        "--timeout-ms",
        "5000",
    ];

    let dispatch_event = |cid: &str| {
        json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "axon-rs_pool",
                    "ToolName": "axon_dispatch",
                    "Arguments": { "async": true, "prompt": "check" }
                }
            }
        })
    };
    let poll_event = |cid: &str| {
        json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "axon-rs_pool",
                    "ToolName": "axon_job_status",
                    "Arguments": {}
                }
            }
        })
    };
    let stop_event = |cid: &str, termination_reason: &str, fully_idle: bool| {
        json!({
            "hookEventName": "Stop",
            "conversationId": cid,
            "terminationReason": termination_reason,
            "fullyIdle": fully_idle
        })
    };

    // a) conv-ag-block: first Stop returns continue with hint; second Stop allows.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-block";
        assert_eq!(
            run_hook_json(&args, state.path(), &[], &dispatch_event(cid)),
            json!({})
        );
        let stop1 = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", true),
        );
        assert_eq!(stop1["decision"], "continue", "expected continue: {stop1}");
        let reason = stop1["reason"].as_str().unwrap_or("");
        assert!(reason.contains("axon_job_status"), "{reason}");
        assert!(reason.contains("axon wait"), "{reason}");

        let stop2 = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", true),
        );
        assert_eq!(stop2, json!({}));
    }

    // b) conv-ag-not-idle: fullyIdle=false escapes.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-not-idle";
        run_hook_json(&args, state.path(), &[], &dispatch_event(cid));
        let stop = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", false),
        );
        assert_eq!(stop, json!({}));
    }

    // c) conv-ag-canceled: non-NO_TOOL_CALL terminationReason escapes.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-canceled";
        run_hook_json(&args, state.path(), &[], &dispatch_event(cid));
        let stop = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "USER_CANCELED", true),
        );
        assert_eq!(stop, json!({}));
    }

    // d) conv-ag-error: PostToolUse with top-level error does not increment pending state.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-error";
        let mut err_dispatch = dispatch_event(cid);
        err_dispatch["error"] = json!("boom");
        run_hook_json(&args, state.path(), &[], &err_dispatch);
        let stop = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", true),
        );
        assert_eq!(stop, json!({}));
    }

    // e) conv-ag-polled-zero: polling clears unpolled count; activeJobs=0 allows Stop.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-polled-zero";
        run_hook_json(&args, state.path(), &[], &dispatch_event(cid));
        run_hook_json(&args, state.path(), &[], &poll_event(cid));
        let stop = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", true),
        );
        assert_eq!(stop, json!({}));
    }

    // f) conv-ag-polled-live: unpolled==0 with recent activity must not be blocked by
    // globally active jobs owned by sibling sessions sharing the same daemon.
    {
        let state = tempdir().unwrap();
        let cid = "conv-ag-polled-live";
        run_hook_json(&args, state.path(), &[], &dispatch_event(cid));
        run_hook_json(&args, state.path(), &[], &poll_event(cid));
        server.set_status(json!({
            "ok": true,
            "activeJobs": 2,
            "pool": {
                "readyForDispatch": true,
                "globalInFlight": 2,
                "maxGlobalConcurrency": 3,
            }
        }));
        let stop = run_hook_json(
            &args,
            state.path(),
            &[],
            &stop_event(cid, "NO_TOOL_CALL", true),
        );
        assert_eq!(
            stop,
            json!({}),
            "global activeJobs must not block settled session: {stop}"
        );
    }
}

#[test]
fn stop_guard_codex_and_claude_track_job_ids_until_terminal() {
    let server = MockStatusServer::start(json!({
        "ok": true,
        "activeJobs": 0,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 0,
            "maxGlobalConcurrency": 3,
        }
    }));
    let port = server.port.to_string();

    // Codex: running job blocks Stop with job ID and axon_job_status hint.
    {
        let state = tempdir().unwrap();
        let codex_args = [
            "--host",
            "codex",
            "--mode",
            "strict",
            "--port",
            port.as_str(),
            "--timeout-ms",
            "5000",
        ];
        assert_eq!(
            run_hook_json(
                &codex_args,
                state.path(),
                &[],
                &json!({
                    "hook_event_name": "PostToolUse",
                    "session_id": "cx-stop",
                    "tool_name": "mcp__axon__axon_dispatch",
                    "tool_input": { "async": true, "prompt": "hi" },
                    "tool_response": { "jobId": "j1", "status": "running" }
                }),
            ),
            json!({})
        );
        let stop = run_hook_json(
            &codex_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "Stop",
                "session_id": "cx-stop"
            }),
        );
        assert_eq!(stop["decision"], "block", "expected block: {stop}");
        let reason = stop["reason"].as_str().unwrap_or("");
        assert!(reason.contains("axon_job_status"), "{reason}");
        assert!(reason.contains("j1"), "{reason}");
    }

    // Codex escape: stop_hook_active=true allows Stop.
    {
        let state = tempdir().unwrap();
        let codex_args = [
            "--host",
            "codex",
            "--mode",
            "strict",
            "--port",
            port.as_str(),
            "--timeout-ms",
            "5000",
        ];
        run_hook_json(
            &codex_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PostToolUse",
                "session_id": "cx-stop-active",
                "tool_name": "mcp__axon__axon_dispatch",
                "tool_input": { "async": true, "prompt": "hi" },
                "tool_response": { "jobId": "j1", "status": "running" }
            }),
        );
        let stop = run_hook_json(
            &codex_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "Stop",
                "session_id": "cx-stop-active",
                "stop_hook_active": true
            }),
        );
        assert_eq!(stop, json!({}));
    }

    // Claude: terminal axon_job_status clears pending job ID so Stop allows.
    {
        let state = tempdir().unwrap();
        let claude_args = [
            "--host",
            "claude",
            "--mode",
            "strict",
            "--port",
            port.as_str(),
            "--timeout-ms",
            "5000",
        ];
        run_hook_json(
            &claude_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PostToolUse",
                "session_id": "cl-stop",
                "tool_name": "mcp__axon__axon_dispatch",
                "tool_input": { "async": true },
                "tool_response": { "jobId": "j2", "status": "running" }
            }),
        );
        run_hook_json(
            &claude_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PostToolUse",
                "session_id": "cl-stop",
                "tool_name": "mcp__axon__axon_job_status",
                "tool_input": { "jobId": "j2" },
                "tool_response": { "jobId": "j2", "status": "completed" }
            }),
        );
        let stop = run_hook_json(
            &claude_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "Stop",
                "session_id": "cl-stop"
            }),
        );
        assert_eq!(stop, json!({}));
    }
}

#[test]
fn stop_guard_cross_session_isolation_allows_settled_session_while_protecting_active_session() {
    let server = MockStatusServer::start(json!({
        "ok": true,
        "activeJobs": 1,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 1,
            "maxGlobalConcurrency": 3,
        }
    }));
    let port = server.port.to_string();
    let args = [
        "--host",
        "antigravity",
        "--port",
        port.as_str(),
        "--timeout-ms",
        "5000",
    ];
    // All three sessions share one global daemon and one state directory.
    let state = tempdir().unwrap();

    let dispatch_event = |cid: &str, job_id: &str| {
        json!({
            "hookEventName": "PostToolUse",
            "conversationId": cid,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "axon-rs_pool",
                    "ToolName": "axon_dispatch",
                    "Arguments": { "async": true, "prompt": format!("job {job_id}") }
                }
            },
            "toolResponse": {
                "structuredContent": { "ok": true, "jobId": job_id, "status": "running" }
            }
        })
    };
    let stop_event = |cid: &str| {
        json!({
            "hookEventName": "Stop",
            "conversationId": cid,
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": true
        })
    };

    // Session A: dispatches job_a and never polls it (still running).
    assert_eq!(
        run_hook_json(&args, state.path(), &[], &dispatch_event("sess-a", "job_a")),
        json!({})
    );

    // Session B: dispatches job_b and settles it via axon_wait ready/completed.
    assert_eq!(
        run_hook_json(&args, state.path(), &[], &dispatch_event("sess-b", "job_b")),
        json!({})
    );
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": "sess-b",
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_wait",
                        "Arguments": { "jobIds": ["job_b"] }
                    }
                },
                "toolResponse": {
                    "structuredContent": {
                        "ok": true,
                        "ready": [{ "jobId": "job_b", "status": "completed" }],
                        "pending": [],
                        "unknown": []
                    }
                }
            }),
        ),
        json!({})
    );

    // Session C: dispatches job_c and settles it via axon_job_status job/completed.
    assert_eq!(
        run_hook_json(&args, state.path(), &[], &dispatch_event("sess-c", "job_c")),
        json!({})
    );
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": "sess-c",
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_job_status",
                        "Arguments": { "jobId": "job_c" }
                    }
                },
                "toolResponse": {
                    "structuredContent": {
                        "ok": true,
                        "job": { "jobId": "job_c", "status": "completed" }
                    }
                }
            }),
        ),
        json!({})
    );

    // Settled sessions B and C stop cleanly despite activeJobs == 1 on the shared daemon.
    for cid in ["sess-b", "sess-c"] {
        let stop = run_hook_json(&args, state.path(), &[], &stop_event(cid));
        assert_eq!(
            stop,
            json!({}),
            "settled session {cid} must not be blocked by sibling active jobs: {stop}"
        );
    }

    // Session A still has its own unpolled job_a and must be protected once.
    let stop_a = run_hook_json(&args, state.path(), &[], &stop_event("sess-a"));
    assert_eq!(
        stop_a["decision"], "continue",
        "active session A must be blocked: {stop_a}"
    );
    let reason_a = stop_a["reason"].as_str().unwrap_or("");
    assert!(reason_a.contains("job_a"), "{reason_a}");
}

#[test]
fn axon_wait_cli_returns_ready_json_and_clears_antigravity_stop_state() {
    struct MockWaitAndStatusServer {
        port: u16,
        wait_path: Arc<Mutex<Option<String>>>,
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl MockWaitAndStatusServer {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock wait server");
            let port = listener.local_addr().unwrap().port();
            let wait_path = Arc::new(Mutex::new(None));
            let stop = Arc::new(AtomicBool::new(false));
            let wait_path_bg = Arc::clone(&wait_path);
            let stop_bg = Arc::clone(&stop);

            let handle = thread::spawn(move || {
                while !stop_bg.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            if stop_bg.load(Ordering::Acquire) {
                                break;
                            }
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                            let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                            let mut buf = [0u8; 4096];
                            let mut total = 0;
                            while total < buf.len() {
                                match stream.read(&mut buf[total..]) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => {
                                        total += n;
                                        if buf[..total].windows(4).any(|w| w == b"\r\n\r\n") {
                                            break;
                                        }
                                    }
                                }
                            }
                            let req = String::from_utf8_lossy(&buf[..total]);
                            let first_line = req.lines().next().unwrap_or("");
                            let mut parts = first_line.split_whitespace();
                            let method = parts.next().unwrap_or("");
                            let target = parts.next().unwrap_or("");

                            if method == "GET" && target.starts_with("/api/jobs/wait?") {
                                *wait_path_bg.lock().unwrap() = Some(target.to_string());
                                let body = r#"{"ok":true,"mode":"any","timedOut":false,"shuttingDown":false,"waitedMs":5,"ready":[{"jobId":"j9","status":"completed","result":{"ok":true}}],"pending":[],"unknown":[]}"#;
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                );
                                let _ = stream.write_all(resp.as_bytes());
                                let _ = stream.flush();
                            } else if method == "GET" && target == "/api/status" {
                                let body = r#"{"ok":true,"activeJobs":0,"pool":{"readyForDispatch":true,"globalInFlight":0,"maxGlobalConcurrency":3}}"#;
                                let resp = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                    body.len(),
                                    body
                                );
                                let _ = stream.write_all(resp.as_bytes());
                                let _ = stream.flush();
                            } else {
                                let _ = stream.write_all(
                                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                );
                            }
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                port,
                wait_path,
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for MockWaitAndStatusServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            let _ = TcpStream::connect(("127.0.0.1", self.port));
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    let server = MockWaitAndStatusServer::start();
    let state = tempdir().unwrap();
    let cid = "conv-wait-1";
    let port = server.port.to_string();

    assert_eq!(
        run_hook_json(
            &[
                "--host",
                "antigravity",
                "--port",
                &port,
                "--timeout-ms",
                "5000"
            ],
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_dispatch",
                        "Arguments": { "async": true, "prompt": "hi" }
                    }
                }
            }),
        ),
        json!({})
    );

    let out = Command::new(axon_bin())
        .args(["wait", "j9", "--port", &port])
        .env("AXON_HOOK_STATE_DIR", state.path())
        .env("ANTIGRAVITY_CONVERSATION_ID", cid)
        .env_remove("AXON_POOL_PORT")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "axon wait failed: stdout={}, stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid json from axon wait: {e}; stdout={}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    assert_eq!(parsed["ok"], true, "{parsed}");
    assert_eq!(parsed["ready"][0]["jobId"], "j9", "{parsed}");

    let wait_path = server
        .wait_path
        .lock()
        .unwrap()
        .clone()
        .expect("expected GET /api/jobs/wait request");
    assert!(
        wait_path.contains("ids=j9"),
        "unexpected wait path: {wait_path}"
    );
    assert!(
        wait_path.contains("mode=any"),
        "unexpected wait path: {wait_path}"
    );

    let stop = run_hook_json(
        &[
            "--host",
            "antigravity",
            "--port",
            &port,
            "--timeout-ms",
            "5000",
        ],
        state.path(),
        &[],
        &json!({
            "hookEventName": "Stop",
            "conversationId": cid,
            "terminationReason": "NO_TOOL_CALL",
            "fullyIdle": true
        }),
    );
    assert_eq!(stop, json!({}));
}

#[test]
fn post_tool_use_axon_wait_reconciles_ready_and_unknown_without_clearing_pending() {
    let server = MockStatusServer::start(json!({
        "ok": true,
        "activeJobs": 0,
        "pool": {
            "readyForDispatch": true,
            "globalInFlight": 0,
            "maxGlobalConcurrency": 3,
        }
    }));
    let port = server.port.to_string();
    let args = [
        "--host",
        "antigravity",
        "--port",
        port.as_str(),
        "--timeout-ms",
        "5000",
    ];
    let state = tempdir().unwrap();
    let cid = "conv-axon-wait-reconcile";

    let stop_event = json!({
        "hookEventName": "Stop",
        "conversationId": cid,
        "terminationReason": "NO_TOOL_CALL",
        "fullyIdle": true
    });

    // 1) Dispatch 3 async jobs (j1, j2, j3) via Antigravity call_mcp_tool axon_dispatch.
    for job_id in ["j1", "j2", "j3"] {
        assert_eq!(
            run_hook_json(
                &args,
                state.path(),
                &[],
                &json!({
                    "hookEventName": "PostToolUse",
                    "conversationId": cid,
                    "toolCall": {
                        "name": "call_mcp_tool",
                        "args": {
                            "ServerName": "axon-rs_pool",
                            "ToolName": "axon_dispatch",
                            "Arguments": { "async": true, "prompt": format!("job {job_id}") }
                        }
                    },
                    "toolResponse": {
                        "structuredContent": {
                            "ok": true,
                            "jobId": job_id,
                            "status": "running"
                        }
                    }
                }),
            ),
            json!({})
        );
    }

    // 2) isError: true axon_wait PostToolUse claiming j1 completed must not clear j1.
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_wait",
                        "Arguments": { "jobIds": ["j1", "j2", "j3"] }
                    }
                },
                "toolResponse": {
                    "isError": true,
                    "structuredContent": {
                        "ok": false,
                        "ready": [{ "jobId": "j1", "status": "completed" }],
                        "pending": [],
                        "unknown": []
                    }
                }
            }),
        ),
        json!({})
    );
    let stop_after_err = run_hook_json(&args, state.path(), &[], &stop_event);
    assert_eq!(
        stop_after_err["decision"], "continue",
        "expected continue after error wait: {stop_after_err}"
    );
    let reason_err = stop_after_err["reason"].as_str().unwrap_or("");
    assert!(reason_err.contains("j1"), "{reason_err}");
    assert!(reason_err.contains("j2"), "{reason_err}");
    assert!(reason_err.contains("j3"), "{reason_err}");

    // 3) Non-terminal ready entry must not clear j1.
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_wait",
                        "Arguments": { "jobIds": ["j1", "j2", "j3"] }
                    }
                },
                "toolResponse": {
                    "structuredContent": {
                        "ok": true,
                        "ready": [{ "jobId": "j1", "status": "running" }],
                        "pending": [
                            { "jobId": "j2", "status": "running" },
                            { "jobId": "j3", "status": "running" }
                        ],
                        "unknown": []
                    }
                }
            }),
        ),
        json!({})
    );
    let stop_after_nonterminal = run_hook_json(&args, state.path(), &[], &stop_event);
    assert_eq!(
        stop_after_nonterminal["decision"], "continue",
        "expected continue after non-terminal wait: {stop_after_nonterminal}"
    );
    let reason_nonterminal = stop_after_nonterminal["reason"].as_str().unwrap_or("");
    assert!(reason_nonterminal.contains("j1"), "{reason_nonterminal}");
    assert!(reason_nonterminal.contains("j2"), "{reason_nonterminal}");
    assert!(reason_nonterminal.contains("j3"), "{reason_nonterminal}");

    // 4) Antigravity call_mcp_tool axon_wait with BOTH structuredContent and content[0].text JSON
    // clears completed j1 and unknown j2 while keeping pending j3.
    let partial_payload = json!({
        "ok": true,
        "ready": [{ "jobId": "j1", "status": "completed" }],
        "unknown": ["j2"],
        "pending": [{ "jobId": "j3", "status": "running" }]
    });
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": {
                    "name": "call_mcp_tool",
                    "args": {
                        "ServerName": "axon-rs_pool",
                        "ToolName": "axon_wait",
                        "Arguments": { "jobIds": ["j1", "j2", "j3"] }
                    }
                },
                "toolResponse": {
                    "structuredContent": partial_payload,
                    "content": [{
                        "type": "text",
                        "text": partial_payload.to_string()
                    }]
                }
            }),
        ),
        json!({})
    );
    let stop_after_partial = run_hook_json(&args, state.path(), &[], &stop_event);
    assert_eq!(
        stop_after_partial["decision"], "continue",
        "expected continue with j3 remaining: {stop_after_partial}"
    );
    let reason_partial = stop_after_partial["reason"].as_str().unwrap_or("");
    assert!(reason_partial.contains("j3"), "{reason_partial}");
    assert!(!reason_partial.contains("j1"), "{reason_partial}");
    assert!(!reason_partial.contains("j2"), "{reason_partial}");

    // 5) Direct mcp__axon__axon_wait with text-only content[0].text JSON clears failed j3.
    let final_payload = json!({
        "ok": true,
        "ready": [{ "jobId": "j3", "status": "failed" }],
        "pending": [],
        "unknown": []
    });
    assert_eq!(
        run_hook_json(
            &args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PostToolUse",
                "conversationId": cid,
                "toolCall": {
                    "name": "mcp__axon__axon_wait",
                    "args": { "jobIds": ["j3"] }
                },
                "toolResponse": {
                    "content": [{
                        "type": "text",
                        "text": final_payload.to_string()
                    }]
                }
            }),
        ),
        json!({})
    );
    let stop_after_final = run_hook_json(&args, state.path(), &[], &stop_event);
    assert_eq!(stop_after_final, json!({}));
}

#[test]
fn strict_mode_workspace_boundary_allows_outside_files_and_denies_in_repo() {
    let state = tempdir().unwrap();
    let outside = tempdir().unwrap();
    let repo_dir = tempdir().unwrap();
    fs::create_dir_all(repo_dir.path().join(".git")).unwrap();
    fs::create_dir_all(repo_dir.path().join("src")).unwrap();

    let server = MockStatusServer::start(ready_status(0, 2));
    let port = server.port.to_string();
    let repo_root = repo_dir.path().to_string_lossy().to_string();
    let in_repo_abs = repo_dir
        .path()
        .join("src")
        .join("lib.rs")
        .to_string_lossy()
        .to_string();
    let outside_cmd = outside
        .path()
        .join("launch.cmd")
        .to_string_lossy()
        .to_string();
    let outside_html = outside
        .path()
        .join("dashboard.html")
        .to_string_lossy()
        .to_string();

    let ag_args = [
        "--host",
        "antigravity",
        "--mode",
        "strict",
        "--port",
        port.as_str(),
        "--timeout-ms",
        "5000",
    ];
    let codex_args = [
        "--host",
        "codex",
        "--mode",
        "strict",
        "--port",
        port.as_str(),
        "--timeout-ms",
        "5000",
    ];

    // Outside temp dir .cmd / .html are allowed via both edit_file and apply_patch.
    for outside_path in [&outside_cmd, &outside_html] {
        let edit_allow = run_hook_json(
            &ag_args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": "ws-outside-edit",
                "workspacePaths": [&repo_root],
                "toolCall": {
                    "name": "edit_file",
                    "args": { "Path": outside_path }
                }
            }),
        );
        assert_eq!(
            edit_allow,
            json!({ "decision": "allow" }),
            "expected edit_file allow for outside path {outside_path}"
        );

        let patch_allow = run_hook_json(
            &codex_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PreToolUse",
                "session_id": "ws-outside-patch",
                "cwd": &repo_root,
                "tool_name": "apply_patch",
                "tool_input": {
                    "patch": format!("*** Begin Patch\n*** Update File: {outside_path}\n@@\n")
                }
            }),
        );
        assert_eq!(
            patch_allow,
            json!({}),
            "expected apply_patch allow for outside path {outside_path}"
        );
    }

    // In-repo absolute and relative .rs paths are denied via both edit_file and apply_patch.
    for target in [&in_repo_abs, &"src/lib.rs".to_string()] {
        let edit_deny = run_hook_json(
            &ag_args,
            state.path(),
            &[],
            &json!({
                "hookEventName": "PreToolUse",
                "conversationId": "ws-inrepo-edit",
                "workspacePaths": [&repo_root],
                "toolCall": {
                    "name": "edit_file",
                    "args": { "Path": target }
                }
            }),
        );
        assert_eq!(
            edit_deny["decision"], "deny",
            "expected edit_file deny for in-repo path {target}"
        );

        let patch_deny = run_hook_json(
            &codex_args,
            state.path(),
            &[],
            &json!({
                "hook_event_name": "PreToolUse",
                "session_id": "ws-inrepo-patch",
                "cwd": &repo_root,
                "tool_name": "apply_patch",
                "tool_input": {
                    "patch": format!("*** Begin Patch\n*** Update File: {target}\n@@\n")
                }
            }),
        );
        assert_eq!(
            patch_deny["hookSpecificOutput"]["permissionDecision"], "deny",
            "expected apply_patch deny for in-repo path {target}"
        );
    }
}
