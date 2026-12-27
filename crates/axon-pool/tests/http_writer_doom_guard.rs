use axon_pool::http_writer::guard::{
    DOOM_LOOP_FAILURE_REASON, GuardAction, TurnToolObservation, WriterDoomGuard,
    extract_tool_error_sig, tool_args_sha256,
};
use axon_pool::{HttpWriterConfig, IsolatedWorktree, resolve_node_exe, run_http_tool_writer};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

struct MockServer {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(responses: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("mock addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let rec = Arc::clone(&recorded);
        let st = Arc::clone(&stop);
        let mut queue: VecDeque<Value> = responses.into();
        let handle = thread::spawn(move || {
            for stream in listener.incoming() {
                if st.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = stream else { break };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let Some(body) = read_http_body(&mut stream) else {
                    continue;
                };
                if let Ok(val) = serde_json::from_slice::<Value>(&body) {
                    rec.lock().expect("lock recorded").push(val);
                }
                let payload = queue
                    .pop_front()
                    .unwrap_or_else(|| text_resp("done", 1, 1))
                    .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Self {
            addr,
            recorded,
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn recorded(&self) -> Vec<Value> {
        self.recorded.lock().expect("lock recorded").clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_body(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let content_len = String::from_utf8_lossy(&buf[..header_end])
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(buf[header_end..buf.len().min(header_end + content_len)].to_vec())
}

fn tool_resp(calls: &[(&str, &str, Value)], prompt: u64, completion: u64) -> Value {
    let tool_calls: Vec<Value> = calls
        .iter()
        .map(|(id, name, args)| {
            json!({
                "id": id,
                "type": "function",
                "function": { "name": name, "arguments": args.to_string() }
            })
        })
        .collect();
    json!({
        "id": "chatcmpl-mock",
        "model": "mock-writer",
        "choices": [{
            "index": 0,
            "finish_reason": "tool_calls",
            "message": { "role": "assistant", "content": null, "tool_calls": tool_calls }
        }],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion
        }
    })
}

fn text_resp(content: &str, prompt: u64, completion: u64) -> Value {
    json!({
        "id": "chatcmpl-mock",
        "model": "mock-writer",
        "choices": [{
            "index": 0,
            "finish_reason": "stop",
            "message": { "role": "assistant", "content": content }
        }],
        "usage": {
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion
        }
    })
}

fn git(dir: &Path, args: &[&str]) {
    let mut cmd = Command::new("git");
    cmd.current_dir(dir).args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.output().expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn setup_worktree(tmp: &TempDir, files: &[(&str, &str)]) -> (TempDir, IsolatedWorktree) {
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).expect("create repo dir");
    git(&repo, &["init"]);
    git(&repo, &["config", "user.name", "Test"]);
    git(&repo, &["config", "user.email", "test@example.com"]);
    for (rel, body) in files {
        let p = repo.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&p, body).expect("write file");
    }
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "init"]);
    let wt_base = TempDir::new().expect("wt base");
    let wt = IsolatedWorktree::create(&repo, wt_base.path()).expect("create worktree");
    (wt_base, wt)
}

fn node_verify_with_error(file: &str, needle: &str, err_line: &str) -> String {
    let node = resolve_node_exe();
    format!(
        "\"{}\" -e \"const fs=require('fs');if(fs.readFileSync('{}','utf8').includes('{}'))process.exit(0);console.error('{}');process.exit(1)\"",
        Path::new(&node).display(),
        file,
        needle,
        err_line
    )
}

fn user_hint_messages(req: &Value) -> Vec<String> {
    req["messages"]
        .as_array()
        .expect("messages array")
        .iter()
        .filter(|m| m["role"] == "user")
        .filter_map(|m| m["content"].as_str())
        .filter(|s| {
            s.starts_with("[Hint]") || s.starts_with("[Budget]") || s.starts_with("Stop repeating")
        })
        .map(str::to_string)
        .collect()
}

fn obs(tool_name: &str, args: Value, ok: bool, error_sig: Option<&str>) -> TurnToolObservation {
    TurnToolObservation {
        tool_name: tool_name.to_string(),
        args_sha256: tool_args_sha256(&args.to_string()),
        ok,
        error_sig: error_sig.map(str::to_string),
    }
}

#[test]
fn edit_file_repeat_failure_injects_hint_then_aborts_early() {
    let tmp = TempDir::new().expect("tmp");
    let (_wt_base, wt) = setup_worktree(&tmp, &[("src/lib.rs", "pub fn val() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let bad_edit = json!({
        "path": "src/lib.rs",
        "mode": "replace",
        "old_text": "NON_EXISTENT_SNIPPET",
        "new_text": "pub fn val() -> i32 { 42 }"
    });

    let server = MockServer::start(vec![
        tool_resp(&[("e1", "edit_file", bad_edit.clone())], 100, 10),
        tool_resp(&[("e2", "edit_file", bad_edit.clone())], 110, 15),
        tool_resp(&[("e3", "edit_file", bad_edit.clone())], 120, 20),
        tool_resp(&[("e4", "edit_file", bad_edit)], 130, 25),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 8,
        verify_command: None,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let err = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-writer",
        "Change val to 42.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect_err("must abort on 3rd identical failing edit_file");

    assert_eq!(err.failure_reason, DOOM_LOOP_FAILURE_REASON);
    assert_eq!(err.turns_used, 3);
    assert!(!err.mutated_worktree);
    assert!(
        err.failure_signature
            .as_deref()
            .is_some_and(|s| s.starts_with("repeat_tool:edit_file:")),
        "unexpected signature: {:?}",
        err.failure_signature
    );
    assert_eq!(err.usage.prompt_tokens, Some(330));
    assert_eq!(err.usage.completion_tokens, Some(45));

    let recorded = server.recorded();
    assert_eq!(recorded.len(), 3);
    assert!(user_hint_messages(&recorded[1]).is_empty());
    let turn3_hints = user_hint_messages(&recorded[2]);
    assert_eq!(
        turn3_hints.len(),
        1,
        "expected exactly one deduplicated hint, got: {turn3_hints:?}"
    );
    assert!(turn3_hints[0].contains("read_file"));
    assert!(turn3_hints[0].contains("old_text"));
}

#[test]
fn intervening_read_file_and_edit_file_reset_stall_counters_without_false_abort() {
    let tmp = TempDir::new().expect("tmp");
    let (_wt_base, wt) = setup_worktree(&tmp, &[("src/lib.rs", "pub fn val() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let bad_edit = json!({
        "path": "src/lib.rs",
        "mode": "replace",
        "old_text": "MISSING",
        "new_text": "42"
    });
    let good_edit = json!({
        "path": "src/lib.rs",
        "mode": "replace",
        "old_text": "1",
        "new_text": "42"
    });

    // Subcase A: 2 failed edits -> successful read_file -> 1 failed edit (must not abort) -> valid edit -> finish
    let server = MockServer::start(vec![
        tool_resp(&[("c1", "edit_file", bad_edit.clone())], 10, 5),
        tool_resp(&[("c2", "edit_file", bad_edit.clone())], 10, 5),
        tool_resp(&[("c3", "read_file", json!({"path": "src/lib.rs"}))], 10, 5),
        tool_resp(&[("c4", "edit_file", bad_edit.clone())], 10, 5),
        tool_resp(&[("c5", "edit_file", good_edit.clone())], 10, 5),
        text_resp("fixed", 10, 5),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 8,
        verify_command: None,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let outcome = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-writer",
        "Change 1 to 42.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("read_file reset must prevent false abort");
    assert_eq!(outcome.edits_applied, 1);
    assert!(
        fs::read_to_string(wt.worktree_path().join("src/lib.rs"))
            .unwrap()
            .contains("42")
    );

    // Subcase B: 2 failed edits -> successful edit_file resets stall counters cleanly
    let mut guard = WriterDoomGuard::new();
    let bad_obs = [obs(
        "edit_file",
        bad_edit.clone(),
        false,
        Some("old_text was not found"),
    )];
    let ok_edit_obs = [obs("edit_file", good_edit, true, None)];
    assert_eq!(
        guard.observe_turn(&bad_obs, 6, 0, false),
        GuardAction::Continue
    );
    assert!(matches!(
        guard.observe_turn(&bad_obs, 5, 0, false),
        GuardAction::InjectHint(_)
    ));
    assert_eq!(
        guard.observe_turn(&ok_edit_obs, 4, 1, true),
        GuardAction::Continue
    );
    assert_eq!(
        guard.observe_turn(&bad_obs, 3, 1, true),
        GuardAction::Continue
    );
}

#[test]
fn same_run_verify_error_signature_without_edit_aborts_and_exposes_failure_signature() {
    let tmp = TempDir::new().expect("tmp");
    let (_wt_base, wt) = setup_worktree(&tmp, &[("src/lib.rs", "pub fn val() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let verify_cmd = node_verify_with_error("src/lib.rs", "42", "error: expected 42 found 99");

    let server = MockServer::start(vec![
        tool_resp(
            &[(
                "c1",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "1", "new_text": "99"}),
            )],
            20,
            5,
        ),
        tool_resp(&[("c2", "run_verify", json!({}))], 20, 5),
        tool_resp(&[("c3", "read_file", json!({"path": "src/lib.rs"}))], 20, 5),
        tool_resp(&[("c4", "run_verify", json!({}))], 20, 5),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 8,
        verify_command: Some(verify_cmd),
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let err = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-writer",
        "Change 1 to 42.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect_err("repeated verify signature without edit must abort");

    assert_eq!(err.failure_reason, DOOM_LOOP_FAILURE_REASON);
    assert_eq!(err.turns_used, 4);
    assert!(err.mutated_worktree);
    assert_eq!(
        err.failure_signature.as_deref(),
        Some("error: expected 42 found 99")
    );
}

#[test]
fn intervening_edit_resets_verify_error_signature_stall() {
    let mut guard = WriterDoomGuard::new();
    let v_fail = [obs(
        "run_verify",
        json!({}),
        false,
        Some("error: expected 42 found 99"),
    )];
    let edit_ok = [obs(
        "edit_file",
        json!({"path": "src/lib.rs", "mode": "replace", "old_text": "99", "new_text": "41"}),
        true,
        None,
    )];

    assert_eq!(
        guard.observe_turn(&v_fail, 6, 1, false),
        GuardAction::Continue
    );
    assert_eq!(
        guard.observe_turn(&edit_ok, 5, 2, true),
        GuardAction::Continue
    );
    assert_eq!(
        guard.observe_turn(&v_fail, 4, 2, false),
        GuardAction::Continue
    );
}

#[test]
fn remaining_turns_le_2_with_dirty_edits_injects_convergence_hint_once() {
    let tmp = TempDir::new().expect("tmp");
    let (_wt_base, wt) = setup_worktree(&tmp, &[("src/lib.rs", "pub fn val() -> i32 { 1 }\n")]);
    let owned = vec!["src/lib.rs".to_string()];
    let verify_cmd = node_verify_with_error("src/lib.rs", "42", "error: expected 42");

    let server = MockServer::start(vec![
        tool_resp(&[("c1", "read_file", json!({"path": "src/lib.rs"}))], 10, 5),
        tool_resp(
            &[(
                "c2",
                "edit_file",
                json!({"path": "src/lib.rs", "mode": "replace", "old_text": "1", "new_text": "42"}),
            )],
            10,
            5,
        ),
        tool_resp(&[("c3", "read_file", json!({"path": "src/lib.rs"}))], 10, 5),
        tool_resp(&[("c4", "run_verify", json!({}))], 10, 5),
    ]);
    let cfg = HttpWriterConfig {
        max_turns: 4,
        verify_command: Some(verify_cmd),
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let outcome = run_http_tool_writer(
        &server.base_url(),
        None,
        &BTreeMap::new(),
        "mock-writer",
        "Change 1 to 42.",
        wt.worktree_path(),
        &owned,
        &cfg,
        &cancel,
    )
    .expect("convergence run should succeed on turn 4");

    assert!(outcome.verify_passed);
    let recorded = server.recorded();
    assert_eq!(recorded.len(), 4);
    assert!(user_hint_messages(&recorded[1]).is_empty());
    let turn3_hints = user_hint_messages(&recorded[2]);
    assert_eq!(turn3_hints.len(), 1);
    assert!(turn3_hints[0].contains("run_verify"));
    let turn4_hints = user_hint_messages(&recorded[3]);
    assert_eq!(
        turn4_hints.len(),
        1,
        "convergence hint must only be emitted once, got: {turn4_hints:?}"
    );
}

#[test]
fn stalled_all_fail_rounds_with_varying_args_abort_after_three_rounds() {
    let mut guard = WriterDoomGuard::new();
    let sig = Some("`old_text` was not found in `src/lib.rs`");
    for turn_idx in 0..2 {
        let round = [obs(
            "edit_file",
            json!({"path": "src/lib.rs", "mode": "replace", "old_text": format!("miss_{turn_idx}"), "new_text": "x"}),
            false,
            sig,
        )];
        assert_eq!(
            guard.observe_turn(&round, 8 - turn_idx, 0, false),
            GuardAction::Continue
        );
    }
    let round3 = [obs(
        "edit_file",
        json!({"path": "src/lib.rs", "mode": "replace", "old_text": "miss_2", "new_text": "x"}),
        false,
        sig,
    )];
    match guard.observe_turn(&round3, 5, 0, false) {
        GuardAction::AbortDoomLoop {
            reason,
            signature,
            detail,
        } => {
            assert_eq!(reason, DOOM_LOOP_FAILURE_REASON);
            assert!(signature.starts_with("stalled_round:"));
            assert!(detail.contains("3 consecutive all-failed tool rounds"));
        }
        other => panic!("expected AbortDoomLoop, got {other:?}"),
    }
}

#[test]
fn unit_helpers_canonicalize_args_and_extract_error_sigs() {
    let a = tool_args_sha256(r#"{ "b": 2, "a": 1 }"#);
    let b = tool_args_sha256(r#"{"a":1,"b":2}"#);
    assert_eq!(a, b);
    assert_ne!(a, tool_args_sha256("not json"));

    assert_eq!(
        extract_tool_error_sig(
            "run_verify",
            &json!({"ok": false}),
            Some("error[E0308]: mismatch")
        ),
        "error[E0308]: mismatch"
    );
    assert_eq!(
        extract_tool_error_sig(
            "run_verify",
            &json!({"ok": false, "error": "run_verify is not enabled"}),
            Some("stale_sig"),
        ),
        "run_verify is not enabled"
    );
    assert_eq!(
        extract_tool_error_sig(
            "edit_file",
            &json!({"ok": false, "error": "bad\nline2"}),
            None
        ),
        "bad"
    );
}
