use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use axon_pool_scheduler::{
    HARD_MAX_WRITER_BEST_OF_N, PoolScheduler, WriterBonStrategy, WriterDispatchRequest,
    wall_now_ms,
};
use axon_pool_transport::config::{CostTier, EndpointConfig, PoolConfig};
use axon_pool_transport::ledger::PoolLedger;
use axon_pool_worktree::http_writer::symbols::{handle_file_outline, handle_find_symbol};
use axon_pool_worktree::http_writer::{
    HttpWriterConfig, build_writer_tools, run_http_tool_writer,
};
use axon_pool_transport::http::{ToolChatMessage, post_openai_chat_with_tools};
use axon_security::l0_redact::OutboundSecretPolicy;
use serde_json::{Value, json};
use tempfile::TempDir;

fn init_git_repo(dir: &Path, files: &[(&str, &str)]) {
    for (rel, body) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(p, body).unwrap();
    }
    for args in [
        vec!["init", "-b", "main"],
        vec!["config", "user.email", "test@axon.local"],
        vec!["config", "user.name", "Axon Test"],
        vec!["add", "."],
        vec!["commit", "-m", "init"],
    ] {
        let st = Command::new("git")
            .current_dir(dir)
            .args(args)
            .status()
            .unwrap();
        assert!(st.success(), "git command failed");
    }
}

fn make_endpoint(id: &str, base_url: &str, model: &str, max_conc: usize) -> EndpointConfig {
    EndpointConfig {
        id: id.to_string(),
        display_name: id.to_string(),
        enabled: true,
        family: "openai".to_string(),
        base_url: base_url.to_string(),
        api_key_env: None,
        model: model.to_string(),
        cost_tier: CostTier::FreePool,
        max_concurrency: max_conc,
        timeout_ms: 120_000,
        allow_private_network: true,
        supports_tools: true,
        ..EndpointConfig::default()
    }
}

fn make_scheduler(eps: Vec<EndpointConfig>, max_best_of_n: usize) -> PoolScheduler {
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.max_global_concurrency = 8;
    cfg.policy.max_writer_concurrency = Some(6);
    cfg.policy.max_best_of_n = max_best_of_n;
    cfg.endpoints = eps;
    PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap()
}

fn read_http_request(stream: &mut std::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut content_len = 0usize;
    let mut header_end = None;
    loop {
        let n = stream.read(&mut chunk).unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            header_end = Some(pos + 4);
            let hdr = String::from_utf8_lossy(&buf[..pos]);
            for line in hdr.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
        }
        if let Some(end) = header_end
            && buf.len() >= end + content_len
        {
            break;
        }
    }
    let end = header_end.unwrap_or(0);
    String::from_utf8_lossy(&buf[end..]).into_owned()
}

fn spawn_mock_server<F>(handler: F) -> String
where
    F: Fn(&Value) -> Value + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let h = Arc::clone(&handler);
            thread::spawn(move || {
                let mut stream = stream;
                let body = read_http_request(&mut stream);
                let req: Value = serde_json::from_str(&body).unwrap_or_else(|_| json!({}));
                let resp_json = h(&req).to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_json.len(),
                    resp_json
                );
                let _ = stream.write_all(resp.as_bytes());
            });
        }
    });
    format!("http://{addr}/v1")
}

fn tool_call_resp(model: &str, name: &str, args: Value) -> Value {
    json!({
        "model": model,
        "choices": [{
            "finish_reason": "tool_calls",
            "message": {
                "role": "assistant",
                "content": "",
                "tool_calls": [{
                    "id": "tc_1",
                    "type": "function",
                    "function": { "name": name, "arguments": args.to_string() }
                }]
            }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10 }
    })
}

fn done_resp(model: &str, text: &str) -> Value {
    json!({
        "model": model,
        "choices": [{
            "finish_reason": "stop",
            "message": { "role": "assistant", "content": text }
        }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 10 }
    })
}

#[test]
fn plan_writer_best_of_n_validates_bounds_and_caps() {
    let sched = make_scheduler(vec![make_endpoint("ep-a", "http://127.0.0.1:9/v1", "m", 2)], 3);
    let now = wall_now_ms();

    let mut req = WriterDispatchRequest::simple("r1", "fix", vec!["a.mjs".into()], CostTier::FreePool);
    req.best_of_n = 0;
    assert!(sched.plan_writer_best_of_n(&req, now).is_err());
    req.best_of_n = HARD_MAX_WRITER_BEST_OF_N + 1;
    assert!(sched.plan_writer_best_of_n(&req, now).is_err());

    // Missing verify_command degrades cleanly to 1.
    req.best_of_n = 2;
    req.verify_command = None;
    let p_no_v = sched.plan_writer_best_of_n(&req, now).unwrap();
    assert_eq!(p_no_v.effective_n, 1);
    assert!(p_no_v.degraded_to_single);
    assert_eq!(p_no_v.reason, "writer_best_of_n_requires_verify_command");

    // With verify_command and max_concurrency=2, effective_n=2.
    req.verify_command = Some("node --test".into());
    let p_ok = sched.plan_writer_best_of_n(&req, now).unwrap();
    assert_eq!(p_ok.effective_n, 2);
    assert!(!p_ok.degraded_to_single);
    assert_eq!(p_ok.reason, "writer_best_of_n_active");
}

#[test]
fn dispatch_writer_best_of_n_picks_verified_winner_and_cleans_loser() {
    let repo = TempDir::new().unwrap();
    let wt_base = TempDir::new().unwrap();
    init_git_repo(
        repo.path(),
        &[
            ("math.mjs", "export function add(a, b) { return a - b; }\n"),
            (
                "math.test.mjs",
                "import test from 'node:test';\nimport assert from 'node:assert/strict';\n\
                 import { add } from './math.mjs';\n\
                 test('add', () => { assert.equal(add(2, 3), 5); });\n",
            ),
        ],
    );

    let seq = Arc::new(AtomicUsize::new(0));
    let seq_h = Arc::clone(&seq);
    let url = spawn_mock_server(move |body| {
        let msgs = body["messages"].as_array().unwrap();
        let has_tool_result = msgs.iter().any(|m| m["role"] == "tool");
        if !has_tool_result {
            let idx = seq_h.fetch_add(1, Ordering::SeqCst);
            // Candidate 0 writes a buggy implementation (fails node --test); candidate 1 writes correct fix.
            let content = if idx == 0 {
                "export function add(a, b) { return a * b; }\n"
            } else {
                "export function add(a, b) { return a + b; }\n"
            };
            let _ = tool_call_resp("m", "edit_file", json!({
                "path": "math.mjs",
                "mode": "write",
                "content": content,
            }));
            json!({
                "model": "m",
                "choices": [{
                    "finish_reason": "tool_calls",
                    "message": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [
                            {
                                "id": "tc_edit",
                                "type": "function",
                                "function": {
                                    "name": "edit_file",
                                    "arguments": json!({"path":"math.mjs","mode":"write","content":content}).to_string()
                                }
                            },
                            {
                                "id": "tc_ver",
                                "type": "function",
                                "function": { "name": "run_verify", "arguments": "{}" }
                            }
                        ]
                    }
                }],
                "usage": { "prompt_tokens": 10, "completion_tokens": 10 }
            })
        } else {
            done_resp("m", "done")
        }
    });

    let sched = make_scheduler(vec![make_endpoint("ep-local", &url, "m", 4)], 3);
    let mut req = WriterDispatchRequest::simple(
        "bon_test",
        "Fix add(a, b) in math.mjs so node --test passes.",
        vec!["math.mjs".into()],
        CostTier::FreePool,
    );
    req.best_of_n = 2;
    req.verify_command = Some("node --test math.test.mjs".into());
    req.max_turns = Some(3);

    let cancel = AtomicBool::new(false);
    let res = sched
        .dispatch_writer_best_of_n(&req, repo.path(), wt_base.path(), false, &cancel)
        .unwrap();

    assert_eq!(res.plan.effective_n, 2);
    assert_eq!(res.attempts.len(), 2);
    let receipt = res.winner_receipt.expect("expected verified winner");
    assert_eq!(receipt.verify_passed, Some(true));
    let wt = res.winner_worktree.expect("winner worktree retained");
    let winner_content = fs::read_to_string(wt.worktree_path().join("math.mjs")).unwrap();
    assert!(winner_content.contains("a + b"));
    assert_eq!(res.attempts.iter().filter(|a| a.won).count(), 1);
    assert_eq!(
        res.attempts.iter().filter(|a| !a.worktree_retained).count(),
        1
    );
    // Only winner worktree directory should remain inside wt_base.
    let remaining: Vec<_> = fs::read_dir(wt_base.path()).unwrap().flatten().collect();
    assert_eq!(remaining.len(), 1, "loser worktree must be cleaned up");
    wt.cleanup();
}

#[test]
#[ignore = "hits live local OpenAI-compatible gateway configured via AXON_LIVE_E2E_URL"]
fn live_e2e_symbol_nav_and_writer_best_of_n() {
    let live_url = std::env::var("AXON_LIVE_E2E_URL")
        .expect("set AXON_LIVE_E2E_URL (e.g. http://<lan-ip>:11430/v1) to run live E2E");
    let live_model = std::env::var("AXON_LIVE_E2E_MODEL")
        .unwrap_or_else(|_| "qwen4-35b-a3b".to_string());
    // --- E2E-1: 3A symbol navigation tool call with live qwen4-35b-a3b ---
    let repo1 = TempDir::new().unwrap();
    init_git_repo(
        repo1.path(),
        &[
            (
                "lib/calc.mjs",
                "export function helperOffset() {\n  return 7;\n}\nexport function computeScore(x) {\n  return x + helperOffset();\n}\n",
            ),
            (
                "app/main.mjs",
                "import { computeScore } from '../lib/calc.mjs';\nexport function runApp(x) {\n  return computeScore(x);\n}\n",
            ),
            (
                "app/main.test.mjs",
                "import test from 'node:test';\nimport assert from 'node:assert/strict';\n\
                 import { runApp } from './main.mjs';\n\
                 test('runApp', () => { assert.equal(runApp(10), 27); });\n",
            ),
        ],
    );
    let ep_live = make_endpoint("lan-qwen4-35b-a3b", &live_url, &live_model, 14);
    let cfg = HttpWriterConfig {
        max_turns: 6,
        max_tokens_per_turn: Some(1024),
        total_timeout_ms: 120_000,
        verify_command: Some("node --test app/main.test.mjs".into()),
        verify_timeout_ms: 30_000,
        outbound_secret_policy: OutboundSecretPolicy::TieredRedact,
        ..HttpWriterConfig::default()
    };
    let cancel = AtomicBool::new(false);
    let empty_headers = std::collections::BTreeMap::new();
    let tools = build_writer_tools(true);
    let probe_msgs = vec![
        ToolChatMessage::system(
            "You are a code navigation assistant. Always call find_symbol or file_outline when asked to inspect a symbol.",
        ),
        ToolChatMessage::user(
            "Use find_symbol to locate the definition and callers of `computeScore`.",
        ),
    ];
    let probe_res = post_openai_chat_with_tools(
        &live_url,
        None,
        &empty_headers,
        &live_model,
        &probe_msgs,
        &tools,
        Some(256),
        60_000,
        &cancel,
    )
    .expect("live symbol tool probe failed");
    let sym_call = probe_res
        .tool_calls
        .iter()
        .find(|tc| tc.function.name == "find_symbol" || tc.function.name == "file_outline")
        .expect("expected live model to invoke find_symbol or file_outline");
    let sym_args: Value = serde_json::from_str(&sym_call.function.arguments).unwrap();
    let mut r_hits = 0u32;
    let mut r_cats = Vec::new();
    let canon_r1 = repo1.path().canonicalize().unwrap();
    let sym_out = if sym_call.function.name == "find_symbol" {
        handle_find_symbol(
            &canon_r1,
            &sym_args,
            OutboundSecretPolicy::TieredRedact,
            &mut r_hits,
            &mut r_cats,
        )
    } else {
        handle_file_outline(
            &canon_r1,
            &sym_args,
            OutboundSecretPolicy::TieredRedact,
            &mut r_hits,
            &mut r_cats,
        )
    };
    println!(
        "LIVE E2E-1a (symbol nav): tool={} args={} out={}",
        sym_call.function.name, sym_args, sym_out
    );
    assert_eq!(sym_out["ok"], true);

    let outcome = run_http_tool_writer(
        &live_url,
        None,
        &empty_headers,
        &live_model,
        "First call find_symbol for `computeScore` to inspect its definition and caller, then edit `lib/calc.mjs` so helperOffset returns 17 (making runApp(10) === 27), and call run_verify.",
        repo1.path(),
        &["lib/calc.mjs".into()],
        &cfg,
        &cancel,
    )
    .expect("live E2E-1 failed");
    println!(
        "LIVE E2E-1b (full writer): turns={} edits={} verify_passed={} model={}",
        outcome.turns_used, outcome.edits_applied, outcome.verify_passed, outcome.model
    );
    assert!(outcome.verify_passed, "E2E-1 verify must pass");
    assert!(outcome.edits_applied >= 1, "E2E-1 must apply edit");

    // --- E2E-2: 3B parallel writer Best-of-N (N=2) with live qwen4-35b-a3b ---
    let repo2 = TempDir::new().unwrap();
    let wt_base = TempDir::new().unwrap();
    init_git_repo(
        repo2.path(),
        &[
            ("math.mjs", "export function triple(x) { return x * 2; }\n"),
            (
                "math.test.mjs",
                "import test from 'node:test';\nimport assert from 'node:assert/strict';\n\
                 import { triple } from './math.mjs';\n\
                 test('triple', () => { assert.equal(triple(7), 21); assert.equal(triple(-3), -9); });\n",
            ),
        ],
    );
    let sched = make_scheduler(vec![ep_live], 3);
    let mut wreq = WriterDispatchRequest::simple(
        "live_bon",
        "Fix triple(x) in math.mjs so it returns x * 3 and call run_verify.",
        vec!["math.mjs".into()],
        CostTier::FreePool,
    );
    wreq.best_of_n = 2;
    wreq.verify_command = Some("node --test math.test.mjs".into());
    wreq.max_turns = Some(5);

    let bon = sched
        .dispatch_writer_best_of_n(&wreq, repo2.path(), wt_base.path(), false, &cancel)
        .expect("live E2E-2 failed");
    println!(
        "LIVE E2E-2: effective_n={} reason={} attempts={}",
        bon.plan.effective_n,
        bon.plan.reason,
        serde_json::to_string(&bon.attempts).unwrap()
    );
    assert_eq!(bon.plan.effective_n, 2);
    let win_receipt = bon.winner_receipt.expect("expected live verified winner");
    assert_eq!(win_receipt.verify_passed, Some(true));
    let remaining: Vec<_> = fs::read_dir(wt_base.path()).unwrap().flatten().collect();
    assert_eq!(remaining.len(), 1, "only winner worktree may remain");
    if let Some(wt) = bon.winner_worktree {
        wt.cleanup();
    }

    // --- E2E-3: 3B V2 verify_and_judge (S* judge + bon_pair) with live qwen4-35b-a3b ---
    let repo3 = TempDir::new().unwrap();
    let wt_base3 = TempDir::new().unwrap();
    init_git_repo(
        repo3.path(),
        &[
            ("math.mjs", "export function double(x) { return x + 1; }\n"),
            (
                "math.test.mjs",
                "import test from 'node:test';\nimport assert from 'node:assert/strict';\n\
                 import { double } from './math.mjs';\n\
                 test('double', () => { assert.equal(double(5), 10); assert.equal(double(-2), -4); });\n",
            ),
        ],
    );
    let mut jreq = WriterDispatchRequest::simple(
        "live_bon_judge",
        "Fix double(x) in math.mjs so it returns x * 2 and call run_verify.",
        vec!["math.mjs".into()],
        CostTier::FreePool,
    );
    jreq.best_of_n = 2;
    jreq.bon_strategy = WriterBonStrategy::VerifyAndJudge;
    jreq.verify_command = Some("node --test math.test.mjs".into());
    jreq.max_turns = Some(5);
    let jbon = sched
        .dispatch_writer_best_of_n(&jreq, repo3.path(), wt_base3.path(), false, &cancel)
        .expect("live E2E-3 failed");
    println!(
        "LIVE E2E-3 (verify_and_judge): effective_n={} bon_pair={}",
        jbon.plan.effective_n,
        serde_json::to_string(&jbon.bon_pair).unwrap()
    );
    assert_eq!(jbon.plan.effective_n, 2);
    assert_eq!(jbon.winner_receipt.as_ref().unwrap().verify_passed, Some(true));
    assert!(jbon.bon_pair.is_some());
    let rem3: Vec<_> = fs::read_dir(wt_base3.path()).unwrap().flatten().collect();
    assert_eq!(rem3.len(), 1, "only judged winner worktree may remain");
    if let Some(wt) = jbon.winner_worktree {
        wt.cleanup();
    }
}

#[test]
fn dispatch_writer_best_of_n_verify_and_judge_compares_two_passing_diffs_and_cleans_loser() {
    let repo = TempDir::new().unwrap();
    let wt_base = TempDir::new().unwrap();
    init_git_repo(
        repo.path(),
        &[
            ("math.mjs", "export function absVal(x) { return x; }\n"),
            (
                "math.test.mjs",
                "import test from 'node:test';\nimport assert from 'node:assert/strict';\n\
                 import { absVal } from './math.mjs';\n\
                 test('absVal', () => { assert.equal(absVal(-5), 5); assert.equal(absVal(3), 3); });\n",
            ),
        ],
    );

    let seq = Arc::new(AtomicUsize::new(0));
    let seq_h = Arc::clone(&seq);
    let url = spawn_mock_server(move |body| {
        let has_tools = body.get("tools").is_some();
        if !has_tools {
            // S* judge call (readonly without tools) -> pick B!
            return done_resp("m", "{\"winner\":\"B\",\"reason\":\"shorter and clearer\"}");
        }
        let msgs = body["messages"].as_array().unwrap();
        if msgs.iter().any(|m| m["role"] == "tool") {
            return done_resp("m", "verified");
        }
        let idx = seq_h.fetch_add(1, Ordering::SeqCst);
        let content = if idx == 0 {
            "export function absVal(x) {\n  if (x < 0) {\n    return -x;\n  }\n  return x;\n}\n"
        } else {
            "export function absVal(x) { return x < 0 ? -x : x; }\n"
        };
        json!({
            "model": "m",
            "choices": [{
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "tc_edit",
                            "type": "function",
                            "function": {
                                "name": "edit_file",
                                "arguments": json!({"path":"math.mjs","mode":"write","content":content}).to_string()
                            }
                        },
                        {
                            "id": "tc_ver",
                            "type": "function",
                            "function": { "name": "run_verify", "arguments": "{}" }
                        }
                    ]
                }
            }],
            "usage": { "prompt_tokens": 10, "completion_tokens": 10 }
        })
    });

    let sched = make_scheduler(vec![make_endpoint("ep-judge", &url, "m", 4)], 3);
    let mut req = WriterDispatchRequest::simple(
        "bon_judge_test",
        "Fix absVal(x) in math.mjs so node --test passes.",
        vec!["math.mjs".into()],
        CostTier::FreePool,
    );
    req.best_of_n = 2;
    req.bon_strategy = WriterBonStrategy::VerifyAndJudge;
    req.verify_command = Some("node --test math.test.mjs".into());
    req.max_turns = Some(3);

    let cancel = AtomicBool::new(false);
    let res = sched
        .dispatch_writer_best_of_n(&req, repo.path(), wt_base.path(), false, &cancel)
        .unwrap();

    assert_eq!(res.plan.effective_n, 2);
    assert_eq!(res.winner_receipt.as_ref().unwrap().verify_passed, Some(true));
    let pair = res.bon_pair.expect("expected bon_pair metadata");
    assert_eq!(pair.strategy, "verify_and_judge");
    assert_eq!(pair.loser_verify_passed, Some(true));
    assert!(pair.judge_reason.contains("s_star_judge") || pair.judge_reason.contains("tiebreak"));
    assert_eq!(res.attempts.iter().filter(|a| a.won).count(), 1);
    assert_eq!(
        res.attempts.iter().filter(|a| a.worktree_retained).count(),
        1
    );
    let remaining: Vec<_> = fs::read_dir(wt_base.path()).unwrap().flatten().collect();
    assert_eq!(remaining.len(), 1, "loser passing worktree must be cleaned up");
    res.winner_worktree.unwrap().cleanup();
}
