use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axon_pool::context_pack::{
    append_reference_files_to_prompt, pack_reference_files, parse_reference_file_spec,
};
use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, EndpointConfig, PoolConfig, PoolLedger,
    PoolScheduler, spawn_daemon,
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn make_opts(dir: &Path, allow_writer: bool) -> DaemonOptions {
    DaemonOptions {
        host: "127.0.0.1".into(),
        port: 0,
        state_dir: dir.join("state"),
        worktree_dir: dir.join("wts"),
        config_path: dir.join("config.toml"),
        db_path: dir.join("pool.db"),
        allow_writer,
        probe_on_start: false,
        inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
        mcp_token: None,
    }
}

fn mcp_call_raw(port: u16, method: &str, params: Value) -> Value {
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params
    }))
    .unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    stream.write_all(&body).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let raw_str = String::from_utf8_lossy(&raw);
    let (_, resp_body) = raw_str.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(resp_body.trim()).unwrap()
}

fn mcp_call(port: u16, name: &str, arguments: Value) -> (bool, Value) {
    let env = mcp_call_raw(
        port,
        "tools/call",
        json!({ "name": name, "arguments": arguments }),
    );
    let res = &env["result"];
    let is_err = res["isError"].as_bool().unwrap_or(true);
    let text = res["content"][0]["text"].as_str().unwrap_or("{}");
    let parsed: Value = serde_json::from_str(text).unwrap();
    (is_err, parsed)
}

fn run_git(repo: &Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(dir: &Path) {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "axon-test"]);
    run_git(dir, &["config", "user.email", "axon-test@local.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/a.txt"), "a0\n").unwrap();
    fs::write(dir.join("src/b.txt"), "b0\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
}

fn spawn_scripted_refine_writer(
    seen_prompts: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(10));
                continue;
            };
            let _ = stream.set_nonblocking(false);
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let hdr = String::from_utf8_lossy(&buf[..pos]);
                            let cl = hdr
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.trim()
                                        .eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().ok())?
                                })
                                .unwrap_or(0);
                            if buf.len() >= pos + 4 + cl {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            let req_text = String::from_utf8_lossy(&buf).into_owned();
            let has_tool =
                req_text.contains("\"role\":\"tool\"") || req_text.contains("\"role\": \"tool\"");
            let payload = if !has_tool {
                seen_prompts.lock().unwrap().push(req_text.clone());
                let args = if req_text.contains("Add v2_refined to src/b.txt") {
                    json!({"path":"src/b.txt","mode":"write","content":"v2_refined\n"})
                } else if req_text.contains("Run on backup slot") {
                    json!({"path":"src/b.txt","mode":"write","content":"v3_backup\n"})
                } else {
                    json!({"path":"src/a.txt","mode":"write","content":"v1_verified\n"})
                };
                json!({
                    "id":"c1","model":"mock",
                    "choices":[{"index":0,"finish_reason":"tool_calls","message":{
                        "role":"assistant","content":null,
                        "tool_calls":[{"id":"t1","type":"function","function":{"name":"edit_file","arguments":args.to_string()}}]
                    }}],
                    "usage":{"prompt_tokens":10,"completion_tokens":10,"total_tokens":20}
                })
            } else {
                json!({
                    "id":"c2","model":"mock",
                    "choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"done"}}],
                    "usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}
                })
            };
            let body = serde_json::to_vec(&payload).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&body);
        }
    });
    (port, handle)
}

#[test]
fn axon_retry_completed_worktree_refine_e2e() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);

    let stop = Arc::new(AtomicBool::new(false));
    let seen_primary = Arc::new(Mutex::new(Vec::new()));
    let seen_secondary = Arc::new(Mutex::new(Vec::new()));
    let (p1, h1) = spawn_scripted_refine_writer(Arc::clone(&seen_primary), Arc::clone(&stop));
    let (p2, h2) = spawn_scripted_refine_writer(Arc::clone(&seen_secondary), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-primary".into(),
        enabled: true,
        rank: 10,
        family: "fam-a".into(),
        base_url: format!("http://127.0.0.1:{p1}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-secondary".into(),
        enabled: true,
        rank: 20,
        family: "fam-b".into(),
        base_url: format!("http://127.0.0.1:{p2}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let port = daemon.port();

    // 1. Verify schema exposes allowCompleted (default false) and maxCostTier (default free_pool).
    let list_env = mcp_call_raw(port, "tools/list", json!({}));
    let tools = list_env["result"]["tools"].as_array().unwrap();
    let retry_spec = tools
        .iter()
        .find(|t| t["name"] == "axon_retry")
        .expect("axon_retry in tools/list");
    assert_eq!(
        retry_spec["inputSchema"]["properties"]["allowCompleted"]["type"],
        "boolean"
    );
    assert_eq!(
        retry_spec["inputSchema"]["properties"]["allowCompleted"]["default"],
        false
    );
    assert_eq!(
        retry_spec["inputSchema"]["properties"]["maxCostTier"]["default"],
        "free_pool"
    );

    // 2. Dispatch job 1 with keepWorktree=true and verify it completes on slot-primary.
    let (is_err1, res1) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "hedgeAfterMs": 0,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt", "src/b.txt"],
            "maxCostTier": "free_pool",
            "keepWorktree": true,
            "maxTurns": 4,
            "verifyCommand": "node -e \"if(require('fs').readFileSync('src/a.txt','utf8').indexOf('v1_verified')<0)process.exit(1)\"",
            "prompt": "Initial edit to src/a.txt"
        }),
    );
    assert!(!is_err1, "dispatch1 failed: {res1}");
    let job1 = &res1["job"];
    assert_eq!(job1["status"], "completed", "job1 not completed: {res1}");
    assert_eq!(job1["result"]["slotId"], "slot-primary");
    let job1_id = job1["jobId"].as_str().unwrap();

    // 3. Regression: allowCompleted omitted and false still reject completed jobs.
    let (omitted_err, omitted_res) = mcp_call(
        port,
        "axon_retry",
        json!({ "jobId": job1_id, "hint": "Should be rejected", "async": false }),
    );
    assert!(omitted_err, "omitted allowCompleted must reject");
    assert!(
        omitted_res["error"]
            .as_str()
            .unwrap_or("")
            .contains("is not failed (status=completed)"),
        "unexpected error: {omitted_res}"
    );

    let (false_err, false_res) = mcp_call(
        port,
        "axon_retry",
        json!({ "jobId": job1_id, "allowCompleted": false, "hint": "Should be rejected", "async": false }),
    );
    assert!(false_err, "allowCompleted=false must reject");
    assert!(
        false_res["error"]
            .as_str()
            .unwrap_or("")
            .contains("is not failed (status=completed)"),
        "unexpected error: {false_res}"
    );

    // 4. allowCompleted=true without/blank hint must reject.
    let (no_hint_err, no_hint_res) = mcp_call(
        port,
        "axon_retry",
        json!({ "jobId": job1_id, "allowCompleted": true, "async": false }),
    );
    assert!(no_hint_err, "missing hint must reject");
    assert!(
        no_hint_res["error"].as_str().unwrap_or("").contains("hint"),
        "unexpected error: {no_hint_res}"
    );

    let (blank_hint_err, _) = mcp_call(
        port,
        "axon_retry",
        json!({ "jobId": job1_id, "allowCompleted": true, "hint": "   ", "async": false }),
    );
    assert!(blank_hint_err, "blank hint must reject");

    // 5. Paid tier ceiling still enforced.
    let (tier_err, tier_res) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job1_id,
            "allowCompleted": true,
            "hint": "refine",
            "maxCostTier": "paid_low",
            "async": false
        }),
    );
    assert!(tier_err, "paid tier above ceiling must reject");
    assert!(
        tier_res["error"]
            .as_str()
            .unwrap_or("")
            .contains("maxCostTier"),
        "unexpected error: {tier_res}"
    );

    // 6. Happy path: allowCompleted=true with hint reuses completed worktree & keeps original slot by default.
    let (is_err2, res2) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job1_id,
            "allowCompleted": true,
            "hint": "Add v2_refined to src/b.txt",
            "maxCostTier": "free_pool",
            "async": false
        }),
    );
    assert!(!is_err2, "completed refine failed: {res2}");
    assert_eq!(res2["parentJobId"], job1_id);
    assert_eq!(res2["excludedSlots"], json!([]));
    assert_eq!(res2["job"]["status"], "completed");
    assert_eq!(res2["job"]["result"]["slotId"], "slot-primary");
    assert_eq!(res2["job"]["result"]["costTier"], "free_pool");
    let seeded = res2["job"]["result"]["seededFiles"].as_array().unwrap();
    assert!(
        seeded.iter().any(|v| v == "src/a.txt"),
        "expected src/a.txt seeded: {res2}"
    );
    let wt2 = Path::new(
        res2["job"]["result"]["worktree"]["worktreePath"]
            .as_str()
            .unwrap(),
    );
    assert_eq!(
        fs::read_to_string(wt2.join("src/a.txt")).unwrap(),
        "v1_verified\n"
    );
    assert_eq!(
        fs::read_to_string(wt2.join("src/b.txt")).unwrap(),
        "v2_refined\n"
    );
    let prompt2 = seen_primary.lock().unwrap().last().cloned().unwrap();
    assert!(
        prompt2.contains("当前 worktree 已包含上一轮通过验证的改动，请严格按主控 Review 意见做增量微调，保留既有通过逻辑"),
        "refine guidance missing from prompt: {prompt2}"
    );
    assert!(
        prompt2.contains("Add v2_refined to src/b.txt"),
        "review hint missing from prompt: {prompt2}"
    );

    // 7. Explicit excludeFailedSlot=true excludes the original successful slot and routes to slot-secondary.
    let (is_err3, res3) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job1_id,
            "allowCompleted": true,
            "excludeFailedSlot": true,
            "hint": "Run on backup slot",
            "async": false
        }),
    );
    assert!(!is_err3, "explicit exclude failed: {res3}");
    let excl3 = res3["excludedSlots"].as_array().unwrap();
    assert!(
        excl3.iter().any(|v| v == "slot-primary"),
        "expected slot-primary excluded: {res3}"
    );
    assert_eq!(res3["job"]["status"], "completed");
    assert_eq!(res3["job"]["result"]["slotId"], "slot-secondary");
    let wt3 = Path::new(
        res3["job"]["result"]["worktree"]["worktreePath"]
            .as_str()
            .unwrap(),
    );
    assert_eq!(
        fs::read_to_string(wt3.join("src/a.txt")).unwrap(),
        "v1_verified\n"
    );
    assert_eq!(
        fs::read_to_string(wt3.join("src/b.txt")).unwrap(),
        "v3_backup\n"
    );

    // 8. Completed job with keepWorktree=false must reject.
    let (is_err4, res4) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "hedgeAfterMs": 0,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt"],
            "maxCostTier": "free_pool",
            "keepWorktree": false,
            "maxTurns": 4,
            "prompt": "No keep"
        }),
    );
    assert!(!is_err4, "dispatch4 failed: {res4}");
    let job4_id = res4["job"]["jobId"].as_str().unwrap();
    let (nk_err, nk_res) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job4_id,
            "allowCompleted": true,
            "hint": "Try refine without retained worktree",
            "async": false
        }),
    );
    assert!(nk_err, "keepWorktree=false must reject");
    assert!(
        nk_res["error"]
            .as_str()
            .unwrap_or("")
            .contains("keepWorktree=false"),
        "unexpected error: {nk_res}"
    );

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h1.join();
    let _ = h2.join();
}

#[test]
fn reference_files_line_slices_and_non_rust_large_files() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("crates/demo/src")).unwrap();
    fs::create_dir_all(root.join("web")).unwrap();
    fs::create_dir_all(root.join("scripts")).unwrap();
    fs::create_dir_all(root.join("docs")).unwrap();

    // Rust file with 40 lines.
    let rs_body: String = (1..=40).map(|i| format!("fn f_{i}() {{}}\n")).collect();
    fs::write(root.join("crates/demo/src/lib.rs"), rs_body).unwrap();

    // Large 1500-line TSX file (~100 KiB).
    let pad = "x".repeat(40);
    let tsx_body: String = (1..=1500)
        .map(|i| format!("export const Row_{i} = () => <div>{pad} item-{i}</div>;\n"))
        .collect();
    assert!(tsx_body.len() > 80_000);
    fs::write(root.join("web/big.tsx"), tsx_body).unwrap();

    // TS, Python, MJS, JSON, MD files.
    let py_body: String = (1..=25).map(|i| format!("line_py_{i} = {i}\n")).collect();
    fs::write(root.join("scripts/check.py"), py_body).unwrap();
    fs::write(root.join("scripts/tool.mjs"), "export const ok = true;\n").unwrap();
    let fake_key = ["sk", "-", "0123456789abcdefghijklmnopqrstuvwxyz012345"].concat();
    let ts_body = format!("const a = 1;\nconst token = \"{fake_key}\";\nconst c = 3;\n");
    fs::write(root.join("web/helper.ts"), ts_body).unwrap();
    let json_body: String = (1..=100)
        .map(|i| format!("  \"key_{i}\": {i},\n"))
        .collect();
    fs::write(root.join("web/data.json"), format!("{{\n{json_body}}}\n")).unwrap();
    fs::write(root.join("docs/notes.md"), "# Notes\nHello markdown.\n").unwrap();

    // Exact 10-30 slice on Rust file.
    let rs_packed =
        pack_reference_files(root, &["crates/demo/src/lib.rs:10-30".to_string()], 16_384).unwrap();
    assert!(rs_packed.contains("--- [REF] crates/demo/src/lib.rs:10-30 (total 40 lines) ---"));
    assert!(rs_packed.contains("10: fn f_10() {}"));
    assert!(rs_packed.contains("30: fn f_30() {}"));
    assert!(!rs_packed.contains("9: fn f_9() {}"));
    assert!(!rs_packed.contains("31: fn f_31() {}"));

    // Multiple distinct slices of huge TSX under tight 4 KiB budget.
    let tsx_packed = pack_reference_files(
        root,
        &[
            "web/big.tsx:10-20".to_string(),
            "web/big.tsx:1480-1495".to_string(),
            "web/data.json:50-55".to_string(),
        ],
        4096,
    )
    .unwrap();
    assert!(tsx_packed.len() <= 4096);
    assert!(tsx_packed.contains("10: export const Row_10"));
    assert!(tsx_packed.contains("1495: export const Row_1495"));
    assert!(tsx_packed.contains("50:   \"key_49\": 49,"));
    assert!(!tsx_packed.contains("Row_500"));

    // Out-of-bounds clamping headers.
    let py_packed = pack_reference_files(
        root,
        &[
            "scripts/check.py:15-999".to_string(),
            "scripts/check.py:100-200".to_string(),
        ],
        16_384,
    )
    .unwrap();
    assert!(py_packed.contains("scripts/check.py:15-25 (clamped from 15-999; total 25 lines)"));
    assert!(py_packed.contains("scripts/check.py:25-25 (clamped from 100-200; total 25 lines)"));
    assert!(py_packed.contains("25: line_py_25 = 25"));

    // Plain paths stay fully compatible.
    let plain_packed = pack_reference_files(
        root,
        &["docs/notes.md".to_string(), "scripts/tool.mjs".to_string()],
        16_384,
    )
    .unwrap();
    assert!(plain_packed.contains("--- [REF] docs/notes.md ---"));
    assert!(plain_packed.contains("2: Hello markdown."));
    assert!(plain_packed.contains("--- [REF] scripts/tool.mjs ---"));
    assert!(plain_packed.contains("1: export const ok = true;"));

    // Redaction still runs on sliced content.
    let ts_packed = pack_reference_files(root, &["web/helper.ts:1-3".to_string()], 16_384).unwrap();
    assert!(!ts_packed.contains(&fake_key));

    let prompt = append_reference_files_to_prompt("Check refs", &plain_packed);
    assert!(prompt.contains("## Read-Only Reference Files"));
    assert!(prompt.contains("Hello markdown."));
}

#[test]
fn reference_files_rejects_invalid_ranges_traversal_and_blacklisted_paths() {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(root.join("src/ok.rs"), "fn ok() {}\n").unwrap();

    for bad in [
        "src/ok.rs:0-10",
        "src/ok.rs:30-10",
        "src/ok.rs:10",
        "src/ok.rs:10-",
        "src/ok.rs:-5",
        "src/ok.rs:abc-def",
        "src/ok.rs:",
        "src/ok.rs:1-2:3-4",
        "../outside.txt",
        "../outside.txt:1-5",
        "src/../../outside.txt:1-5",
        "/etc/passwd:1-5",
        "C:/Windows/win.ini:1-5",
        "C:\\Windows\\win.ini",
        ".git/config:1-5",
        ".env:1-5",
        "config/.env.local:1-5",
        "tests/hidden/case.rs:1-5",
        "crates/x/hidden_tests/a.rs:1-5",
        "scripts/self-repair/hidden/eval.mjs:1-5",
        "CON.txt:1-5",
        "NUL:1-5",
    ] {
        assert!(
            parse_reference_file_spec(bad).is_err(),
            "parse_reference_file_spec must reject `{bad}`"
        );
        assert!(
            pack_reference_files(root, &[bad.to_string()], 4096).is_err(),
            "pack_reference_files must reject `{bad}`"
        );
    }
}
