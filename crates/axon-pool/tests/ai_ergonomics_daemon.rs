use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, DispatchFinish, DispatchStart,
    EndpointConfig, IsolatedWorktree, PoolConfig, PoolLedger, PoolScheduler, StageTimings,
    spawn_daemon, wall_now_ms,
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

fn mcp_call(port: u16, name: &str, arguments: Value) -> (bool, Value) {
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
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
    let env: Value = serde_json::from_str(resp_body.trim()).unwrap();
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

fn init_repo(dir: &Path) -> String {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "axon-test"]);
    run_git(dir, &["config", "user.email", "axon-test@local.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
    let out = Command::new("git")
        .current_dir(dir)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn spawn_mock_writer_server(delay_ms: u64, stop: Arc<AtomicBool>) -> (u16, thread::JoinHandle<()>) {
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
            let req_text = String::from_utf8_lossy(&buf);
            let has_tool_result =
                req_text.contains("\"role\":\"tool\"") || req_text.contains("\"role\": \"tool\"");
            if delay_ms > 0 && !has_tool_result {
                thread::sleep(Duration::from_millis(delay_ms));
            }
            let target_path = if req_text.contains("src/b.rs") {
                "src/b.rs"
            } else {
                "src/lib.rs"
            };
            let tool_args = serde_json::to_string(&json!({"path": target_path, "mode": "write", "content": "pub fn v() -> i32 { 42 }\n"})).unwrap();
            let payload = if !has_tool_result {
                json!({
                    "id": "cmpl_1",
                    "model": "mock-writer",
                    "choices": [{
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": null,
                            "tool_calls": [{
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "edit_file",
                                    "arguments": tool_args
                                }
                            }]
                        }
                    }],
                    "usage": { "prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20 }
                })
            } else {
                json!({
                    "id": "cmpl_2",
                    "model": "mock-writer",
                    "choices": [{
                        "index": 0,
                        "finish_reason": "stop",
                        "message": { "role": "assistant", "content": "updated src/lib.rs" }
                    }],
                    "usage": { "prompt_tokens": 12, "completion_tokens": 6, "total_tokens": 18 }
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

fn seed_obs(
    ledger: &PoolLedger,
    req_id: &str,
    slot: &str,
    ok: bool,
    latency_ms: u64,
    reason: Option<&str>,
    profile: &str,
) {
    let now = wall_now_ms();
    let mut start = DispatchStart::minimal(
        req_id,
        "openai_tool_writer",
        slot,
        "openai",
        "mock",
        "free_pool",
        now,
    );
    start.task_profile_key = Some(profile);
    ledger.record_start(&start).unwrap();
    ledger
        .record_finish(&DispatchFinish {
            request_id: req_id,
            status: if ok { "completed" } else { "failed" },
            prompt_tokens: Some(10),
            completion_tokens: Some(5),
            total_tokens: Some(15),
            cached_prompt_tokens: None,
            finish_reason: if ok { Some("stop") } else { None },
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: if ok { None } else { reason },
            finished_at_ms: now + latency_ms,
            empty_output: false,
            failure_class: if ok { None } else { Some("transient") },
            failure_reason: reason,
            timings: StageTimings::default(),
            redaction_hits: Some(0),
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
}

#[test]
fn axon_status_compact_default_and_verbose_mode() {
    let tmp = tempdir().unwrap();
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "ep-writer".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "http://127.0.0.1:9/v1".into(),
        api_key_env: None,
        model: "m1".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 2,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "ep-readonly".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "http://127.0.0.1:9/v1".into(),
        api_key_env: None,
        model: "m2".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: false,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "ep-cool".into(),
        enabled: true,
        family: "openai".into(),
        base_url: "http://127.0.0.1:9/v1".into(),
        api_key_env: None,
        model: "m3".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    let ledger = PoolLedger::open_in_memory().unwrap();
    let now = wall_now_ms();
    ledger
        .record_slot_failure("ep-cool", "timeout", now + 60_000, now)
        .unwrap();
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let port = daemon.port();

    let (is_err, compact) = mcp_call(port, "axon_status", json!({}));
    assert!(!is_err, "compact status failed: {compact}");
    let encoded = serde_json::to_string(&compact).unwrap();
    assert!(
        encoded.len() <= 3072,
        "compact status exceeded 3KB: {} bytes",
        encoded.len()
    );
    assert_eq!(compact["pool"]["verbose"], false);
    assert!(compact["pool"].get("endpoints").is_none());
    assert!(compact["pool"].get("cliAccounts").is_none());
    assert!(compact["pool"].get("ledger").is_none());
    assert_eq!(
        compact["pool"]["readySlots"]["writer"],
        json!(["ep-writer"])
    );
    assert_eq!(
        compact["pool"]["readySlots"]["readonly"],
        json!(["ep-writer", "ep-readonly"])
    );
    let degraded = compact["pool"]["degradedSlots"].as_array().unwrap();
    assert_eq!(degraded.len(), 1);
    assert_eq!(degraded[0]["slotId"], "ep-cool");
    assert_eq!(degraded[0]["state"], "cooldown");
    assert!(degraded[0]["cooldownRemainingSec"].as_u64().unwrap() > 0);
    assert!(compact["pool"]["activeJobs"].is_array());

    let (v_err, verbose) = mcp_call(port, "axon_status", json!({"verbose": true}));
    assert!(!v_err, "verbose status failed: {verbose}");
    assert_eq!(verbose["pool"]["verbose"], true);
    assert!(verbose["pool"]["endpoints"].is_array());
    assert!(verbose["pool"]["cliAccounts"].is_array());
    assert!(verbose["pool"]["ledger"].is_object());
    assert!(verbose["pool"]["hostGuard"].is_object());
    daemon.stop();
}

#[test]
fn writer_ranking_prefers_stable_slot_over_consecutive_timeout_slot() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let _head = init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let (p_timeout, h1) = spawn_mock_writer_server(0, Arc::clone(&stop));
    let (p_stable, h2) = spawn_mock_writer_server(0, Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-timeout".into(),
        enabled: true,
        rank: 10,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{p_timeout}/v1"),
        api_key_env: None,
        model: "mock-writer".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-stable".into(),
        enabled: true,
        rank: 50,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{p_stable}/v1"),
        api_key_env: None,
        model: "mock-writer".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    let ledger = PoolLedger::open_in_memory().unwrap();
    let now = wall_now_ms();
    for i in 0..3 {
        seed_obs(
            &ledger,
            &format!("to_{i}"),
            "slot-timeout",
            false,
            120_000,
            Some("timeout"),
            "writer_rust",
        );
        ledger
            .record_slot_failure("slot-timeout", "timeout", now.saturating_sub(1_000), now)
            .unwrap();
    }
    for i in 0..4 {
        seed_obs(
            &ledger,
            &format!("ok_{i}"),
            "slot-stable",
            true,
            500,
            None,
            "writer_rust",
        );
    }
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let port = daemon.port();

    let (d_err, disp) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "update src/lib.rs",
            "role": "writer",
            "workspaceKey": repo,
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "maxCostTier": "free_pool",
            "async": false
        }),
    );
    assert!(!d_err, "dispatch failed: {disp}");
    assert_eq!(disp["job"]["status"], "completed", "{disp}");
    assert_eq!(disp["job"]["result"]["slotId"], "slot-stable", "{disp}");

    daemon.stop();
    stop.store(true, Ordering::Release);
    let _ = h1.join();
    let _ = h2.join();
}

#[test]
fn writer_queues_gracefully_when_healthy_slot_temporarily_full() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let _head = init_repo(&repo);
    fs::write(repo.join("src/b.rs"), "pub fn b() -> i32 { 1 }\n").unwrap();
    run_git(&repo, &["add", "."]);
    run_git(&repo, &["commit", "-m", "add b"]);

    let stop = Arc::new(AtomicBool::new(false));
    let (mock_port, h1) = spawn_mock_writer_server(350, Arc::clone(&stop));
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.policy.max_queue_depth = 8;
    cfg.policy.queue_wait_ms = 10_000;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-healthy-one".into(),
        enabled: true,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{mock_port}/v1"),
        api_key_env: None,
        model: "mock-writer".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let port = daemon.port();

    let (e1, d1) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "update src/lib.rs",
            "role": "writer",
            "workspaceKey": repo,
            "ownedFiles": ["src/lib.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    let (e2, d2) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "prompt": "update src/b.rs",
            "role": "writer",
            "workspaceKey": repo,
            "ownedFiles": ["src/b.rs"],
            "isolation": "worktree",
            "keepWorktree": true,
            "maxCostTier": "free_pool",
            "async": true
        }),
    );
    assert!(!e1, "job 1 failed: {d1}");
    assert!(!e2, "job 2 should queue cleanly, not fail: {d2}");
    assert_eq!(d1["status"], "running");
    assert_eq!(d2["status"], "queued");
    assert_eq!(d2["queuePosition"], 1);

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut done_1 = false;
    let mut done_2 = false;
    while Instant::now() < deadline && !(done_1 && done_2) {
        let (_, j1) = mcp_call(port, "axon_job_status", json!({"jobId": d1["jobId"]}));
        let (_, j2) = mcp_call(port, "axon_job_status", json!({"jobId": d2["jobId"]}));
        done_1 = j1["job"]["status"] == "completed";
        done_2 = j2["job"]["status"] == "completed";
        if !(done_1 && done_2) {
            thread::sleep(Duration::from_millis(40));
        }
    }
    assert!(done_1 && done_2, "expected both queued writers to complete");

    daemon.stop();
    stop.store(true, Ordering::Release);
    let _ = h1.join();
}

#[test]
fn axon_apply_worktree_verify_status_all_three_branches() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let head = init_repo(&repo);
    let opts = make_opts(tmp.path(), true);
    let wt_base = opts.worktree_dir.clone();
    let cfg = PoolConfig::default();
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    // Branch 1: skipped_no_command
    let wt1 = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
    fs::write(
        wt1.worktree_path().join("src/lib.rs"),
        "pub fn v() -> i32 { 2 }\n",
    )
    .unwrap();
    let (e1, r1) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo,
            "worktreePath": wt1.worktree_path(),
            "ownedFiles": ["src/lib.rs"],
            "expectedRepoHead": head,
            "cleanupWorktree": true
        }),
    );
    assert!(!e1, "{r1}");
    assert_eq!(r1["ok"], true);
    assert_eq!(r1["verified"], false);
    assert_eq!(r1["verifyStatus"], "skipped_no_command");
    assert!(
        r1["verifyDetail"]
            .as_str()
            .unwrap_or("")
            .contains("verifyCommand")
    );
    run_git(&repo, &["checkout", "--", "src/lib.rs"]);

    // Branch 2: passed
    let wt2 = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
    fs::write(
        wt2.worktree_path().join("src/lib.rs"),
        "pub fn v() -> i32 { 3 }\n",
    )
    .unwrap();
    let (e2, r2) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo,
            "worktreePath": wt2.worktree_path(),
            "ownedFiles": ["src/lib.rs"],
            "expectedRepoHead": head,
            "verifyCommand": "git rev-parse HEAD",
            "cleanupWorktree": true
        }),
    );
    assert!(!e2, "{r2}");
    assert_eq!(r2["ok"], true);
    assert_eq!(r2["verified"], true);
    assert_eq!(r2["verifyStatus"], "passed");
    assert!(r2["verifyDetail"].as_str().unwrap_or("").contains("passed"));
    run_git(&repo, &["checkout", "--", "src/lib.rs"]);

    // Branch 3: failed
    let wt3 = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
    fs::write(
        wt3.worktree_path().join("src/lib.rs"),
        "pub fn v() -> i32 { 4 }\n",
    )
    .unwrap();
    let (e3, r3) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo,
            "worktreePath": wt3.worktree_path(),
            "ownedFiles": ["src/lib.rs"],
            "expectedRepoHead": head,
            "verifyCommand": "git rev-parse --verify nonexistent_ref_xyz_98765",
            "cleanupWorktree": true
        }),
    );
    assert!(!e3, "{r3}");
    assert_eq!(r3["ok"], true);
    assert_eq!(r3["verified"], false);
    assert_eq!(r3["verifyStatus"], "failed");
    assert!(r3["verifyDetail"].as_str().unwrap_or("").contains("exit="));
    run_git(&repo, &["checkout", "--", "src/lib.rs"]);

    // Branch 4: L0-blocked verifyCommand rejected BEFORE mutating workspace
    let wt4 = IsolatedWorktree::create_for_owned(&repo, &wt_base, &["src/lib.rs".into()]).unwrap();
    fs::write(
        wt4.worktree_path().join("src/lib.rs"),
        "pub fn v() -> i32 { 99 }\n",
    )
    .unwrap();
    let (e4, r4) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo,
            "worktreePath": wt4.worktree_path(),
            "ownedFiles": ["src/lib.rs"],
            "expectedRepoHead": head,
            "verifyCommand": "git reset --hard",
            "cleanupWorktree": true
        }),
    );
    assert!(e4, "expected L0 block: {r4}");
    assert_eq!(
        fs::read_to_string(repo.join("src/lib.rs"))
            .unwrap()
            .replace("\r\n", "\n"),
        "pub fn v() -> i32 { 1 }\n"
    );
    wt4.cleanup();

    daemon.stop();
}
