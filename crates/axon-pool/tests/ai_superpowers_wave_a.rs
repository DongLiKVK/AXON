use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use axon_pool::{
    BatchApplyItemInput, CliAccountConfig, CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions,
    EndpointConfig, IsolatedWorktree, PoolConfig, PoolLedger, PoolScheduler, apply_candidate_batch,
    spawn_daemon,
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
    fs::write(
        dir.join("src/lib.rs"),
        "pub fn alpha_calc(x: i32) -> i32 { x + 1 }\npub fn caller() -> i32 { alpha_calc(5) }\n",
    )
    .unwrap();
    fs::write(dir.join("src/a.txt"), "a0\n").unwrap();
    fs::write(dir.join("src/b.txt"), "b0\n").unwrap();
    fs::write(dir.join("src/c.txt"), "c0\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
    let out = Command::new("git")
        .current_dir(dir)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn spawn_scripted_writer(
    mode: &'static str,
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
            if !has_tool {
                seen_prompts.lock().unwrap().push(req_text);
            }
            let payload = if !has_tool {
                let args = match mode {
                    "fail_then_keep" => {
                        json!({"path":"src/a.txt","mode":"write","content":"from_attempt_1\n"})
                    }
                    "fix_on_retry" => {
                        json!({"path":"src/b.txt","mode":"write","content":"from_attempt_2\n"})
                    }
                    _ => json!({"path":"src/a.txt","mode":"write","content":"ctx_ok\n"}),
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
fn axon_retry_preserves_edits_folds_error_and_excludes_failed_slot() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen1 = Arc::new(Mutex::new(Vec::new()));
    let seen2 = Arc::new(Mutex::new(Vec::new()));
    let (p1, h1) = spawn_scripted_writer("fail_then_keep", Arc::clone(&seen1), Arc::clone(&stop));
    let (p2, h2) = spawn_scripted_writer("fix_on_retry", Arc::clone(&seen2), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-bad".into(),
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
        id: "slot-good".into(),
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

    let (is_err, res1) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt", "src/b.txt"],
            "maxCostTier": "free_pool",
            "keepFailedWorktree": true,
            "maxTurns": 2,
            "verifyCommand": "node -e \"if(!require('fs').existsSync('src/b.txt')||require('fs').readFileSync('src/b.txt','utf8').indexOf('from_attempt_2')<0){console.error('error[E0001]: missing b fix');process.exit(1)}\"",
            "prompt": "Update a.txt and b.txt"
        }),
    );
    assert!(!is_err, "dispatch1 rpc error: {res1}");
    let job1 = &res1["job"];
    assert_eq!(job1["status"], "failed", "expected failed job1: {res1}");
    assert_eq!(job1["retryable"], true, "expected retryable: {res1}");
    let job1_id = job1["jobId"].as_str().unwrap();

    let (r_err, res2) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job1_id,
            "async": false,
            "excludeFailedSlot": true,
            "maxCostTier": "free_pool",
            "hint": "Keep src/a.txt and update src/b.txt",
            "maxTurns": 4
        }),
    );
    assert!(!r_err, "retry rpc error: {res2}");
    let excl = res2["excludedSlots"].as_array().unwrap();
    assert!(
        excl.iter().any(|v| v == "slot-bad"),
        "expected slot-bad excluded: {res2}"
    );
    assert_eq!(res2["job"]["status"], "completed", "retry failed: {res2}");
    assert_eq!(res2["job"]["result"]["slotId"], "slot-good");
    let wt_path = Path::new(
        res2["job"]["result"]["worktree"]["worktreePath"]
            .as_str()
            .unwrap(),
    );
    assert_eq!(
        fs::read_to_string(wt_path.join("src/a.txt")).unwrap(),
        "from_attempt_1\n"
    );
    assert_eq!(
        fs::read_to_string(wt_path.join("src/b.txt")).unwrap(),
        "from_attempt_2\n"
    );
    let prompt2 = seen2.lock().unwrap().join("\n");
    assert!(
        prompt2.contains("missing b fix"),
        "folded error missing: {prompt2}"
    );
    assert!(
        prompt2.contains("Keep src/a.txt"),
        "hint missing: {prompt2}"
    );

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h1.join();
    let _ = h2.join();
}

#[test]
fn axon_apply_batch_single_verify_bisection_and_overlap_reject() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("wts");
    fs::create_dir_all(&repo).unwrap();
    fs::create_dir_all(&wt_base).unwrap();
    let head = init_repo(&repo);
    let shutdown = AtomicBool::new(false);

    // Case 1: 3 disjoint healthy slices -> verify runs exactly ONCE.
    let wt_a = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    let wt_b = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    let wt_c = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_a.worktree_path().join("src/a.txt"), "a1\n").unwrap();
    fs::write(wt_b.worktree_path().join("src/b.txt"), "b1\n").unwrap();
    fs::write(wt_c.worktree_path().join("src/c.txt"), "c1\n").unwrap();

    let counter_file = tmp.path().join("verify_count.txt");
    let vcmd = format!(
        "node -e \"const fs=require('fs');const p='{}';const n=fs.existsSync(p)?Number(fs.readFileSync(p,'utf8')):0;fs.writeFileSync(p,String(n+1));\"",
        counter_file.to_string_lossy().replace('\\', "/")
    );
    let items = vec![
        BatchApplyItemInput {
            worktree_path: wt_a.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/a.txt".into()],
            job_id: Some("j1".into()),
        },
        BatchApplyItemInput {
            worktree_path: wt_b.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/b.txt".into()],
            job_id: Some("j2".into()),
        },
        BatchApplyItemInput {
            worktree_path: wt_c.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/c.txt".into()],
            job_id: Some("j3".into()),
        },
    ];
    let rep = apply_candidate_batch(
        &repo,
        &wt_base,
        &items,
        Some(&head),
        true,
        &[vcmd],
        10_000,
        &shutdown,
    )
    .unwrap();
    assert_eq!(rep.applied_items.len(), 3);
    assert!(rep.rejected_items.is_empty());
    assert_eq!(rep.verify_invocations, 1);
    assert!(!rep.bisected);
    assert_eq!(rep.verify_status, "passed");
    assert_eq!(fs::read_to_string(&counter_file).unwrap().trim(), "1");
    run_git(&repo, &["add", "."]);
    run_git(&repo, &["commit", "-m", "batch1"]);

    // Case 2: 2 good + 1 bad slice -> bisects and applies only the 2 good slices.
    let wt_g1 = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    let wt_bad = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    let wt_g2 = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_g1.worktree_path().join("src/a.txt"), "good_a\n").unwrap();
    fs::write(wt_bad.worktree_path().join("src/b.txt"), "BAD_SLICE\n").unwrap();
    fs::write(wt_g2.worktree_path().join("src/c.txt"), "good_c\n").unwrap();
    let check_cmd = "node -e \"if(require('fs').readFileSync('src/b.txt','utf8').includes('BAD_SLICE'))process.exit(1);\"".to_string();
    let items2 = vec![
        BatchApplyItemInput {
            worktree_path: wt_g1.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/a.txt".into()],
            job_id: Some("g1".into()),
        },
        BatchApplyItemInput {
            worktree_path: wt_bad.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/b.txt".into()],
            job_id: Some("bad".into()),
        },
        BatchApplyItemInput {
            worktree_path: wt_g2.worktree_path().to_string_lossy().into_owned(),
            owned_files: vec!["src/c.txt".into()],
            job_id: Some("g2".into()),
        },
    ];
    let rep2 = apply_candidate_batch(
        &repo,
        &wt_base,
        &items2,
        None,
        true,
        &[check_cmd],
        10_000,
        &shutdown,
    )
    .unwrap();
    assert!(rep2.bisected);
    assert_eq!(rep2.applied_items.len(), 2);
    assert_eq!(rep2.rejected_items.len(), 1);
    assert_eq!(rep2.rejected_items[0].job_id.as_deref(), Some("bad"));
    assert_eq!(rep2.verify_status, "partial");
    assert_eq!(
        fs::read_to_string(repo.join("src/a.txt")).unwrap(),
        "good_a\n"
    );
    assert_eq!(fs::read_to_string(repo.join("src/b.txt")).unwrap(), "b1\n");
    assert_eq!(
        fs::read_to_string(repo.join("src/c.txt")).unwrap(),
        "good_c\n"
    );
    wt_bad.cleanup();

    // Case 3: overlapping ownedFiles rejected upfront with 0 writes.
    let overlap_items = vec![
        BatchApplyItemInput {
            worktree_path: tmp.path().to_string_lossy().into_owned(),
            owned_files: vec!["src/a.txt".into()],
            job_id: None,
        },
        BatchApplyItemInput {
            worktree_path: tmp.path().to_string_lossy().into_owned(),
            owned_files: vec!["src/a.txt".into()],
            job_id: None,
        },
    ];
    assert!(
        apply_candidate_batch(
            &repo,
            &wt_base,
            &overlap_items,
            None,
            false,
            &[],
            10_000,
            &shutdown
        )
        .is_err()
    );

    // Referee-protected path rejected upfront.
    let ref_items = vec![BatchApplyItemInput {
        worktree_path: tmp.path().to_string_lossy().into_owned(),
        owned_files: vec!["scripts/file_budget.json".into()],
        job_id: None,
    }];
    assert!(
        apply_candidate_batch(
            &repo,
            &wt_base,
            &ref_items,
            None,
            false,
            &[],
            10_000,
            &shutdown
        )
        .is_err()
    );
}

#[test]
fn context_symbols_are_packed_into_writer_prompt_in_background() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (p1, h1) = spawn_scripted_writer("ctx", Arc::clone(&seen), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-ctx".into(),
        enabled: true,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{p1}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let (is_err, res) = mcp_call(
        daemon.port(),
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt"],
            "maxCostTier": "free_pool",
            "contextSymbols": ["alpha_calc"],
            "contextBudgetBytes": 4096,
            "prompt": "Note alpha_calc behavior in src/a.txt"
        }),
    );
    assert!(!is_err, "dispatch error: {res}");
    assert_eq!(res["job"]["status"], "completed", "{res}");
    assert!(res["job"]["result"]["contextPackBytes"].as_u64().unwrap() > 0);
    let prompt_sent = seen.lock().unwrap().join("\n");
    assert!(
        prompt_sent.contains("Auto-Packed Symbol Context"),
        "{prompt_sent}"
    );
    assert!(prompt_sent.contains("pub fn alpha_calc"), "{prompt_sent}");

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h1.join();
}

#[test]
fn writer_dispatch_honors_explicit_slot_id() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen_alpha = Arc::new(Mutex::new(Vec::new()));
    let seen_beta = Arc::new(Mutex::new(Vec::new()));
    let (p_alpha, h_alpha) =
        spawn_scripted_writer("ctx", Arc::clone(&seen_alpha), Arc::clone(&stop));
    let (p_beta, h_beta) = spawn_scripted_writer("ctx", Arc::clone(&seen_beta), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-alpha".into(),
        enabled: true,
        rank: 10,
        family: "fam-a".into(),
        base_url: format!("http://127.0.0.1:{p_alpha}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-beta".into(),
        enabled: true,
        rank: 20,
        family: "fam-b".into(),
        base_url: format!("http://127.0.0.1:{p_beta}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();

    let (is_err, res) = mcp_call(
        daemon.port(),
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "slotId": "slot-beta",
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt"],
            "maxCostTier": "free_pool",
            "prompt": "Update a.txt"
        }),
    );
    assert!(!is_err, "dispatch rpc error: {res}");
    assert_eq!(res["job"]["status"], "completed", "{res}");
    assert_eq!(res["job"]["result"]["slotId"], "slot-beta", "{res}");
    assert!(
        seen_alpha.lock().unwrap().is_empty(),
        "slot-alpha must not be called when slotId is explicit"
    );

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h_alpha.join();
    let _ = h_beta.join();
}

#[test]
fn axon_retry_accepts_escalation_slot_id_and_preserves_failed_usage() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen_bad = Arc::new(Mutex::new(Vec::new()));
    let seen_mid = Arc::new(Mutex::new(Vec::new()));
    let seen_esc = Arc::new(Mutex::new(Vec::new()));
    let (p_bad, h_bad) =
        spawn_scripted_writer("fail_then_keep", Arc::clone(&seen_bad), Arc::clone(&stop));
    let (p_mid, h_mid) =
        spawn_scripted_writer("fix_on_retry", Arc::clone(&seen_mid), Arc::clone(&stop));
    let (p_esc, h_esc) =
        spawn_scripted_writer("fix_on_retry", Arc::clone(&seen_esc), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-bad".into(),
        enabled: true,
        rank: 10,
        family: "fam-a".into(),
        base_url: format!("http://127.0.0.1:{p_bad}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-mid".into(),
        enabled: true,
        rank: 20,
        family: "fam-b".into(),
        base_url: format!("http://127.0.0.1:{p_mid}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-esc".into(),
        enabled: true,
        rank: 30,
        family: "fam-c".into(),
        base_url: format!("http://127.0.0.1:{p_esc}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();
    let port = daemon.port();

    let (is_err, res1) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "slotId": "slot-bad",
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt", "src/b.txt"],
            "maxCostTier": "free_pool",
            "keepFailedWorktree": true,
            "maxTurns": 2,
            "verifyCommand": "node -e \"if(!require('fs').existsSync('src/b.txt')||require('fs').readFileSync('src/b.txt','utf8').indexOf('from_attempt_2')<0){console.error('error[E0001]: missing b fix');process.exit(1)}\"",
            "prompt": "Update a.txt and b.txt"
        }),
    );
    assert!(!is_err, "dispatch1 rpc error: {res1}");
    let job1 = &res1["job"];
    assert_eq!(job1["status"], "failed", "expected failed job1: {res1}");
    assert_eq!(job1["result"]["ok"], false, "expected ok=false: {res1}");
    assert_eq!(job1["result"]["slotId"], "slot-bad", "{res1}");
    assert_eq!(job1["result"]["model"], "mock", "{res1}");
    assert_eq!(
        job1["result"]["usage"]["usageKnown"], true,
        "expected known usage on failed job: {res1}"
    );
    assert!(
        job1["result"]["usage"]["totalTokens"].as_u64().unwrap() >= 20,
        "expected preserved failed usage tokens: {res1}"
    );
    let job1_id = job1["jobId"].as_str().unwrap();

    let (r_err, res2) = mcp_call(
        port,
        "axon_retry",
        json!({
            "jobId": job1_id,
            "async": false,
            "excludeFailedSlot": true,
            "slotId": "slot-esc",
            "maxCostTier": "free_pool",
            "maxTurns": 4
        }),
    );
    assert!(!r_err, "retry rpc error: {res2}");
    assert_eq!(res2["job"]["status"], "completed", "retry failed: {res2}");
    assert_eq!(res2["job"]["result"]["slotId"], "slot-esc", "{res2}");
    assert!(
        seen_mid.lock().unwrap().is_empty(),
        "slot-mid must not be called when retry names slot-esc"
    );

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h_bad.join();
    let _ = h_mid.join();
    let _ = h_esc.join();
}

#[test]
fn writer_dispatch_honors_pinned_paid_low_slot() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (p_paid, h_paid) = spawn_scripted_writer("ctx", Arc::clone(&seen), Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::PaidLow;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "slot-paid".into(),
        enabled: true,
        rank: 10,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{p_paid}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::PaidLow,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();

    let (is_err, res) = mcp_call(
        daemon.port(),
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "slotId": "slot-paid",
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt"],
            "maxCostTier": "paid_low",
            "prompt": "Update a.txt"
        }),
    );
    assert!(!is_err, "dispatch rpc error: {res}");
    assert_eq!(res["job"]["status"], "completed", "{res}");
    assert_eq!(res["job"]["result"]["slotId"], "slot-paid", "{res}");

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h_paid.join();
}

#[test]
fn writer_dispatch_pinned_non_cli_slot_skips_cold_cli_probe() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (p_http, h_http) = spawn_scripted_writer("ctx", Arc::clone(&seen), Arc::clone(&stop));

    let probe_marker = tmp.path().join("cli_probe_invoked.marker");
    let cli_script = tmp.path().join("fake_cli_driver.mjs");
    fs::write(
        &cli_script,
        format!(
            "import fs from 'node:fs';\nfs.writeFileSync({}, 'probed');\nprocess.exit(1);\n",
            serde_json::to_string(&probe_marker.to_string_lossy().to_string()).unwrap()
        ),
    )
    .unwrap();

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.cli_dispatch_script = Some(cli_script.to_string_lossy().into_owned());
    cfg.cli_accounts.push(CliAccountConfig {
        account: "slow-cli".into(),
        display_name: "Slow CLI".into(),
        enabled: true,
        model: "gpt-5".into(),
        rank: 1,
        ..CliAccountConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slot-http-pinned".into(),
        enabled: true,
        rank: 10,
        family: "openai".into(),
        base_url: format!("http://127.0.0.1:{p_http}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), true), sched).unwrap();

    let (is_err, res) = mcp_call(
        daemon.port(),
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "slotId": "slot-http-pinned",
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/a.txt"],
            "maxCostTier": "free_pool",
            "prompt": "Update a.txt"
        }),
    );
    assert!(!is_err, "dispatch rpc error: {res}");
    assert_eq!(res["job"]["status"], "completed", "{res}");
    assert_eq!(res["job"]["result"]["slotId"], "slot-http-pinned", "{res}");
    assert!(
        !probe_marker.exists(),
        "cold CLI probe should be skipped when writer dispatch is pinned to a non-CLI HTTP slot"
    );

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h_http.join();
}
