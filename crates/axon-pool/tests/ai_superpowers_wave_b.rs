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
    EndpointConfig, MAX_DIFF_BRIEF_BYTES, PoolConfig, PoolLedger, PoolScheduler, StageTimings,
    aggregate_slot_profiles, build_diff_brief_from_unified_diff, spawn_daemon, wall_now_ms,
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
    assert!(out.status.success(), "git {:?} failed", args);
}

fn init_repo(dir: &Path) {
    run_git(dir, &["init", "-b", "main"]);
    run_git(dir, &["config", "user.name", "axon-test"]);
    run_git(dir, &["config", "user.email", "axon-test@local.invalid"]);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
}

fn spawn_race_mock(delay_ms: u64, stop: Arc<AtomicBool>) -> (u16, thread::JoinHandle<()>) {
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
            let sleep_deadline = Instant::now() + Duration::from_millis(delay_ms);
            while delay_ms > 0 && !stop.load(Ordering::Acquire) && Instant::now() < sleep_deadline {
                let rem = sleep_deadline.saturating_duration_since(Instant::now());
                thread::sleep(rem.min(Duration::from_millis(25)));
            }
            let req_text = String::from_utf8_lossy(&buf);
            let has_tool =
                req_text.contains("\"role\":\"tool\"") || req_text.contains("\"role\": \"tool\"");
            let payload = if !has_tool {
                let args = json!({"path":"src/lib.rs","mode":"write","content":"pub fn v() -> i32 { 42 }\n"});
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
                    "choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],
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

fn seed_row(
    ledger: &PoolLedger,
    req_id: &str,
    slot: &str,
    profile: &str,
    status: &str,
    latency_ms: u64,
    finished_at_ms: u64,
    err: Option<&str>,
) {
    let mut s = DispatchStart::minimal(
        req_id,
        "openai_tool_writer",
        slot,
        "openai",
        "mock",
        "free_pool",
        finished_at_ms.saturating_sub(latency_ms),
    );
    s.task_profile_key = Some(profile);
    ledger.record_start(&s).unwrap();
    ledger
        .record_finish(&DispatchFinish {
            request_id: req_id,
            status,
            prompt_tokens: Some(10),
            completion_tokens: Some(5),
            total_tokens: Some(15),
            cached_prompt_tokens: None,
            finish_reason: (status == "completed").then_some("stop"),
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: err,
            finished_at_ms,
            empty_output: false,
            failure_class: err.map(|_| "transient"),
            failure_reason: err,
            timings: StageTimings::default(),
            redaction_hits: Some(0),
            redaction_categories: None,
            routing_reason: None,
            routing_snapshot_sha256: None,
        })
        .unwrap();
}

#[test]
fn diff_brief_covers_normal_pub_fn_test_added_and_weakening() {
    let normal =
        "diff --git a/src/a.rs b/src/a.rs\n+++ b/src/a.rs\n@@ -1 +1 @@\n-let x = 1;\n+let x = 2;\n";
    let b1 = build_diff_brief_from_unified_diff(normal, &[], vec![], vec![]);
    assert_eq!(b1.total_added, 1);
    assert_eq!(b1.total_removed, 1);
    assert!(b1.pub_signature_changes.is_empty());
    assert!(!b1.test_weakening_detected);

    let pub_sig = "diff --git a/src/lib.rs b/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-pub fn foo(a: i32) {\n+pub fn foo(a: i32, b: i32) {\n";
    let b2 = build_diff_brief_from_unified_diff(pub_sig, &[], vec![], vec![]);
    assert_eq!(b2.pub_signature_changes.len(), 2);

    let add_test = "diff --git a/src/lib.rs b/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1,4 @@\n+#[test]\n+fn t() {\n+    assert_eq!(1, 1);\n+}\n";
    let b3 = build_diff_brief_from_unified_diff(add_test, &[], vec![], vec![]);
    assert_eq!(b3.tests_added, 1);
    assert_eq!(b3.tests_removed, 0);
    assert!(!b3.test_weakening_detected);

    let weaken = "diff --git a/src/lib.rs b/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +0,0 @@\n-    assert_eq!(actual, expected);\n";
    let b4 = build_diff_brief_from_unified_diff(weaken, &[], vec![], vec![]);
    assert!(b4.test_weakening_detected);
    assert!(serde_json::to_vec(&b4).unwrap().len() <= MAX_DIFF_BRIEF_BYTES);
}

#[test]
fn race_rejects_paid_tier_and_cancels_loser_in_free_pool() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    init_repo(&repo);
    let stop = Arc::new(AtomicBool::new(false));
    let (p_fast, h1) = spawn_race_mock(0, Arc::clone(&stop));
    let (p_slow, h2) = spawn_race_mock(8000, Arc::clone(&stop));

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::PaidMid;
    cfg.policy.allow_external_writer = true;
    cfg.policy.host_guard_enabled = false;
    cfg.endpoints.push(EndpointConfig {
        id: "fast-fam-a".into(),
        enabled: true,
        family: "fam-a".into(),
        base_url: format!("http://127.0.0.1:{p_fast}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });
    cfg.endpoints.push(EndpointConfig {
        id: "slow-fam-b".into(),
        enabled: true,
        family: "fam-b".into(),
        base_url: format!("http://127.0.0.1:{p_slow}/v1"),
        model: "mock".into(),
        cost_tier: CostTier::FreePool,
        supports_tools: true,
        max_concurrency: 1,
        ..EndpointConfig::default()
    });

    let opts = make_opts(tmp.path(), true);
    let wt_dir = opts.worktree_dir.clone();
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    // Paid tier hard reject.
    let (paid_err, paid_resp) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "maxCostTier": "paid_low",
            "race": 2,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/lib.rs"],
            "prompt": "update"
        }),
    );
    assert!(paid_err, "paid race must fail: {paid_resp}");
    assert!(paid_resp["error"].as_str().unwrap().contains("free_pool"));

    // Free-pool race: fast wins, slow is cancelled, only 1 worktree survives.
    let (is_err, res) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "maxCostTier": "free_pool",
            "race": 2,
            "keepWorktree": true,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["src/lib.rs"],
            "prompt": "update lib"
        }),
    );
    assert!(!is_err, "race dispatch failed: {res}");
    assert_eq!(res["job"]["status"], "completed", "{res}");
    let r = &res["job"]["result"];
    assert_eq!(r["winnerSlotId"], "fast-fam-a", "race result: {res}");
    assert_eq!(r["cancelledJobIds"].as_array().unwrap().len(), 1);
    assert!(r["worktree"]["diffBrief"].is_object());
    let mut job_wts = Vec::new();
    let mut standby_wts = Vec::new();
    let mut unknown = Vec::new();
    for entry in fs::read_dir(&wt_dir).unwrap().filter_map(Result::ok) {
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        if is_dir && name.starts_with("wt_standby_") {
            standby_wts.push(name);
        } else if is_dir && name.starts_with("wt_") {
            job_wts.push(name);
        } else {
            unknown.push(name);
        }
    }
    assert!(
        unknown.is_empty(),
        "unexpected non-worktree entries in worktrees dir: {unknown:?}"
    );
    assert_eq!(
        job_wts.len(),
        1,
        "expected exactly 1 winner job worktree, zero orphan loser worktrees; got {job_wts:?}"
    );
    assert!(
        standby_wts.len() <= 3,
        "standby worktrees exceed TARGET_STANDBY_PER_REPO (3): {standby_wts:?}"
    );
    if let (Some(parent), Some(dir_name)) = (wt_dir.parent(), wt_dir.file_name()) {
        let sibling_standby = parent.join(format!(".{}-standby", dir_name.to_string_lossy()));
        if sibling_standby.exists() {
            let entries: Vec<_> = fs::read_dir(&sibling_standby)
                .unwrap()
                .filter_map(Result::ok)
                .collect();
            for entry in &entries {
                let name = entry.file_name().to_string_lossy().into_owned();
                let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
                assert!(
                    is_dir && name.starts_with("wt_standby_"),
                    "unexpected entry in sibling standby dir {}: {name}",
                    sibling_standby.display()
                );
            }
            assert!(
                entries.len() <= 3,
                "sibling standby worktrees exceed TARGET_STANDBY_PER_REPO (3): {}",
                entries.len()
            );
        }
    }

    stop.store(true, Ordering::Release);
    daemon.stop();
    let _ = h1.join();
    let _ = h2.join();
}

#[test]
fn slot_profiles_aggregate_accurately_and_respect_compact_status_budget() {
    let empty = aggregate_slot_profiles(&[], wall_now_ms(), 60_000, 200);
    assert!(empty.is_empty());

    let tmp = tempdir().unwrap();
    let ledger = PoolLedger::open_in_memory().unwrap();
    let now = wall_now_ms();
    seed_row(
        &ledger,
        "r1",
        "ep-a",
        "writer_rust",
        "completed",
        100,
        now - 1000,
        None,
    );
    seed_row(
        &ledger,
        "r2",
        "ep-a",
        "writer_rust",
        "completed",
        200,
        now - 900,
        None,
    );
    seed_row(
        &ledger,
        "r3",
        "ep-a",
        "writer_rust",
        "completed",
        300,
        now - 800,
        None,
    );
    seed_row(
        &ledger,
        "r4",
        "ep-a",
        "writer_rust",
        "timeout",
        400,
        now - 700,
        Some("timeout"),
    );
    // Out-of-window old row must be excluded.
    seed_row(
        &ledger,
        "old",
        "ep-a",
        "writer_rust",
        "completed",
        9999,
        now - 900_000_000,
        None,
    );

    let rows = ledger.recent_dispatches(200).unwrap();
    let profiles = aggregate_slot_profiles(&rows, now, 7 * 24 * 60 * 60 * 1000, 200);
    assert_eq!(profiles.len(), 1);
    let p = &profiles[0];
    assert_eq!(p.slot_id, "ep-a");
    assert_eq!(p.task_profile, "writer_rust");
    assert_eq!(p.samples, 4);
    assert!((p.success_rate - 0.75).abs() < 1e-6);
    assert!((p.timeout_rate - 0.25).abs() < 1e-6);
    assert_eq!(p.p50_ms, 200);
    assert_eq!(p.p95_ms, 400);

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
    let daemon = spawn_daemon(make_opts(tmp.path(), false), sched).unwrap();
    let (is_err, status) = mcp_call(daemon.port(), "axon_status", json!({}));
    assert!(!is_err, "{status}");
    assert!(serde_json::to_string(&status).unwrap().len() <= 3072);
    assert_eq!(status["pool"]["slotProfiles"][0]["slotId"], "ep-a");
    daemon.stop();
}

#[test]
fn try_reserve_writer_permit_ignores_pending_on_excluded_slot() {
    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.policy.host_guard_enabled = false;
    for (id, fam) in [("ep-a", "fam-a"), ("ep-b", "fam-b")] {
        cfg.endpoints.push(EndpointConfig {
            id: id.into(),
            enabled: true,
            family: fam.into(),
            base_url: "http://127.0.0.1:9/v1".into(),
            model: "mock".into(),
            cost_tier: CostTier::FreePool,
            supports_tools: true,
            max_concurrency: 1,
            ..EndpointConfig::default()
        });
    }
    let sched = PoolScheduler::new(cfg, PoolLedger::open_in_memory().unwrap()).unwrap();
    let make_req = |rid: &str, excl: &str| axon_pool::WriterDispatchRequest {
        request_id: rid.into(),
        prompt: "p".into(),
        owned_files: vec!["src/lib.rs".into()],
        max_cost_tier: CostTier::FreePool,
        model: None,
        family: None,
        slot_id: None,
        max_tokens: None,
        min_output_tokens: None,
        exclude_slots: vec![excl.into()],
        exclude_models: Vec::new(),
        exclude_families: Vec::new(),
        timeout_ms: None,
        verify_command: None,
        verify_timeout_ms: None,
        cargo_target_dir: None,
        reference_files: Vec::new(),
        max_turns: None,
        logical_task_id: None,
        budget: None,
        task_profile_key: None,
        task_kind: None,
        min_capability: None,
        best_of_n: 1,
        bon_strategy: axon_pool::WriterBonStrategy::FirstPass,
    };
    let now = wall_now_ms();
    // Leg B reserves a global writer permit while still creating its worktree (slot limiter = 0).
    let _permit_b = sched
        .try_reserve_writer_permit(&make_req("r-b", "ep-a"), now)
        .expect("leg B must reserve permit");
    // Leg A targeting ep-a (excluding ep-b) must NOT be falsely rejected as BusyWaitable.
    let _permit_a = sched
        .try_reserve_writer_permit(&make_req("r-a", "ep-b"), now)
        .expect("leg A must ignore pending permit covered by excluded ep-b");
    // A third reservation when both slots are accounted for MUST be rejected as BusyWaitable.
    let err = sched
        .try_reserve_writer_permit(&make_req("r-c", "ep-b"), now)
        .expect_err("third reservation must not oversell");
    assert!(
        matches!(err, axon_pool::AdmissionCheck::BusyWaitable),
        "expected BusyWaitable, got {err:?}"
    );
}
