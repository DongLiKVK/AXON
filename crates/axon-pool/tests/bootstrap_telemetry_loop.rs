use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use axon_pool::http_writer::frozen_writer_prefix_digest;
use axon_pool::{
    CostTier, DEFAULT_INLINE_UTF16_LIMIT, DaemonOptions, DispatchFinish, DispatchStart,
    EndpointConfig, IsolatedWorktree, PoolConfig, PoolLedger, PoolScheduler, spawn_daemon,
    wall_now_ms,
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
    fs::write(dir.join("a.txt"), "base-a\n").unwrap();
    fs::write(dir.join("b.txt"), "base-b\n").unwrap();
    run_git(dir, &["add", "."]);
    run_git(dir, &["commit", "-m", "init"]);
    let out = Command::new("git")
        .current_dir(dir)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn query_row(db: &Path, request_id: &str) -> (String, Option<String>, Option<String>, u64) {
    let ledger = PoolLedger::open(db).unwrap();
    let rows = ledger.recent_dispatches(100).unwrap();
    let row = rows
        .into_iter()
        .find(|r| r.request_id == request_id)
        .unwrap_or_else(|| panic!("missing dispatch_log row for {request_id}"));
    (
        row.verification_outcome,
        row.failure_signature,
        row.prefix_hash,
        row.prefix_bytes,
    )
}

fn seed_dispatch_row(db: &Path, request_id: &str) {
    let ledger = PoolLedger::open(db).unwrap();
    let now = wall_now_ms();
    ledger
        .record_start(&DispatchStart::minimal(
            request_id,
            "openai_tool_writer",
            "mock-ep",
            "openai",
            "mock-model",
            "free_pool",
            now,
        ))
        .unwrap();
    ledger
        .record_finish(&DispatchFinish::minimal(request_id, "completed", 12, now))
        .unwrap();
}

#[test]
fn failure_signature_backfill_preserves_richer_sig_and_unverified_outcome() {
    let tmp = tempdir().unwrap();
    let db = tmp.path().join("pool.db");
    let ledger = PoolLedger::open(&db).unwrap();
    let now = wall_now_ms();

    ledger
        .record_start(&DispatchStart::minimal(
            "req-backfill",
            "openai_compat",
            "ep",
            "openai",
            "m",
            "free_pool",
            now,
        ))
        .unwrap();
    let mut fin = DispatchFinish::minimal("req-backfill", "failed", 100, now);
    fin.failure_reason = Some("upstream_timeout");
    fin.error_code = Some("timeout");
    ledger.record_finish(&fin).unwrap();

    let (outcome, sig, _, _) = query_row(&db, "req-backfill");
    assert_eq!(outcome, "unverified");
    assert_eq!(sig.as_deref(), Some("upstream_timeout"));

    ledger
        .record_start(&DispatchStart::minimal(
            "req-rich",
            "openai_tool_writer",
            "ep",
            "openai",
            "m",
            "free_pool",
            now,
        ))
        .unwrap();
    assert!(
        ledger
            .record_failure_signature("req-rich", "error[E0308]: mismatched types", true)
            .unwrap()
    );
    let mut fin_rich = DispatchFinish::minimal("req-rich", "failed", 120, now);
    fin_rich.failure_reason = Some("verify_failed");
    ledger.record_finish(&fin_rich).unwrap();

    let (outcome2, sig2, _, _) = query_row(&db, "req-rich");
    assert_eq!(outcome2, "unverified");
    assert_eq!(sig2.as_deref(), Some("error[E0308]: mismatched types"));

    for (rid, status) in [("req-ok", "completed"), ("req-cancel", "cancelled")] {
        ledger
            .record_start(&DispatchStart::minimal(
                rid,
                "openai_compat",
                "ep",
                "openai",
                "m",
                "free_pool",
                now,
            ))
            .unwrap();
        let mut f = DispatchFinish::minimal(rid, status, 50, now);
        f.error_code = Some("ignored");
        ledger.record_finish(&f).unwrap();
        let (_, s, _, _) = query_row(&db, rid);
        assert_eq!(s, None, "{rid} should not record failure_signature");
    }
}

fn spawn_mock_openai_writer_server() -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        for stream in listener.incoming().take(2) {
            let Ok(mut sock) = stream else { break };
            let mut buf = [0u8; 65536];
            let _ = sock.read(&mut buf);
            let body = json!({
                "id": "chatcmpl-mock-1",
                "model": "mock-model",
                "choices": [{
                    "index": 0,
                    "finish_reason": "stop",
                    "message": { "role": "assistant", "content": "done without edit" }
                }],
                "usage": { "prompt_tokens": 12, "completion_tokens": 4, "total_tokens": 16 }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
        }
    });
    (format!("http://{addr}/v1"), handle)
}

#[test]
fn http_writer_dispatch_persists_prefix_hash_and_prefix_bytes() {
    let (expected_hash, expected_bytes) = frozen_writer_prefix_digest();
    assert_eq!(expected_hash.len(), 64);
    assert!(expected_bytes > 0);

    let (base_url, srv) = spawn_mock_openai_writer_server();
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let _head = init_repo(&repo);

    let mut cfg = PoolConfig::default();
    cfg.policy.max_cost_tier = CostTier::FreePool;
    cfg.policy.allow_external_writer = true;
    cfg.endpoints.push(EndpointConfig {
        id: "mock-writer".into(),
        display_name: "Mock Writer".into(),
        enabled: true,
        family: "openai".into(),
        base_url,
        api_key_env: None,
        model: "mock-model".into(),
        allowed_models: vec!["mock-model".into()],
        cost_tier: CostTier::FreePool,
        capabilities: vec!["code".into()],
        rank: 99,
        max_concurrency: 2,
        timeout_ms: 15_000,
        stream: false,
        allow_private_network: true,
        supports_tools: true,
        ..EndpointConfig::default()
    });
    let opts = make_opts(tmp.path(), true);
    let db = opts.db_path.clone();
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    let (is_err, out) = mcp_call(
        port,
        "axon_dispatch",
        json!({
            "role": "writer",
            "async": false,
            "workspaceKey": repo.to_string_lossy(),
            "ownedFiles": ["a.txt"],
            "prompt": "inspect a.txt and report",
            "maxCostTier": "free_pool",
            "slotId": "mock-writer",
            "maxTurns": 2,
            "timeoutMs": 15000,
            "hedgeAfterMs": 0
        }),
    );
    drop(srv);
    assert!(!is_err, "expected writer dispatch ok, got {out}");
    let attempt_id = out["job"]["result"]["attemptId"]
        .as_str()
        .or_else(|| out["job"]["jobId"].as_str())
        .expect("attemptId or jobId")
        .to_string();

    let (_, _, ph, pb) = query_row(&db, &attempt_id);
    assert_eq!(ph.as_deref(), Some(expected_hash.as_str()));
    assert_eq!(pb, expected_bytes);
    daemon.stop();
}

#[test]
fn apply_worktree_and_batch_record_verification_feedback_in_dispatch_log() {
    let tmp = tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    let head = init_repo(&repo);

    let opts = make_opts(tmp.path(), true);
    let db = opts.db_path.clone();
    let wt_base = opts.worktree_dir.clone();
    let cfg = PoolConfig::default();
    let sched = Arc::new(PoolScheduler::new(cfg, PoolLedger::open(&db).unwrap()).unwrap());
    let daemon = spawn_daemon(opts, sched).unwrap();
    let port = daemon.port();

    // 1. apply_worktree with passing verifyCommand -> verified_ok
    seed_dispatch_row(&db, "job-pass");
    let wt_pass = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_pass.worktree_path().join("a.txt"), "updated-a\n").unwrap();
    let (is_err, out) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "worktreePath": wt_pass.worktree_path().to_string_lossy(),
            "jobId": "job-pass",
            "ownedFiles": ["a.txt"],
            "expectedRepoHead": head,
            "cleanupWorktree": false,
            "verifyCommand": "exit 0"
        }),
    );
    assert!(!is_err, "apply pass error: {out}");
    assert_eq!(out["verificationRecorded"], json!(true));
    let (o, s, _, _) = query_row(&db, "job-pass");
    assert_eq!(o, "verified_ok");
    assert_eq!(s, None);

    // 2. apply_worktree with failing verifyCommand -> verify_failed + failure_signature
    run_git(&repo, &["checkout", "--", "a.txt"]);
    seed_dispatch_row(&db, "job-fail");
    let wt_fail = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_fail.worktree_path().join("a.txt"), "bad-a\n").unwrap();
    let (is_err, out) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "worktreePath": wt_fail.worktree_path().to_string_lossy(),
            "jobId": "job-fail",
            "ownedFiles": ["a.txt"],
            "expectedRepoHead": head,
            "cleanupWorktree": false,
            "verifyCommand": "echo BOOM_SIG && exit 1"
        }),
    );
    assert!(!is_err, "apply fail error: {out}");
    assert_eq!(out["verificationRecorded"], json!(true));
    let (o, s, _, _) = query_row(&db, "job-fail");
    assert_eq!(o, "verify_failed");
    assert!(s.as_deref().unwrap_or("").contains("BOOM_SIG"), "{s:?}");

    // 3. apply_worktree without verifyCommand -> stays unverified
    run_git(&repo, &["checkout", "--", "a.txt"]);
    seed_dispatch_row(&db, "job-skip");
    let wt_skip = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_skip.worktree_path().join("a.txt"), "skip-a\n").unwrap();
    let (is_err, out) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "worktreePath": wt_skip.worktree_path().to_string_lossy(),
            "jobId": "job-skip",
            "ownedFiles": ["a.txt"],
            "expectedRepoHead": head,
            "cleanupWorktree": false
        }),
    );
    assert!(!is_err, "apply skip error: {out}");
    assert_eq!(out["verificationRecorded"], json!(false));
    let (o, _, _, _) = query_row(&db, "job-skip");
    assert_eq!(o, "unverified");

    // 4. apply_batch: a.txt passes, b.txt rejected via bisection -> verified_ok + verify_failed
    run_git(&repo, &["checkout", "--", "a.txt", "b.txt"]);
    seed_dispatch_row(&db, "job-batch-ok");
    seed_dispatch_row(&db, "job-batch-bad");
    let wt_b1 = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    let wt_b2 = IsolatedWorktree::create(&repo, &wt_base).unwrap();
    fs::write(wt_b1.worktree_path().join("a.txt"), "good-batch-a\n").unwrap();
    fs::write(wt_b2.worktree_path().join("b.txt"), "BAD_MARKER\n").unwrap();
    let (is_err, out) = mcp_call(
        port,
        "axon_apply_batch",
        json!({
            "workspaceKey": repo.to_string_lossy(),
            "expectedRepoHead": head,
            "cleanupWorktrees": false,
            "verifyCommand": "python -c \"import pathlib,sys; t=pathlib.Path('b.txt').read_text(); sys.exit(1 if 'BAD_MARKER' in t else 0)\"",
            "items": [
                { "jobId": "job-batch-ok", "worktreePath": wt_b1.worktree_path().to_string_lossy(), "ownedFiles": ["a.txt"] },
                { "jobId": "job-batch-bad", "worktreePath": wt_b2.worktree_path().to_string_lossy(), "ownedFiles": ["b.txt"] }
            ]
        }),
    );
    assert!(!is_err, "apply batch error: {out}");
    assert_eq!(out["verificationRecorded"], json!(2));
    let (o_ok, s_ok, _, _) = query_row(&db, "job-batch-ok");
    let (o_bad, s_bad, _, _) = query_row(&db, "job-batch-bad");
    assert_eq!(o_ok, "verified_ok");
    assert_eq!(s_ok, None);
    assert_eq!(o_bad, "verify_failed");
    assert!(
        s_bad.is_some(),
        "expected failure_signature on rejected batch slice"
    );

    daemon.stop();
}
