use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_pool::daemon::DEFAULT_INLINE_UTF16_LIMIT;
use axon_pool::{
    AdmissionCheck, CostTier, DaemonOptions, EndpointConfig, HostResourceSnapshot,
    IsolatedWorktree, PoolConfig, PoolLedger, PoolPolicy, PoolScheduler, WriterDispatchRequest,
    spawn_daemon, wall_now_ms,
};
use serde_json::{Value, json};

static TEMP_SEQ: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "axon_{prefix}_{}_{}_{}",
            std::process::id(),
            wall_now_ms(),
            id
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type MockHandler = Arc<dyn Fn(&str, usize) -> (u16, String) + Send + Sync>;

struct MockServer {
    port: u16,
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicUsize>,
    hits: Arc<AtomicUsize>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start(handler: MockHandler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
        let port = listener.local_addr().expect("mock addr").port();
        let stop = Arc::new(AtomicBool::new(false));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let hits = Arc::new(AtomicUsize::new(0));

        let (stop_c, inf_c, peak_c, hits_c) = (
            Arc::clone(&stop),
            Arc::clone(&in_flight),
            Arc::clone(&peak),
            Arc::clone(&hits),
        );
        let handle = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                if stop_c.load(Ordering::SeqCst) {
                    break;
                }
                let (h, inf, pk, ht) = (
                    Arc::clone(&handler),
                    Arc::clone(&inf_c),
                    Arc::clone(&peak_c),
                    Arc::clone(&hits_c),
                );
                thread::spawn(move || handle_http(stream, &*h, &inf, &pk, &ht));
            }
        });
        Self {
            port,
            stop,
            peak,
            hits,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}/v1", self.port)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_http(
    mut stream: TcpStream,
    handler: &(dyn Fn(&str, usize) -> (u16, String) + Send + Sync),
    in_flight: &AtomicUsize,
    peak: &AtomicUsize,
    hits: &AtomicUsize,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            }
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]);
    let content_len: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    let body = String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + content_len)]);
    let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    peak.fetch_max(cur, Ordering::SeqCst);
    let idx = hits.fetch_add(1, Ordering::SeqCst);
    let (status, resp_body) = handler(&body, idx);
    in_flight.fetch_sub(1, Ordering::SeqCst);
    let reason = if status == 200 { "OK" } else { "Error" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
}

fn tool_call_resp(name: &str, args: Value) -> String {
    json!({
        "id": "cmpl-tool",
        "object": "chat.completion",
        "model": "mock-model",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": { "name": name, "arguments": args.to_string() }
                }]
            },
            "finish_reason": "tool_calls"
        }]
    })
    .to_string()
}

fn edit_resp(path: &str, old: &str, new: &str) -> String {
    tool_call_resp(
        "edit_file",
        json!({ "path": path, "mode": "replace", "old_text": old, "new_text": new }),
    )
}

fn text_resp(content: &str) -> String {
    json!({
        "id": "cmpl-text",
        "object": "chat.completion",
        "model": "mock-model",
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }]
    })
    .to_string()
}

fn generous_snapshot() -> HostResourceSnapshot {
    HostResourceSnapshot {
        cpu_cores: 16,
        cpu_used_percent: Some(10),
        total_memory_mb: Some(32768),
        free_memory_mb: Some(24000),
        memory_used_percent: Some(25),
        sampled_at_ms: wall_now_ms(),
        source: "test".into(),
    }
}

macro_rules! mk_endpoint {
    ($id:expr, $url:expr, $tier:expr, $rank:expr, $max_conc:expr, $tools:expr) => {
        EndpointConfig {
            id: $id.into(),
            display_name: $id.into(),
            enabled: true,
            family: "deepseek".into(),
            base_url: $url,
            api_key_env: None,
            model: "mock-model".into(),
            allowed_models: vec![],
            cost_tier: $tier,
            capabilities: vec![],
            rank: $rank,
            max_concurrency: $max_conc,
            timeout_ms: 10_000,
            allow_private_network: true,
            supports_tools: $tools,
            max_output_tokens: None,
            headers: BTreeMap::new(),
            ..Default::default()
        }
    };
}

fn git(dir: &Path, args: &[&str]) -> String {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            cmd.env_remove(&k);
        }
    }
    let out = cmd.current_dir(dir).args(args).output().expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(dir: &Path, files: &[(&str, &str)]) -> String {
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "Test"]);
    git(dir, &["config", "user.email", "test@example.com"]);
    for (rel, content) in files {
        let p = dir.join(rel);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(&p, content).expect("write file");
    }
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "init"]);
    git(dir, &["rev-parse", "HEAD"])
}

fn mcp_call(port: u16, tool: &str, args: Value) -> (bool, Value) {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": tool, "arguments": args }
    })
    .to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect daemon");
    let req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).expect("write mcp");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read mcp");
    let pos = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(0);
    let resp: Value = serde_json::from_slice(&raw[pos + 4..]).expect("parse rpc");
    let is_err = resp["result"]["isError"].as_bool().unwrap_or(false);
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("{}");
    let val = serde_json::from_str(text).unwrap_or_else(|_| json!({ "raw": text }));
    (is_err, val)
}

fn poll_job_done(port: u16, job_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let (_, val) = mcp_call(port, "axon_job_status", json!({ "jobId": job_id }));
        let st = val["job"]["status"]
            .as_str()
            .or_else(|| val["status"].as_str())
            .unwrap_or("");
        if st == "completed" || st == "failed" {
            return val;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("job {job_id} timed out");
}

fn has_tool_result(body: &str) -> bool {
    body.contains("\"role\":\"tool\"") || body.contains("\"role\": \"tool\"")
}

#[test]
fn daemon_http_writers_run_high_concurrency_without_cli_accounts_and_apply_worktree() {
    let tmp = TempDir::new("daemon_http_writer");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).expect("mkdir repo");
    let head = init_repo(
        &repo,
        &[
            ("src/f0.rs", "pub const V: u32 = 0;\n"),
            ("src/f1.rs", "pub const V: u32 = 1;\n"),
            ("src/f2.rs", "pub const V: u32 = 2;\n"),
            ("src/f3.rs", "pub const V: u32 = 3;\n"),
        ],
    );

    let server = MockServer::start(Arc::new(|body, _| {
        thread::sleep(Duration::from_millis(250));
        if has_tool_result(body) {
            return (200, text_resp("done"));
        }
        let idx = (0..4)
            .find(|i| body.contains(&format!("src/f{i}.rs")))
            .unwrap_or(0);
        (
            200,
            edit_resp(
                &format!("src/f{idx}.rs"),
                &format!("pub const V: u32 = {idx};"),
                &format!("pub const V: u32 = {};", idx + 100),
            ),
        )
    }));

    let config_path = tmp.path().join("pool.json");
    let db_path = tmp.path().join("pool.db");
    let policy = PoolPolicy {
        max_cli_concurrency: 1,
        max_global_concurrency: 6,
        allow_external_writer: true,
        ..PoolPolicy::default()
    };
    let cfg = PoolConfig {
        endpoints: vec![mk_endpoint!(
            "free-tool",
            server.base_url(),
            CostTier::FreePool,
            0,
            4,
            true
        )],
        cli_accounts: vec![],
        policy,
        ..PoolConfig::default()
    };
    std::fs::write(&config_path, serde_json::to_vec(&cfg).expect("ser cfg")).expect("write cfg");

    let ledger = PoolLedger::open(&db_path).expect("db");
    let scheduler = Arc::new(PoolScheduler::new(cfg, ledger).expect("sched"));
    let daemon = spawn_daemon(
        DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("worktrees"),
            config_path,
            db_path,
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        },
        Arc::clone(&scheduler),
    )
    .expect("spawn daemon");
    scheduler.update_host_snapshot(generous_snapshot());
    let port = daemon.port();

    let (is_err, status) = mcp_call(port, "axon_status", json!({}));
    assert!(!is_err, "status err: {status}");
    assert_eq!(status["pool"]["summary"]["freeWriterIdle"], json!(4));
    assert_eq!(
        status["pool"]["summary"]["eligibleHttpWriterSlots"],
        json!(4)
    );

    let ws = repo.to_string_lossy().to_string();
    let job_ids: Vec<String> = (0..4)
        .map(|i| {
            let (err, res) = mcp_call(
                port,
                "axon_dispatch",
                json!({
                    "role": "writer",
                    "prompt": format!("update src/f{i}.rs"),
                    "workspaceKey": ws,
                    "isolation": "worktree",
                    "ownedFiles": [format!("src/f{i}.rs")],
                    "keepWorktree": true,
                    "async": true
                }),
            );
            assert!(!err, "dispatch {i} err: {res}");
            res["jobId"].as_str().expect("jobId").to_string()
        })
        .collect();

    let done: Vec<Value> = job_ids.iter().map(|id| poll_job_done(port, id)).collect();
    assert!(
        server.peak() >= 2,
        "expected concurrency >= 2, got {}",
        server.peak()
    );
    for res in &done {
        let st = res["job"]["status"]
            .as_str()
            .or_else(|| res["status"].as_str());
        assert_eq!(st, Some("completed"), "job failed: {res}");
    }

    let wt_path = done[0]["job"]["result"]["worktree"]["worktreePath"]
        .as_str()
        .expect("worktreePath");
    let (apply_err, apply_res) = mcp_call(
        port,
        "axon_apply_worktree",
        json!({
            "workspaceKey": ws,
            "worktreePath": wt_path,
            "ownedFiles": ["src/f0.rs"],
            "expectedRepoHead": head
        }),
    );
    assert!(!apply_err, "apply err: {apply_res}");
    let updated = std::fs::read_to_string(repo.join("src/f0.rs")).expect("read updated");
    assert!(
        updated.contains("100"),
        "expected updated file, got: {updated}"
    );
}

fn run_writer_req(
    sched: &PoolScheduler,
    req: &WriterDispatchRequest,
    wt: &IsolatedWorktree,
) -> Result<axon_pool::DispatchReceipt, axon_pool::PoolError> {
    let permits = sched
        .try_reserve_writer_permit(req, wall_now_ms())
        .map_err(|e| axon_pool::PoolError::NoEligibleEndpoint(format!("{e:?}")))?;
    let cancel = std::sync::atomic::AtomicBool::new(false);
    sched.dispatch_writer_with_permits(
        req,
        wt.worktree_path(),
        wt.base_head(),
        0,
        permits,
        0,
        &cancel,
    )
}

#[test]
fn http_writer_respects_supports_tools_and_cost_tier_ceilings() {
    let tmp = TempDir::new("http_writer_ceilings");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).expect("mkdir repo");
    init_repo(&repo, &[("src/lib.rs", "pub const X: u32 = 1;\n")]);

    let server = MockServer::start(Arc::new(|body, _| {
        if has_tool_result(body) {
            (200, text_resp("done"))
        } else {
            (
                200,
                edit_resp(
                    "src/lib.rs",
                    "pub const X: u32 = 1;",
                    "pub const X: u32 = 2;",
                ),
            )
        }
    }));

    // Part A: supports_tools = false
    let policy_a = PoolPolicy {
        allow_external_writer: true,
        ..PoolPolicy::default()
    };
    let cfg_a = PoolConfig {
        endpoints: vec![mk_endpoint!(
            "no-tools",
            server.base_url(),
            CostTier::FreePool,
            0,
            2,
            false
        )],
        cli_accounts: vec![],
        policy: policy_a,
        ..PoolConfig::default()
    };
    let sched_a = PoolScheduler::new(
        cfg_a,
        PoolLedger::open(&tmp.path().join("a.db")).expect("db"),
    )
    .expect("sched");
    sched_a.update_host_snapshot(generous_snapshot());
    assert_eq!(sched_a.free_lane_counts(wall_now_ms(), true).unwrap().1, 0);
    let req_a = WriterDispatchRequest::simple(
        "req-no-tools",
        "update src/lib.rs",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    assert!(matches!(
        sched_a.try_reserve_writer_permit(&req_a, wall_now_ms()),
        Err(AdmissionCheck::PermanentUnavailable(_))
    ));

    // Part B: paid_low under FreePool policy -> blocked with 0 hits; raised ceiling -> succeeds
    let policy_b = PoolPolicy {
        allow_external_writer: true,
        max_cost_tier: CostTier::FreePool,
        ..PoolPolicy::default()
    };
    let cfg_b = PoolConfig {
        endpoints: vec![mk_endpoint!(
            "paid-tool",
            server.base_url(),
            CostTier::PaidLow,
            0,
            2,
            true
        )],
        cli_accounts: vec![],
        policy: policy_b,
        ..PoolConfig::default()
    };
    let sched_b = PoolScheduler::new(
        cfg_b,
        PoolLedger::open(&tmp.path().join("b.db")).expect("db"),
    )
    .expect("sched");
    sched_b.update_host_snapshot(generous_snapshot());
    assert_eq!(sched_b.free_lane_counts(wall_now_ms(), true).unwrap().1, 0);
    let req_b = WriterDispatchRequest::simple(
        "req-paid-blocked",
        "update src/lib.rs",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    assert!(matches!(
        sched_b.try_reserve_writer_permit(&req_b, wall_now_ms()),
        Err(AdmissionCheck::PermanentUnavailable(_))
    ));
    assert_eq!(server.hits(), 0);

    let policy_c = PoolPolicy {
        allow_external_writer: true,
        max_cost_tier: CostTier::PaidLow,
        ..PoolPolicy::default()
    };
    let cfg_c = PoolConfig {
        endpoints: vec![mk_endpoint!(
            "paid-tool",
            server.base_url(),
            CostTier::PaidLow,
            0,
            2,
            true
        )],
        cli_accounts: vec![],
        policy: policy_c,
        ..PoolConfig::default()
    };
    let sched_c = PoolScheduler::new(
        cfg_c,
        PoolLedger::open(&tmp.path().join("c.db")).expect("db"),
    )
    .expect("sched")
    .with_online_policy(axon_router::OnlineRoutingPolicy {
        allow_paid_escalation: true,
        ..axon_router::OnlineRoutingPolicy::default()
    });
    sched_c.update_host_snapshot(generous_snapshot());
    let wt = IsolatedWorktree::create(&repo, &tmp.path().join("wt_paid")).expect("wt");
    let mut req = WriterDispatchRequest::simple(
        "req-paid-ok",
        "update src/lib.rs",
        vec!["src/lib.rs".into()],
        CostTier::PaidLow,
    );
    req.budget = Some(axon_pool::DispatchBudgetSpec::logical_default(
        "req-paid-ok",
    ));
    let out = run_writer_req(&sched_c, &req, &wt);
    assert!(
        out.is_ok(),
        "expected paid_low dispatch to succeed: {out:?}"
    );
    assert!(server.hits() >= 1);
}

#[test]
fn http_writer_fail_closed_and_no_dirty_worktree_failover() {
    let tmp = TempDir::new("http_writer_failover");
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo).expect("mkdir repo");
    init_repo(&repo, &[("src/lib.rs", "pub const X: u32 = 1;\n")]);

    let make_sched = |eps: Vec<EndpointConfig>, name: &str| {
        let policy = PoolPolicy {
            allow_external_writer: true,
            ..PoolPolicy::default()
        };
        let cfg = PoolConfig {
            endpoints: eps,
            cli_accounts: vec![],
            policy,
            ..PoolConfig::default()
        };
        let s = PoolScheduler::new(
            cfg,
            PoolLedger::open(&tmp.path().join(format!("{name}.db"))).expect("db"),
        )
        .expect("sched");
        s.update_host_snapshot(generous_snapshot());
        s
    };

    // (a) max_turns = 2 with endless read_file -> Err mentioning max_turns
    let srv_loop = MockServer::start(Arc::new(|_, _| {
        (
            200,
            tool_call_resp("read_file", json!({ "path": "src/lib.rs" })),
        )
    }));
    let sched_a = make_sched(
        vec![mk_endpoint!(
            "loop-ep",
            srv_loop.base_url(),
            CostTier::FreePool,
            0,
            2,
            true
        )],
        "loop",
    );
    let wt_a = IsolatedWorktree::create(&repo, &tmp.path().join("wt_a")).expect("wt");
    let mut req_a = WriterDispatchRequest::simple(
        "req-loop",
        "read loop",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    req_a.max_turns = Some(2);
    let err_a = run_writer_req(&sched_a, &req_a, &wt_a)
        .unwrap_err()
        .to_string();
    assert!(
        err_a.contains("max_turns"),
        "expected max_turns error, got: {err_a}"
    );

    // (b) Ep A edits on turn 1 then 500 on turn 2 -> Err, Ep B gets 0 hits
    let srv_a_dirty = MockServer::start(Arc::new(|body, _| {
        if has_tool_result(body) {
            (500, r#"{"error":"boom"}"#.into())
        } else {
            (
                200,
                edit_resp(
                    "src/lib.rs",
                    "pub const X: u32 = 1;",
                    "pub const X: u32 = 9;",
                ),
            )
        }
    }));
    let srv_b_dirty = MockServer::start(Arc::new(|_, _| (200, text_resp("unexpected"))));
    let sched_b = make_sched(
        vec![
            mk_endpoint!(
                "ep-a",
                srv_a_dirty.base_url(),
                CostTier::FreePool,
                0,
                2,
                true
            ),
            mk_endpoint!(
                "ep-b",
                srv_b_dirty.base_url(),
                CostTier::FreePool,
                1,
                2,
                true
            ),
        ],
        "dirty",
    );
    let wt_b = IsolatedWorktree::create(&repo, &tmp.path().join("wt_b")).expect("wt");
    let req_b = WriterDispatchRequest::simple(
        "req-dirty",
        "edit lib",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    assert!(run_writer_req(&sched_b, &req_b, &wt_b).is_err());
    assert_eq!(srv_b_dirty.hits(), 0, "must not fail over after dirty edit");

    // (c) Ep A returns 500 on turn 1 before edit -> Ep B edits and completes
    let srv_a_clean = MockServer::start(Arc::new(|_, _| (500, r#"{"error":"down"}"#.into())));
    let srv_b_clean = MockServer::start(Arc::new(|body, _| {
        if has_tool_result(body) {
            (200, text_resp("done"))
        } else {
            (
                200,
                edit_resp(
                    "src/lib.rs",
                    "pub const X: u32 = 1;",
                    "pub const X: u32 = 42;",
                ),
            )
        }
    }));
    let sched_c = make_sched(
        vec![
            mk_endpoint!(
                "ep-a",
                srv_a_clean.base_url(),
                CostTier::FreePool,
                0,
                2,
                true
            ),
            mk_endpoint!(
                "ep-b",
                srv_b_clean.base_url(),
                CostTier::FreePool,
                1,
                2,
                true
            ),
        ],
        "clean",
    );
    let wt_c = IsolatedWorktree::create(&repo, &tmp.path().join("wt_c")).expect("wt");
    let req_c = WriterDispatchRequest::simple(
        "req-clean",
        "edit lib",
        vec!["src/lib.rs".into()],
        CostTier::FreePool,
    );
    assert!(run_writer_req(&sched_c, &req_c, &wt_c).is_ok());
    assert!(srv_b_clean.hits() >= 1);
}
