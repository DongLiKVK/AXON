//! Permanent Round 3 remediation regression tests covering workspace/branch identity,
//! budget settlement/overrun/supplement, real OS kill + double-recover idempotency,
//! cost provenance, repo-bound idempotency, no-op empty-diff edits, and unified compare.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_cli::git_ops::{
    MergeOutcome, commit_all, create_worktree, git as git_raw, head_commit, init_temp_git_repo,
    merge_branch_safely, remove_worktree, rollback_merge_to_baseline,
};
use axon_cli::pipeline::{PipelineOptions, PipelineProviderSource, run_task_pipeline_with_hook};
use axon_core::{DeliveryStatus, MergeStatus, sha256_hex};
use axon_store::SqliteStore;
use serde_json::{Value, json};
use tempfile::TempDir;

fn git(repo: &Path, args: &[&str]) -> String {
    git_raw(repo, args).unwrap()
}

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn init_value_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(dir.join("src/value.mjs"), "export const value = 0;\n").unwrap();
    fs::write(
        dir.join("test/value.test.mjs"),
        "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { value } from '../src/value.mjs';\ntest('value is 12', () => { assert.equal(value, 12); });\n",
    )
    .unwrap();
    commit_all(dir, "init value repo").unwrap()
}

fn write_value_task(
    dir: &Path,
    initial_budget: u64,
    reserve: u64,
    max_attempts: u32,
) -> std::path::PathBuf {
    let p = dir.join("task.json");
    fs::write(
        &p,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "taskId": "val-fix",
            "title": "Fix value",
            "prompt": "Set value = 12",
            "testFiles": ["test/value.test.mjs"],
            "allowFiles": ["src/value.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": initial_budget,
            "reservePerAttempt": reserve,
            "maxAttempts": max_attempts,
            "model": "mock"
        }))
        .unwrap(),
    )
    .unwrap();
    p
}

fn read_http_body(stream: &mut TcpStream) -> Option<String> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    let mut header_end = None;
    let mut content_len = 0usize;
    loop {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if header_end.is_none()
            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
        {
            let end = pos + 4;
            header_end = Some(end);
            let headers = String::from_utf8_lossy(&buf[..pos]);
            for line in headers.lines() {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse::<usize>().unwrap_or(0);
                }
            }
        }
        if let Some(end) = header_end
            && buf.len() >= end + content_len
        {
            break;
        }
    }
    let end = header_end?;
    Some(String::from_utf8_lossy(&buf[end..buf.len().min(end + content_len)]).to_string())
}

struct MockHttpServer {
    addr: std::net::SocketAddr,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(usize, &str) -> String + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handler = Arc::new(handler);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Some(body) = read_http_body(&mut stream) else {
                    continue;
                };
                let idx = hits_bg.fetch_add(1, Ordering::AcqRel);
                let reply = handler(idx, &body);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        Self {
            addr,
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::Acquire)
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn reply_json(content: &str, usage: Option<Value>) -> String {
    let mut obj = json!({
        "id": "r3-mock",
        "model": "mock",
        "choices": [{
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }],
    });
    if let Some(u) = usage {
        obj["usage"] = u;
    }
    obj.to_string()
}

fn unit_usage(amount: u64) -> Value {
    json!({
        "prompt_tokens": 5,
        "completion_tokens": 5,
        "total_tokens": 10,
        "cost_unit": "offline_logical_units",
        "cost_amount": amount
    })
}

fn run_json_allow_fail(args: &[&str]) -> (bool, Value) {
    let out = Command::new(axon_bin()).args(args).output().unwrap();
    let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON for args={args:?}: {e}\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    (out.status.success(), v)
}

fn count_worktrees(repo: &Path) -> usize {
    git(repo, &["worktree", "list", "--porcelain"])
        .lines()
        .filter(|l| l.starts_with("worktree "))
        .count()
}

#[cfg(windows)]
fn is_pid_alive(pid: u32) -> bool {
    let Ok(out) = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
    else {
        return false;
    };
    let needle = format!("\"{pid}\"");
    String::from_utf8_lossy(&out.stdout).contains(&needle)
}

#[cfg(unix)]
fn is_pid_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[test]
fn round3_workspace_branch_and_detached_head_guards_and_rollback() {
    let tmp = TempDir::new().unwrap();

    // 1. `run`: switch branch during provider wait -> drifted, neither branch moved.
    let r1 = tmp.path().join("run-branch");
    let base1 = init_value_repo(&r1);
    let task1 = write_value_task(tmp.path(), 60, 30, 1);
    let db1 = tmp.path().join("run-branch.db");
    let r1_bg = r1.clone();
    let srv1 = MockHttpServer::start(move |_, _| {
        git(&r1_bg, &["checkout", "-b", "other"]);
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(8)),
        )
    });
    let (ok1, j1) = run_json_allow_fail(&[
        "run",
        "--task",
        task1.to_str().unwrap(),
        "--repo",
        r1.to_str().unwrap(),
        "--db",
        db1.to_str().unwrap(),
        "--provider-url",
        &srv1.url(),
        "--json",
    ]);
    assert!(!ok1);
    assert_eq!(j1["deliveryStatus"], "blocked");
    assert_eq!(j1["merge"]["status"], "drifted");
    assert_eq!(j1["settlement"]["settled"], 8);
    assert_eq!(j1["replay"]["ok"], true);
    assert_eq!(git(&r1, &["rev-parse", "--abbrev-ref", "HEAD"]), "other");
    assert_eq!(git(&r1, &["rev-parse", "main"]), base1);
    assert_eq!(git(&r1, &["rev-parse", "other"]), base1);
    drop(srv1);

    // 2. `route run`: switch branch during provider wait -> drifted, neither branch moved.
    let r2 = tmp.path().join("route-branch");
    let base2 = init_value_repo(&r2);
    let db2 = tmp.path().join("route-branch.db");
    let r2_bg = r2.clone();
    let srv2 = MockHttpServer::start(move |_, _| {
        git(&r2_bg, &["checkout", "-b", "other"]);
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(8)),
        )
    });
    let (ok2, j2) = run_json_allow_fail(&[
        "route",
        "run",
        "--strategy",
        "single",
        "--task",
        task1.to_str().unwrap(),
        "--repo",
        r2.to_str().unwrap(),
        "--db",
        db2.to_str().unwrap(),
        "--provider-url",
        &srv2.url(),
        "--budget",
        "60",
        "--reserve-per-attempt",
        "30",
        "--json",
    ]);
    assert!(!ok2);
    assert_eq!(j2["deliveryStatus"], "blocked");
    assert_eq!(j2["mergeStatus"], "drifted");
    assert_eq!(j2["settledBudget"], 8);
    assert_eq!(j2["replay"]["ok"], true);
    assert_eq!(git(&r2, &["rev-parse", "--abbrev-ref", "HEAD"]), "other");
    assert_eq!(git(&r2, &["rev-parse", "main"]), base2);
    assert_eq!(git(&r2, &["rev-parse", "other"]), base2);
    drop(srv2);

    // 3. `route run`: external commit drift during provider wait -> drifted.
    let r3 = tmp.path().join("route-drift");
    let base3 = init_value_repo(&r3);
    let db3 = tmp.path().join("route-drift.db");
    let r3_bg = r3.clone();
    let srv3 = MockHttpServer::start(move |_, _| {
        fs::write(r3_bg.join("USER.txt"), "user commit\n").unwrap();
        let _ = commit_all(&r3_bg, "external commit").unwrap();
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(8)),
        )
    });
    let (ok3, j3) = run_json_allow_fail(&[
        "route",
        "run",
        "--strategy",
        "single",
        "--task",
        task1.to_str().unwrap(),
        "--repo",
        r3.to_str().unwrap(),
        "--db",
        db3.to_str().unwrap(),
        "--provider-url",
        &srv3.url(),
        "--budget",
        "60",
        "--reserve-per-attempt",
        "30",
        "--json",
    ]);
    assert!(!ok3);
    assert_eq!(j3["deliveryStatus"], "blocked");
    assert_eq!(j3["mergeStatus"], "drifted");
    assert_eq!(j3["settledBudget"], 8);
    assert_ne!(head_commit(&r3).unwrap(), base3);
    drop(srv3);

    // 4. Detached HEAD switch during pre-merge hook -> refused cleanly.
    let r4 = tmp.path().join("run-detached");
    let base4 = init_value_repo(&r4);
    let script4 = tmp.path().join("script4.json");
    fs::write(
        &script4,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [{
                "edits": { "src/value.mjs": "export const value = 12;\n" },
                "actualCost": 8
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let rep4 = run_task_pipeline_with_hook(
        &PipelineOptions {
            task_path: task1.clone(),
            repo_dir: r4.clone(),
            db_path: tmp.path().join("detached.db"),
            provider: PipelineProviderSource::ScriptPath(script4),
            idempotency_prefix: None,
            timeout_ms: 15_000,
        },
        Some(&|repo| {
            git(repo, &["checkout", "--detach", "HEAD"]);
        }),
    )
    .unwrap();
    assert!(!rep4.ok);
    assert_eq!(rep4.merge.status, MergeStatus::Drifted);
    assert_eq!(rep4.delivery_status, DeliveryStatus::Blocked);
    assert_eq!(git(&r4, &["rev-parse", "main"]), base4);
    assert_eq!(git(&r4, &["rev-parse", "--abbrev-ref", "HEAD"]), "HEAD");

    // 5. `rollback_merge_to_baseline` refuses changed branch, succeeds on original branch.
    let r_rb_fail = tmp.path().join("rb-changed");
    let base_rb = init_value_repo(&r_rb_fail);
    let wt_rb = tmp.path().join("wt-rb");
    create_worktree(&r_rb_fail, &wt_rb, "axon/rb", &base_rb).unwrap();
    fs::write(wt_rb.join("src/value.mjs"), "export const value = 12;\n").unwrap();
    let _ = commit_all(&wt_rb, "fix").unwrap();
    remove_worktree(&r_rb_fail, &wt_rb);
    let merged = match merge_branch_safely(
        &r_rb_fail,
        &base_rb,
        "axon/rb",
        &tmp.path().join("rb.patch"),
        "merge fix",
    )
    .unwrap()
    {
        MergeOutcome::Applied { merged_commit } => merged_commit,
        other => panic!("expected Applied, got {other:?}"),
    };
    git(&r_rb_fail, &["switch", "-c", "mine"]);
    assert!(rollback_merge_to_baseline(&r_rb_fail, &base_rb, &merged).is_err());
    assert_eq!(
        git(&r_rb_fail, &["rev-parse", "--abbrev-ref", "HEAD"]),
        "mine"
    );
    assert_eq!(git(&r_rb_fail, &["rev-parse", "main"]), merged);

    let r_rb_ok = tmp.path().join("rb-control");
    let base_ok = init_value_repo(&r_rb_ok);
    let wt_ok = tmp.path().join("wt-ok");
    create_worktree(&r_rb_ok, &wt_ok, "axon/rb-ok", &base_ok).unwrap();
    fs::write(wt_ok.join("src/value.mjs"), "export const value = 12;\n").unwrap();
    let _ = commit_all(&wt_ok, "fix").unwrap();
    remove_worktree(&r_rb_ok, &wt_ok);
    let merged_ok = match merge_branch_safely(
        &r_rb_ok,
        &base_ok,
        "axon/rb-ok",
        &tmp.path().join("rb-ok.patch"),
        "merge fix",
    )
    .unwrap()
    {
        MergeOutcome::Applied { merged_commit } => merged_commit,
        other => panic!("expected Applied, got {other:?}"),
    };
    assert!(rollback_merge_to_baseline(&r_rb_ok, &base_ok, &merged_ok).is_ok());
    assert_eq!(git(&r_rb_ok, &["rev-parse", "main"]), base_ok);
    assert_eq!(
        fs::read_to_string(r_rb_ok.join("src/value.mjs")).unwrap(),
        "export const value = 0;\n"
    );
}

#[test]
fn round3_route_budget_supplement_and_overrun() {
    let tmp = TempDir::new().unwrap();
    let task = write_value_task(tmp.path(), 60, 30, 1);

    // 1. Supplement allowed when actual (45) <= available + reserved (60).
    let r_sup = tmp.path().join("sup-repo");
    init_value_repo(&r_sup);
    let srv_sup = MockHttpServer::start(|_, _| {
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(45)),
        )
    });
    let (ok_sup, j_sup) = run_json_allow_fail(&[
        "route",
        "run",
        "--strategy",
        "single",
        "--task",
        task.to_str().unwrap(),
        "--repo",
        r_sup.to_str().unwrap(),
        "--db",
        tmp.path().join("sup.db").to_str().unwrap(),
        "--provider-url",
        &srv_sup.url(),
        "--budget",
        "60",
        "--reserve-per-attempt",
        "30",
        "--json",
    ]);
    assert!(ok_sup, "sup={j_sup}");
    assert_eq!(j_sup["deliveryStatus"], "delivered");
    assert_eq!(j_sup["settledBudget"], 45);
    assert_eq!(j_sup["unknownHeld"], 0);
    assert_eq!(j_sup["replay"]["budgets"][0]["available"], 15);
    drop(srv_sup);

    // 2. Overrun refused before merge when actual (73) > available + reserved (60).
    let r_ovr = tmp.path().join("ovr-repo");
    let base_ovr = init_value_repo(&r_ovr);
    let srv_ovr = MockHttpServer::start(|_, _| {
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(73)),
        )
    });
    let (ok_ovr, j_ovr) = run_json_allow_fail(&[
        "route",
        "run",
        "--strategy",
        "single",
        "--task",
        task.to_str().unwrap(),
        "--repo",
        r_ovr.to_str().unwrap(),
        "--db",
        tmp.path().join("ovr.db").to_str().unwrap(),
        "--provider-url",
        &srv_ovr.url(),
        "--budget",
        "60",
        "--reserve-per-attempt",
        "30",
        "--json",
    ]);
    assert!(!ok_ovr);
    assert_eq!(head_commit(&r_ovr).unwrap(), base_ovr);
    assert_eq!(j_ovr["settledBudget"], 0);
    assert_eq!(j_ovr["unknownHeld"], 30);
    assert_eq!(j_ovr["replay"]["ok"], true);
}

#[test]
fn round3_cost_provenance_idempotency_and_noop_edits() {
    let tmp = TempDir::new().unwrap();
    let task = write_value_task(tmp.path(), 60, 30, 1);

    struct CostCase {
        name: &'static str,
        mode: &'static str,
        expect_ok: bool,
        content_val: Value,
        usage: Option<Value>,
        exp_settled: u64,
        exp_held: u64,
        exp_delivery: &'static str,
    }
    let cases = vec![
        CostCase {
            name: "missing_cost",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }),
            usage: None,
            exp_settled: 0,
            exp_held: 30,
            exp_delivery: "pending",
        },
        CostCase {
            name: "bad_missing",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "../escape.mjs": "x" } }),
            usage: None,
            exp_settled: 0,
            exp_held: 30,
            exp_delivery: "failed",
        },
        CostCase {
            name: "bad_json",
            mode: "run",
            expect_ok: false,
            content_val: json!("not-a-json-object"),
            usage: Some(unit_usage(8)),
            exp_settled: 8,
            exp_held: 0,
            exp_delivery: "failed",
        },
        CostCase {
            name: "bad_edit",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "../escape.mjs": "x" } }),
            usage: Some(unit_usage(8)),
            exp_settled: 8,
            exp_held: 0,
            exp_delivery: "failed",
        },
        CostCase {
            name: "route_bad_edit",
            mode: "route",
            expect_ok: false,
            content_val: json!({ "edits": { "../escape.mjs": "x" } }),
            usage: Some(unit_usage(8)),
            exp_settled: 8,
            exp_held: 0,
            exp_delivery: "failed",
        },
        CostCase {
            name: "conflict_cost",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 12;\n" }, "actualCost": 5 }),
            usage: Some(unit_usage(8)),
            exp_settled: 0,
            exp_held: 30,
            exp_delivery: "pending",
        },
        CostCase {
            name: "route_conflict",
            mode: "route",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 12;\n" }, "actualCost": 5 }),
            usage: Some(unit_usage(8)),
            exp_settled: 0,
            exp_held: 30,
            exp_delivery: "pending",
        },
        CostCase {
            name: "other_unit",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }),
            usage: Some(json!({
                "prompt_tokens": 5,
                "completion_tokens": 5,
                "total_tokens": 10,
                "cost_unit": "usd_micros",
                "cost_amount": 8
            })),
            exp_settled: 0,
            exp_held: 30,
            exp_delivery: "pending",
        },
        CostCase {
            name: "noop_run",
            mode: "run",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 0;\n" } }),
            usage: Some(unit_usage(8)),
            exp_settled: 8,
            exp_held: 0,
            exp_delivery: "failed",
        },
        CostCase {
            name: "noop_route",
            mode: "route",
            expect_ok: false,
            content_val: json!({ "edits": { "src/value.mjs": "export const value = 0;\n" } }),
            usage: Some(unit_usage(8)),
            exp_settled: 8,
            exp_held: 0,
            exp_delivery: "failed",
        },
    ];

    for CostCase {
        name,
        mode,
        expect_ok,
        content_val,
        usage,
        exp_settled,
        exp_held,
        exp_delivery,
    } in cases
    {
        let repo = tmp.path().join(format!("repo-{name}"));
        let base = init_value_repo(&repo);
        let db = tmp.path().join(format!("{name}.db"));
        let content_str = match content_val {
            Value::String(s) => s,
            other => other.to_string(),
        };
        let srv = MockHttpServer::start(move |_, _| reply_json(&content_str, usage.clone()));
        let (ok, j) = if mode == "run" {
            run_json_allow_fail(&[
                "run",
                "--task",
                task.to_str().unwrap(),
                "--repo",
                repo.to_str().unwrap(),
                "--db",
                db.to_str().unwrap(),
                "--provider-url",
                &srv.url(),
                "--json",
            ])
        } else {
            run_json_allow_fail(&[
                "route",
                "run",
                "--strategy",
                "single",
                "--task",
                task.to_str().unwrap(),
                "--repo",
                repo.to_str().unwrap(),
                "--db",
                db.to_str().unwrap(),
                "--provider-url",
                &srv.url(),
                "--budget",
                "60",
                "--reserve-per-attempt",
                "30",
                "--json",
            ])
        };
        assert_eq!(ok, expect_ok, "case={name} json={j}");
        assert_eq!(head_commit(&repo).unwrap(), base, "case={name}");
        assert_eq!(count_worktrees(&repo), 1, "case={name} leaked worktree");
        assert_eq!(j["deliveryStatus"], exp_delivery, "case={name} json={j}");
        assert_eq!(j["replay"]["ok"], true, "case={name} json={j}");
        if mode == "run" {
            assert_eq!(j["settlement"]["settled"], exp_settled, "case={name}");
            assert_eq!(j["settlement"]["unknownHeld"], exp_held, "case={name}");
        } else {
            assert_eq!(j["settledBudget"], exp_settled, "case={name}");
            assert_eq!(j["unknownHeld"], exp_held, "case={name}");
        }
    }

    // Repo-bound idempotency: same repo replays (1 hit), other repo rejects (1 hit).
    let repo_a = tmp.path().join("idem-a");
    init_value_repo(&repo_a);
    let repo_b = tmp.path().join("idem-b");
    let base_b = init_value_repo(&repo_b);
    let db_idem = tmp.path().join("idem.db");
    let srv_idem = MockHttpServer::start(|_, _| {
        reply_json(
            &json!({ "edits": { "src/value.mjs": "export const value = 12;\n" } }).to_string(),
            Some(unit_usage(8)),
        )
    });
    let (ok_first, j_first) = run_json_allow_fail(&[
        "run",
        "--task",
        task.to_str().unwrap(),
        "--repo",
        repo_a.to_str().unwrap(),
        "--db",
        db_idem.to_str().unwrap(),
        "--provider-url",
        &srv_idem.url(),
        "--idempotency-prefix",
        "r3-idem",
        "--json",
    ]);
    assert!(ok_first, "{j_first}");
    assert_eq!(srv_idem.hits(), 1);

    let (ok_same, j_same) = run_json_allow_fail(&[
        "run",
        "--task",
        task.to_str().unwrap(),
        "--repo",
        repo_a.to_str().unwrap(),
        "--db",
        db_idem.to_str().unwrap(),
        "--provider-url",
        &srv_idem.url(),
        "--idempotency-prefix",
        "r3-idem",
        "--json",
    ]);
    assert!(ok_same, "{j_same}");
    assert_eq!(j_same["replayedIdempotently"], true);
    assert_eq!(srv_idem.hits(), 1);

    let out_other = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo_b.to_str().unwrap(),
            "--db",
            db_idem.to_str().unwrap(),
            "--provider-url",
            &srv_idem.url(),
            "--idempotency-prefix",
            "r3-idem",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(!out_other.status.success());
    assert_eq!(head_commit(&repo_b).unwrap(), base_b);
    assert_eq!(srv_idem.hits(), 1);
}

#[test]
fn round3_real_kill_double_recover_cleanup_and_reconcile() {
    struct StallServer {
        url: String,
        hits: Arc<AtomicUsize>,
        stop: Arc<AtomicBool>,
        held: Arc<Mutex<Vec<TcpStream>>>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl Drop for StallServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            self.held.lock().unwrap().clear();
            let _ = TcpStream::connect(self.url.trim_start_matches("http://"));
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn spawn_stall_server() -> StallServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let held = Arc::new(Mutex::new(Vec::<TcpStream>::new()));
        let held_bg = Arc::clone(&held);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                if read_http_body(&mut stream).is_some() {
                    hits_bg.fetch_add(1, Ordering::AcqRel);
                    held_bg.lock().unwrap().push(stream);
                }
            }
        });
        StallServer {
            url: format!("http://127.0.0.1:{}", addr.port()),
            hits,
            stop,
            held,
            handle: Some(handle),
        }
    }

    fn wait_for_hit(hits: &AtomicUsize) {
        let start = Instant::now();
        while hits.load(Ordering::Acquire) == 0 {
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "timed out waiting for stalling HTTP hit"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    let tmp = TempDir::new().unwrap();
    let task = write_value_task(tmp.path(), 60, 30, 1);

    // 1. Kill real `axon run` mid-request -> check task_queue, dead PID, double recover, retry, reconcile.
    let repo1 = tmp.path().join("crash-run");
    let base1 = init_value_repo(&repo1);
    let db1 = tmp.path().join("crash-run.db");
    let srv1 = spawn_stall_server();
    let mut child1 = Command::new(axon_bin())
        .args([
            "run",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo1.to_str().unwrap(),
            "--db",
            db1.to_str().unwrap(),
            "--provider-url",
            &srv1.url,
            "--idempotency-prefix",
            "r3-crash-run",
            "--json",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid1 = child1.id();
    wait_for_hit(&srv1.hits);
    let _ = child1.kill();
    let _ = child1.wait();
    assert!(!is_pid_alive(pid1));

    let run_id1 = format!("run_{}", &sha256_hex(b"r3-crash-run")[..24]);
    let payloads1 = SqliteStore::open_read_only(&db1)
        .unwrap()
        .list_queue_payloads(&run_id1)
        .unwrap();
    assert_eq!(payloads1.len(), 1);

    let (ok_r1, j_r1) = run_json_allow_fail(&[
        "recover",
        "--db",
        db1.to_str().unwrap(),
        "--run-id",
        &run_id1,
        "--reclaim-now-ms",
        "9000000000000",
        "--json",
    ]);
    assert!(!ok_r1);
    assert_eq!(j_r1["diagnosis"]["replay"]["ok"], true);
    assert_eq!(j_r1["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 30);
    assert!(
        !j_r1["diagnosis"]["recommendedCommands"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(count_worktrees(&repo1), 1);

    let (ok_r2, j_r2) = run_json_allow_fail(&[
        "recover",
        "--db",
        db1.to_str().unwrap(),
        "--run-id",
        &run_id1,
        "--reclaim-now-ms",
        "9000000000000",
        "--json",
    ]);
    assert!(!ok_r2);
    assert_eq!(
        j_r2["diagnosis"]["replay"]["eventCount"],
        j_r1["diagnosis"]["replay"]["eventCount"]
    );
    assert_eq!(
        j_r2["reclaim"]["reservationsMarkedUnknown"]
            .as_array()
            .unwrap()
            .len(),
        0
    );

    let (ok_retry, j_retry) = run_json_allow_fail(&[
        "run",
        "--task",
        task.to_str().unwrap(),
        "--repo",
        repo1.to_str().unwrap(),
        "--db",
        db1.to_str().unwrap(),
        "--provider-url",
        &srv1.url,
        "--idempotency-prefix",
        "r3-crash-run",
        "--json",
    ]);
    assert!(!ok_retry);
    assert_eq!(j_retry["replayedIdempotently"], true);
    assert_eq!(srv1.hits.load(Ordering::Acquire), 1);
    assert_eq!(head_commit(&repo1).unwrap(), base1);

    let (ok_rec, j_rec) = run_json_allow_fail(&[
        "recover",
        "--db",
        db1.to_str().unwrap(),
        "--run-id",
        &run_id1,
        "--reconcile",
        "res-1",
        "--actual",
        "12",
        "--json",
    ]);
    assert!(ok_rec, "{j_rec}");
    assert_eq!(j_rec["diagnosis"]["replay"]["budgets"][0]["settled"], 12);
    assert_eq!(j_rec["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 0);

    drop(srv1);

    // 2. Kill real `axon route run` mid-request -> recover cleans worktree and holds unknown=30.
    let repo2 = tmp.path().join("crash-route");
    init_value_repo(&repo2);
    let db2 = tmp.path().join("crash-route.db");
    let srv2 = spawn_stall_server();
    let mut child2 = Command::new(axon_bin())
        .args([
            "route",
            "run",
            "--strategy",
            "single",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo2.to_str().unwrap(),
            "--db",
            db2.to_str().unwrap(),
            "--provider-url",
            &srv2.url,
            "--budget",
            "60",
            "--reserve-per-attempt",
            "30",
            "--json",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid2 = child2.id();
    wait_for_hit(&srv2.hits);
    let _ = child2.kill();
    let _ = child2.wait();
    assert!(!is_pid_alive(pid2));

    let run_id2: String = {
        let out = Command::new("python")
            .args([
                "-c",
                "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); r = c.execute('SELECT run_id FROM runs').fetchall(); assert len(r) == 1, r; print(r[0][0])",
                db2.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    let (ok_rr, j_rr) = run_json_allow_fail(&[
        "recover",
        "--db",
        db2.to_str().unwrap(),
        "--run-id",
        &run_id2,
        "--reclaim-now-ms",
        "9000000000000",
        "--json",
    ]);
    assert!(!ok_rr);
    assert_eq!(j_rr["diagnosis"]["replay"]["ok"], true);
    assert_eq!(j_rr["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 30);
    assert_eq!(count_worktrees(&repo2), 1);

    drop(srv2);
}

#[test]
fn round3_unified_compare_end_to_end_batch() {
    let (ok, j) = run_json_allow_fail(&[
        "compare",
        "--seed",
        "42",
        "--budget",
        "100",
        "--concurrency",
        "2",
        "--json",
    ]);
    assert!(ok, "{j}");
    let batch = &j["endToEndBatch"];
    assert_eq!(batch["ok"], true);
    assert_eq!(batch["replayAllByteIdentical"], true);
    assert_eq!(batch["replayDbsVerified"], 3);
    assert_eq!(batch["swarmDeliveredWorkers"], 2);
    assert_eq!(batch["scopeDisclosure"]["leanMachineChecked"], false);
    assert_eq!(batch["scopeDisclosure"]["realBillingCostKnown"], false);
    let stages = batch["stages"].as_array().unwrap();
    let names: Vec<&str> = stages
        .iter()
        .map(|s| s["stage"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["bench", "context", "route", "swarm", "replay"]);
    assert!(stages.iter().all(|s| s["ok"] == true));
}
