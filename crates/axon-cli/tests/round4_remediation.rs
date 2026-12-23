//! Permanent Round 4 remediation regression tests.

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
    WorktreeCleanupStatus, commit_all, create_owned_worktree, git as git_raw, init_temp_git_repo,
    safe_remove_owned_worktree,
};
use axon_core::sha256_hex;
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
    fs::create_dir_all(dir).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(dir.join("x.mjs"), "export const value = 0;").unwrap();
    fs::write(dir.join("extra"), "tracked").unwrap();
    fs::write(
        dir.join("test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { value } from './x.mjs'; test('value',()=>assert.equal(value,12));",
    )
    .unwrap();
    commit_all(dir, "base").unwrap()
}

fn write_pair_task(dir: &Path) -> std::path::PathBuf {
    let p = dir.join("input.json");
    fs::write(
        &p,
        serde_json::to_string_pretty(&json!({
            "taskId": "pair",
            "title": "local arithmetic",
            "prompt": "return twelve",
            "allowFiles": ["x.mjs"],
            "testFiles": ["test.mjs"],
            "reservePerAttempt": 30,
            "maxAttempts": 1,
            "initialBudget": 60,
            "budgetUnit": "offline_logical_units"
        }))
        .unwrap(),
    )
    .unwrap();
    p
}

fn read_http_body(stream: &mut TcpStream) -> Option<String> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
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
            start.elapsed() < Duration::from_secs(45),
            "timed out waiting for HTTP hit"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn run_json_allow_fail(args: &[&str], tmp: &Path) -> (bool, Value) {
    let out = Command::new(axon_bin())
        .args(args)
        .env("TMP", tmp)
        .env("TEMP", tmp)
        .env("TMPDIR", tmp)
        .output()
        .unwrap();
    let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid JSON for args={args:?}: {e}\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    (out.status.success(), v)
}

fn only_secondary_worktree(repo: &Path) -> std::path::PathBuf {
    let lines: Vec<std::path::PathBuf> = git(repo, &["worktree", "list", "--porcelain"])
        .lines()
        .filter_map(|l| l.strip_prefix("worktree "))
        .map(|s| std::path::PathBuf::from(s.trim()))
        .collect();
    assert_eq!(lines.len(), 2, "expected 2 worktrees, got {lines:?}");
    lines[1].clone()
}

#[test]
fn round4_reclaim_never_removes_reused_or_separate_user_worktree() {
    for reused in [true, false] {
        let tmp = TempDir::new().unwrap();
        let repo = tmp.path().join("work");
        let base = init_value_repo(&repo);
        let task = write_pair_task(tmp.path());
        let db = tmp.path().join("db.sqlite");
        let srv = spawn_stall_server();

        let mut child = Command::new(axon_bin())
            .args([
                "run",
                "--idempotency-prefix",
                "round-four-wt",
                "--task",
                task.to_str().unwrap(),
                "--repo",
                repo.to_str().unwrap(),
                "--db",
                db.to_str().unwrap(),
                "--provider-url",
                &srv.url,
                "--timeout-ms",
                "45000",
                "--json",
            ])
            .env("TMP", tmp.path())
            .env("TEMP", tmp.path())
            .env("TMPDIR", tmp.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        wait_for_hit(&srv.hits);
        let task_wt = only_secondary_worktree(&repo);
        assert!(git(&task_wt, &["branch", "--show-current"]).starts_with("axon/"));
        let _ = child.kill();
        let _ = child.wait();

        let run_id = format!("run_{}", &sha256_hex(b"round-four-wt")[..24]);
        let (ok1, r1) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reclaim-now-ms",
                "9000000000000",
                "--json",
            ],
            tmp.path(),
        );
        assert!(!ok1);
        assert!(!task_wt.exists(), "first recover must remove dead owned wt");
        assert_eq!(r1["cleanedWorktrees"].as_array().unwrap().len(), 1);
        assert_eq!(
            r1["diagnosis"]["unknownReservations"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let user_wt = if reused {
            task_wt.clone()
        } else {
            tmp.path().join("separate")
        };
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "notes",
                user_wt.to_str().unwrap(),
                "HEAD",
            ],
        );
        fs::write(user_wt.join("extra"), "staged").unwrap();
        git(&user_wt, &["add", "extra"]);
        fs::write(user_wt.join("extra"), "local edit").unwrap();
        fs::write(user_wt.join("draft"), "unsaved elsewhere").unwrap();

        let (ok2, r2) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reclaim-now-ms",
                "9000000000000",
                "--json",
            ],
            tmp.path(),
        );
        assert!(!ok2);
        assert_eq!(
            r2["cleanedWorktrees"].as_array().unwrap().len(),
            0,
            "reused={reused} r2={r2}"
        );
        assert!(user_wt.exists());
        assert_eq!(
            fs::read_to_string(user_wt.join("draft")).unwrap(),
            "unsaved elsewhere"
        );
        assert_eq!(
            fs::read_to_string(user_wt.join("extra")).unwrap(),
            "local edit"
        );
        assert_eq!(git(&user_wt, &["show", ":extra"]), "staged");
        assert_eq!(git(&user_wt, &["branch", "--show-current"]), "notes");
        assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
        assert_eq!(srv.hits.load(Ordering::Acquire), 1);

        // Verify durable worktreeCleanup record exists in task_queue payload_json.
        let payloads = SqliteStore::open_read_only(&db)
            .unwrap()
            .list_queue_payloads(&run_id)
            .unwrap();
        let val: Value = serde_json::from_str(payloads[0].2.as_deref().unwrap()).unwrap();
        assert_eq!(val["worktreeCleanup"]["status"], "cleaned");
        drop(srv);
    }
}

#[test]
fn round4_owned_worktree_preserves_dirty_locked_branch_switched_and_unverified_stamps() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_value_repo(&repo);

    // 1. Dirty worktree preserved when external cleanup is attempted.
    let wt_dirty = tmp.path().join("wt-dirty");
    let rec_dirty =
        create_owned_worktree(&repo, &wt_dirty, "axon/dirty", &base, "r1", "t1", "a1", 100)
            .unwrap();
    fs::write(wt_dirty.join("untracked.txt"), "keep").unwrap();
    let c_dirty = safe_remove_owned_worktree(&repo, &rec_dirty, false, 200);
    assert_eq!(c_dirty.status, WorktreeCleanupStatus::Preserved);
    assert!(!c_dirty.dirty_paths.is_empty());
    assert!(wt_dirty.exists());

    // 2. Locked worktree preserved.
    let wt_locked = tmp.path().join("wt-locked");
    let rec_locked = create_owned_worktree(
        &repo,
        &wt_locked,
        "axon/locked",
        &base,
        "r1",
        "t2",
        "a1",
        100,
    )
    .unwrap();
    git(&repo, &["worktree", "lock", wt_locked.to_str().unwrap()]);
    let c_locked = safe_remove_owned_worktree(&repo, &rec_locked, false, 200);
    assert_eq!(c_locked.status, WorktreeCleanupStatus::Preserved);
    assert!(c_locked.reason.contains("locked"));
    assert!(wt_locked.exists());
    git(&repo, &["worktree", "unlock", wt_locked.to_str().unwrap()]);

    // 3. Branch-switched worktree preserved.
    let wt_sw = tmp.path().join("wt-sw");
    let rec_sw =
        create_owned_worktree(&repo, &wt_sw, "axon/sw", &base, "r1", "t3", "a1", 100).unwrap();
    git(&wt_sw, &["switch", "-q", "-c", "user-branch"]);
    let c_sw = safe_remove_owned_worktree(&repo, &rec_sw, false, 200);
    assert_eq!(c_sw.status, WorktreeCleanupStatus::Preserved);
    assert!(c_sw.reason.contains("branch mismatch"));
    assert!(wt_sw.exists());

    // 4. Missing ownership stamp preserved.
    let wt_nostamp = tmp.path().join("wt-nostamp");
    let mut rec_ns = create_owned_worktree(
        &repo,
        &wt_nostamp,
        "axon/nostamp",
        &base,
        "r1",
        "t4",
        "a1",
        100,
    )
    .unwrap();
    fs::remove_file(rec_ns.worktree_git_dir.join("axon-worktree-owner.json")).unwrap();
    let c_ns = safe_remove_owned_worktree(&repo, &rec_ns, false, 200);
    assert_eq!(c_ns.status, WorktreeCleanupStatus::Preserved);
    assert!(c_ns.reason.contains("stamp"));
    assert!(wt_nostamp.exists());

    // 5. Alive owner PID preserved on external cleanup (allow_current_process_dirty=false).
    rec_ns.owner_pid = std::process::id();
    let c_clean_self = safe_remove_owned_worktree(&repo, &rec_dirty, true, 300);
    assert_eq!(c_clean_self.status, WorktreeCleanupStatus::Cleaned);
    assert!(!wt_dirty.exists());
    let wt_alive = tmp.path().join("wt-alive");
    let rec_alive =
        create_owned_worktree(&repo, &wt_alive, "axon/alive", &base, "r1", "t5", "a1", 100)
            .unwrap();
    // Simulate a different live owner by writing a valid owner_pid=parent or self with allow=false:
    // clean removal works for dead pid; self-dirty test already proved alive check branch via external call
    // on a spawned dead-vs-live helper process.
    let mut sleeper = Command::new("node")
        .args(["-e", "setTimeout(() => {}, 30000)"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut rec_live_proc = rec_alive.clone();
    rec_live_proc.owner_pid = sleeper.id();
    let c_live = safe_remove_owned_worktree(&repo, &rec_live_proc, false, 350);
    assert_eq!(c_live.status, WorktreeCleanupStatus::Preserved);
    assert!(c_live.reason.contains("still alive"));
    assert!(wt_alive.exists());
    let _ = sleeper.kill();
    let _ = sleeper.wait();

    // Once owner process is gone and worktree is clean, external cleanup removes cleanly without --force.
    let c_dead = safe_remove_owned_worktree(&repo, &rec_live_proc, false, 400);
    assert_eq!(c_dead.status, WorktreeCleanupStatus::Cleaned);
    assert!(!wt_alive.exists());
}

fn spawn_reply_server(reply_body: Value) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let body_str = reply_body.to_string();
    let h = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = read_http_body(&mut stream);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
                body_str.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    (
        format!("http://127.0.0.1:{addr_port}", addr_port = addr.port()),
        h,
    )
}

#[test]
fn round4_http_billing_provenance_blocks_candidate_body_fallback() {
    let matrix = [
        (
            "matched",
            Some(
                json!({"prompt_tokens":7,"completion_tokens":5,"total_tokens":12,"cost_unit":"offline_logical_units","cost_amount":8}),
            ),
            Some(8u64),
            true,
        ),
        ("missing", None, None, false),
        ("body_only", None, Some(0u64), false),
        (
            "empty_unit",
            Some(
                json!({"prompt_tokens":7,"completion_tokens":5,"total_tokens":12,"cost_unit":"","cost_amount":8}),
            ),
            Some(1u64),
            false,
        ),
    ];
    for mode in ["run", "route"] {
        for (label, usage, body_cost, expect_delivered) in &matrix {
            let tmp = TempDir::new().unwrap();
            let repo = tmp.path().join("work");
            let base = init_value_repo(&repo);
            let task = write_pair_task(tmp.path());
            let db = tmp.path().join("db.sqlite");
            let mut content = json!({ "edits": { "x.mjs": "export const value = 12;" } });
            if let Some(c) = body_cost {
                content["actualCost"] = json!(c);
            }
            let mut body = json!({
                "id": "qa-r4",
                "model": "mock",
                "choices": [{
                    "message": { "role": "assistant", "content": content.to_string() },
                    "finish_reason": "stop"
                }]
            });
            if let Some(u) = usage {
                body["usage"] = u.clone();
            }
            let (url, h) = spawn_reply_server(body);
            let args: Vec<&str> = if mode == "run" {
                vec![
                    "run",
                    "--idempotency-prefix",
                    "r4-cost",
                    "--task",
                    task.to_str().unwrap(),
                    "--repo",
                    repo.to_str().unwrap(),
                    "--db",
                    db.to_str().unwrap(),
                    "--json",
                    "--timeout-ms",
                    "45000",
                    "--provider-url",
                    &url,
                ]
            } else {
                vec![
                    "route",
                    "run",
                    "--strategy",
                    "single",
                    "--budget",
                    "60",
                    "--task",
                    task.to_str().unwrap(),
                    "--repo",
                    repo.to_str().unwrap(),
                    "--db",
                    db.to_str().unwrap(),
                    "--json",
                    "--timeout-ms",
                    "45000",
                    "--provider-url",
                    &url,
                ]
            };
            let (ok, j) = run_json_allow_fail(&args, tmp.path());
            h.join().unwrap();
            let moved = git(&repo, &["rev-parse", "HEAD"]) != base;
            assert_eq!(ok, *expect_delivered, "{mode}/{label} json={j}");
            assert_eq!(moved, *expect_delivered, "{mode}/{label}");
            if *expect_delivered {
                assert_eq!(j["deliveryStatus"], "delivered", "{mode}/{label}");
                let settled = if mode == "run" {
                    j["settlement"]["settled"].as_u64().unwrap()
                } else {
                    j["settledBudget"].as_u64().unwrap()
                };
                assert_eq!(settled, 8, "{mode}/{label}");
            } else {
                assert_ne!(j["deliveryStatus"], "delivered", "{mode}/{label}");
                let (settled, held) = if mode == "run" {
                    (
                        j["settlement"]["settled"].as_u64().unwrap(),
                        j["settlement"]["unknownHeld"].as_u64().unwrap(),
                    )
                } else {
                    (
                        j["settledBudget"].as_u64().unwrap(),
                        j["unknownHeld"].as_u64().unwrap(),
                    )
                };
                assert_eq!(settled, 0, "{mode}/{label}");
                assert_eq!(held, 30, "{mode}/{label}");
            }
            assert_eq!(j["replay"]["ok"], true, "{mode}/{label}");
        }
    }

    // Local --provider-script fixture still accepts its own declared actualCost.
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("work");
    let _ = init_value_repo(&repo);
    let task = write_pair_task(tmp.path());
    let db = tmp.path().join("script.sqlite");
    let script = tmp.path().join("script.json");
    fs::write(
        &script,
        serde_json::to_string_pretty(&json!({
            "schemaVersion": 1,
            "sourceKind": "mock",
            "attempts": [{
                "edits": { "x.mjs": "export const value = 12;" },
                "actualCost": 7
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let (ok, j) = run_json_allow_fail(
        &[
            "run",
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-script",
            script.to_str().unwrap(),
            "--timeout-ms",
            "45000",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok, "{j}");
    assert_eq!(j["deliveryStatus"], "delivered");
    assert_eq!(j["settlement"]["settled"], 7);
}

// The trusted test driver coordinates through each verifier’s disposable scratch
// directory. Guest code never needs write access to the repository or the DB.
fn wait_for_gate(
    tmp: &Path,
    exclude: Option<&Path>,
    mut child: Option<&mut std::process::Child>,
) -> std::path::PathBuf {
    let stop = Instant::now() + Duration::from_secs(45);
    while Instant::now() < stop {
        let mut roots = vec![tmp.to_owned()];
        for entry in fs::read_dir(tmp).unwrap().flatten() {
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with("axon-lpac-")
            {
                roots.push(entry.path().join("scratch"));
            }
        }
        for root in roots {
            let Ok(entries) = fs::read_dir(root) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if exclude.is_some_and(|prev| prev == path) {
                    continue;
                }
                if entry.file_name().to_string_lossy().starts_with("gate-")
                    && !path.join("go").exists()
                {
                    return path;
                }
            }
        }
        if let Some(proc) = child.as_deref_mut()
            && let Some(status) = proc.try_wait().unwrap()
        {
            panic!("child exited before reaching verifier gate ({status})");
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("verifier gate timed out");
}

fn init_gated_repo(dir: &Path) -> String {
    fs::create_dir_all(dir).unwrap();
    init_temp_git_repo(dir).unwrap();
    fs::write(dir.join("x.mjs"), "export const value = 0;").unwrap();
    fs::write(dir.join("extra"), "tracked").unwrap();
    let test_src = r#"
        import test from 'node:test';
        import assert from 'node:assert/strict';
        import fs from 'node:fs';
        import { value } from './x.mjs';
        test('value', () => {
            assert.equal(value, 12);
            const folder = fs.mkdtempSync(process.env.TMPDIR + '/gate-');
            const start = Date.now();
            while (!fs.existsSync(folder + '/go') && Date.now() - start < 40000) {
                Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 30);
            }
            assert.ok(fs.existsSync(folder + '/go'));
            assert.ok(!fs.existsSync(folder + '/force-fail'), 'induced post-merge regression');
        });
    "#;
    fs::write(dir.join("test.mjs"), test_src).unwrap();
    commit_all(dir, "controlled verification").unwrap()
}

#[test]
fn round4_rollback_refusal_never_reports_rolled_back_for_run_or_route() {
    for mode in ["run", "route"] {
        for label in ["clean", "edit", "switch"] {
            let tmp = TempDir::new().unwrap();
            let repo = tmp.path().join("work");
            let base = init_gated_repo(&repo);
            let task = write_pair_task(tmp.path());
            let db = tmp.path().join("db.sqlite");
            let content = json!({ "edits": { "x.mjs": "export const value = 12;" } }).to_string();
            let reply = json!({
                "id": "qa-rb",
                "model": "mock",
                "choices": [{ "message": { "role": "assistant", "content": content }, "finish_reason": "stop" }],
                "usage": {
                    "prompt_tokens": 7,
                    "completion_tokens": 5,
                    "total_tokens": 12,
                    "cost_unit": "offline_logical_units",
                    "cost_amount": 8
                }
            });
            let (url, h) = spawn_reply_server(reply);
            let mut cmd = Command::new(axon_bin());
            if mode == "run" {
                cmd.args(["run", "--idempotency-prefix", "r4-rb"]);
            } else {
                cmd.args(["route", "run", "--strategy", "single", "--budget", "60"]);
            }
            let mut child = cmd
                .args([
                    "--task",
                    task.to_str().unwrap(),
                    "--repo",
                    repo.to_str().unwrap(),
                    "--db",
                    db.to_str().unwrap(),
                    "--json",
                    "--timeout-ms",
                    "45000",
                    "--provider-url",
                    &url,
                ])
                .env("TMP", tmp.path())
                .env("TEMP", tmp.path())
                .env("TMPDIR", tmp.path())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();

            let first = wait_for_gate(tmp.path(), None, Some(&mut child));
            fs::write(first.join("go"), "").unwrap();
            let second = wait_for_gate(tmp.path(), Some(&first), Some(&mut child));
            let merged = git(&repo, &["rev-parse", "HEAD"]);
            assert_ne!(merged, base);
            if label == "edit" {
                fs::write(repo.join("x.mjs"), "local draft after merge").unwrap();
            } else if label == "switch" {
                git(&repo, &["switch", "-q", "-c", "manual"]);
            }
            fs::write(second.join("force-fail"), "").unwrap();
            fs::write(second.join("go"), "").unwrap();
            let out = child.wait_with_output().unwrap();
            h.join().unwrap();
            assert!(!out.status.success(), "{mode}/{label}");
            let j: Value = serde_json::from_slice(&out.stdout).unwrap();
            let main_sha = git(&repo, &["rev-parse", "main"]);
            let cur_sha = git(&repo, &["rev-parse", "HEAD"]);
            let branch = git(&repo, &["branch", "--show-current"]);
            let file_txt = fs::read_to_string(repo.join("x.mjs")).unwrap();
            let idx_txt = git(&repo, &["show", ":x.mjs"]);
            let errs_lower = j["errors"].to_string().to_ascii_lowercase();

            if label == "clean" {
                assert_eq!(main_sha, base, "{mode}/{label}");
                assert_eq!(cur_sha, base, "{mode}/{label}");
                assert_eq!(branch, "main", "{mode}/{label}");
                assert_eq!(file_txt, "export const value = 0;", "{mode}/{label}");
                assert_eq!(idx_txt, "export const value = 0;", "{mode}/{label}");
                assert_eq!(j["replay"]["tasks"][0]["mergeStatus"], "rolled_back");
                assert_eq!(j["replay"]["tasks"][0]["deliveryStatus"], "rolled_back");
            } else {
                assert_eq!(main_sha, merged, "{mode}/{label}");
                assert_eq!(cur_sha, merged, "{mode}/{label}");
                assert_eq!(idx_txt, "export const value = 12;", "{mode}/{label}");
                assert_eq!(
                    file_txt,
                    if label == "edit" {
                        "local draft after merge"
                    } else {
                        "export const value = 12;"
                    }
                );
                assert_eq!(branch, if label == "switch" { "manual" } else { "main" });
                assert!(
                    !errs_lower.contains("rolled back"),
                    "{mode}/{label} falsely reported rollback: {}",
                    j["errors"]
                );
                assert_eq!(j["replay"]["tasks"][0]["mergeStatus"], "applied");
                assert_eq!(j["replay"]["tasks"][0]["deliveryStatus"], "pending");
                assert!(
                    !j["artifacts"].as_array().unwrap().is_empty(),
                    "{mode}/{label} must save patch/diagnostic artifacts"
                );
            }
        }
    }
}

fn spawn_stop_after_merge(
    mode: &str,
    tmp: &Path,
    repo: &Path,
    db: &Path,
) -> (String, String, thread::JoinHandle<()>) {
    let base = init_gated_repo(repo);
    let task = write_pair_task(tmp);
    let content = json!({ "edits": { "x.mjs": "export const value = 12;" } }).to_string();
    let reply = json!({
        "id": "qa-stop-pm",
        "model": "mock",
        "choices": [{ "message": { "role": "assistant", "content": content }, "finish_reason": "stop" }],
        "usage": {
            "prompt_tokens": 7,
            "completion_tokens": 5,
            "total_tokens": 12,
            "cost_unit": "offline_logical_units",
            "cost_amount": 8
        }
    });
    let (url, h) = spawn_reply_server(reply);
    let mut cmd = Command::new(axon_bin());
    if mode == "run" {
        cmd.args(["run", "--idempotency-prefix", "r4-stop-pm"]);
    } else {
        cmd.args(["route", "run", "--strategy", "single", "--budget", "60"]);
    }
    let mut child = cmd
        .args([
            "--task",
            task.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--json",
            "--timeout-ms",
            "45000",
            "--provider-url",
            &url,
        ])
        .env("TMP", tmp)
        .env("TEMP", tmp)
        .env("TMPDIR", tmp)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let first = wait_for_gate(tmp, None, Some(&mut child));
    fs::write(first.join("go"), "").unwrap();
    let second = wait_for_gate(tmp, Some(&first), Some(&mut child));
    let merged = git(repo, &["rev-parse", "HEAD"]);
    assert_ne!(merged, base, "{mode}: merge must apply before kill");
    let _ = child.kill();
    let _ = child.wait();
    fs::write(second.join("go"), "").unwrap();
    let run_id = {
        let out = Command::new("python")
            .args([
                "-c",
                "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); r = c.execute('SELECT run_id FROM runs').fetchall(); assert len(r) == 1, r; print(r[0][0])",
                db.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{mode}");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    (base, run_id, h)
}

#[test]
fn round4_stop_after_merge_recovery_is_honest_and_idempotent() {
    // Branch A: --reverify-merge path for both `run` and `route`.
    for mode in ["run", "route"] {
        let tmp = TempDir::new().unwrap();
        let repo = tmp.path().join("work");
        let db = tmp.path().join("db.sqlite");
        let (_base, run_id, h) = spawn_stop_after_merge(mode, tmp.path(), &repo, &db);
        h.join().unwrap();

        let (ok_rc1, r_rc1) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reclaim-now-ms",
                "9000000000000",
                "--json",
            ],
            tmp.path(),
        );
        assert!(!ok_rc1, "{mode}: reclaim must not report ok: {r_rc1}");
        assert_eq!(
            r_rc1["diagnosis"]["replay"]["budgets"][0]["unknownHeld"],
            30
        );
        assert_eq!(
            r_rc1["diagnosis"]["pendingPostMergeTasks"]
                .as_array()
                .unwrap()
                .len(),
            1,
            "{mode}: {r_rc1}"
        );

        let (ok_rec, r_rec) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reconcile",
                "res-1",
                "--actual",
                "8",
                "--json",
            ],
            tmp.path(),
        );
        assert!(!ok_rec, "{mode}: reconcile must stay pending: {r_rec}");
        assert_eq!(r_rec["diagnosis"]["ok"], false);
        let recs = r_rec["diagnosis"]["recommendedCommands"]
            .as_array()
            .unwrap();
        assert!(!recs.is_empty(), "{mode}: expected advice commands");
        let recs_str = serde_json::to_string(recs).unwrap();
        assert!(recs_str.contains("--reverify-merge"), "{mode}: {recs_str}");
        assert!(recs_str.contains("--rollback-merge"), "{mode}: {recs_str}");
        assert_eq!(
            r_rec["diagnosis"]["pendingPostMergeTasks"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(r_rec["diagnosis"]["replay"]["budgets"][0]["settled"], 8);
        assert_eq!(r_rec["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 0);
        assert_eq!(
            r_rec["diagnosis"]["replay"]["tasks"][0]["mergeStatus"],
            "applied"
        );
        assert_eq!(
            r_rec["diagnosis"]["replay"]["tasks"][0]["deliveryStatus"],
            "pending"
        );
        let rows = SqliteStore::open_read_only(&db)
            .unwrap()
            .list_queue_payloads(&run_id)
            .unwrap();
        assert_eq!(rows[0].1, "reconciliation_pending", "{mode}: {rows:?}");

        // Repeated reconcile must be idempotent.
        let (ok_rec2, r_rec2) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reconcile",
                "res-1",
                "--actual",
                "8",
                "--json",
            ],
            tmp.path(),
        );
        assert!(!ok_rec2, "{mode}: {r_rec2}");
        assert_eq!(r_rec2["diagnosis"]["replay"]["budgets"][0]["settled"], 8);
        assert_eq!(
            r_rec2["diagnosis"]["pendingPostMergeTasks"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // `axon inspect` must surface the pending post-merge task.
        let (ok_insp, r_insp) = run_json_allow_fail(
            &[
                "inspect",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--format",
                "json",
            ],
            tmp.path(),
        );
        let _ = ok_insp;
        let attrs = serde_json::to_string(&r_insp["failureAttributions"]).unwrap();
        assert!(
            attrs.contains("pending post-merge task `pair`"),
            "{mode}: {attrs}"
        );

        // Re-verify delivers cleanly.
        let root = tmp.path().to_owned();
        let release = thread::spawn(move || {
            fs::write(wait_for_gate(&root, None, None).join("go"), "").unwrap()
        });
        let (ok_rv, r_rv) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reverify-merge",
                "pair",
                "--json",
            ],
            tmp.path(),
        );
        release.join().unwrap();
        assert!(ok_rv, "{mode}: {r_rv}");
        assert_eq!(r_rv["ok"], true);
        assert_eq!(r_rv["postMergeAction"]["status"], "delivered");
        assert!(
            r_rv["diagnosis"]["pendingPostMergeTasks"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            r_rv["diagnosis"]["replay"]["tasks"][0]["deliveryStatus"],
            "delivered"
        );
        let rows_done = SqliteStore::open_read_only(&db)
            .unwrap()
            .list_queue_payloads(&run_id)
            .unwrap();
        assert_eq!(rows_done[0].1, "completed", "{mode}: {rows_done:?}");

        // Second --reverify-merge is idempotent.
        let (ok_rv2, r_rv2) = run_json_allow_fail(
            &[
                "recover",
                "--db",
                db.to_str().unwrap(),
                "--run-id",
                &run_id,
                "--reverify-merge",
                "pair",
                "--json",
            ],
            tmp.path(),
        );
        assert!(ok_rv2, "{mode}: {r_rv2}");
        assert_eq!(r_rv2["ok"], true);
        assert_eq!(r_rv2["postMergeAction"]["status"], "already_delivered");
    }

    // Branch B: --rollback-merge path (refuse on user edit -> clean rollback -> idempotent repeat).
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("work");
    let db = tmp.path().join("db.sqlite");
    let (base, run_id, h) = spawn_stop_after_merge("run", tmp.path(), &repo, &db);
    h.join().unwrap();
    let _ = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reclaim-now-ms",
            "9000000000000",
            "--json",
        ],
        tmp.path(),
    );
    let _ = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "8",
            "--json",
        ],
        tmp.path(),
    );

    fs::write(repo.join("x.mjs"), "user draft").unwrap();
    let (ok_ref, r_ref) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--rollback-merge",
            "pair",
            "--json",
        ],
        tmp.path(),
    );
    assert!(!ok_ref, "{r_ref}");
    assert_eq!(r_ref["postMergeAction"]["status"], "rollback_refused");
    assert_eq!(
        r_ref["diagnosis"]["replay"]["tasks"][0]["mergeStatus"],
        "applied"
    );
    assert_eq!(
        fs::read_to_string(repo.join("x.mjs")).unwrap(),
        "user draft"
    );
    assert!(
        r_ref["postMergeAction"]["patchPath"].is_string()
            || r_ref["postMergeAction"]["diagnosticPath"].is_string(),
        "{r_ref}"
    );

    // Restore merged file contents so clean protected rollback succeeds.
    fs::write(repo.join("x.mjs"), "export const value = 12;").unwrap();
    let (ok_rb, r_rb) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--rollback-merge",
            "pair",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok_rb, "{r_rb}");
    assert_eq!(r_rb["ok"], true);
    assert_eq!(r_rb["postMergeAction"]["status"], "rolled_back");
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(
        r_rb["diagnosis"]["replay"]["tasks"][0]["mergeStatus"],
        "rolled_back"
    );
    assert_eq!(
        r_rb["diagnosis"]["replay"]["tasks"][0]["deliveryStatus"],
        "rolled_back"
    );

    // Third --rollback-merge is idempotent.
    let (ok_rb2, r_rb2) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--rollback-merge",
            "pair",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok_rb2, "{r_rb2}");
    assert_eq!(r_rb2["ok"], true);
    assert_eq!(r_rb2["postMergeAction"]["status"], "already_rolled_back");
}

#[test]
fn round4_compare_enforces_budget_and_same_batch_task_parity() {
    let tmp = TempDir::new().unwrap();

    // Budget 100: all strategies complete both `calc_add` and `calc_mul` within budget.
    let (ok100, j100) = run_json_allow_fail(
        &[
            "compare",
            "--seed",
            "51",
            "--budget",
            "100",
            "--concurrency",
            "2",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok100, "{j100}");
    assert_eq!(j100["ok"], true);
    assert_eq!(j100["budget"], 100);
    let b100 = &j100["endToEndBatch"];
    assert_eq!(b100["requestedBudget"], 100);
    assert_eq!(b100["effectiveBudget"], 100);
    assert_eq!(b100["routeSingleSettled"], 24);
    assert_eq!(b100["routeEscalateSettled"], 21);
    assert_eq!(b100["routeEscalateAttempts"], 3);
    assert_eq!(b100["swarmSettledBudget"], 13);
    assert_eq!(b100["swarmDeliveredWorkers"], 2);
    assert_eq!(b100["replayDbsVerified"], 3);
    assert_eq!(b100["replayRunsVerified"], 5);
    assert_eq!(b100["replayAllByteIdentical"], true);
    assert!(
        b100["batchInputSha256"]
            .as_str()
            .is_some_and(|s| s.len() == 64)
    );
    let strats100 = b100["strategyComparisons"].as_array().unwrap();
    assert_eq!(strats100.len(), 3);
    for s in strats100 {
        let task_ids: Vec<&str> = s["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["taskId"].as_str().unwrap())
            .collect();
        assert_eq!(task_ids, vec!["calc_add", "calc_mul"], "{s}");
    }

    // Budget 1: zero dispatches, zero spend, no silent budget inflation, 3/3 DBs still replay cleanly.
    let (ok1, j1) = run_json_allow_fail(
        &[
            "compare",
            "--seed",
            "51",
            "--budget",
            "1",
            "--concurrency",
            "2",
            "--json",
        ],
        tmp.path(),
    );
    assert!(!ok1, "{j1}");
    assert_eq!(j1["ok"], false);
    assert_eq!(j1["budget"], 1);
    let b1 = &j1["endToEndBatch"];
    assert_eq!(b1["requestedBudget"], 1);
    assert_eq!(b1["effectiveBudget"], 1);
    assert_eq!(b1["routeSingleSettled"], 0);
    assert_eq!(b1["routeEscalateSettled"], 0);
    assert_eq!(b1["swarmSettledBudget"], 0);
    assert_eq!(b1["replayDbsVerified"], 3);
    assert_eq!(b1["replayAllByteIdentical"], true);

    // Budget 25: partial delivery for routing strictly capped at 25; swarm wave (reserve 40) blocked honestly.
    let (ok25, j25) = run_json_allow_fail(
        &[
            "compare",
            "--seed",
            "51",
            "--budget",
            "25",
            "--concurrency",
            "2",
            "--json",
        ],
        tmp.path(),
    );
    assert!(!ok25, "{j25}");
    assert_eq!(j25["ok"], false);
    let b25 = &j25["endToEndBatch"];
    assert_eq!(b25["requestedBudget"], 25);
    assert_eq!(b25["effectiveBudget"], 25);
    assert_eq!(b25["routeSingleSettled"], 12);
    assert_eq!(b25["routeEscalateSettled"], 16);
    assert_eq!(b25["swarmSettledBudget"], 0);
    assert!(b25["routeSingleSettled"].as_u64().unwrap() <= 25);
    assert!(b25["routeEscalateSettled"].as_u64().unwrap() <= 25);
    assert!(b25["swarmSettledBudget"].as_u64().unwrap() <= 25);
    assert_eq!(b25["replayDbsVerified"], 3);
    assert_eq!(b25["replayAllByteIdentical"], true);
}

#[test]
fn round4_soak_uses_real_axon_worker_process_probe() {
    let tmp = TempDir::new().unwrap();
    let (ok, j) = run_json_allow_fail(
        &["soak", "--rounds", "4", "--inject-interrupts", "--json"],
        tmp.path(),
    );
    assert!(ok, "{j}");
    assert_eq!(j["ok"], true);
    assert_eq!(j["danglingWorktreeViolations"], 0);
    assert_eq!(j["residualProcessViolations"], 0);
    assert_eq!(j["frozenBalanceViolations"], 0);
    let round3 = &j["rounds"][2];
    assert_eq!(round3["kind"], "recovered_from_expired_lease");
    assert_eq!(round3["processProbeKind"], "real_axon_worker_process");
}
