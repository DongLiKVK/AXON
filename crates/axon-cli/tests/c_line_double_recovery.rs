//! Round 3 CLI process-interruption and double-recovery drills (`axon recover`).
//!
//! Uses only isolated temp Git repos and loopback mock servers (`127.0.0.1:0`).
//! Never touches host processes, installed `axon.exe`, or the 4771 daemon.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::{BudgetUnitSpec, Command as CoreCmd, ReservationStatus, sha256_hex};
use axon_store::SqliteStore;
use serde_json::{Value, json};
use tempfile::TempDir;

const WIP_BYTES: &[u8] = b"export const wip = 'cli-user-wip-\xc3\xa9';\n";
const UNTRACKED_BYTES: &[u8] = b"untracked\x00binary\xfe\xff\n";
const IGNORED_BYTES: &[u8] = b"ignored-local-secret\n";

fn axon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_axon")
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo_with_user_files(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "C-Line CLI Test"]);
    git(dir, &["config", "user.email", "cline-cli@example.invalid"]);
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(dir.join(".gitignore"), "*.ignored\n").unwrap();
    fs::write(dir.join("src/user_wip.mjs"), "export const wip = 'base';\n").unwrap();
    fs::write(dir.join("src/x.mjs"), "export const x = 0;\n").unwrap();
    fs::write(
        dir.join("test/x.test.mjs"),
        "import test from 'node:test'; import assert from 'node:assert/strict'; import { x } from '../src/x.mjs'; test('x', () => assert.equal(x, 7));\n",
    )
    .unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init cli fault repo"]);
    let base = git(dir, &["rev-parse", "HEAD"]);
    fs::write(dir.join("src/user_wip.mjs"), WIP_BYTES).unwrap();
    fs::write(dir.join("USER_UNTRACKED.bin"), UNTRACKED_BYTES).unwrap();
    fs::write(dir.join("local.ignored"), IGNORED_BYTES).unwrap();
    base
}

fn snapshot_user_hashes(dir: &Path) -> [String; 3] {
    [
        sha256_hex(&fs::read(dir.join("src/user_wip.mjs")).unwrap()),
        sha256_hex(&fs::read(dir.join("USER_UNTRACKED.bin")).unwrap()),
        sha256_hex(&fs::read(dir.join("local.ignored")).unwrap()),
    ]
}

fn assert_user_hashes(dir: &Path, expected: &[String; 3]) {
    assert_eq!(snapshot_user_hashes(dir), *expected);
    assert_eq!(fs::read(dir.join("src/user_wip.mjs")).unwrap(), WIP_BYTES);
    assert_eq!(
        fs::read(dir.join("USER_UNTRACKED.bin")).unwrap(),
        UNTRACKED_BYTES
    );
    assert_eq!(fs::read(dir.join("local.ignored")).unwrap(), IGNORED_BYTES);
}

#[cfg(windows)]
fn is_pid_alive(pid: u32) -> bool {
    let Ok(out) = Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH", "/FO", "CSV"])
        .output()
    else {
        return false;
    };
    String::from_utf8_lossy(&out.stdout).contains(&format!("\"{pid}\""))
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

fn count_worktrees(repo: &Path) -> usize {
    git(repo, &["worktree", "list", "--porcelain"])
        .lines()
        .filter(|l| l.starts_with("worktree "))
        .count()
}

fn run_json_allow_fail(args: &[&str], tmp_root: &Path) -> (bool, Value) {
    let out = Command::new(axon_bin())
        .args(args)
        .env("TMP", tmp_root)
        .env("TEMP", tmp_root)
        .env("TMPDIR", tmp_root)
        .output()
        .unwrap();
    let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "invalid json for {args:?}: {e}; stdout={}; stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    (out.status.success(), v)
}

struct StallServer {
    addr: std::net::SocketAddr,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    held: Arc<Mutex<Vec<TcpStream>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl StallServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let held = Arc::new(Mutex::new(Vec::new()));
        let held_bg = Arc::clone(&held);
        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    break;
                };
                if stop_bg.load(Ordering::Acquire) {
                    break;
                }
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut len = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        len = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut buf = vec![0u8; len];
                let _ = reader.read_exact(&mut buf);
                hits_bg.fetch_add(1, Ordering::AcqRel);
                held_bg.lock().unwrap().push(stream);
            }
        });
        Self {
            addr,
            hits,
            stop,
            held,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for StallServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.held.lock().unwrap().clear();
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn spawn_reply_server(reply: Value) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://127.0.0.1:{}", addr.port());
    let h = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            let _ = reader.read_exact(&mut body);
            let payload = reply.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
        }
    });
    (url, h)
}

fn wait_for_gate(
    root: &Path,
    skip: Option<&Path>,
    mut child: Option<&mut Child>,
) -> std::path::PathBuf {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut roots = vec![root.to_owned()];
        if let Ok(entries) = fs::read_dir(root) {
            for e in entries.flatten() {
                if e.file_name().to_string_lossy().starts_with("axon-lpac-") {
                    roots.push(e.path().join("scratch"));
                }
            }
        }
        for scan_root in roots {
            let Ok(entries) = fs::read_dir(scan_root) else {
                continue;
            };
            for e in entries.flatten() {
                let p = e.path();
                if skip.is_some_and(|prev| prev == p) {
                    continue;
                }
                if e.file_name().to_string_lossy().starts_with("gate-") && !p.join("go").exists() {
                    return p;
                }
            }
        }
        if let Some(c) = child.as_mut()
            && let Some(st) = c.try_wait().unwrap()
        {
            panic!("child exited early while waiting for gate: {st}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for gate under {}",
            root.display()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn fault_crash_mid_flight_double_reclaim_and_double_reconcile_preserves_user_files() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let user_hashes = snapshot_user_hashes(&repo);
    let db = tmp.path().join("crash.db");
    let prefix = "cline-crash-mid";
    let run_id = format!("run_{}", &sha256_hex(prefix.as_bytes())[..24]);
    let task_path = tmp.path().join("task.json");
    fs::write(
        &task_path,
        json!({
            "schemaVersion": 1,
            "taskId": "t1",
            "title": "Crash mid-flight",
            "prompt": "fix x",
            "allowFiles": ["src/x.mjs"],
            "testFiles": ["test/x.test.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 1
        })
        .to_string(),
    )
    .unwrap();

    let stall = StallServer::start();
    let mut child = Command::new(axon_bin())
        .args([
            "run",
            "--idempotency-prefix",
            prefix,
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-url",
            &stall.url(),
            "--json",
        ])
        .env("TMP", tmp.path())
        .env("TEMP", tmp.path())
        .env("TMPDIR", tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    let hit_deadline = Instant::now() + Duration::from_secs(15);
    while stall.hits.load(Ordering::Acquire) == 0 {
        assert!(Instant::now() < hit_deadline, "provider was never hit");
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    drop(stall);
    let pid_deadline = Instant::now() + Duration::from_secs(2);
    while is_pid_alive(pid) && Instant::now() < pid_deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!is_pid_alive(pid), "residual child PID {pid} still alive");

    // 1st reclaim: expires lease, removes worktree, holds reservation as UnknownPending.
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
    assert!(!ok1, "{r1}");
    assert_eq!(r1["reclaim"]["expiredLeases"], 1);
    assert_eq!(r1["cleanedWorktrees"].as_array().unwrap().len(), 1);
    assert_eq!(r1["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 30);
    assert_eq!(r1["diagnosis"]["replay"]["budgets"][0]["settled"], 0);
    assert_eq!(count_worktrees(&repo), 1);

    // 2nd reclaim (consecutive double recovery): completely idempotent, unknown stays held.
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
    assert!(!ok2, "{r2}");
    assert_eq!(r2["reclaim"]["expiredLeases"], 0);
    assert_eq!(r2["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 30);
    assert_eq!(r2["diagnosis"]["replay"]["budgets"][0]["settled"], 0);
    assert_eq!(r2["diagnosis"]["replay"]["ok"], true);
    assert_eq!(r2["diagnosis"]["replay"]["conservationOk"], true);

    // Consecutive double reconcile with identical note: settles once (12), zero double-settlement.
    let (ok_s1, s1) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "12",
            "--note",
            "confirmed",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok_s1, "{s1}");
    assert_eq!(s1["diagnosis"]["replay"]["budgets"][0]["settled"], 12);
    assert_eq!(s1["diagnosis"]["replay"]["budgets"][0]["available"], 88);
    assert_eq!(s1["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 0);

    let (ok_s2, s2) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            &run_id,
            "--reconcile",
            "res-1",
            "--actual",
            "12",
            "--note",
            "confirmed",
            "--json",
        ],
        tmp.path(),
    );
    assert!(ok_s2, "{s2}");
    assert_eq!(s2["diagnosis"]["replay"]["budgets"][0]["settled"], 12);
    assert_eq!(s2["diagnosis"]["replay"]["budgets"][0]["available"], 88);
    assert_eq!(s2["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 0);

    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_user_hashes(&repo, &user_hashes);
}

#[test]
fn fault_crash_after_merge_double_recover_and_double_reverify_zero_duplicate_delivery() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    // Replace test with gated node test so we can pause right before pre-merge and right after merge.
    fs::write(
        repo.join("test/x.test.mjs"),
        r#"
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { x } from '../src/x.mjs';
test('gated', () => {
  assert.equal(x, 7);
  const folder = fs.mkdtempSync(process.env.TMPDIR + '/gate-');
  const start = Date.now();
  while (!fs.existsSync(folder + '/go') && Date.now() - start < 30000) {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 30);
  }
  assert.ok(fs.existsSync(folder + '/go'), 'gate timeout');
});
"#,
    )
    .unwrap();
    git(&repo, &["add", "test/x.test.mjs"]);
    git(&repo, &["commit", "-m", "gated test"]);
    let user_hashes = snapshot_user_hashes(&repo);
    let task_path = tmp.path().join("task.json");
    fs::write(
        &task_path,
        json!({
            "schemaVersion": 1,
            "taskId": "pair",
            "title": "Crash after merge",
            "prompt": "fix x",
            "allowFiles": ["src/x.mjs"],
            "testFiles": ["test/x.test.mjs"],
            "budgetUnit": "offline_logical_units",
            "initialBudget": 100,
            "reservePerAttempt": 30,
            "maxAttempts": 1
        })
        .to_string(),
    )
    .unwrap();
    let db = tmp.path().join("after_merge.db");
    let content = json!({ "edits": { "src/x.mjs": "export const x = 7;\n" } }).to_string();
    let reply = json!({
        "id": "mock-am",
        "model": "mock",
        "choices": [{ "message": { "role": "assistant", "content": content }, "finish_reason": "stop" }],
        "usage": {
            "prompt_tokens": 5,
            "completion_tokens": 5,
            "total_tokens": 10,
            "cost_unit": "offline_logical_units",
            "cost_amount": 8
        }
    });
    let (url, h) = spawn_reply_server(reply);
    let prefix = "cline-crash-am";
    let run_id = format!("run_{}", &sha256_hex(prefix.as_bytes())[..24]);
    let mut child = Command::new(axon_bin())
        .args([
            "run",
            "--idempotency-prefix",
            prefix,
            "--task",
            task_path.to_str().unwrap(),
            "--repo",
            repo.to_str().unwrap(),
            "--db",
            db.to_str().unwrap(),
            "--provider-url",
            &url,
            "--timeout-ms",
            "30000",
            "--json",
        ])
        .env("TMP", tmp.path())
        .env("TEMP", tmp.path())
        .env("TMPDIR", tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();

    let first = wait_for_gate(tmp.path(), None, Some(&mut child));
    fs::write(first.join("go"), "").unwrap();
    let second = wait_for_gate(tmp.path(), Some(&first), Some(&mut child));
    let merged = git(&repo, &["rev-parse", "HEAD"]);
    assert_ne!(merged, base, "merge must apply before kill");
    let _ = child.kill();
    let _ = child.wait();
    fs::write(second.join("go"), "").unwrap();
    h.join().unwrap();
    let pid_deadline = Instant::now() + Duration::from_secs(2);
    while is_pid_alive(pid) && Instant::now() < pid_deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!is_pid_alive(pid), "residual child PID {pid} still alive");

    // Double reclaim.
    for round in 0..2 {
        let (ok, j) = run_json_allow_fail(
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
        assert!(!ok, "round {round}: {j}");
        assert_eq!(j["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 30);
    }
    // Double reconcile.
    for round in 0..2 {
        let (ok, j) = run_json_allow_fail(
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
        assert!(!ok, "reconcile round {round}: {j}");
        assert_eq!(j["diagnosis"]["replay"]["budgets"][0]["settled"], 8);
    }
    // First reverify delivers.
    let root = tmp.path().to_owned();
    let skip = second.clone();
    let releaser = thread::spawn(move || {
        fs::write(wait_for_gate(&root, Some(&skip), None).join("go"), "").unwrap();
    });
    let (ok_v1, v1) = run_json_allow_fail(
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
    releaser.join().unwrap();
    assert!(ok_v1, "{v1}");
    assert_eq!(v1["postMergeAction"]["status"], "delivered");
    // Second reverify is idempotent (no duplicate delivery or settlement).
    let (ok_v2, v2) = run_json_allow_fail(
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
    assert!(ok_v2, "{v2}");
    assert_eq!(v2["postMergeAction"]["status"], "already_delivered");
    assert_eq!(v2["diagnosis"]["replay"]["budgets"][0]["settled"], 8);
    assert_user_hashes(&repo, &user_hashes);
}

#[test]
fn fault_mixed_undispatched_dispatched_settled_double_recover() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("mixed.db");
    let run_id = "run_mixed_recover";
    let mut store = SqliteStore::open(&db).unwrap();
    store
        .execute_command(
            run_id,
            Some("init"),
            100,
            CoreCmd::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    for (tid, rid) in [
        ("t-undisp", "r-undisp"),
        ("t-disp", "r-disp"),
        ("t-done", "r-done"),
    ] {
        store
            .execute_command(
                run_id,
                None,
                110,
                CoreCmd::CreateTask {
                    task_id: tid.into(),
                    title: tid.into(),
                },
            )
            .unwrap();
        store
            .execute_command(
                run_id,
                None,
                120,
                CoreCmd::ReserveBudget {
                    reservation_id: rid.into(),
                    task_id: tid.into(),
                    unit: "units".into(),
                    amount: 20,
                },
            )
            .unwrap();
    }
    // t-undisp: queued, leased, expired before dispatch (dispatched=0).
    store
        .enqueue_task(run_id, "t-undisp", 1, 1, None, 130)
        .unwrap();
    let _l_undisp = store
        .claim_next_task(run_id, "dead-w1", 200, 100, 2)
        .unwrap()
        .unwrap();

    // t-disp: dispatched=1, expired in-flight.
    store
        .execute_command(
            run_id,
            None,
            140,
            CoreCmd::DispatchAttempt {
                task_id: "t-disp".into(),
                attempt_id: "a-disp".into(),
                reservation_id: "r-disp".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap();
    store
        .enqueue_task(run_id, "t-disp", 1, 2, None, 145)
        .unwrap();
    let l_disp = store
        .claim_next_task(run_id, "dead-w2", 200, 100, 2)
        .unwrap()
        .unwrap();
    let _ = store
        .mark_lease_dispatched(&l_disp, Some("r-disp"), 210)
        .unwrap();

    // t-done: dispatched, finished, settled (actual=7).
    store
        .execute_command(
            run_id,
            None,
            150,
            CoreCmd::DispatchAttempt {
                task_id: "t-done".into(),
                attempt_id: "a-done".into(),
                reservation_id: "r-done".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            160,
            CoreCmd::FinishExecution {
                task_id: "t-done".into(),
                attempt_id: "a-done".into(),
                status: axon_core::ExecutionStatus::Succeeded,
                summary: "done".into(),
            },
        )
        .unwrap();
    store
        .execute_command(
            run_id,
            None,
            170,
            CoreCmd::SettleBudget {
                reservation_id: "r-done".into(),
                actual_amount: 7,
                note: Some("settled".into()),
            },
        )
        .unwrap();
    store.checkpoint_wal().unwrap();
    drop(store);

    // Run `axon recover --reclaim-now-ms` twice consecutively.
    let (ok1, r1) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--reclaim-now-ms",
            "5000",
            "--json",
        ],
        tmp.path(),
    );
    assert!(!ok1, "{r1}");
    assert_eq!(r1["reclaim"]["expiredLeases"], 2);
    assert_eq!(r1["diagnosis"]["replay"]["budgets"][0]["settled"], 7);
    assert_eq!(r1["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 20);
    assert_eq!(r1["diagnosis"]["replay"]["budgets"][0]["available"], 73);

    let (ok2, r2) = run_json_allow_fail(
        &[
            "recover",
            "--db",
            db.to_str().unwrap(),
            "--run-id",
            run_id,
            "--reclaim-now-ms",
            "5000",
            "--json",
        ],
        tmp.path(),
    );
    assert!(!ok2, "{r2}");
    assert_eq!(r2["reclaim"]["expiredLeases"], 0);
    assert_eq!(r2["diagnosis"]["replay"]["budgets"][0]["settled"], 7);
    assert_eq!(r2["diagnosis"]["replay"]["budgets"][0]["unknownHeld"], 20);
    assert_eq!(r2["diagnosis"]["replay"]["budgets"][0]["available"], 73);

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
    let evs = ro.load_events(run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    assert!(matches!(
        st.reservations["r-undisp"].status,
        ReservationStatus::Released { amount: 20 }
    ));
    assert!(matches!(
        st.reservations["r-disp"].status,
        ReservationStatus::UnknownPending { held: 20, .. }
    ));
    assert!(matches!(
        st.reservations["r-done"].status,
        ReservationStatus::Settled { actual: 7, .. }
    ));
}
