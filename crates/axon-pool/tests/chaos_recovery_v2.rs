//! Isolated Chaos & Recovery Regression Suite (v2).
//!
//! Strictly uses temporary directories, `127.0.0.1:0` ephemeral mock HTTP servers, and per-test
//! SQLite databases. Never touches live `:4771` daemon or global host processes.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::Duration;

use axon_core::{BudgetUnitSpec, Command as KernelCommand};
use axon_pool::http::post_openai_chat_with_stream;
use axon_pool::staging::{commit_wave_to_staging, init_staging_ref, ref_exists};
use axon_pool::{
    IsolatedWorktree, MergeLandingOutcome, MergeLandingRequest, PoolError, PoolLedger,
    RepoMergeQueueRegistry, WaveLeaseAcquisition, default_protected_branches, land_staging_mission,
    sweep_abandoned_writer_worktrees,
};
use axon_provider::ChatMessage;
use axon_store::{CrashHook, CrashStage, ManagedJobRecord, ManagedJobStatus, SqliteStore};
use rusqlite::{Connection, OpenFlags};
use tempfile::TempDir;

fn git_cmd(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "-c",
            "user.name=chaos-test",
            "-c",
            "user.email=chaos@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.autocrlf=false",
        ])
        .args(args)
        .output()
        .expect("spawn git");
    assert!(
        out.status.success(),
        "git {:?} failed in {}:\nstdout: {}\nstderr: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_temp_repo(files: &[(&str, &str)]) -> (TempDir, PathBuf, PathBuf, String) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo = tmp.path().join("repo");
    let wt_base = tmp.path().join("worktrees");
    fs::create_dir_all(&repo).expect("create repo");
    fs::create_dir_all(&wt_base).expect("create wt_base");

    git_cmd(&repo, &["init", "-b", "main"]);
    git_cmd(&repo, &["config", "core.autocrlf", "false"]);
    for (rel, content) in files {
        let dst = repo.join(rel);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&dst, content).expect("write seed file");
    }
    git_cmd(&repo, &["add", "-A"]);
    git_cmd(&repo, &["commit", "-m", "initial commit"]);
    let head = git_cmd(&repo, &["rev-parse", "--verify", "HEAD^{commit}"]);
    (tmp, repo, wt_base, head)
}

fn guaranteed_dead_pid() -> u32 {
    let mut child = Command::new("git")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn short-lived process");
    let pid = child.id();
    let _ = child.wait().expect("wait short-lived process");
    assert_ne!(pid, std::process::id());
    pid
}

fn spawn_scripted_http_server(raw_response: &'static [u8]) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
    let port = listener.local_addr().expect("local addr").port();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        // Drain the full HTTP request headers + body so Windows sends a graceful FIN
        // instead of TCP RST when we close the response stream.
        let mut req_buf = Vec::new();
        let mut chunk = [0u8; 1024];
        let mut header_end = None;
        let mut expected_total = None;
        loop {
            match stream.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    req_buf.extend_from_slice(&chunk[..n]);
                    if header_end.is_none()
                        && let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let end = pos + 4;
                        header_end = Some(end);
                        let headers = String::from_utf8_lossy(&req_buf[..pos]);
                        let content_len = headers
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.trim()
                                    .eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        expected_total = Some(end + content_len);
                    }
                    if let Some(total) = expected_total
                        && req_buf.len() >= total
                    {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        let _ = stream.write_all(raw_response);
        let _ = stream.flush();
        let _ = stream.shutdown(std::net::Shutdown::Write);
        // Wait briefly for client to observe FIN cleanly before dropping the socket.
        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
        while let Ok(n) = stream.read(&mut chunk) {
            if n == 0 {
                break;
            }
        }
    });
    (port, handle)
}

fn init_run_cmd(unit: &str, initial: u64) -> KernelCommand {
    KernelCommand::InitializeRun {
        budgets: vec![BudgetUnitSpec {
            unit: unit.into(),
            initial,
            is_real_currency: false,
        }],
    }
}

struct PanicBeforeCommitHook;

impl CrashHook for PanicBeforeCommitHook {
    fn on_stage(&mut self, stage: CrashStage) {
        if stage == CrashStage::BeforeCommit {
            panic!("simulated_crash_before_commit");
        }
    }
}

#[test]
fn chaos_sqlite_write_tx_fault_rollback() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("chaos_ledger.db");
    let repo_root = tmp.path().join("repo");
    fs::create_dir_all(&repo_root).expect("create repo root");

    // 1a. Mid-transaction fault injected via SQLite trigger aborts atomically (no partial leases).
    let mut ledger = PoolLedger::open(&db_path).expect("open ledger");
    let fault_conn = Connection::open(&db_path).expect("open fault conn");
    fault_conn
        .execute_batch(
            "CREATE TRIGGER chaos_abort_second
             BEFORE INSERT ON wave_file_leases
             WHEN NEW.norm_path = 'src/b.rs'
             BEGIN
                 SELECT RAISE(ABORT, 'injected_disk_io_fault');
             END;",
        )
        .expect("install abort trigger");

    let paths = vec![
        "src/a.rs".to_string(),
        "src/b.rs".to_string(),
        "src/c.rs".to_string(),
    ];
    let err = ledger
        .acquire_wave_leases_atomic(&repo_root, &paths, "m-chaos", 1, "epoch-1", 1_000)
        .expect_err("mid-tx trigger must abort acquisition");
    assert!(
        err.to_string().contains("injected_disk_io_fault"),
        "unexpected error: {err}"
    );
    assert!(
        ledger
            .list_active_leases(Some(&repo_root))
            .expect("list active")
            .is_empty(),
        "aborted transaction leaked partial lease for src/a.rs"
    );

    fault_conn
        .execute_batch("DROP TRIGGER chaos_abort_second;")
        .expect("drop trigger");
    drop(fault_conn);

    let acq = ledger
        .acquire_wave_leases_atomic(&repo_root, &paths, "m-chaos", 1, "epoch-1", 1_100)
        .expect("retry after fault cleared");
    assert!(matches!(acq, WaveLeaseAcquisition::Acquired(ref r) if r.len() == 3));
    drop(ledger);

    // 1b. CrashHook::BeforeCommit panic unwind leaves zero partial events/budget mutations.
    {
        let mut store = SqliteStore::open(&db_path).expect("open store");
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let mut hook = PanicBeforeCommitHook;
            store.execute_command_with_hook(
                "run-crash",
                Some("k-init"),
                1_200,
                init_run_cmd("u", 100),
                &mut hook,
            )
        }));
        assert!(panicked.is_err(), "BeforeCommit hook must panic");
    }
    {
        let mut store = SqliteStore::open(&db_path).expect("reopen after crash panic");
        store.integrity_check().expect("integrity after crash");
        assert!(
            store
                .load_events("run-crash", 0)
                .expect("load events")
                .is_empty(),
            "aborted BeforeCommit must not persist events"
        );
        store
            .execute_command("run-crash", Some("k-init"), 1_300, init_run_cmd("u", 100))
            .expect("clean retry after crash");
        assert!(store.replay_verify("run-crash").expect("replay").ok);
    }

    // 1c. Read-only store rejects all mutating ledger/lease/job APIs without corrupting DB.
    {
        let mut ro = SqliteStore::open_read_only(&db_path).expect("open read-only");
        assert!(
            ro.execute_command("run-crash", None, 1_400, init_run_cmd("u", 1))
                .is_err()
        );
        assert!(
            ro.acquire_wave_leases_atomic(&repo_root, &["x.rs".into()], "m-ro", 0, "ep-1", 1_400)
                .is_err()
        );
        assert!(
            ro.enqueue_task("run-crash", "t-ro", 0, 1, None, 1_400)
                .is_err()
        );
        assert!(
            ro.register_managed_job(&ManagedJobRecord {
                run_id: "run-ro".into(),
                pid: 12345,
                process_create_time: 1,
                job_object_name: None,
                workspace_id: "ws-ro".into(),
                status: ManagedJobStatus::Running,
                stop_reason: None,
                created_at_ms: 1_400,
                updated_at_ms: 1_400,
            })
            .is_err()
        );
    }

    // 1d. Exclusive write-lock contention resolves cleanly via busy retries with intact DB.
    let lock_path = db_path.clone();
    let blocker = thread::spawn(move || {
        let conn = Connection::open(&lock_path).expect("open lock conn");
        conn.execute_batch("BEGIN EXCLUSIVE;")
            .expect("begin exclusive");
        thread::sleep(Duration::from_millis(150));
        conn.execute_batch("ROLLBACK;").expect("rollback");
    });
    // Give the blocker thread a moment to acquire the exclusive lock.
    thread::sleep(Duration::from_millis(30));

    let mut store = SqliteStore::open(&db_path).expect("open store under contention");
    store
        .enqueue_task("run-crash", "t-after-lock", 0, 2, None, 1_500)
        .expect("enqueue survives transient exclusive lock");
    blocker.join().expect("join blocker");

    store.integrity_check().expect("integrity after contention");
    assert!(store.replay_verify("run-crash").expect("replay").ok);
}

#[test]
fn chaos_corrupted_worktree_lock_and_dangling_metadata() {
    let (_tmp, repo_root, wt_base, base_head) =
        init_temp_repo(&[("a.txt", "base-a\n"), ("keep.txt", "keep-me\n")]);

    // 2a. Stale .git/index.lock on main blocks ff-only landing safely without touching main HEAD or files.
    init_staging_ref(&repo_root, "m_lock", &base_head).expect("init staging");
    let wt_stage = wt_base.join("worker_stage");
    let wt_stage_str = wt_stage.to_string_lossy().into_owned();
    git_cmd(
        &repo_root,
        &[
            "worktree",
            "add",
            "--detach",
            "--quiet",
            &wt_stage_str,
            &base_head,
        ],
    );
    fs::write(wt_stage.join("a.txt"), "staged-change\n").expect("edit staged a.txt");
    commit_wave_to_staging(
        &repo_root,
        &wt_base,
        "m_lock",
        &wt_stage,
        &["a.txt".to_string()],
        "wave with locked main index",
    )
    .expect("commit staging wave");
    git_cmd(
        &repo_root,
        &["worktree", "remove", "--force", &wt_stage_str],
    );

    let main_index_lock = repo_root.join(".git").join("index.lock");
    fs::write(&main_index_lock, b"stale-lock").expect("write stale main index.lock");

    let registry = RepoMergeQueueRegistry::new();
    let req = MergeLandingRequest {
        mission_id: "m_lock".into(),
        repo_root: repo_root.clone(),
        worktree_base_dir: wt_base.clone(),
        base_head: base_head.clone(),
        commit_message: "land while locked".into(),
        protected_branches: default_protected_branches(),
        verify_command: None,
        verify_timeout_ms: 10_000,
        cargo_target_dir: None,
        now_ms: 2_000,
        skip_sync_map: true,
    };
    let res = land_staging_mission(&registry, &req, None);
    match res {
        Ok(MergeLandingOutcome::LandedOnBranch { reason, branch, .. }) => {
            assert_eq!(reason, "ff_only_failed");
            assert!(
                ref_exists(&repo_root, &format!("refs/heads/{branch}"))
                    .expect("check branch")
                    .is_some()
            );
        }
        Err(_) => {}
        Ok(other) => panic!("expected safe fallback or error under index.lock, got {other:?}"),
    }
    let head_after_lock = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    assert_eq!(
        head_after_lock, base_head,
        "main HEAD must not move under stale lock"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("a.txt")).unwrap(),
        "base-a\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("keep.txt")).unwrap(),
        "keep-me\n"
    );
    fs::remove_file(&main_index_lock).expect("remove stale main index.lock");

    // 2b. Stale lock inside linked worktree gitdir + dangling .git/worktrees metadata + dead-owner sweep.
    let abandoned = IsolatedWorktree::create_for_attempt(
        &repo_root,
        &wt_base,
        &["a.txt".to_string()],
        "lt-chaos",
        "att-dead",
        None,
        None,
        Some("slot-1"),
        2_500,
    )
    .expect("create stamped worktree");
    let wt_path = abandoned.worktree_path().to_path_buf();
    let wrapper_dir = wt_path.parent().expect("wrapper parent").to_path_buf();

    // Rewrite owner stamp to a guaranteed-dead PID so sweep reaps it cleanly.
    let stamp_path = wrapper_dir.join(axon_pool::WORKTREE_OWNER_STAMP_FILE);
    let mut stamp: serde_json::Value =
        serde_json::from_slice(&fs::read(&stamp_path).expect("read stamp")).expect("parse stamp");
    stamp["ownerPid"] = serde_json::json!(guaranteed_dead_pid());
    fs::write(
        &stamp_path,
        serde_json::to_vec(&stamp).expect("encode stamp"),
    )
    .expect("rewrite stamp");

    // Inject stale index.lock into linked worktree gitdir.
    let wt_gitdir_raw = git_cmd(&wt_path, &["rev-parse", "--git-dir"]);
    let wt_gitdir = if Path::new(&wt_gitdir_raw).is_absolute() {
        PathBuf::from(wt_gitdir_raw)
    } else {
        wt_path.join(wt_gitdir_raw)
    };
    fs::write(wt_gitdir.join("index.lock"), b"stale-wt-lock").expect("write wt index.lock");

    // Inject corrupted/dangling .git/worktrees/dangling-ghost metadata.
    let dangling_dir = repo_root
        .join(".git")
        .join("worktrees")
        .join("dangling-ghost");
    fs::create_dir_all(&dangling_dir).expect("create dangling meta dir");
    fs::write(
        dangling_dir.join("gitdir"),
        format!("{}/.git\n", wt_base.join("nonexistent-ghost").display()),
    )
    .expect("write dangling gitdir");

    let mut store = SqliteStore::open_in_memory().expect("open store");
    let outcomes =
        sweep_abandoned_writer_worktrees(&mut store, &wt_base, std::process::id(), 3_000)
            .expect("sweep abandoned");
    assert_eq!(outcomes.len(), 1);
    assert!(
        outcomes[0].worktree_removed,
        "abandoned locked worktree must be removed"
    );
    assert!(
        !wt_path.exists(),
        "abandoned worktree directory must be gone"
    );

    // A fresh isolated worktree can still be created and main remains untouched.
    let fresh = IsolatedWorktree::create_for_owned(&repo_root, &wt_base, &["a.txt".to_string()])
        .expect("fresh worktree creation must succeed after sweep");
    assert!(fresh.worktree_path().exists());
    drop(fresh);

    let head_final = git_cmd(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]);
    assert_eq!(head_final, base_head);
    assert_eq!(
        fs::read_to_string(repo_root.join("a.txt")).unwrap(),
        "base-a\n"
    );
    assert_eq!(
        fs::read_to_string(repo_root.join("keep.txt")).unwrap(),
        "keep-me\n"
    );
}

#[test]
fn chaos_upstream_sse_half_packet_fail_closed() {
    let msgs = vec![ChatMessage {
        role: "user".into(),
        content: "ping".into(),
    }];

    // 3a. Valid delta chunk followed by truncated/corrupt JSON chunk + abrupt EOF -> Err.
    let (port_a, srv_a) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"part1\"}}]}\n\n\
data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"cut",
    );
    let err_a = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port_a}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    )
    .expect_err("truncated JSON SSE chunk must fail closed");
    srv_a.join().expect("srv_a");
    assert!(
        matches!(err_a, PoolError::InvalidResponse(_)),
        "expected InvalidResponse, got {err_a:?}"
    );

    // 3b. Empty SSE stream (200 OK, immediate EOF with 0 data events, no [DONE]) -> Err.
    let (port_b, srv_b) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
    );
    let err_b = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port_b}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    )
    .expect_err("empty SSE EOF must fail closed");
    srv_b.join().expect("srv_b");
    assert!(
        matches!(err_b, PoolError::InvalidResponse(_)),
        "expected InvalidResponse, got {err_b:?}"
    );

    // 3c. Chunked SSE with corrupted chunk length header -> Err.
    let (port_c, srv_c) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\nNOTHEX\r\n",
    );
    let err_c = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port_c}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    )
    .expect_err("corrupted chunked SSE framing must fail closed");
    srv_c.join().expect("srv_c");
    assert!(
        matches!(err_c, PoolError::InvalidResponse(_)),
        "expected InvalidResponse, got {err_c:?}"
    );

    // 3d. Control: complete valid SSE stream with data: [DONE] succeeds.
    let (port_ok, srv_ok) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
data: {\"id\":\"c2\",\"model\":\"mock-model\",\"choices\":[{\"delta\":{\"content\":\"ok-\"}}]}\n\n\
data: {\"id\":\"c2\",\"model\":\"mock-model\",\"choices\":[{\"delta\":{\"content\":\"complete\"},\"finish_reason\":\"stop\"}]}\n\n\
data: [DONE]\n\n",
    );
    let ok = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port_ok}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    )
    .expect("complete SSE stream must succeed");
    srv_ok.join().expect("srv_ok");
    assert_eq!(ok.text, "ok-complete");
    assert_eq!(ok.finish_reason, "stop");
}

#[test]
fn repro_sse_truncated_eof_missing_done_silently_succeeds() {
    let msgs = vec![ChatMessage {
        role: "user".into(),
        content: "ping".into(),
    }];
    let (port, srv) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"half_only\"}}]}\n\n",
    );
    let res = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    );
    srv.join().expect("srv");
    assert!(
        res.is_err(),
        "SSE EOF without [DONE] or finish_reason must fail closed, got {res:?}"
    );
}

#[test]
fn sse_finish_reason_without_done_marker_still_succeeds() {
    let msgs = vec![ChatMessage {
        role: "user".into(),
        content: "ping".into(),
    }];
    let (port, srv) = spawn_scripted_http_server(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
data: {\"id\":\"c2\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
    );
    let res = post_openai_chat_with_stream(
        &format!("http://127.0.0.1:{port}/v1"),
        None,
        &BTreeMap::new(),
        "mock-model",
        &msgs,
        None,
        true,
        5_000,
        &AtomicBool::new(false),
    )
    .expect("SSE with finish_reason should succeed even without [DONE]");
    srv.join().expect("srv");
    assert_eq!(res.text, "ok");
    assert_eq!(res.finish_reason, "stop");
}

#[test]
fn replay_unbilled_invalid_request_with_route_snap_matches_ledger() {
    use axon_core::{BudgetUnitSpec, Command, ExecutionStatus};
    use axon_pool::ledger::{DispatchFinish, DispatchStart, PoolLedger};
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("replay_unbilled.db");
    let mut ledger = PoolLedger::open(&db_path).expect("open ledger");
    let run_id = "run_unbilled_snap";
    let task_id = "task_unbilled_snap";
    let att_id = "att_unbilled_snap";
    let res_id = "res_unbilled_snap";
    let snap = "3bd64bb59ab1ffda0aada9797b03ba9790b484bc7a42de98ea5b99f54cc63e88";
    let snap_tag = "[route slot=cli:test snap=3bd64bb59ab1ffda]";
    {
        let store = ledger.store_mut();
        store
            .execute_command(
                run_id,
                Some("init-1"),
                1_000,
                Command::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "pool_logical_units".into(),
                        is_real_currency: false,
                        initial: 100,
                    }],
                },
            )
            .expect("init");
        store
            .execute_command(
                run_id,
                Some("task-1"),
                1_001,
                Command::CreateTask {
                    task_id: task_id.into(),
                    title: "unbilled check".into(),
                },
            )
            .expect("task");
        store
            .execute_command(
                run_id,
                Some("res-1"),
                1_002,
                Command::ReserveBudget {
                    reservation_id: res_id.into(),
                    task_id: task_id.into(),
                    unit: "pool_logical_units".into(),
                    amount: 10,
                },
            )
            .expect("reserve");
        store
            .execute_command(
                run_id,
                Some("disp-1"),
                1_003,
                Command::DispatchAttempt {
                    task_id: task_id.into(),
                    attempt_id: att_id.into(),
                    reservation_id: res_id.into(),
                    baseline_commit: "pool-readonly".into(),
                },
            )
            .expect("dispatch");
    }
    let mut start = DispatchStart::minimal(
        att_id,
        "cli_account",
        "cli:test",
        "gemini",
        "auto",
        "free_pool",
        1_003,
    );
    start.run_id = Some(run_id);
    start.task_id = Some(task_id);
    start.attempt_id = Some(att_id);
    start.reservation_id = Some(res_id);
    start.routing_snapshot_sha256 = Some(snap);
    ledger.record_start(&start).expect("record_start");

    let mut fin = DispatchFinish::minimal(att_id, "failed", 1, 1_004);
    fin.error_code = Some("invalid_request");
    fin.failure_reason = Some("l0_rejected");
    fin.cost_known = true;
    fin.cost_unit = Some("pool_logical_units");
    fin.cost_amount = Some(0);
    fin.routing_snapshot_sha256 = Some(snap);
    ledger.record_finish(&fin).expect("record_finish");

    let summary = format!("cli_invalid_request {snap_tag}");
    let store = ledger.store_mut();
    store
        .execute_command(
            run_id,
            Some("fin-rel-1"),
            1_004,
            Command::FinishExecution {
                task_id: task_id.into(),
                attempt_id: att_id.into(),
                status: ExecutionStatus::Failed,
                summary: summary.clone(),
            },
        )
        .expect("finish exec");
    store
        .execute_command(
            run_id,
            Some("set0-1"),
            1_004,
            Command::SettleBudget {
                reservation_id: res_id.into(),
                actual_amount: 0,
                note: Some(summary),
            },
        )
        .expect("settle 0");
    let report = store.replay_verify(run_id).expect("replay verify");
    assert!(report.ok, "mismatches: {:?}", report.mismatches);
    assert!(report.db_tables_match);
    assert!(report.mismatches.is_empty());
}

#[test]
fn chaos_managed_jobs_user_cancelled_never_resurrects_on_restart() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("chaos_managed.db");
    let dead_pid = guaranteed_dead_pid();

    {
        let mut ledger = PoolLedger::open(&db_path).expect("open ledger");
        let store = ledger.store_mut();
        for run_id in ["run-chaos-cancel", "run-chaos-active"] {
            store
                .execute_command(run_id, None, 900, init_run_cmd("u", 100))
                .expect("init run");
            store
                .register_managed_job(&ManagedJobRecord {
                    run_id: run_id.into(),
                    pid: dead_pid,
                    process_create_time: 42,
                    job_object_name: None,
                    workspace_id: "ws-chaos".into(),
                    status: ManagedJobStatus::Running,
                    stop_reason: None,
                    created_at_ms: 1_000,
                    updated_at_ms: 1_000,
                })
                .expect("register managed job");
        }

        // Cancelled run: one single-task cancel + two tasks cancelled at run level (queued + leased).
        store
            .enqueue_task("run-chaos-cancel", "t-single-cancel", 5, 3, None, 1_000)
            .expect("enqueue single");
        let _ = store
            .claim_next_task("run-chaos-cancel", "w-1", 1_000, 100, 4)
            .expect("claim single")
            .expect("lease single");
        assert!(
            store
                .mark_task_user_cancelled(
                    "run-chaos-cancel",
                    "t-single-cancel",
                    Some("operator single cancel"),
                    1_050,
                )
                .expect("mark single user_cancelled")
        );
        store
            .enqueue_task("run-chaos-cancel", "t-bulk-1", 3, 3, None, 1_060)
            .expect("enqueue bulk 1");
        store
            .enqueue_task("run-chaos-cancel", "t-bulk-2", 2, 3, None, 1_060)
            .expect("enqueue bulk 2");
        let _ = store
            .claim_next_task("run-chaos-cancel", "w-2", 1_070, 100, 4)
            .expect("claim bulk 2")
            .expect("lease bulk 2");
        let cancelled = store
            .mark_run_user_cancelled("run-chaos-cancel", Some("operator abort"), 1_100)
            .expect("mark run user_cancelled");
        assert!(cancelled >= 2);

        // Control active run: expired pre-dispatch lease SHOULD be requeued on restart.
        store
            .enqueue_task("run-chaos-active", "t-live-recover", 1, 3, None, 1_000)
            .expect("enqueue active");
        let _ = store
            .claim_next_task("run-chaos-active", "w-3", 1_000, 100, 4)
            .expect("claim active")
            .expect("lease active");
    }

    // Simulate daemon shutdown & restart by reopening the on-disk DB.
    let mut ledger = PoolLedger::open(&db_path).expect("reopen ledger after restart");
    let first = axon_pool::daemon::reconcile_managed_jobs_on_startup(&mut ledger, 5_000);
    assert_eq!(first.checked_managed_jobs, 2);
    assert!(
        first
            .marked_exited_runs
            .contains(&"run-chaos-cancel".to_string())
    );
    assert!(
        first
            .marked_exited_runs
            .contains(&"run-chaos-active".to_string())
    );

    assert_eq!(
        ledger
            .store()
            .get_managed_job("run-chaos-cancel")
            .expect("get job")
            .expect("job row")
            .status,
        ManagedJobStatus::Exited
    );
    assert!(
        ledger
            .store_mut()
            .claim_next_task("run-chaos-cancel", "w-post-restart", 5_100, 10_000, 4)
            .expect("claim cancelled run")
            .is_none(),
        "user_cancelled tasks must NEVER resurrect after restart"
    );

    // Confirm raw SQLite status & user_cancelled flags persisted intact.
    let ro_conn =
        Connection::open_with_flags(&db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).expect("ro conn");
    for tid in ["t-single-cancel", "t-bulk-1", "t-bulk-2"] {
        let (status, user_cancelled): (String, i64) = ro_conn
            .query_row(
                "SELECT status, COALESCE(user_cancelled, 0) FROM task_queue WHERE run_id = 'run-chaos-cancel' AND task_id = ?1",
                [tid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("query task_queue");
        assert_eq!(status, "user_cancelled", "task {tid} status drifted");
        assert_eq!(user_cancelled, 1, "task {tid} user_cancelled flag cleared");
    }

    // Confirm active non-cancelled run DID recover and is claimable.
    let recovered = ledger
        .store_mut()
        .claim_next_task("run-chaos-active", "w-post-restart", 5_100, 10_000, 4)
        .expect("claim active run")
        .expect("expired active task should be requeued");
    assert_eq!(recovered.task_id, "t-live-recover");

    // Second startup reconciliation pass must be strictly idempotent.
    let second = axon_pool::daemon::reconcile_managed_jobs_on_startup(&mut ledger, 5_200);
    assert_eq!(second.checked_managed_jobs, 0);
    assert_eq!(second.reclaimed_expired_leases, 0);

    assert!(
        ledger
            .store()
            .replay_verify("run-chaos-cancel")
            .expect("replay cancel")
            .ok
    );
    assert!(
        ledger
            .store()
            .replay_verify("run-chaos-active")
            .expect("replay active")
            .ok
    );
}
