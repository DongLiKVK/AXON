//! Fault-injection, crash-recovery, and process-probe helpers for `axon soak`.

use std::fs;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axon_store::SqliteStore;
use uuid::Uuid;

use crate::git_ops::{create_owned_worktree, safe_remove_owned_worktree};

use super::super::soak_batch::read_http_request;
use super::super::{SoakError, SoakRoundKind, is_pid_alive};
use super::{InProcessRoundCtx, RoundOutcome};

struct SoakStallServer {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    held: Arc<Mutex<Vec<TcpStream>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl SoakStallServer {
    fn start() -> Result<Self, SoakError> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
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
                if read_http_request(&mut stream).is_some() {
                    hits_bg.fetch_add(1, Ordering::AcqRel);
                    held_bg
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(stream);
                }
            }
        });
        Ok(Self {
            addr,
            hits,
            stop,
            held,
            handle: Some(handle),
        })
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }
}

impl Drop for SoakStallServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.held.lock().unwrap_or_else(|e| e.into_inner()).clear();
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

pub(super) fn is_axon_binary(exe: Option<&Path>) -> bool {
    exe.and_then(|p| p.file_stem())
        .is_some_and(|s| s.to_string_lossy().eq_ignore_ascii_case("axon"))
}

fn write_soak_task_spec(tmp_dir: &Path, round_idx: usize) -> Result<PathBuf, SoakError> {
    let task_path = tmp_dir.join("soak_task.json");
    let body = serde_json::to_string_pretty(&serde_json::json!({
        "schemaVersion": 1,
        "taskId": "t1",
        "title": format!("Soak round {round_idx}"),
        "prompt": "fix add",
        "allowFiles": ["src/fn.mjs"],
        "testFiles": ["test/fn.test.mjs"],
        "reservePerAttempt": 30,
        "initialBudget": 100,
        "maxAttempts": 1,
        "budgetUnit": "soak_units"
    }))
    .map_err(|e| SoakError::InvalidParam(e.to_string()))?;
    fs::write(&task_path, body)?;
    Ok(task_path)
}

fn verify_real_axon_recovery(
    exe: &Path,
    tmp_dir: &Path,
    db: &Path,
    run_id: &str,
) -> Result<Option<String>, SoakError> {
    let rec1 = axon_store::worktree_git::hide_console_window(
        Command::new(exe)
            .args([
                "recover",
                "--db",
                &db.display().to_string(),
                "--run-id",
                run_id,
                "--reclaim-now-ms",
                "9000000000000",
                "--json",
            ])
            .env("TMP", tmp_dir)
            .env("TEMP", tmp_dir)
            .env("TMPDIR", tmp_dir),
    )
    .output()?;
    let r1_json: serde_json::Value = serde_json::from_slice(&rec1.stdout).unwrap_or_default();
    let cleaned_len = r1_json["cleanedWorktrees"].as_array().map_or(0, Vec::len);
    let held = r1_json["diagnosis"]["replay"]["budgets"][0]["unknownHeld"]
        .as_u64()
        .unwrap_or(0);
    if cleaned_len != 1 || held != 30 {
        return Ok(Some(format!(
            "soak reclaim mismatch: cleaned={cleaned_len} unknownHeld={held} json={r1_json}"
        )));
    }
    let rec2 = axon_store::worktree_git::hide_console_window(
        Command::new(exe)
            .args([
                "recover",
                "--db",
                &db.display().to_string(),
                "--run-id",
                run_id,
                "--reconcile",
                "res-1",
                "--actual",
                "10",
                "--json",
            ])
            .env("TMP", tmp_dir)
            .env("TEMP", tmp_dir)
            .env("TMPDIR", tmp_dir),
    )
    .output()?;
    let r2_json: serde_json::Value = serde_json::from_slice(&rec2.stdout).unwrap_or_default();
    if !rec2.status.success() || r2_json["ok"] != true {
        return Ok(Some(format!(
            "soak reconcile failed: status={} json={r2_json}",
            rec2.status
        )));
    }
    Ok(None)
}

pub(super) fn run_real_axon_crash_round(
    exe: &Path,
    tmp_dir: &Path,
    repo: &Path,
    db: &Path,
    round_idx: usize,
) -> Result<(String, RoundOutcome), SoakError> {
    let prefix = format!(
        "soak-r{round_idx}-{}",
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let run_id = format!("run_{}", &axon_core::sha256_hex(prefix.as_bytes())[..24]);
    let task_path = write_soak_task_spec(tmp_dir, round_idx)?;
    let stall = SoakStallServer::start()?;
    let mut child = axon_store::worktree_git::hide_console_window(
        Command::new(exe)
            .args([
                "run",
                "--idempotency-prefix",
                &prefix,
                "--task",
                &task_path.display().to_string(),
                "--repo",
                &repo.display().to_string(),
                "--db",
                &db.display().to_string(),
                "--provider-url",
                &stall.url(),
                "--json",
            ])
            .env("TMP", tmp_dir)
            .env("TEMP", tmp_dir)
            .env("TMPDIR", tmp_dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .spawn()?;
    let pid = child.id();
    let mut err_msg = None;
    let hit_deadline = Instant::now() + Duration::from_secs(15);
    while stall.hits.load(Ordering::Acquire) == 0 {
        if let Some(status) = child.try_wait()? {
            err_msg = Some(format!(
                "soak worker exited early before provider hit: {status}"
            ));
            break;
        }
        if Instant::now() >= hit_deadline {
            err_msg = Some("timed out waiting for soak worker provider hit".into());
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    drop(stall);
    let reap_deadline = Instant::now() + Duration::from_millis(500);
    while is_pid_alive(pid) && Instant::now() < reap_deadline {
        thread::sleep(Duration::from_millis(25));
    }
    let residual_processes_found = usize::from(is_pid_alive(pid));
    if err_msg.is_none() {
        err_msg = verify_real_axon_recovery(exe, tmp_dir, db, &run_id)?;
    }
    Ok((
        run_id,
        RoundOutcome {
            kind: SoakRoundKind::RecoveredFromExpiredLease,
            err_msg,
            residual_processes_found,
            process_probe_kind: "real_axon_worker_process".to_string(),
        },
    ))
}

pub(super) fn run_synthetic_crash_slot(
    ctx: &InProcessRoundCtx<'_>,
    store: &mut SqliteStore,
) -> Result<RoundOutcome, SoakError> {
    let wt = ctx.tmp_dir.join("wt-crash");
    let branch = format!("axon-soak/crash-r{}", ctx.round_idx);
    let wt_rec = create_owned_worktree(
        ctx.repo,
        &wt,
        &branch,
        ctx.baseline,
        ctx.run_id,
        "t1",
        "att-1",
        1_000,
    )?;
    let mut child = axon_store::worktree_git::hide_console_window(
        Command::new("node")
            .args(["-e", "setTimeout(() => {}, 60000)"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .spawn()?;
    let pid = child.id();
    let payload = serde_json::json!({
        "repoDir": ctx.repo.display().to_string(),
        "worktreePath": wt.display().to_string(),
        "branch": branch,
        "pid": pid,
        "worktreeInstance": wt_rec,
    })
    .to_string();
    store.enqueue_task(ctx.run_id, "t1", 1, 2, Some(&payload), 1_000)?;
    let lease = store
        .claim_next_task(ctx.run_id, "w-soak", 1_050, 200, 1)?
        .expect("lease");
    let _ = store.mark_lease_dispatched(&lease, Some("res-1"), 1_060)?;
    let _ = child.kill();
    let _ = child.wait();
    let _ = safe_remove_owned_worktree(ctx.repo, &wt_rec, true, 1_900);
    let residual_processes_found = usize::from(is_pid_alive(pid));
    let _ = store.reclaim_expired_leases(ctx.run_id, 2_000)?;
    store.reconcile_unknown_and_close_queue(
        ctx.run_id,
        "res-1",
        10,
        Some("soak reconciled".into()),
        2_100,
    )?;
    Ok(RoundOutcome {
        kind: SoakRoundKind::RecoveredFromExpiredLease,
        err_msg: None,
        residual_processes_found,
        process_probe_kind: "synthetic_wait_child".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn soak_stall_server_drop_survives_poisoned_held_lock() {
        let server = SoakStallServer::start().expect("start stall server");
        let held = Arc::clone(&server.held);
        let _ = thread::spawn(move || {
            let _guard = held.lock().unwrap_or_else(|e| e.into_inner());
            panic!("intentional poison");
        })
        .join();
        assert!(server.held.is_poisoned());
        drop(server);
    }
}
