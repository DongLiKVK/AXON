//! Round 3 Swarm fault-recovery drills.
//!
//! Covers:
//! 1. Timeout (real LPAC sandbox killed via Job Object + `SwarmControl::verify` error path).
//! 2. Mid-wave cancellation (`SwarmControl::parallelism` returns `Err` after wave starts).
//! 3. Partial dispatch failure (real `SqliteStore` idempotency conflict mid-wave).
//! 4. Transitive dependency failure (3-wave 6-node DAG skips all downstream).
//! 5. Worktree conflict (user dirty overlap, late save during merge, setup branch collision).
//! 6. Post-merge verification failure (atomic rollback + honest rollback refusal).
//!
//! Every repo scenario asserts byte-for-byte preservation of:
//! - dirty tracked file (`src/user_wip.mjs`)
//! - untracked binary/UTF-8 file (`USER_UNTRACKED.bin`)
//! - gitignored file (`local.ignored`)
//!
//! NOTE: Three tests deliberately target Bug A (eager full-wave `DispatchAttempt` and missing
//! ledger reconciliation on aborted wave in `orchestrator.rs`). They are expected to fail
//! on the baseline and turn green after the Round 4 fix using the exact same inputs.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Barrier, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use axon_bench::{BenchConfig, InfraErrorKind, RunOutcome, run_task_variant};
use axon_core::{
    BudgetUnitSpec, Command as CoreCmd, DeliveryStatus, MergeStatus, ReservationStatus,
};
use axon_store::SqliteStore;
use axon_swarm::{
    DagTaskSpec, DagWorkerStatus, SwarmControl, SwarmError, WorkerSpec, run_controlled_dag,
    run_swarm_wave,
};
use tempfile::TempDir;

const WIP_BYTES: &[u8] = b"export const wip = 'user-unsaved-\xc3\xa9-draft';\n";
const UNTRACKED_BYTES: &[u8] = b"keep-me\x00binary\xff\xfe\n";
const IGNORED_BYTES: &[u8] = b"ignored-secret-note-12345\n";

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
    git(dir, &["config", "user.name", "C-Line Fault Test"]);
    git(
        dir,
        &["config", "user.email", "cline-fault@example.invalid"],
    );
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(dir.join(".gitignore"), "*.ignored\n").unwrap();
    fs::write(dir.join("src/user_wip.mjs"), "export const wip = 'base';\n").unwrap();
    for i in 0..6 {
        fs::write(
            dir.join(format!("src/f{i}.mjs")),
            format!("export const f{i} = 0;\n"),
        )
        .unwrap();
        fs::write(
            dir.join(format!("test/f{i}.test.mjs")),
            format!(
                "import test from 'node:test'; import assert from 'node:assert/strict'; import {{ f{i} }} from '../src/f{i}.mjs'; test('f{i}', () => assert.equal(f{i}, {}));\n",
                i + 1
            ),
        )
        .unwrap();
    }
    fs::write(
        dir.join("test/joint.test.mjs"),
        "import test from 'node:test'; test('joint', () => {});\n",
    )
    .unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-m", "init fault repo"]);
    let base = git(dir, &["rev-parse", "HEAD"]);

    // Preset user tracked modification, untracked binary file, and gitignored file.
    fs::write(dir.join("src/user_wip.mjs"), WIP_BYTES).unwrap();
    fs::write(dir.join("USER_UNTRACKED.bin"), UNTRACKED_BYTES).unwrap();
    fs::write(dir.join("local.ignored"), IGNORED_BYTES).unwrap();
    base
}

fn assert_user_files_exact(dir: &Path) {
    assert_eq!(
        fs::read(dir.join("src/user_wip.mjs")).unwrap(),
        WIP_BYTES,
        "tracked user WIP changed"
    );
    assert_eq!(
        fs::read(dir.join("USER_UNTRACKED.bin")).unwrap(),
        UNTRACKED_BYTES,
        "untracked user binary changed"
    );
    assert_eq!(
        fs::read(dir.join("local.ignored")).unwrap(),
        IGNORED_BYTES,
        "ignored user file changed"
    );
}

fn count_worktrees(repo: &Path) -> usize {
    git(repo, &["worktree", "list", "--porcelain"])
        .lines()
        .filter(|l| l.starts_with("worktree "))
        .count()
}

fn worker_for(id: &str, deps: &[&str], file: &str, content: &str, test: &str) -> WorkerSpec {
    WorkerSpec {
        task: DagTaskSpec {
            task_id: id.into(),
            title: id.into(),
            depends_on: deps.iter().map(|s| (*s).to_string()).collect(),
            owned_files: BTreeSet::from([file.into()]),
            budget_unit: "units".into(),
            reserve_amount: 20,
        },
        edits: vec![(file.into(), content.into())],
        unit_tests: vec![test.into()],
        actual_cost: 5,
    }
}

fn run_sandbox_tests(repo: &Path, tests: &[String], timeout_ms: u64) -> RunOutcome {
    let all_files = axon_bench::sandbox::node_inputs(repo).unwrap();
    let test_ci: BTreeSet<String> = tests
        .iter()
        .map(|t| t.replace('\\', "/").to_ascii_lowercase())
        .collect();
    let mut code = std::collections::BTreeMap::new();
    let mut tmap = std::collections::BTreeMap::new();
    for (k, v) in all_files {
        if test_ci.contains(&k.replace('\\', "/").to_ascii_lowercase()) {
            tmap.insert(k, v);
        } else {
            code.insert(k, v);
        }
    }
    let cfg = BenchConfig {
        timeout_ms,
        ..BenchConfig::default()
    };
    run_task_variant(&code, &tmap, &cfg)
}

fn query_only_run_id(db: &Path) -> String {
    let out = Command::new("python")
        .args([
            "-c",
            "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); r = c.execute('SELECT run_id FROM runs').fetchall(); assert len(r) == 1, r; print(r[0][0])",
            db.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "query run_id failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn fault_timeout_default_control_kills_hanging_node_and_preserves_user_files() {
    struct TimeoutControl {
        hang_outcome: Mutex<Option<InfraErrorKind>>,
    }
    impl SwarmControl for TimeoutControl {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(2)
        }
        fn verify(
            &self,
            stage: &str,
            repo: &Path,
            tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            let out = run_sandbox_tests(repo, tests, 500);
            if stage == "w-hang" {
                *self.hang_outcome.lock().unwrap() = out.infra_error;
            }
            Ok(out)
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let _base = init_repo_with_user_files(&repo);
    fs::write(
        repo.join("test/hang.test.mjs"),
        "import test from 'node:test'; test('hang', async () => { await new Promise(r => setTimeout(r, 15000)); });\n",
    )
    .unwrap();
    git(&repo, &["add", "test/hang.test.mjs"]);
    git(&repo, &["commit", "-m", "add hanging test"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);

    let workers = vec![
        worker_for(
            "w-ok",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w-hang",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/hang.test.mjs",
        ),
        worker_for(
            "w-down",
            &["w-hang"],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
    ];
    let db = tmp.path().join("to.db");
    let ctrl = TimeoutControl {
        hang_outcome: Mutex::new(None),
    };
    let rep = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap();

    assert!(!rep.ok);
    assert!(rep.replay_ok);
    assert_eq!(
        *ctrl.hang_outcome.lock().unwrap(),
        Some(InfraErrorKind::Timeout)
    );
    assert_eq!(rep.final_head, base);
    assert_eq!(rep.reserved_budget, 0);
    assert_eq!(rep.settled_budget, 10);
    assert_eq!(
        rep.waves[1].workers[0].status,
        DagWorkerStatus::SkippedUpstreamFailed
    );
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&rep.run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
}

/// Targets Bug A: simulates `governed::Host::verify` returning `Err` on `InfraErrorKind::Timeout`
/// while a peer completed and later workers in the same wave have not started (`cap=2`).
#[test]
fn fault_timeout_control_err_reconciles_ledger_without_stranding_active_holds() {
    struct HostTimeoutErr {
        sync: (Mutex<(bool, bool)>, Condvar),
    }
    impl SwarmControl for HostTimeoutErr {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(2)
        }
        fn activity(&self, _active: usize, started: usize) -> Result<(), SwarmError> {
            if started == 0 {
                let (lock, cvar) = &self.sync;
                let mut state = lock.lock().unwrap();
                if state.0 {
                    state.1 = true;
                    cvar.notify_all();
                }
            }
            Ok(())
        }
        fn verify(
            &self,
            stage: &str,
            repo: &Path,
            tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            if stage == "w1-hang" {
                let out = run_sandbox_tests(repo, tests, 400);
                self.sync.0.lock().unwrap().0 = true;
                if out.infra_error == Some(InfraErrorKind::Timeout) {
                    return Err(SwarmError::Invariant(
                        "verification infrastructure failed at w1-hang: Some(Timeout)".into(),
                    ));
                }
                return Ok(out);
            }
            let (lock, cvar) = &self.sync;
            let guard = lock.lock().unwrap();
            let _ = cvar
                .wait_timeout_while(guard, Duration::from_secs(30), |s| !s.1)
                .unwrap();
            Ok(RunOutcome {
                passed: true,
                exit_code: Some(0),
                tests_run: 1,
                tests_passed: 1,
                tests_failed: 0,
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let _base = init_repo_with_user_files(&repo);
    fs::write(
        repo.join("test/hang.test.mjs"),
        "import test from 'node:test'; test('hang', async () => { await new Promise(r => setTimeout(r, 15000)); });\n",
    )
    .unwrap();
    git(&repo, &["add", "test/hang.test.mjs"]);
    git(&repo, &["commit", "-m", "add hanging test"]);
    let base = git(&repo, &["rev-parse", "HEAD"]);

    let workers = vec![
        worker_for(
            "w0-ok",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w1-hang",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/hang.test.mjs",
        ),
        worker_for(
            "w2-later",
            &[],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
        worker_for(
            "w3-later2",
            &[],
            "src/f3.mjs",
            "export const f3 = 4;\n",
            "test/f3.test.mjs",
        ),
    ];
    let db = tmp.path().join("to_err.db");
    let ctrl = HostTimeoutErr {
        sync: (Mutex::new((false, false)), Condvar::new()),
    };
    let err = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap_err();
    assert!(err.to_string().contains("Timeout"), "err={err}");
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);

    let run_id = query_only_run_id(&db);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok, "rv={rv:?}");
    let evs = ro.load_events(&run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    for (res_id, res) in &st.reservations {
        assert!(
            !matches!(res.status, ReservationStatus::Active { .. }),
            "reservation {res_id} stranded Active: {:?}",
            res.status
        );
    }
    assert!(
        matches!(
            st.reservations["res-w0-ok"].status,
            ReservationStatus::Settled { actual: 5, .. }
        ),
        "w0-ok must settle real cost: {:?}",
        st.reservations["res-w0-ok"].status
    );
    assert!(
        matches!(
            st.reservations["res-w1-hang"].status,
            ReservationStatus::UnknownPending { held: 20, .. }
        ),
        "w1-hang must stay UnknownPending: {:?}",
        st.reservations["res-w1-hang"].status
    );
    for unstarted in ["res-w2-later", "res-w3-later2"] {
        assert!(
            matches!(
                st.reservations[unstarted].status,
                ReservationStatus::Released { amount: 20 }
            ),
            "{unstarted} must be Released: {:?}",
            st.reservations[unstarted].status
        );
    }
}

/// Targets Bug A: mid-wave cancellation after first 2 workers start must release unstarted
/// workers (`w2`, `w3`) and settle completed started workers (`w0`, `w1`) with zero Active holds.
#[test]
fn fault_mid_wave_cancel_releases_unstarted_and_settles_started() {
    struct MidWaveCancel {
        calls: AtomicUsize,
    }
    impl SwarmControl for MidWaveCancel {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            let n = self.calls.fetch_add(1, Ordering::AcqRel);
            if n < 1 {
                Ok(2)
            } else {
                Err(SwarmError::Invariant("cancelled mid-wave".into()))
            }
        }
        fn verify(
            &self,
            _stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            thread::sleep(Duration::from_millis(80));
            Ok(RunOutcome {
                passed: true,
                exit_code: Some(0),
                tests_run: 1,
                tests_passed: 1,
                tests_failed: 0,
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let workers = vec![
        worker_for(
            "w0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w1",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
        worker_for(
            "w2",
            &[],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
        worker_for(
            "w3",
            &[],
            "src/f3.mjs",
            "export const f3 = 4;\n",
            "test/f3.test.mjs",
        ),
    ];
    let db = tmp.path().join("cancel.db");
    let ctrl = MidWaveCancel {
        calls: AtomicUsize::new(0),
    };
    let err = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap_err();
    assert!(err.to_string().contains("cancelled mid-wave"), "err={err}");
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);

    let run_id = query_only_run_id(&db);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok, "rv={rv:?}");
    let evs = ro.load_events(&run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    for (rid, res) in &st.reservations {
        assert!(
            !matches!(res.status, ReservationStatus::Active { .. }),
            "reservation {rid} stranded Active: {:?}",
            res.status
        );
    }
    for started in ["res-w0", "res-w1"] {
        assert!(
            matches!(
                st.reservations[started].status,
                ReservationStatus::Settled { actual: 5, .. }
            ),
            "{started} must settle: {:?}",
            st.reservations[started].status
        );
    }
    for unstarted in ["res-w2", "res-w3"] {
        assert!(
            matches!(
                st.reservations[unstarted].status,
                ReservationStatus::Released { amount: 20 }
            ),
            "{unstarted} must be released: {:?}",
            st.reservations[unstarted].status
        );
    }
}

#[test]
fn fault_partial_dispatch_failure_releases_undispatched_and_holds_dispatched() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("partial_disp.db");
    let mut store = SqliteStore::open(&db).unwrap();
    let mut ts = 100u64;
    let mut tick = || {
        ts += 10;
        ts
    };
    let run_id = "run_partial_disp";
    store
        .execute_command(
            run_id,
            Some("init"),
            tick(),
            CoreCmd::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: "units".into(),
                    is_real_currency: false,
                    initial: 100,
                }],
            },
        )
        .unwrap();
    for (tid, collision_key) in [("w1", None), ("w2", Some("disp-w2")), ("w3", None)] {
        store
            .execute_command(
                run_id,
                collision_key,
                tick(),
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
                tick(),
                CoreCmd::ReserveBudget {
                    reservation_id: format!("res-{tid}"),
                    task_id: tid.into(),
                    unit: "units".into(),
                    amount: 20,
                },
            )
            .unwrap();
    }

    // Dispatch w1 succeeds; w2 collides on idempotency key `disp-w2`; w2 & w3 must release.
    store
        .execute_command(
            run_id,
            Some("disp-w1"),
            tick(),
            CoreCmd::DispatchAttempt {
                task_id: "w1".into(),
                attempt_id: "att-w1".into(),
                reservation_id: "res-w1".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap();
    let err = store
        .execute_command(
            run_id,
            Some("disp-w2"),
            tick(),
            CoreCmd::DispatchAttempt {
                task_id: "w2".into(),
                attempt_id: "att-w2".into(),
                reservation_id: "res-w2".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        axon_store::StoreError::IdempotencyConflict { .. }
    ));
    for pending in ["res-w2", "res-w3"] {
        store
            .execute_command(
                run_id,
                Some(&format!("rel-{pending}")),
                tick(),
                CoreCmd::ReleaseBudget {
                    reservation_id: pending.into(),
                    reason: "partial dispatch aborted".into(),
                },
            )
            .unwrap();
    }
    store.checkpoint_wal().unwrap();
    drop(store);

    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
    assert_eq!(rv.budgets[0].reserved, 20);
    assert_eq!(rv.budgets[0].available, 80);
    assert_eq!(rv.budgets[0].settled, 0);
}

#[test]
fn fault_dependency_failure_skips_transitive_downstream_in_multi_wave_dag() {
    struct FailW0;
    impl SwarmControl for FailW0 {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(4)
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            let ok = stage != "w0";
            Ok(RunOutcome {
                passed: ok,
                exit_code: Some(if ok { 0 } else { 1 }),
                tests_run: 1,
                tests_passed: u32::from(ok),
                tests_failed: u32::from(!ok),
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    // 3 waves, 6 nodes: w0 (fail), w1 (ok peer) -> w2(w0), w3(w0), w4(w1) -> w5(w2, w4).
    let workers = vec![
        worker_for(
            "w0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w1",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
        worker_for(
            "w2",
            &["w0"],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
        worker_for(
            "w3",
            &["w0"],
            "src/f3.mjs",
            "export const f3 = 4;\n",
            "test/f3.test.mjs",
        ),
        worker_for(
            "w4",
            &["w1"],
            "src/f4.mjs",
            "export const f4 = 5;\n",
            "test/f4.test.mjs",
        ),
        worker_for(
            "w5",
            &["w2", "w4"],
            "src/f5.mjs",
            "export const f5 = 6;\n",
            "test/f5.test.mjs",
        ),
    ];
    let db = tmp.path().join("dep_fail.db");
    let rep = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        300,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &FailW0,
    )
    .unwrap();

    assert!(!rep.ok);
    assert!(rep.replay_ok);
    assert_eq!(rep.final_head, base);
    assert_eq!(rep.reserved_budget, 0);
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);
    let status_of = |id: &str| {
        rep.waves
            .iter()
            .flat_map(|w| w.workers.iter())
            .find(|w| w.task_id == id)
            .unwrap()
            .status
    };
    assert_eq!(status_of("w0"), DagWorkerStatus::Failed);
    // Wave 0 had w0 fail -> peer w1 rolled back atomically -> w4 skipped too, plus w2/w3/w5 skipped.
    for skipped in ["w2", "w3", "w4", "w5"] {
        assert_eq!(
            status_of(skipped),
            DagWorkerStatus::SkippedUpstreamFailed,
            "task={skipped}"
        );
    }
}

/// Targets Bug A: when `create_owned_worktree` collides on a pre-existing branch inside a wave,
/// all unstarted reservations must be released (zero Active holds) and created worktrees cleaned.
#[test]
fn fault_worktree_conflict_overlap_late_edit_and_setup_collision() {
    // (a) User dirty edit overlaps owned_files -> UserEditOverlap before any worktree or reserve.
    let tmp_a = TempDir::new().unwrap();
    let repo_a = tmp_a.path().join("repo");
    init_repo_with_user_files(&repo_a);
    let w_overlap = vec![worker_for(
        "ov",
        &[],
        "src/user_wip.mjs",
        "export const wip = 'overwrite';\n",
        "test/f0.test.mjs",
    )];
    let err_ov = run_controlled_dag(
        &repo_a,
        &tmp_a.path().join("patches"),
        &tmp_a.path().join("ov.db"),
        100,
        "units",
        &w_overlap,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &NoopOkControl,
    )
    .unwrap_err();
    assert!(matches!(err_ov, SwarmError::UserEditOverlap { .. }));
    assert_eq!(count_worktrees(&repo_a), 1);
    assert_user_files_exact(&repo_a);

    // (b) Late save during merge hook -> Conflict, patch preserved, user edit kept byte-for-byte.
    let tmp_b = TempDir::new().unwrap();
    let repo_b = tmp_b.path().join("repo");
    init_repo_with_user_files(&repo_b);
    let w_late = vec![worker_for(
        "late",
        &[],
        "src/f0.mjs",
        "export const f0 = 1;\n",
        "test/f0.test.mjs",
    )];
    let late_bytes = b"export const f0 = 'late-user-save';\n";
    let rep_late = run_controlled_dag(
        &repo_b,
        &tmp_b.path().join("patches"),
        &tmp_b.path().join("late.db"),
        100,
        "units",
        &w_late,
        &["test/joint.test.mjs".into()],
        Some(&|r| {
            fs::write(r.join("src/f0.mjs"), late_bytes).unwrap();
        }),
        None,
        &NoopOkControl,
    )
    .unwrap();
    assert!(!rep_late.ok);
    assert!(rep_late.replay_ok);
    assert_eq!(
        rep_late.waves[0].workers[0].status,
        DagWorkerStatus::Conflict
    );
    assert_eq!(fs::read(repo_b.join("src/f0.mjs")).unwrap(), late_bytes);
    assert_user_files_exact(&repo_b);

    // (c) Worktree setup collision (branch conflict during `create_owned_worktree` in `run_swarm_wave`).
    let tmp_c = TempDir::new().unwrap();
    let repo_c = tmp_c.path().join("repo");
    let base_c = init_repo_with_user_files(&repo_c);
    let db_c = tmp_c.path().join("collision.db");
    // Trigger `create_owned_worktree` failure by pointing a pre-existing directory/file at patch?
    // Better: make `run_swarm_wave` fail on worktree creation by passing a repo with a stale branch?
    // Because run_id is UUID, instead test via a read-only/invalid git config hook? Wait:
    // we can inject a `core.hooksPath`? No, worktree add uses `refs/heads/axon-swarm/<uuid>/<tid>`.
    // Instead make worker `t2` fail worktree creation deterministically via `owned_files` valid path
    // whose checkout hits an existing file/directory conflict, OR a fake `run_id`-independent conflict:
    // create a `.git/refs/heads/axon-dag` file so `git worktree add -b axon-dag/...` fails!
    fs::write(repo_c.join(".git/refs/heads/axon-dag"), "block-ref-dir\n").unwrap();
    let w_col = vec![
        worker_for(
            "c0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "c1",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
    ];
    let err_col = run_controlled_dag(
        &repo_c,
        &tmp_c.path().join("patches"),
        &db_c,
        100,
        "units",
        &w_col,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &NoopOkControl,
    )
    .unwrap_err();
    assert!(
        matches!(err_col, SwarmError::GitFailed { .. }),
        "err={err_col}"
    );
    assert_eq!(git(&repo_c, &["rev-parse", "HEAD"]), base_c);
    assert_eq!(count_worktrees(&repo_c), 1);
    assert_user_files_exact(&repo_c);
    let run_id = query_only_run_id(&db_c);
    let ro = SqliteStore::open_read_only(&db_c).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
    let evs = ro.load_events(&run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    for (rid, res) in &st.reservations {
        assert!(
            matches!(res.status, ReservationStatus::Released { amount: 20 }),
            "Bug A: reservation {rid} must be Released when worktree setup fails, got {:?}",
            res.status
        );
    }
}

#[test]
fn fault_post_merge_failure_rolls_back_and_preserves_user_files_byte_for_byte() {
    struct FailPostMerge;
    impl SwarmControl for FailPostMerge {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(2)
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            let ok = stage != "post-merge";
            Ok(RunOutcome {
                passed: ok,
                exit_code: Some(if ok { 0 } else { 1 }),
                tests_run: 2,
                tests_passed: if ok { 2 } else { 1 },
                tests_failed: u32::from(!ok),
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let workers = vec![
        worker_for(
            "p0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "p1",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
        worker_for(
            "p2",
            &["p0", "p1"],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
    ];
    let db = tmp.path().join("pm_fail.db");
    let rep = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &FailPostMerge,
    )
    .unwrap();

    assert!(!rep.ok);
    assert!(rep.rolled_back);
    assert!(rep.replay_ok);
    assert_eq!(rep.final_head, base);
    assert_eq!(rep.reserved_budget, 0);
    assert_eq!(rep.settled_budget, 10);
    assert_eq!(
        rep.waves[1].workers[0].status,
        DagWorkerStatus::SkippedUpstreamFailed
    );
    assert!(rep.artifacts.iter().any(|p| p.ends_with(".rollback.patch")));
    assert!(
        rep.artifacts
            .iter()
            .any(|p| p.ends_with("-rollback.diag.txt"))
    );
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);

    // Also confirm single-wave `run_swarm_wave` rejects overlapping edits cleanly.
    let err = run_swarm_wave(
        &repo,
        &tmp.path().join("patches2"),
        &tmp.path().join("wave_ov.db"),
        100,
        "units",
        &[worker_for(
            "x",
            &[],
            "src/user_wip.mjs",
            "x",
            "test/f0.test.mjs",
        )],
        &[],
        None,
    )
    .unwrap_err();
    assert!(matches!(err, SwarmError::UserEditOverlap { .. }));
    assert_user_files_exact(&repo);
}

struct NoopOkControl;
impl SwarmControl for NoopOkControl {
    fn parallelism(&self) -> Result<usize, SwarmError> {
        Ok(2)
    }
    fn verify(
        &self,
        _stage: &str,
        _repo: &Path,
        _tests: &[String],
        _cfg: &BenchConfig,
    ) -> Result<RunOutcome, SwarmError> {
        Ok(RunOutcome {
            passed: true,
            exit_code: Some(0),
            tests_run: 1,
            tests_passed: 1,
            tests_failed: 0,
            ..RunOutcome::default()
        })
    }
}

#[test]
fn fault_wave_post_merge_failure_honest_rollback_refusal_keeps_user_bytes() {
    struct EditUserDuringPostMerge {
        repo: std::path::PathBuf,
    }
    impl SwarmControl for EditUserDuringPostMerge {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(1)
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            if stage == "post-merge" {
                fs::write(self.repo.join("src/f0.mjs"), b"user-late-during-pm\n").unwrap();
                return Ok(RunOutcome {
                    passed: false,
                    exit_code: Some(1),
                    tests_run: 1,
                    tests_passed: 0,
                    tests_failed: 1,
                    ..RunOutcome::default()
                });
            }
            Ok(RunOutcome {
                passed: true,
                exit_code: Some(0),
                tests_run: 1,
                tests_passed: 1,
                tests_failed: 0,
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let ctrl = EditUserDuringPostMerge { repo: repo.clone() };
    let rep = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &tmp.path().join("rb_refuse.db"),
        100,
        "units",
        &[worker_for(
            "w0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        )],
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap();
    assert!(!rep.ok);
    assert!(!rep.rolled_back);
    assert!(rep.replay_ok);
    assert_ne!(rep.final_head, base);
    assert_eq!(
        rep.waves[0].workers[0].status,
        DagWorkerStatus::RollbackRefused
    );
    assert_eq!(
        rep.waves[0].workers[0].delivery_status,
        DeliveryStatus::Blocked
    );
    assert_eq!(rep.waves[0].workers[0].merge_status, MergeStatus::Applied);
    assert_eq!(
        fs::read(repo.join("src/f0.mjs")).unwrap(),
        b"user-late-during-pm\n"
    );
    assert_user_files_exact(&repo);
}

#[test]
fn fault_simultaneous_peer_ok_and_error_does_not_admit_later_worker() {
    struct SimultaneousPeerErr {
        barrier: Barrier,
    }
    impl SwarmControl for SimultaneousPeerErr {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(2)
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            if stage == "w0-ok" || stage == "w1-err" {
                self.barrier.wait();
            }
            if stage == "w1-err" {
                return Err(SwarmError::Invariant("simulated peer timeout".into()));
            }
            Ok(RunOutcome {
                passed: true,
                exit_code: Some(0),
                tests_run: 1,
                tests_passed: 1,
                tests_failed: 0,
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let workers = vec![
        worker_for(
            "w0-ok",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w1-err",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
        worker_for(
            "w2-later",
            &[],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
    ];
    let db = tmp.path().join("sim_peer_err.db");
    let ctrl = SimultaneousPeerErr {
        barrier: Barrier::new(2),
    };
    let err = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("simulated peer timeout"),
        "err={err}"
    );
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);

    let run_id = query_only_run_id(&db);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok, "rv={rv:?}");
    let evs = ro.load_events(&run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    assert!(
        matches!(
            st.reservations["res-w0-ok"].status,
            ReservationStatus::Settled { actual: 5, .. }
        ),
        "res-w0-ok must settle: {:?}",
        st.reservations["res-w0-ok"].status
    );
    assert!(
        matches!(
            st.reservations["res-w1-err"].status,
            ReservationStatus::UnknownPending { held: 20, .. }
        ),
        "res-w1-err must stay UnknownPending: {:?}",
        st.reservations["res-w1-err"].status
    );
    assert!(
        matches!(
            st.reservations["res-w2-later"].status,
            ReservationStatus::Released { amount: 20 }
        ),
        "res-w2-later must be Released: {:?}",
        st.reservations["res-w2-later"].status
    );
}

#[test]
fn fault_peer_error_finishing_during_cleanup_does_not_admit_later_worker() {
    struct LatePeerErrDuringCleanup {
        released: (Mutex<bool>, Condvar),
    }
    impl SwarmControl for LatePeerErrDuringCleanup {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            Ok(2)
        }
        fn activity(&self, _active: usize, started: usize) -> Result<(), SwarmError> {
            if started == 0 {
                let (lock, cvar) = &self.released;
                let mut done = lock.lock().unwrap();
                *done = true;
                cvar.notify_all();
            }
            Ok(())
        }
        fn verify(
            &self,
            stage: &str,
            _repo: &Path,
            _tests: &[String],
            _cfg: &BenchConfig,
        ) -> Result<RunOutcome, SwarmError> {
            if stage == "w1-err" {
                let (lock, cvar) = &self.released;
                let guard = lock.lock().unwrap();
                let (_guard, wait_res) = cvar
                    .wait_timeout_while(guard, Duration::from_secs(5), |done| !*done)
                    .unwrap();
                assert!(!wait_res.timed_out(), "timed out waiting for w0-ok drain");
                return Err(SwarmError::Invariant(
                    "late peer error during cleanup".into(),
                ));
            }
            Ok(RunOutcome {
                passed: true,
                exit_code: Some(0),
                tests_run: 1,
                tests_passed: 1,
                tests_failed: 0,
                ..RunOutcome::default()
            })
        }
    }

    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_repo_with_user_files(&repo);
    let workers = vec![
        worker_for(
            "w0-ok",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
        ),
        worker_for(
            "w1-err",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
        ),
        worker_for(
            "w2-later",
            &[],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
        ),
    ];
    let db = tmp.path().join("late_peer_err.db");
    let ctrl = LatePeerErrDuringCleanup {
        released: (Mutex::new(false), Condvar::new()),
    };
    let err = run_controlled_dag(
        &repo,
        &tmp.path().join("patches"),
        &db,
        200,
        "units",
        &workers,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &ctrl,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("late peer error during cleanup"),
        "err={err}"
    );
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_eq!(count_worktrees(&repo), 1);
    assert_user_files_exact(&repo);

    let run_id = query_only_run_id(&db);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok, "rv={rv:?}");
    let evs = ro.load_events(&run_id, 0).unwrap();
    let st = axon_core::replay_events(None, &evs).unwrap();
    assert!(
        matches!(
            st.reservations["res-w0-ok"].status,
            ReservationStatus::Settled { actual: 5, .. }
        ),
        "res-w0-ok must settle: {:?}",
        st.reservations["res-w0-ok"].status
    );
    assert!(
        matches!(
            st.reservations["res-w1-err"].status,
            ReservationStatus::UnknownPending { held: 20, .. }
        ),
        "res-w1-err must stay UnknownPending: {:?}",
        st.reservations["res-w1-err"].status
    );
    assert!(
        matches!(
            st.reservations["res-w2-later"].status,
            ReservationStatus::Released { amount: 20 }
        ),
        "res-w2-later must be Released: {:?}",
        st.reservations["res-w2-later"].status
    );
}
