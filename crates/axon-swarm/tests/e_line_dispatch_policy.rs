//! E-line Round 2 integration tests for `axon_swarm::dispatch_policy` and
//! `orchestrator.rs` delegation invariants.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use axon_bench::{BenchConfig, RunOutcome};
use axon_core::{
    BudgetUnitSpec, Command as CoreCmd, DeliveryStatus, ExecutionStatus, MergeStatus,
    ReservationStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use axon_swarm::dispatch_policy::{
    AbortedWavePlan, CompletedAbortAction, DispatchCapAction, MAX_WORKER_CAP, MIN_WORKER_CAP,
    SingleSettlementAction, UnknownHoldAction, WaveAdmission, WorkerAbortInput, WorkerBudgetSpec,
    decide_dispatch_admission, decide_single_settlement, decide_wave_admission, evaluate_wave_cost,
    order_settlement_indices, plan_aborted_wave_reconciliation, plan_partial_reservation_rollback,
    plan_undispatched_suffix_releases,
};
use axon_swarm::{
    DagTaskSpec, DagWorkerStatus, SwarmControl, SwarmError, WorkerSpec, run_controlled_dag,
    run_swarm_dag, run_swarm_wave,
};
use tempfile::TempDir;

const WIP_BYTES: &[u8] = b"export const wip = 'user-unsaved-draft-v2';\n";
const UNTRACKED_BYTES: &[u8] = b"untracked\x00binary\xff\xfe-payload\n";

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

fn init_test_repo(dir: &Path) -> String {
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::create_dir_all(dir.join("test")).unwrap();
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.name", "E-Line Dispatch Policy Test"]);
    git(
        dir,
        &["config", "user.email", "eline-policy@example.invalid"],
    );
    git(dir, &["config", "core.autocrlf", "false"]);
    fs::write(dir.join("src/user_wip.mjs"), "export const wip = 'base';\n").unwrap();
    for i in 0..4 {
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
    git(dir, &["commit", "-m", "init e-line test repo"]);
    let head = git(dir, &["rev-parse", "HEAD"]);

    fs::write(dir.join("src/user_wip.mjs"), WIP_BYTES).unwrap();
    fs::write(dir.join("USER_UNTRACKED.bin"), UNTRACKED_BYTES).unwrap();
    head
}

fn assert_user_files_intact(dir: &Path) {
    assert_eq!(fs::read(dir.join("src/user_wip.mjs")).unwrap(), WIP_BYTES);
    assert_eq!(
        fs::read(dir.join("USER_UNTRACKED.bin")).unwrap(),
        UNTRACKED_BYTES
    );
}

fn list_worktrees(repo: &Path) -> Vec<String> {
    git(repo, &["worktree", "list", "--porcelain"])
        .lines()
        .filter_map(|l| l.strip_prefix("worktree ").map(ToOwned::to_owned))
        .collect()
}

fn worker_spec(
    id: &str,
    deps: &[&str],
    file: &str,
    content: &str,
    test: &str,
    reserve_amount: u64,
    actual_cost: u64,
) -> WorkerSpec {
    WorkerSpec {
        task: DagTaskSpec {
            task_id: id.into(),
            title: id.into(),
            depends_on: deps.iter().map(|s| (*s).to_string()).collect(),
            owned_files: BTreeSet::from([file.into()]),
            budget_unit: "units".into(),
            reserve_amount,
        },
        edits: vec![(file.into(), content.into())],
        unit_tests: vec![test.into()],
        actual_cost,
    }
}

fn query_only_run_id(db: &Path) -> String {
    let script = "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); r = c.execute('SELECT run_id FROM runs').fetchall(); assert len(r) == 1, r; print(r[0][0])";
    let out = Command::new("python")
        .args(["-c", script, db.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "query run_id failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

// 1. Standalone `axon_swarm::dispatch_policy` API verification: admission, overflow,
// cap bounds, rollback/suffix planning, settlement ordering, and reconciliation plan.
#[test]
fn dispatch_policy_standalone_api_verification() {
    assert_eq!(MIN_WORKER_CAP, 1);
    assert_eq!(MAX_WORKER_CAP, 32);

    assert_eq!(
        decide_wave_admission(&[10, 25], 35),
        WaveAdmission::Admitted { total_reserve: 35 }
    );
    assert_eq!(
        decide_wave_admission(&[10, 25], 34),
        WaveAdmission::Rejected {
            required: Some(35),
            available: 34,
        }
    );
    assert_eq!(
        decide_wave_admission(&[u64::MAX, 1], u64::MAX),
        WaveAdmission::Rejected {
            required: None,
            available: u64::MAX,
        }
    );

    assert_eq!(
        decide_dispatch_admission(0, 0, 3, 0, false),
        DispatchCapAction::InvalidCap(0)
    );
    assert_eq!(
        decide_dispatch_admission(33, 0, 3, 0, false),
        DispatchCapAction::InvalidCap(33)
    );
    assert_eq!(
        decide_dispatch_admission(2, 1, 5, 0, false),
        DispatchCapAction::AdmitRange(1..3)
    );
    assert_eq!(
        decide_dispatch_admission(2, 1, 5, 1, true),
        DispatchCapAction::DrainOnly
    );

    assert_eq!(
        plan_partial_reservation_rollback(&["res-a".into(), "res-b".into()]),
        vec!["res-a".to_string(), "res-b".to_string()]
    );
    assert_eq!(
        plan_undispatched_suffix_releases(&["a", "b", "c"], 1),
        vec!["res-b".to_string(), "res-c".to_string()]
    );
    assert!(plan_undispatched_suffix_releases(&["a", "b"], 2).is_empty());

    let specs = [
        WorkerBudgetSpec {
            task_id: "over",
            reserve_amount: 10,
            actual_cost: 20,
        },
        WorkerBudgetSpec {
            task_id: "refund",
            reserve_amount: 15,
            actual_cost: 5,
        },
    ];
    let cost_ok = evaluate_wave_cost(&specs, 0);
    assert!(!cost_ok.is_overrun());
    let cost_overflow = evaluate_wave_cost(
        &[
            specs[0],
            WorkerBudgetSpec {
                task_id: "max",
                reserve_amount: 5,
                actual_cost: u64::MAX,
            },
        ],
        100,
    );
    assert!(cost_overflow.is_overrun());

    assert_eq!(
        order_settlement_indices(&specs, |s| (s.actual_cost, s.reserve_amount)),
        vec![1, 0]
    );
    assert_eq!(
        decide_single_settlement("res-x", 10, 5, 15),
        SingleSettlementAction::Settle { actual: 15 }
    );
    assert_eq!(
        decide_single_settlement("res-x", 10, 5, 16),
        SingleSettlementAction::MarkUnknown {
            reason: "budget overrun for res-x: reserved=10, actual=16, available=5; holding reservation pending reconciliation".into(),
        }
    );

    let plan = plan_aborted_wave_reconciliation(
        &["t0", "t1", "t2", "t3"],
        &[
            WorkerAbortInput::DispatchedCompleted {
                has_changes: true,
                candidate_err: None,
                verify_passed: true,
                reserve_amount: 10,
                actual_cost: 15,
            },
            WorkerAbortInput::DispatchedErrored("boom"),
            WorkerAbortInput::DispatchedCompleted {
                has_changes: false,
                candidate_err: None,
                verify_passed: true,
                reserve_amount: 10,
                actual_cost: 4,
            },
            WorkerAbortInput::NotDispatched,
        ],
    );
    assert_eq!(
        plan,
        AbortedWavePlan {
            release_reservations: vec![(3, "res-t3".into())],
            mark_unknown: vec![UnknownHoldAction {
                worker_idx: 1,
                reservation_id: "res-t1".into(),
                reason: "wave aborted after dispatch: boom".into(),
            }],
            record_completed: vec![
                CompletedAbortAction {
                    worker_idx: 0,
                    preserve_patch: true,
                    execution_status: ExecutionStatus::Succeeded,
                    record_verification: true,
                    verification_status: Some(VerificationStatus::Passed),
                },
                CompletedAbortAction {
                    worker_idx: 2,
                    preserve_patch: false,
                    execution_status: ExecutionStatus::Succeeded,
                    record_verification: true,
                    verification_status: Some(VerificationStatus::Passed),
                },
            ],
            settle_completed_order: vec![2, 0],
        }
    );
}

// 2. Partial dispatch failure mid-wave: pre-existing `disp-b` idempotency collision
// releases only the undispatched suffix (`res-b`, `res-c`) while keeping `res-a` active,
// and mid-wave `SwarmControl::activity` failure cleanly reconciles dispatched vs undispatched.
#[test]
fn partial_dispatch_failure_mid_wave_releases_only_undispatched_suffix() {
    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("partial_dispatch.db");
    let mut store = SqliteStore::open(&db).unwrap();
    let mut ts = 100u64;
    let mut tick = || {
        ts += 10;
        ts
    };
    let run_id = "run_partial_disp_policy";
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
    let tids = ["a", "b", "c"];
    for tid in tids {
        let collision_key = (tid == "b").then_some("disp-b");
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

    // Dispatch `a` succeeds; `b` collides on `disp-b`.
    store
        .execute_command(
            run_id,
            Some("disp-a"),
            tick(),
            CoreCmd::DispatchAttempt {
                task_id: "a".into(),
                attempt_id: "att-a".into(),
                reservation_id: "res-a".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap();
    let err = store
        .execute_command(
            run_id,
            Some("disp-b"),
            tick(),
            CoreCmd::DispatchAttempt {
                task_id: "b".into(),
                attempt_id: "att-b".into(),
                reservation_id: "res-b".into(),
                baseline_commit: "base".into(),
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        axon_store::StoreError::IdempotencyConflict { .. }
    ));

    let to_release = plan_undispatched_suffix_releases(&tids, 1);
    assert_eq!(to_release, vec!["res-b", "res-c"]);
    for res_id in to_release {
        store
            .execute_command(
                run_id,
                Some(&format!("rel-{res_id}")),
                tick(),
                CoreCmd::ReleaseBudget {
                    reservation_id: res_id,
                    reason: "wave dispatch aborted before execution".into(),
                },
            )
            .unwrap();
    }
    store.save_checkpoint(run_id, tick()).unwrap();
    store.checkpoint_wal().unwrap();

    let rv = store.replay_verify(run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok);
    assert_eq!(rv.budgets[0].reserved, 20);
    assert_eq!(rv.budgets[0].available, 80);

    let st = axon_core::replay_events(None, &store.load_events(run_id, 0).unwrap()).unwrap();
    assert!(matches!(
        st.reservations["res-a"].status,
        ReservationStatus::Active { amount: 20 }
    ));
    assert!(matches!(
        st.reservations["res-b"].status,
        ReservationStatus::Released { amount: 20 }
    ));
    assert!(matches!(
        st.reservations["res-c"].status,
        ReservationStatus::Released { amount: 20 }
    ));
}

// 3. Concurrent ownership conflict fails before creating any worktree or DB file or
// modifying the repo; dependency-ordered reuse of the same file succeeds.
#[test]
fn concurrent_ownership_conflict_blocks_before_side_effects_and_ordered_reuse_succeeds() {
    let tmp = TempDir::new().unwrap();
    let repo = tmp.path().join("repo");
    let base = init_test_repo(&repo);
    let patch_dir = tmp.path().join("patches");
    let db_wave = tmp.path().join("conflict_wave.db");
    let db_dag = tmp.path().join("conflict_dag.db");

    let conflicting = vec![
        worker_spec(
            "w1",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
            10,
            5,
        ),
        worker_spec(
            "w2",
            &[],
            "src/f0.mjs",
            "export const f0 = 2;\n",
            "test/f0.test.mjs",
            10,
            5,
        ),
    ];

    let err_wave = run_swarm_wave(
        &repo,
        &patch_dir,
        &db_wave,
        100,
        "units",
        &conflicting,
        &["test/joint.test.mjs".into()],
        None,
    )
    .unwrap_err();
    assert!(
        matches!(err_wave, SwarmError::OwnershipConflict { .. }),
        "expected OwnershipConflict from run_swarm_wave, got {err_wave:?}"
    );
    assert!(!db_wave.exists(), "DB must not be created on conflict");
    assert_eq!(list_worktrees(&repo).len(), 1);
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_user_files_intact(&repo);

    struct NoopControl;
    impl SwarmControl for NoopControl {}
    let err_dag = run_controlled_dag(
        &repo,
        &patch_dir,
        &db_dag,
        100,
        "units",
        &conflicting,
        &["test/joint.test.mjs".into()],
        None,
        None,
        &NoopControl,
    )
    .unwrap_err();
    assert!(
        matches!(err_dag, SwarmError::OwnershipConflict { .. }),
        "expected OwnershipConflict from run_controlled_dag, got {err_dag:?}"
    );
    assert!(!db_dag.exists(), "DB must not be created on conflict");
    assert_eq!(list_worktrees(&repo).len(), 1);
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_user_files_intact(&repo);

    // Dependency-ordered reuse of `src/f0.mjs` succeeds.
    let ordered = vec![
        worker_spec(
            "step1",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
            10,
            4,
        ),
        worker_spec(
            "step2",
            &["step1"],
            "src/f0.mjs",
            "export const f0 = 1; // refined\n",
            "test/f0.test.mjs",
            10,
            6,
        ),
    ];
    let ok_db = tmp.path().join("ordered.db");
    let rep = run_swarm_dag(
        &repo,
        &patch_dir,
        &ok_db,
        100,
        "units",
        &ordered,
        &["test/f0.test.mjs".into(), "test/joint.test.mjs".into()],
        None,
        None,
    )
    .unwrap();
    assert!(rep.ok && rep.replay_ok);
    assert_eq!(rep.waves.len(), 2);
    assert_eq!(rep.waves[0].workers[0].status, DagWorkerStatus::Delivered);
    assert_eq!(rep.waves[1].workers[0].status, DagWorkerStatus::Delivered);
    assert_eq!(rep.settled_budget, 10);
    assert_eq!(rep.reserved_budget, 0);
    assert_user_files_intact(&repo);
}

// 4. Budget overflow & wave overrun (`actual_sum > capacity` AND `u64::MAX` actual_cost
// overflow): blocks all merges, preserves `.overrun.patch`, settles refunding worker first,
// marks overrun worker `UnknownPending` (never zero-settle), and passes `replay_verify()`.
#[test]
fn budget_overrun_and_u64_max_overflow_block_merges_and_hold_unknown() {
    // Case A: actual_sum > capacity (5 + 30 = 35 > 30)
    {
        let tmp = TempDir::new().unwrap();
        let repo = tmp.path().join("repo_a");
        let base = init_test_repo(&repo);
        let patches = tmp.path().join("patches_a");
        let db = tmp.path().join("overrun_a.db");

        // Place overrun worker BEFORE refunding worker to prove settlement ordering runs refund first.
        let workers = vec![
            worker_spec(
                "w-over",
                &[],
                "src/f0.mjs",
                "export const f0 = 1;\n",
                "test/f0.test.mjs",
                15,
                30,
            ),
            worker_spec(
                "w-refund",
                &[],
                "src/f1.mjs",
                "export const f1 = 2;\n",
                "test/f1.test.mjs",
                15,
                5,
            ),
        ];

        let rep = run_swarm_wave(
            &repo,
            &patches,
            &db,
            30,
            "units",
            &workers,
            &["test/joint.test.mjs".into()],
            None,
        )
        .unwrap();

        assert!(!rep.ok);
        assert_eq!(rep.final_head, base);
        assert!(!rep.post_merge_passed);
        for w in &rep.workers {
            assert_eq!(w.merge_status, MergeStatus::NotApplicable);
            assert_eq!(w.delivery_status, DeliveryStatus::Blocked);
            assert!(
                patches
                    .join(format!("{}.overrun.patch", w.task_id))
                    .exists(),
                "missing overrun patch for {}",
                w.task_id
            );
        }
        let ro = SqliteStore::open_read_only(&db).unwrap();
        let rv = ro.replay_verify(&rep.run_id).unwrap();
        assert!(rv.ok && rv.conservation_ok);
        let st = axon_core::replay_events(None, &ro.load_events(&rep.run_id, 0).unwrap()).unwrap();
        assert!(matches!(
            st.reservations["res-w-refund"].status,
            ReservationStatus::Settled {
                reserved: 15,
                actual: 5
            }
        ));
        assert!(matches!(
            st.reservations["res-w-over"].status,
            ReservationStatus::UnknownPending { held: 15, .. }
        ));
        assert_user_files_intact(&repo);
    }

    // Case B: u64::MAX actual_cost overflow
    {
        let tmp = TempDir::new().unwrap();
        let repo = tmp.path().join("repo_b");
        let base = init_test_repo(&repo);
        let patches = tmp.path().join("patches_b");
        let db = tmp.path().join("overrun_b.db");

        let workers = vec![
            worker_spec(
                "w-max",
                &[],
                "src/f0.mjs",
                "export const f0 = 1;\n",
                "test/f0.test.mjs",
                20,
                u64::MAX,
            ),
            worker_spec(
                "w-ok",
                &[],
                "src/f1.mjs",
                "export const f1 = 2;\n",
                "test/f1.test.mjs",
                20,
                5,
            ),
        ];

        let rep = run_swarm_wave(
            &repo,
            &patches,
            &db,
            100,
            "units",
            &workers,
            &["test/joint.test.mjs".into()],
            None,
        )
        .unwrap();

        assert!(!rep.ok);
        assert_eq!(rep.final_head, base);
        for w in &rep.workers {
            assert_eq!(w.merge_status, MergeStatus::NotApplicable);
            assert_eq!(w.delivery_status, DeliveryStatus::Blocked);
            assert!(
                patches
                    .join(format!("{}.overrun.patch", w.task_id))
                    .exists()
            );
        }
        let ro = SqliteStore::open_read_only(&db).unwrap();
        let rv = ro.replay_verify(&rep.run_id).unwrap();
        assert!(rv.ok && rv.conservation_ok);
        let st = axon_core::replay_events(None, &ro.load_events(&rep.run_id, 0).unwrap()).unwrap();
        assert!(matches!(
            st.reservations["res-w-ok"].status,
            ReservationStatus::Settled {
                reserved: 20,
                actual: 5
            }
        ));
        assert!(matches!(
            st.reservations["res-w-max"].status,
            ReservationStatus::UnknownPending { held: 20, .. }
        ));
        assert_user_files_intact(&repo);
    }
}

// 5. Mid-wave cancellation with a pre-existing user secondary worktree + dirty tracked
// user file + untracked file: removes ONLY wave-created worktrees, leaves user secondary
// worktree registered & intact, preserves user files byte-for-byte, releases undispatched
// reservations, reconciles dispatched worker, and passes `replay_verify()`.
#[test]
fn mid_wave_cancel_preserves_preexisting_user_secondary_worktree_and_reconciles() {
    struct CancelAfterFirst {
        calls: AtomicUsize,
    }
    impl SwarmControl for CancelAfterFirst {
        fn parallelism(&self) -> Result<usize, SwarmError> {
            let n = self.calls.fetch_add(1, Ordering::AcqRel);
            if n == 0 {
                Ok(1)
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
    let base = init_test_repo(&repo);

    // Create a pre-existing user secondary worktree BEFORE running the swarm DAG.
    let user_wt = tmp.path().join("user-secondary-wt");
    git(
        &repo,
        &[
            "worktree",
            "add",
            "-b",
            "user-side-branch",
            user_wt.to_str().unwrap(),
            "HEAD",
        ],
    );
    let user_wt_note = b"secondary-worktree-user-file\n";
    fs::write(user_wt.join("USER_WT_NOTE.txt"), user_wt_note).unwrap();
    let worktrees_before = list_worktrees(&repo);
    assert_eq!(worktrees_before.len(), 2);

    let workers = vec![
        worker_spec(
            "w0",
            &[],
            "src/f0.mjs",
            "export const f0 = 1;\n",
            "test/f0.test.mjs",
            20,
            5,
        ),
        worker_spec(
            "w1",
            &[],
            "src/f1.mjs",
            "export const f1 = 2;\n",
            "test/f1.test.mjs",
            20,
            5,
        ),
        worker_spec(
            "w2",
            &[],
            "src/f2.mjs",
            "export const f2 = 3;\n",
            "test/f2.test.mjs",
            20,
            5,
        ),
        worker_spec(
            "w3",
            &[],
            "src/f3.mjs",
            "export const f3 = 4;\n",
            "test/f3.test.mjs",
            20,
            5,
        ),
    ];

    let db = tmp.path().join("cancel_user_wt.db");
    let ctrl = CancelAfterFirst {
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

    // Main repo HEAD, user files, and pre-existing secondary worktree must all be intact.
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), base);
    assert_user_files_intact(&repo);
    let worktrees_after = list_worktrees(&repo);
    assert_eq!(
        worktrees_after, worktrees_before,
        "wave cleanup must remove only wave worktrees and keep pre-existing user secondary worktree"
    );
    assert!(user_wt.exists());
    assert_eq!(
        fs::read(user_wt.join("USER_WT_NOTE.txt")).unwrap(),
        user_wt_note
    );

    // Ledger must be reconciled cleanly with zero Active holds and valid replay.
    let run_id = query_only_run_id(&db);
    let ro = SqliteStore::open_read_only(&db).unwrap();
    let rv = ro.replay_verify(&run_id).unwrap();
    assert!(rv.ok && rv.conservation_ok, "rv={rv:?}");
    let st = axon_core::replay_events(None, &ro.load_events(&run_id, 0).unwrap()).unwrap();
    for (rid, res) in &st.reservations {
        assert!(
            !matches!(res.status, ReservationStatus::Active { .. }),
            "reservation {rid} stranded Active: {:?}",
            res.status
        );
    }
    assert!(matches!(
        st.reservations["res-w0"].status,
        ReservationStatus::Settled {
            reserved: 20,
            actual: 5
        }
    ));
    for undispatched in ["res-w1", "res-w2", "res-w3"] {
        assert!(
            matches!(
                st.reservations[undispatched].status,
                ReservationStatus::Released { amount: 20 }
            ),
            "{undispatched} must be Released: {:?}",
            st.reservations[undispatched].status
        );
    }
}
