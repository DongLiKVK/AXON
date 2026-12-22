//! Concurrent multi-worker DAG orchestrator backed by `SqliteStore` and real `node --test`.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;

use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use uuid::Uuid;

use crate::dag::{DagTaskSpec, SwarmDag, SwarmError, verify_diff_within_ownership};
use crate::worktree::{
    SwarmMergeOutcome, capture_changed_files, check_no_user_edit_overlap, commit_all,
    create_worktree, head_commit, init_temp_git_repo, merge_branch_safely, preserve_patch,
    remove_worktree, targeted_rollback,
};

/// Declarative work item executed by a single isolated worktree worker thread.
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    pub task: DagTaskSpec,
    /// File contents the worker writes inside its isolated worktree (relative path -> content).
    pub edits: Vec<(String, String)>,
    /// Test file paths (relative to repo root) run inside the isolated worktree before merge.
    pub unit_tests: Vec<String>,
    /// Cost settled once attempt completes.
    pub actual_cost: u64,
}

/// Summary of one worker's verified lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerOutcomeSummary {
    pub task_id: String,
    pub owned_files: Vec<String>,
    pub execution_status: ExecutionStatus,
    pub verification_status: VerificationStatus,
    pub merge_status: MergeStatus,
    pub delivery_status: DeliveryStatus,
    pub patch_path: Option<String>,
    pub settled: u64,
}

/// Output of executing a concurrent swarm wave against a real Git repository and WAL ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDemoReport {
    pub ok: bool,
    #[serde(rename = "run_id")]
    pub run_id: String,
    pub pre_swarm_head: String,
    pub final_head: String,
    pub post_merge_passed: bool,
    pub rolled_back: bool,
    pub user_wip_intact: bool,
    pub user_untracked_intact: bool,
    pub workers: Vec<WorkerOutcomeSummary>,
    pub budget_unit: String,
    pub initial_budget: u64,
    pub available_budget: u64,
    pub settled_budget: u64,
    pub reserved_budget: u64,
}

struct PreparedWorker {
    idx: usize,
    branch: String,
    changed_files: Vec<String>,
    verify_outcome: RunOutcome,
    ownership_err: Option<String>,
}

/// Execute a single concurrent wave of isolated worktree workers against `repo_dir`,
/// enforcing ownership, baseline-drift detection, post-merge verification, and safe targeted rollback.
#[allow(clippy::too_many_arguments)]
pub fn run_swarm_wave(
    repo_dir: &Path,
    patch_dir: &Path,
    db_path: &Path,
    initial_budget: u64,
    budget_unit: &str,
    workers: &[WorkerSpec],
    post_merge_tests: &[String],
    inject_before_merge: Option<&dyn Fn(&Path)>,
) -> Result<SwarmDemoReport, SwarmError> {
    let dag = SwarmDag {
        tasks: workers.iter().map(|w| w.task.clone()).collect(),
    };
    let waves = dag.validate()?;
    if waves.len() != 1 {
        return Err(SwarmError::Invariant(
            "run_swarm_wave expects a single concurrent wave without cross-task dependencies"
                .into(),
        ));
    }

    let mut all_owned = BTreeSet::new();
    for w in workers {
        all_owned.extend(w.task.owned_files.iter().cloned());
    }
    check_no_user_edit_overlap(repo_dir, &all_owned)?;

    let pre_swarm_head = head_commit(repo_dir)?;
    let run_id = format!("swarm_{}", Uuid::new_v4().simple());
    let mut store = SqliteStore::open(db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 50;
        ts
    };

    store.execute_command(
        &run_id,
        Some("init"),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: budget_unit.to_string(),
                is_real_currency: false,
                initial: initial_budget,
            }],
        },
    )?;

    // Create tasks, reserve budget, and dispatch all wave workers up front.
    for w in workers {
        let tid = &w.task.task_id;
        store.execute_command(
            &run_id,
            Some(&format!("create-{tid}")),
            next_ts(),
            Command::CreateTask {
                task_id: tid.clone(),
                title: w.task.title.clone(),
            },
        )?;
        store.execute_command(
            &run_id,
            Some(&format!("reserve-{tid}")),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: format!("res-{tid}"),
                task_id: tid.clone(),
                unit: budget_unit.to_string(),
                amount: w.task.reserve_amount,
            },
        )?;
        store.execute_command(
            &run_id,
            Some(&format!("dispatch-{tid}")),
            next_ts(),
            Command::DispatchAttempt {
                task_id: tid.clone(),
                attempt_id: format!("att-{tid}"),
                reservation_id: format!("res-{tid}"),
                baseline_commit: pre_swarm_head.clone(),
            },
        )?;
    }

    // Create isolated worktrees sequentially (avoiding concurrent `.git/index.lock` races on `worktree add`),
    // then edit + run `node --test` in parallel threads!
    let wt_parent = TempDir::new()?;
    let mut wt_paths: Vec<(PathBuf, String)> = Vec::with_capacity(workers.len());
    for w in workers {
        let branch = format!("axon-swarm/{}/{}", run_id, w.task.task_id);
        let wt_dir = wt_parent.path().join(format!("wt-{}", w.task.task_id));
        create_worktree(repo_dir, &wt_dir, &branch, &pre_swarm_head)?;
        wt_paths.push((wt_dir, branch));
    }

    let cfg = BenchConfig::default();
    let prepared: Vec<PreparedWorker> = thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers.len());
        for (idx, w) in workers.iter().enumerate() {
            let wt_dir = &wt_paths[idx].0;
            let branch = &wt_paths[idx].1;
            let base = &pre_swarm_head;
            let cfg_ref = &cfg;
            handles.push(s.spawn(move || -> Result<PreparedWorker, SwarmError> {
                for (rel, content) in &w.edits {
                    let abs = wt_dir.join(rel);
                    if let Some(parent) = abs.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    fs::write(&abs, content)?;
                }
                let _ = commit_all(
                    wt_dir,
                    &format!("swarm({}): candidate edits", w.task.task_id),
                )?;
                let changed_files = capture_changed_files(wt_dir, base, "HEAD")?;
                let ownership_err = verify_diff_within_ownership(
                    &w.task.task_id,
                    &changed_files,
                    &w.task.owned_files,
                )
                .err()
                .map(|e| e.to_string());
                let verify_outcome = run_repo_tests(wt_dir, &w.unit_tests, cfg_ref)?;
                Ok(PreparedWorker {
                    idx,
                    branch: branch.clone(),
                    changed_files,
                    verify_outcome,
                    ownership_err,
                })
            }));
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("worker thread panicked"))
            .collect::<Result<Vec<_>, SwarmError>>()
    })?;

    for (wt_dir, _) in &wt_paths {
        remove_worktree(repo_dir, wt_dir);
    }

    // Optional fault/drift injection right before merging.
    if let Some(hook) = inject_before_merge {
        hook(repo_dir);
    }

    let mut applied_workers: Vec<(usize, String, String)> = Vec::new(); // (idx, branch, merged_commit)
    let mut applied_owned_files: BTreeSet<String> = BTreeSet::new();
    let mut summaries = Vec::with_capacity(workers.len());
    let mut last_merged_commit = pre_swarm_head.clone();
    let mut any_failed_or_blocked = false;

    for p in &prepared {
        let w = &workers[p.idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let res_id = format!("res-{tid}");

        if let Some(err_msg) = &p.ownership_err {
            any_failed_or_blocked = true;
            let patch_path = patch_dir.join(format!("{tid}.patch"));
            preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path)?;
            store.execute_command(
                &run_id,
                Some(&format!("finish-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: ExecutionStatus::Failed,
                    summary: err_msg.clone(),
                },
            )?;
            store.execute_command(
                &run_id,
                Some(&format!("settle-{tid}")),
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id,
                    actual_amount: w.actual_cost,
                    note: Some("ownership violation".into()),
                },
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Failed,
                verification_status: VerificationStatus::NotRun,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Failed,
                patch_path: Some(patch_path.display().to_string()),
                settled: w.actual_cost,
            });
            continue;
        }

        store.execute_command(
            &run_id,
            Some(&format!("finish-{tid}")),
            next_ts(),
            Command::FinishExecution {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: ExecutionStatus::Succeeded,
                summary: format!("changed {} file(s)", p.changed_files.len()),
            },
        )?;

        let pre_ver_status = if p.verify_outcome.infra_error.is_none() && p.verify_outcome.passed {
            VerificationStatus::Passed
        } else {
            VerificationStatus::Failed
        };
        store.execute_command(
            &run_id,
            Some(&format!("verify-{tid}")),
            next_ts(),
            Command::RecordVerification {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                status: pre_ver_status,
                exit_code: p.verify_outcome.exit_code,
                tests_run: p.verify_outcome.tests_run,
                tests_failed: p.verify_outcome.tests_failed,
                summary: "isolated worktree node --test".into(),
            },
        )?;
        if pre_ver_status != VerificationStatus::Passed {
            any_failed_or_blocked = true;
            store.execute_command(
                &run_id,
                Some(&format!("settle-{tid}")),
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id,
                    actual_amount: w.actual_cost,
                    note: Some("pre-merge verification failed".into()),
                },
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Pending,
                patch_path: None,
                settled: w.actual_cost,
            });
            continue;
        }

        // Check baseline matches either pre_swarm_head (first merge) or our own previous merge commit.
        let observed = head_commit(repo_dir)?;
        let baseline_ok = observed == last_merged_commit;
        let patch_path = patch_dir.join(format!("{tid}.patch"));
        if !baseline_ok {
            any_failed_or_blocked = true;
            preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path)?;
            store.execute_command(
                &run_id,
                Some(&format!("baseline-{tid}")),
                next_ts(),
                Command::RecordBaselineCheck {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    observed_commit: observed,
                    clean: false,
                    reason: Some("main HEAD drifted before swarm merge".into()),
                },
            )?;
            store.execute_command(
                &run_id,
                Some(&format!("settle-{tid}")),
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id,
                    actual_amount: w.actual_cost,
                    note: Some("baseline drifted".into()),
                },
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                merge_status: MergeStatus::Drifted,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: Some(patch_path.display().to_string()),
                settled: w.actual_cost,
            });
            continue;
        }

        store.execute_command(
            &run_id,
            Some(&format!("baseline-{tid}")),
            next_ts(),
            Command::RecordBaselineCheck {
                task_id: tid.clone(),
                attempt_id: aid.clone(),
                observed_commit: pre_swarm_head.clone(),
                clean: true,
                reason: None,
            },
        )?;

        match merge_branch_safely(
            repo_dir,
            &pre_swarm_head,
            &last_merged_commit,
            &p.branch,
            &patch_path,
            &format!("merge(swarm): {tid}"),
        )? {
            SwarmMergeOutcome::Applied { merged_commit } => {
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Applied,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: None,
                        diagnostic: None,
                    },
                )?;
                last_merged_commit = merged_commit.clone();
                applied_owned_files.extend(w.task.owned_files.iter().cloned());
                applied_workers.push((p.idx, p.branch.clone(), merged_commit));
            }
            SwarmMergeOutcome::Drifted {
                patch_path: pp,
                diagnostic,
                ..
            } => {
                any_failed_or_blocked = true;
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Drifted,
                        merged_commit: None,
                        patch_path: Some(pp.clone()),
                        diagnostic: Some(diagnostic),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("settle-{tid}")),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id,
                        actual_amount: w.actual_cost,
                        note: Some("baseline drifted during CAS merge".into()),
                    },
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Drifted,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: w.actual_cost,
                });
            }
            SwarmMergeOutcome::Conflict {
                patch_path: pp,
                diagnostic,
            } => {
                any_failed_or_blocked = true;
                store.execute_command(
                    &run_id,
                    Some(&format!("merge-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: MergeStatus::Conflict,
                        merged_commit: None,
                        patch_path: Some(pp.clone()),
                        diagnostic: Some(diagnostic),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("settle-{tid}")),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id,
                        actual_amount: w.actual_cost,
                        note: Some("merge conflict".into()),
                    },
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Conflict,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: w.actual_cost,
                });
            }
        }
    }

    // Run combined post-merge verification over all applied workers.
    let mut rolled_back = false;
    let mut post_merge_passed = false;
    if !applied_workers.is_empty() {
        let pm = run_repo_tests(repo_dir, post_merge_tests, &cfg)?;
        post_merge_passed = pm.infra_error.is_none() && pm.passed;

        if post_merge_passed && !any_failed_or_blocked {
            for (idx, _branch, _mc) in &applied_workers {
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let aid = format!("att-{tid}");
                let res_id = format!("res-{tid}");
                store.execute_command(
                    &run_id,
                    Some(&format!("pm-{tid}")),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: VerificationStatus::Passed,
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: "combined post-merge suite passed".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("deliver-{tid}")),
                    next_ts(),
                    Command::RecordDelivery {
                        task_id: tid.clone(),
                        attempt_id: aid,
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("settle-{tid}")),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id,
                        actual_amount: w.actual_cost,
                        note: Some("delivered".into()),
                    },
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Applied,
                    delivery_status: DeliveryStatus::Delivered,
                    patch_path: None,
                    settled: w.actual_cost,
                });
            }
        } else {
            // Preserve forensic patches and perform non-destructive targeted rollback of swarm-owned files only.
            for (idx, branch, _mc) in &applied_workers {
                let tid = &workers[*idx].task.task_id;
                preserve_patch(
                    repo_dir,
                    &pre_swarm_head,
                    branch,
                    &patch_dir.join(format!("{tid}.rollback.patch")),
                )?;
            }
            targeted_rollback(
                repo_dir,
                &pre_swarm_head,
                &last_merged_commit,
                &applied_owned_files,
            )?;
            rolled_back = true;
            for (idx, _branch, mc) in &applied_workers {
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let aid = format!("att-{tid}");
                let res_id = format!("res-{tid}");
                let pp = patch_dir.join(format!("{tid}.rollback.patch"));
                store.execute_command(
                    &run_id,
                    Some(&format!("pm-{tid}")),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: tid.clone(),
                        attempt_id: aid.clone(),
                        status: if post_merge_passed {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: "post-merge regression triggered targeted rollback".into(),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("rb-{tid}")),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        status: MergeStatus::RolledBack,
                        merged_commit: Some(mc.clone()),
                        patch_path: Some(pp.display().to_string()),
                        diagnostic: Some(
                            "targeted rollback restored swarm-owned files only".into(),
                        ),
                    },
                )?;
                store.execute_command(
                    &run_id,
                    Some(&format!("settle-{tid}")),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id,
                        actual_amount: w.actual_cost,
                        note: Some("rolled back".into()),
                    },
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::RolledBack,
                    delivery_status: DeliveryStatus::RolledBack,
                    patch_path: Some(pp.display().to_string()),
                    settled: w.actual_cost,
                });
            }
        }
    }

    store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;
    let verify = store.replay_verify(&run_id)?;
    let acct = &verify.budgets[0];
    let final_head = head_commit(repo_dir)?;
    summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));

    Ok(SwarmDemoReport {
        ok: verify.ok && !rolled_back && !any_failed_or_blocked && post_merge_passed,
        run_id,
        pre_swarm_head,
        final_head,
        post_merge_passed,
        rolled_back,
        user_wip_intact: true,
        user_untracked_intact: true,
        workers: summaries,
        budget_unit: acct.unit.clone(),
        initial_budget: acct.initial,
        available_budget: acct.available,
        settled_budget: acct.settled,
        reserved_budget: acct.reserved,
    })
}

/// Self-contained 2-worker concurrent delivery demo with uncommitted tracked & untracked user files.
pub fn run_concurrent_demo(db_path: &Path) -> Result<SwarmDemoReport, SwarmError> {
    let sandbox = TempDir::new()?;
    let repo = sandbox.path().join("repo");
    fs::create_dir_all(repo.join("src"))?;
    fs::create_dir_all(repo.join("test"))?;
    init_temp_git_repo(&repo)?;

    fs::write(
        repo.join("src/alpha.mjs"),
        "export function alpha(x) { return x - 1 }\n",
    )?;
    fs::write(
        repo.join("src/beta.mjs"),
        "export function beta(x) { return x + 1 }\n",
    )?;
    fs::write(
        repo.join("src/user_wip.mjs"),
        "export const wip = 'committed'\n",
    )?;
    fs::write(
        repo.join("test/alpha.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\ntest('alpha doubles', () => assert.equal(alpha(4), 8))\n",
    )?;
    fs::write(
        repo.join("test/beta.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { beta } from '../src/beta.mjs'\ntest('beta triples', () => assert.equal(beta(4), 12))\n",
    )?;
    fs::write(
        repo.join("test/integration.test.mjs"),
        "import test from 'node:test'\nimport assert from 'node:assert/strict'\nimport { alpha } from '../src/alpha.mjs'\nimport { beta } from '../src/beta.mjs'\ntest('alpha + beta', () => assert.equal(alpha(4) + beta(4), 20))\n",
    )?;
    let _ = commit_all(&repo, "chore: initial multi-worker demo repo")?;

    // Uncommitted tracked user edit + untracked user note (must remain byte-for-byte intact!).
    let wip_expected = "export const wip = 'user-unsaved-edit'\n";
    let note_expected = "user notes must never be lost\n";
    fs::write(repo.join("src/user_wip.mjs"), wip_expected)?;
    fs::write(repo.join("USER_NOTES.txt"), note_expected)?;

    let workers = vec![
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-alpha".into(),
                title: "Fix alpha()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/alpha.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/alpha.mjs".into(),
                "export function alpha(x) { return x * 2 }\n".into(),
            )],
            unit_tests: vec!["test/alpha.test.mjs".into()],
            actual_cost: 11,
        },
        WorkerSpec {
            task: DagTaskSpec {
                task_id: "worker-beta".into(),
                title: "Fix beta()".into(),
                depends_on: vec![],
                owned_files: BTreeSet::from(["src/beta.mjs".into()]),
                budget_unit: "demo_logical_units".into(),
                reserve_amount: 20,
            },
            edits: vec![(
                "src/beta.mjs".into(),
                "export function beta(x) { return x * 3 }\n".into(),
            )],
            unit_tests: vec!["test/beta.test.mjs".into()],
            actual_cost: 13,
        },
    ];

    let patch_dir = sandbox.path().join("patches");
    let mut report = run_swarm_wave(
        &repo,
        &patch_dir,
        db_path,
        100,
        "demo_logical_units",
        &workers,
        &[
            "test/alpha.test.mjs".into(),
            "test/beta.test.mjs".into(),
            "test/integration.test.mjs".into(),
        ],
        None,
    )?;

    report.user_wip_intact = fs::read_to_string(repo.join("src/user_wip.mjs"))? == wip_expected;
    report.user_untracked_intact =
        fs::read_to_string(repo.join("USER_NOTES.txt"))? == note_expected;
    report.ok = report.ok && report.user_wip_intact && report.user_untracked_intact;
    Ok(report)
}

fn run_repo_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, SwarmError> {
    let mut code = std::collections::BTreeMap::new();
    let src_dir = repo_dir.join("src");
    if src_dir.is_dir() {
        for entry in fs::read_dir(&src_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                let rel = format!("src/{}", entry.file_name().to_string_lossy());
                code.insert(rel, fs::read_to_string(&path)?);
            }
        }
    }
    let mut tests = std::collections::BTreeMap::new();
    for rel in test_files {
        let abs = repo_dir.join(rel);
        tests.insert(rel.clone(), fs::read_to_string(&abs)?);
    }
    Ok(run_task_variant(&code, &tests, cfg))
}
