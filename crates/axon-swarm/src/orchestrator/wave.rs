use crate::dag::{DagTaskSpec, SwarmDag, SwarmError, norm_ci};
use crate::dispatch_policy::{
    WaveAdmission, decide_wave_admission, order_settlement_indices,
    plan_partial_reservation_rollback,
};
use crate::worktree::{
    SwarmMergeOutcome, capture_workspace_identity, check_no_user_edit_overlap, commit_all,
    head_commit, init_temp_git_repo, merge_branch_safely_with_identity, preserve_patch,
    targeted_rollback_with_identity,
};
use axon_bench::{BenchConfig, RunOutcome, run_task_variant};
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_store::SqliteStore;
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use tempfile::TempDir;
use uuid::Uuid;

use super::{
    DefaultControl, ReservedWave, SwarmDemoReport, WorkerOutcomeSummary, WorkerSpec,
    outcome_passed, settle_or_mark_unknown,
};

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
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
    let dag = SwarmDag {
        tasks: workers.iter().map(|w| w.task.clone()).collect(),
    };
    let waves = dag.validate()?;
    crate::guard::validate_writes(workers, post_merge_tests)?;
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

    let baseline_ws = capture_workspace_identity(repo_dir)?;
    let pre_swarm_head = baseline_ws.head.commit().to_string();
    let run_id = format!("swarm_{}", Uuid::new_v4().simple());
    let mut store = SqliteStore::open(db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 50;
        ts
    };

    let init_out = store.execute_command(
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
    let mut current_state = init_out.state;

    // Create all tasks up front before reserving budget so wave failure never leaves tasks running.
    for w in workers {
        let tid = &w.task.task_id;
        let out = store.execute_command(
            &run_id,
            Some(&format!("create-{tid}")),
            next_ts(),
            Command::CreateTask {
                task_id: tid.clone(),
                title: w.task.title.clone(),
            },
        )?;
        current_state = out.state;
    }

    let reserves: Vec<u64> = workers.iter().map(|w| w.task.reserve_amount).collect();
    let avail_before = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    if matches!(
        decide_wave_admission(&reserves, avail_before),
        WaveAdmission::Rejected { .. }
    ) {
        store.save_checkpoint(&run_id, next_ts())?;
        store.checkpoint_wal()?;
        let verify = store.replay_verify(&run_id)?;
        let acct = &verify.budgets[0];
        let summaries = workers
            .iter()
            .map(|w| WorkerOutcomeSummary {
                task_id: w.task.task_id.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::NotStarted,
                verification_status: VerificationStatus::NotRun,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: None,
                settled: 0,
            })
            .collect();
        return Ok(SwarmDemoReport {
            ok: false,
            run_id,
            pre_swarm_head: pre_swarm_head.clone(),
            final_head: pre_swarm_head,
            post_merge_passed: false,
            rolled_back: false,
            user_wip_intact: true,
            user_untracked_intact: true,
            workers: summaries,
            budget_unit: acct.unit.clone(),
            initial_budget: acct.initial,
            available_budget: acct.available,
            settled_budget: acct.settled,
            reserved_budget: acct.reserved,
        });
    }

    // Reserve all workers first; release every already-reserved hold if any reservation fails.
    let mut reserved_ids: Vec<String> = Vec::with_capacity(workers.len());
    for w in workers {
        let tid = &w.task.task_id;
        let res_id = format!("res-{tid}");
        match store.execute_command(
            &run_id,
            Some(&format!("reserve-{tid}")),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: res_id.clone(),
                task_id: tid.clone(),
                unit: budget_unit.to_string(),
                amount: w.task.reserve_amount,
            },
        ) {
            Ok(out) => {
                current_state = out.state;
                reserved_ids.push(res_id);
            }
            Err(err) => {
                for prev_res in plan_partial_reservation_rollback(&reserved_ids) {
                    let _ = store.execute_command(
                        &run_id,
                        Some(&format!("rel-{prev_res}")),
                        next_ts(),
                        Command::ReleaseBudget {
                            reservation_id: prev_res,
                            reason: "wave reservation aborted; compensating hold".into(),
                        },
                    );
                }
                let _ = store.save_checkpoint(&run_id, next_ts());
                let _ = store.checkpoint_wal();
                return Err(SwarmError::Store(err));
            }
        }
    }
    let worker_refs: Vec<_> = workers.iter().collect();
    let wave = ReservedWave {
        workers: &worker_refs,
        run_id: &run_id,
        baseline: &pre_swarm_head,
        index: None,
    };
    let wt_parent = TempDir::new()?;
    let cfg = BenchConfig::default();
    let prepared = wave.prepare_and_dispatch(
        repo_dir,
        wt_parent.path(),
        patch_dir,
        &mut store,
        &mut current_state,
        budget_unit,
        &mut next_ts,
        &DefaultControl,
        &cfg,
    )?;

    let available = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    if wave.cost(available).is_overrun() {
        fs::create_dir_all(patch_dir)?;
        let mut summaries = Vec::with_capacity(workers.len());
        for p in &prepared {
            let w = &workers[p.idx];
            let tid = &w.task.task_id;
            let aid = format!("att-{tid}");
            let patch_path = patch_dir.join(format!("{tid}.overrun.patch"));
            let _ = preserve_patch(repo_dir, &pre_swarm_head, &p.branch, &patch_path);
            let exec_status = if p.candidate_err.is_some() {
                ExecutionStatus::Failed
            } else {
                ExecutionStatus::Succeeded
            };
            let out = store.execute_command(
                &run_id,
                Some(&format!("finish-{tid}")),
                next_ts(),
                Command::FinishExecution {
                    task_id: tid.clone(),
                    attempt_id: aid.clone(),
                    status: exec_status,
                    summary: p.candidate_err.clone().unwrap_or_else(|| {
                        "wave aborted before merge due to budget overrun".into()
                    }),
                },
            )?;
            current_state = out.state;
            if exec_status == ExecutionStatus::Succeeded {
                let pre_ok = outcome_passed(&p.verify_outcome);
                let vout = store.execute_command(
                    &run_id,
                    Some(&format!("verify-{tid}")),
                    next_ts(),
                    Command::RecordVerification {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        status: if pre_ok {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: p.verify_outcome.exit_code,
                        tests_run: p.verify_outcome.tests_run,
                        tests_failed: p.verify_outcome.tests_failed,
                        summary: "isolated worktree node --test (not merged due to wave overrun)"
                            .into(),
                    },
                )?;
                current_state = vout.state;
            }
        }
        // Settle refunding/within-reserve workers first so surplus returns to available before checking overrun workers.
        let settle_indices = order_settlement_indices(&prepared, |p| {
            let w = &workers[p.idx];
            (w.actual_cost, w.task.reserve_amount)
        });
        for pos in settle_indices {
            let p = &prepared[pos];
            let w = &workers[p.idx];
            let tid = &w.task.task_id;
            let res_id = format!("res-{tid}");
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "wave overrun pre-merge compensation",
                &mut next_ts,
                &mut current_state,
            )?;
            let pre_ok = p.candidate_err.is_none() && outcome_passed(&p.verify_outcome);
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: if p.candidate_err.is_some() {
                    ExecutionStatus::Failed
                } else {
                    ExecutionStatus::Succeeded
                },
                verification_status: if p.candidate_err.is_some() {
                    VerificationStatus::NotRun
                } else if pre_ok {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: Some(
                    patch_dir
                        .join(format!("{tid}.overrun.patch"))
                        .display()
                        .to_string(),
                ),
                settled: settled_amt,
            });
        }
        store.save_checkpoint(&run_id, next_ts())?;
        store.checkpoint_wal()?;
        let verify = store.replay_verify(&run_id)?;
        let acct = &verify.budgets[0];
        let final_head = head_commit(repo_dir)?;
        summaries.sort_by(|a, b| a.task_id.cmp(&b.task_id));
        return Ok(SwarmDemoReport {
            ok: false,
            run_id,
            pre_swarm_head,
            final_head,
            post_merge_passed: false,
            rolled_back: false,
            user_wip_intact: true,
            user_untracked_intact: true,
            workers: summaries,
            budget_unit: acct.unit.clone(),
            initial_budget: acct.initial,
            available_budget: acct.available,
            settled_budget: acct.settled,
            reserved_budget: acct.reserved,
        });
    }

    // Optional fault/drift injection right before merging.
    if let Some(hook) = inject_before_merge {
        hook(repo_dir);
    }

    let mut applied_workers: Vec<(usize, String, String)> = Vec::new(); // (idx, branch, merged_commit)
    let mut applied_owned_files: BTreeSet<String> = BTreeSet::new();
    let mut summaries = Vec::with_capacity(workers.len());
    let mut last_merged_commit = pre_swarm_head.clone();
    let mut expected_ws = baseline_ws.clone();
    let mut any_failed_or_blocked = false;

    for p in &prepared {
        let w = &workers[p.idx];
        let tid = &w.task.task_id;
        let aid = format!("att-{tid}");
        let res_id = format!("res-{tid}");

        if let Some(err_msg) = &p.candidate_err {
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
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                err_msg,
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Failed,
                verification_status: VerificationStatus::NotRun,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Failed,
                patch_path: Some(patch_path.display().to_string()),
                settled: settled_amt,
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

        let pre_ver_status = if outcome_passed(&p.verify_outcome) {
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
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "pre-merge verification failed",
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                merge_status: MergeStatus::NotApplicable,
                delivery_status: DeliveryStatus::Pending,
                patch_path: None,
                settled: settled_amt,
            });
            continue;
        }

        // Check full workspace/branch identity matches either pre_swarm baseline or our own previous merge commit on the same branch/worktree.
        let observed_ws = capture_workspace_identity(repo_dir)?;
        let observed = observed_ws.head.commit().to_string();
        let baseline_ok = observed_ws == expected_ws;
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
                    reason: Some(format!(
                        "main workspace/branch drifted before swarm merge: expected=({}), observed=({})",
                        expected_ws.describe(),
                        observed_ws.describe()
                    )),
                },
            )?;
            let (settled_amt, _, _) = settle_or_mark_unknown(
                &mut store,
                &run_id,
                &res_id,
                budget_unit,
                w.task.reserve_amount,
                w.actual_cost,
                "baseline drifted",
                &mut next_ts,
                &mut current_state,
            )?;
            summaries.push(WorkerOutcomeSummary {
                task_id: tid.clone(),
                owned_files: w.task.owned_files.iter().cloned().collect(),
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                merge_status: MergeStatus::Drifted,
                delivery_status: DeliveryStatus::Blocked,
                patch_path: Some(patch_path.display().to_string()),
                settled: settled_amt,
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

        match merge_branch_safely_with_identity(
            repo_dir,
            &pre_swarm_head,
            &expected_ws,
            &p.branch,
            &patch_path,
            &format!("merge(swarm): {tid}"),
            None,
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
                expected_ws = baseline_ws.with_commit(merged_commit.clone());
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
                let (settled_amt, _, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "baseline drifted during CAS merge",
                    &mut next_ts,
                    &mut current_state,
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Drifted,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: settled_amt,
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
                let (settled_amt, _, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "merge conflict",
                    &mut next_ts,
                    &mut current_state,
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: MergeStatus::Conflict,
                    delivery_status: DeliveryStatus::Blocked,
                    patch_path: Some(pp),
                    settled: settled_amt,
                });
            }
        }
    }

    // Run combined post-merge verification over all applied workers.
    let mut rolled_back = false;
    let mut post_merge_passed = false;
    if !applied_workers.is_empty() {
        let (pm, pm_err_msg) = match run_repo_tests(repo_dir, post_merge_tests, &cfg) {
            Ok(outcome) => (outcome, None),
            Err(err) => (RunOutcome::default(), Some(err.to_string())),
        };
        post_merge_passed = pm_err_msg.is_none() && outcome_passed(&pm);

        if post_merge_passed && !any_failed_or_blocked {
            for (idx, _branch, _mc) in &applied_workers {
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let aid = format!("att-{tid}");
                let out = store.execute_command(
                    &run_id,
                    Some(&format!("pm-{tid}")),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: tid.clone(),
                        attempt_id: aid,
                        status: VerificationStatus::Passed,
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: "combined post-merge suite passed".into(),
                    },
                )?;
                current_state = out.state;
            }
            // Settle ALL applied workers (refunding first) BEFORE recording delivery on any worker.
            let order_indices = order_settlement_indices(&applied_workers, |(idx, _, _)| {
                let w = &workers[*idx];
                (w.actual_cost, w.task.reserve_amount)
            });
            let mut settled_map = std::collections::BTreeMap::new();
            let mut any_settle_unknown = false;
            for pos in order_indices {
                let (idx, _branch, _mc) = &applied_workers[pos];
                let w = &workers[*idx];
                let tid = &w.task.task_id;
                let res_id = format!("res-{tid}");
                let (amt, is_unk, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    "delivered",
                    &mut next_ts,
                    &mut current_state,
                )?;
                settled_map.insert(tid.clone(), amt);
                if is_unk {
                    any_settle_unknown = true;
                }
            }
            if any_settle_unknown {
                any_failed_or_blocked = true;
                for (idx, branch, _mc) in &applied_workers {
                    let tid = &workers[*idx].task.task_id;
                    let _ = preserve_patch(
                        repo_dir,
                        &pre_swarm_head,
                        branch,
                        &patch_dir.join(format!("{tid}.rollback.patch")),
                    );
                }
                let rb_ok = targeted_rollback_with_identity(
                    repo_dir,
                    &baseline_ws,
                    &last_merged_commit,
                    &applied_owned_files,
                )
                .is_ok();
                if rb_ok {
                    rolled_back = true;
                }
                for (idx, _branch, mc) in &applied_workers {
                    let w = &workers[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let pp = patch_dir.join(format!("{tid}.rollback.patch"));
                    if rb_ok {
                        let _ = store.execute_command(
                            &run_id,
                            Some(&format!("rb-{tid}")),
                            next_ts(),
                            Command::RecordMerge {
                                task_id: tid.clone(),
                                attempt_id: aid,
                                status: MergeStatus::RolledBack,
                                merged_commit: Some(mc.clone()),
                                patch_path: Some(pp.display().to_string()),
                                diagnostic: Some("settlement overrun rolled back wave".into()),
                            },
                        )?;
                    }
                    summaries.push(WorkerOutcomeSummary {
                        task_id: tid.clone(),
                        owned_files: w.task.owned_files.iter().cloned().collect(),
                        execution_status: ExecutionStatus::Succeeded,
                        verification_status: VerificationStatus::Passed,
                        merge_status: if rb_ok {
                            MergeStatus::RolledBack
                        } else {
                            MergeStatus::Applied
                        },
                        delivery_status: if rb_ok {
                            DeliveryStatus::RolledBack
                        } else {
                            DeliveryStatus::Blocked
                        },
                        patch_path: Some(pp.display().to_string()),
                        settled: settled_map.get(tid).copied().unwrap_or(0),
                    });
                }
            } else {
                for (idx, _branch, _mc) in &applied_workers {
                    let w = &workers[*idx];
                    let tid = &w.task.task_id;
                    let aid = format!("att-{tid}");
                    let _ = store.execute_command(
                        &run_id,
                        Some(&format!("deliver-{tid}")),
                        next_ts(),
                        Command::RecordDelivery {
                            task_id: tid.clone(),
                            attempt_id: aid,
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
            let rb_res = targeted_rollback_with_identity(
                repo_dir,
                &baseline_ws,
                &last_merged_commit,
                &applied_owned_files,
            );
            let rb_ok = rb_res.is_ok();
            let rb_err_msg = rb_res.err().map(|e| e.to_string());
            if rb_ok {
                rolled_back = true;
            } else {
                any_failed_or_blocked = true;
                let diag_file = patch_dir.join("wave-rollback-refused.diag.txt");
                let _ = fs::write(
                    &diag_file,
                    format!(
                        "wave rollback refused\nbaseline={pre_swarm_head}\nmerged={last_merged_commit}\npm_err={pm_err_msg:?}\nerr={rb_err_msg:?}\n"
                    ),
                );
            }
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
                        summary: match (&pm_err_msg, rb_ok) {
                            (Some(err), true) => format!(
                                "post-merge verifier error triggered targeted rollback: {err}"
                            ),
                            (Some(err), false) => format!(
                                "post-merge verifier error ({err}); rollback refused: {}",
                                rb_err_msg.as_deref().unwrap_or("unknown error")
                            ),
                            (None, true) => {
                                "post-merge regression triggered targeted rollback".into()
                            }
                            (None, false) => format!(
                                "post-merge regression rollback refused: {}",
                                rb_err_msg.as_deref().unwrap_or("unknown error")
                            ),
                        },
                    },
                )?;
                if rb_ok {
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
                            diagnostic: Some(match &pm_err_msg {
                                Some(err) => format!(
                                    "targeted rollback restored swarm-owned files only after post-merge verifier error: {err}"
                                ),
                                None => "targeted rollback restored swarm-owned files only".into(),
                            }),
                        },
                    )?;
                }
                let (settled_amt, _, _) = settle_or_mark_unknown(
                    &mut store,
                    &run_id,
                    &res_id,
                    budget_unit,
                    w.task.reserve_amount,
                    w.actual_cost,
                    if rb_ok {
                        "rolled back"
                    } else {
                        "rollback refused"
                    },
                    &mut next_ts,
                    &mut current_state,
                )?;
                summaries.push(WorkerOutcomeSummary {
                    task_id: tid.clone(),
                    owned_files: w.task.owned_files.iter().cloned().collect(),
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    merge_status: if rb_ok {
                        MergeStatus::RolledBack
                    } else {
                        MergeStatus::Applied
                    },
                    delivery_status: if rb_ok {
                        DeliveryStatus::RolledBack
                    } else {
                        DeliveryStatus::Blocked
                    },
                    patch_path: Some(pp.display().to_string()),
                    settled: settled_amt,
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
    axon_security::Operation::Swarm.check(axon_security::Level::L0)?;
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

pub(crate) fn run_repo_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, SwarmError> {
    let all_files = axon_bench::sandbox::node_inputs(repo_dir)?;
    let test_ci: BTreeSet<String> = test_files.iter().map(|t| norm_ci(t)).collect();
    let mut code = std::collections::BTreeMap::new();
    let mut tests = std::collections::BTreeMap::new();
    for (rel, content) in all_files {
        if test_ci.contains(&norm_ci(&rel)) {
            tests.insert(rel, content);
        } else {
            code.insert(rel, content);
        }
    }
    for rel in test_files {
        if !tests.keys().any(|k| norm_ci(k) == norm_ci(rel)) {
            return Err(SwarmError::Invariant(format!(
                "missing protected sandbox test {rel}"
            )));
        }
    }
    Ok(run_task_variant(&code, &tests, cfg))
}
