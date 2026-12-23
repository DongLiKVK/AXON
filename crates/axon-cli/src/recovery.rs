//! Recovery operations. The command entry point handles presentation and exit codes.

use std::path::PathBuf;

pub(super) struct RecoveryRequest {
    pub db: PathBuf,
    pub run_id: String,
    pub reclaim_now_ms: Option<u64>,
    pub reconcile: Option<String>,
    pub actual: Option<u64>,
    pub note: Option<String>,
    pub reverify_merge: Option<String>,
    pub rollback_merge: Option<String>,
    pub repo: Option<PathBuf>,
    pub now_ms: Option<u64>,
}

pub(super) struct RecoveryReport {
    pub overall_ok: bool,
    pub diag: axon_store::RecoveryDiagnosis,
    pub reclaim_report: Option<axon_store::ReclaimReport>,
    pub cleaned_worktrees: Vec<String>,
    pub worktree_diagnostics: Vec<axon_cli::git_ops::WorktreeCleanupRecord>,
    pub post_merge_action: Option<serde_json::Value>,
}

pub(super) fn recover(request: RecoveryRequest) -> Result<RecoveryReport, String> {
    let RecoveryRequest {
        db,
        run_id,
        reclaim_now_ms,
        reconcile,
        actual,
        note,
        reverify_merge,
        rollback_merge,
        repo,
        now_ms,
    } = request;
    let eff_now = now_ms.or(reclaim_now_ms).unwrap_or_else(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    });
    let mut reclaim_report = None;
    let mut cleaned_worktrees = Vec::new();
    let mut worktree_diagnostics = Vec::new();
    if let Some(rm_ms) = reclaim_now_ms {
        match axon_store::SqliteStore::open(&db).and_then(|mut s| {
            let r = s.reclaim_expired_leases(&run_id, rm_ms)?;
            let payloads = s.list_queue_payloads(&run_id).unwrap_or_default();
            let (cleaned, diags) = cleanup_recorded_worktrees(&mut s, &run_id, &payloads, rm_ms);
            let _ = s.checkpoint_wal();
            Ok((r, cleaned, diags))
        }) {
            Ok((r, cleaned, diags)) => {
                cleaned_worktrees = cleaned;
                worktree_diagnostics = diags;
                reclaim_report = Some(r);
            }
            Err(err) => {
                return Err(format!("axon recover reclaim error: {err}"));
            }
        }
    }
    if let Some(res_id) = reconcile {
        let Some(actual_amount) = actual else {
            return Err("axon recover error: --reconcile requires --actual <amount>".into());
        };
        if let Err(err) = axon_store::SqliteStore::open(&db).and_then(|mut s| {
            s.reconcile_unknown_and_close_queue(&run_id, &res_id, actual_amount, note, eff_now)?;
            let _ = s.checkpoint_wal();
            Ok(())
        }) {
            return Err(format!("axon recover reconcile error: {err}"));
        }
    }
    let mut post_merge_action: Option<serde_json::Value> = None;
    let mut action_failed = false;
    if let Some(ref task_id) = reverify_merge {
        match handle_reverify_merge(&db, &run_id, task_id, repo.as_deref(), eff_now) {
            Ok(val) => {
                if val.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
                    action_failed = true;
                }
                post_merge_action = Some(val);
            }
            Err(err) => {
                action_failed = true;
                post_merge_action = Some(serde_json::json!({
                    "action": "reverify_merge",
                    "taskId": task_id,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    if let Some(ref task_id) = rollback_merge {
        match handle_rollback_merge(&db, &run_id, task_id, repo.as_deref(), eff_now) {
            Ok(val) => {
                if val.get("ok").and_then(serde_json::Value::as_bool) != Some(true) {
                    action_failed = true;
                }
                post_merge_action = Some(val);
            }
            Err(err) => {
                action_failed = true;
                post_merge_action = Some(serde_json::json!({
                    "action": "rollback_merge",
                    "taskId": task_id,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    let diag = axon_store::SqliteStore::open_read_only(&db)
        .and_then(|s| s.diagnose_recovery(&db, &run_id, eff_now))
        .map_err(|err| format!("axon recover error: {err}"))?;
    Ok(RecoveryReport {
        overall_ok: diag.ok && !action_failed,
        diag,
        reclaim_report,
        cleaned_worktrees,
        worktree_diagnostics,
        post_merge_action,
    })
}

fn load_kernel_state_for_run(
    store: &axon_store::SqliteStore,
    run_id: &str,
) -> Result<axon_core::KernelState, String> {
    let cp = store
        .load_latest_checkpoint(run_id)
        .map_err(|e| format!("failed to load checkpoint: {e}"))?;
    let after = cp.as_ref().map_or(0, |c| c.last_seq);
    let evs = store
        .load_events(run_id, after)
        .map_err(|e| format!("failed to load events: {e}"))?;
    axon_core::replay_events(cp.as_ref(), &evs).map_err(|e| format!("failed to replay events: {e}"))
}

struct PendingMergeContext {
    repo_dir: PathBuf,
    baseline_ws: axon_cli::git_ops::WorkspaceIdentity,
    merged_commit: String,
    attempt_id: String,
    // A malformed test plan blocks re-verification, but not protected rollback.
    verification: Result<RecordedVerification, String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecordedVerification {
    test_files: Vec<String>,
    verifier: axon_cli::verifier::Verifier,
    timeout_ms: u64,
}

impl RecordedVerification {
    fn parse(applied: Option<&serde_json::Value>) -> Result<Self, String> {
        let record = applied
            .filter(|v| v.is_object())
            .ok_or("missing appliedMerge")?;
        let plan = <Self as serde::Deserialize>::deserialize(record).map_err(|e| e.to_string())?;
        if plan.test_files.is_empty() || plan.timeout_ms < 50 {
            return Err("empty testFiles or invalid timeoutMs".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for path in &plan.test_files {
            axon_bench::validate_relative_path(path).map_err(|e| e.to_string())?;
            if !seen.insert(path.replace('\\', "/").to_ascii_lowercase()) {
                return Err("duplicate test file".into());
            }
        }
        plan.verifier
            .validate(&plan.test_files, Some(&[]))
            .map_err(|e| e.to_string())?;
        Ok(plan)
    }
}

fn resolve_pending_merge_context(
    store: &axon_store::SqliteStore,
    run_id: &str,
    task_id: &str,
    task: &axon_core::TaskRecord,
    repo_override: Option<&std::path::Path>,
) -> Result<PendingMergeContext, String> {
    use axon_cli::git_ops::{
        HeadIdentity, WorkspaceIdentity, capture_workspace_identity, load_merge_receipt,
    };

    let payloads = store
        .list_queue_payloads(run_id)
        .map_err(|e| format!("failed to read queue payloads: {e}"))?;
    let val = payloads
        .into_iter()
        .find(|(tid, _, _)| tid == task_id)
        .and_then(|(_, _, raw)| raw)
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok());
    let applied = val.as_ref().and_then(|v| v.get("appliedMerge"));

    let repo_dir = repo_override
        .map(std::path::Path::to_path_buf)
        .or_else(|| {
            applied
                .and_then(|a| a.get("repoDir"))
                .and_then(serde_json::Value::as_str)
                .map(PathBuf::from)
        })
        .or_else(|| {
            val.as_ref()
                .and_then(|v| v.get("repoDir"))
                .and_then(serde_json::Value::as_str)
                .map(PathBuf::from)
        })
        .ok_or_else(|| {
            format!("repository path unavailable for task `{task_id}`; pass --repo <path>")
        })?;
    let merged_commit = task
        .merged_commit
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("mergedCommit"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded merged_commit"))?;
    let baseline_commit = task
        .baseline_commit
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("baselineCommit"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded baseline_commit"))?;
    let attempt_id = task
        .active_attempt_id
        .clone()
        .or_else(|| {
            applied
                .and_then(|a| a.get("attemptId"))
                .and_then(serde_json::Value::as_str)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| format!("task `{task_id}` has no recorded attempt_id"))?;

    let verification = RecordedVerification::parse(applied)
        .map_err(|e| format!("invalid verification record for task `{task_id}`: {e}"));

    let baseline_ws = if let Some(a) = applied
        && let (Some(common), Some(root), Some(gdir), Some(head_val)) = (
            a.get("repoCommonDir").and_then(serde_json::Value::as_str),
            a.get("worktreeRoot").and_then(serde_json::Value::as_str),
            a.get("gitDir").and_then(serde_json::Value::as_str),
            a.get("targetHead"),
        )
        && let Ok(head) = serde_json::from_value::<HeadIdentity>(head_val.clone())
    {
        WorkspaceIdentity {
            repo_common_dir: PathBuf::from(common),
            worktree_root: PathBuf::from(root),
            git_dir: PathBuf::from(gdir),
            head,
        }
    } else {
        let cur = capture_workspace_identity(&repo_dir)
            .map_err(|e| format!("failed to inspect repository identity: {e}"))?;
        if let Some(receipt) = load_merge_receipt(&cur.git_dir, &merged_commit)? {
            WorkspaceIdentity {
                repo_common_dir: receipt.repo_common_dir,
                worktree_root: receipt.worktree_root,
                git_dir: receipt.git_dir,
                head: receipt.target_head.with_commit(receipt.baseline_commit),
            }
        } else {
            cur.with_commit(baseline_commit.clone())
        }
    };

    if let Some(receipt) = load_merge_receipt(&baseline_ws.git_dir, &merged_commit)?
        && (receipt.merged_commit != merged_commit
            || receipt.baseline_commit != baseline_commit
            || !receipt.target_head.matches_target_ref(&baseline_ws.head))
    {
        return Err(format!(
            "merge receipt mismatch for commit `{merged_commit}` on task `{task_id}`"
        ));
    }

    Ok(PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        verification,
    })
}

fn handle_reverify_merge(
    db: &std::path::Path,
    run_id: &str,
    task_id: &str,
    repo_override: Option<&std::path::Path>,
    now_ms: u64,
) -> Result<serde_json::Value, String> {
    use axon_bench::BenchConfig;
    use axon_cli::git_ops::{
        GitOpError, capture_workspace_identity, merge_receipt_path, rollback_merge_with_identity,
    };
    use axon_core::{Command, DeliveryStatus, MergeStatus, VerificationStatus};
    use axon_store::{QueueStatus, SqliteStore};

    let mut store = SqliteStore::open(db).map_err(|e| format!("open db failed: {e}"))?;
    let state = load_kernel_state_for_run(&store, run_id)?;
    let task = state
        .tasks
        .get(task_id)
        .ok_or_else(|| format!("task `{task_id}` not found in run `{run_id}`"))?;

    if task.four_state.delivery_status == DeliveryStatus::Delivered {
        return Ok(serde_json::json!({
            "action": "reverify_merge",
            "taskId": task_id,
            "ok": true,
            "status": "already_delivered",
        }));
    }
    if task.four_state.merge_status != MergeStatus::Applied {
        return Err(format!(
            "task `{task_id}` merge_status is {:?}, expected Applied",
            task.four_state.merge_status
        ));
    }
    if task.post_merge_verified == Some(false) {
        return Err(format!(
            "task `{task_id}` already failed post-merge verification; run `axon recover --db \"{}\" --run-id \"{run_id}\" --rollback-merge \"{task_id}\" --json` instead",
            db.display()
        ));
    }
    if task.unknown_pending_reservations > 0 {
        return Err(format!(
            "task `{task_id}` still has {} unknown reservation(s); reconcile budget before finalizing delivery",
            task.unknown_pending_reservations
        ));
    }

    let PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        verification,
    } = resolve_pending_merge_context(&store, run_id, task_id, task, repo_override)?;
    let RecordedVerification {
        test_files,
        verifier,
        timeout_ms,
    } = verification?;
    let current_ws = capture_workspace_identity(&repo_dir)
        .map_err(|e| format!("failed to inspect repository before re-verification: {e}"))?;
    let expected_ws = baseline_ws.with_commit(merged_commit.clone());
    if current_ws != expected_ws {
        return Err(format!(
            "workspace or branch identity changed before re-verification: expected=({}), observed=({})",
            expected_ws.describe(),
            current_ws.describe()
        ));
    }

    let bench_cfg = BenchConfig {
        timeout_ms,
        concurrency: 1,
        ..BenchConfig::default()
    };
    let pm = verifier
        .run(&repo_dir, &test_files, &bench_cfg)
        .map_err(|e| format!("post-merge re-verification failed to run: {e}"))?;
    let pm_passed = pm.infra_error.is_none()
        && pm.passed
        && pm.exit_code == Some(0)
        && pm.tests_run > 0
        && pm.tests_failed == 0;

    if task.post_merge_verified.is_none() {
        store
            .execute_command(
                run_id,
                Some(&format!("recover-pm-{run_id}-{task_id}-{attempt_id}")),
                now_ms,
                Command::RecordPostMergeVerification {
                    task_id: task_id.to_string(),
                    attempt_id: attempt_id.clone(),
                    status: if pm_passed {
                        VerificationStatus::Passed
                    } else {
                        VerificationStatus::Failed
                    },
                    exit_code: pm.exit_code,
                    tests_run: pm.tests_run,
                    tests_failed: pm.tests_failed,
                    summary: verifier.summary("recovered post-merge", pm_passed, &pm),
                },
            )
            .map_err(|e| format!("record post-merge verification failed: {e}"))?;
    }

    if pm_passed {
        store
            .execute_command(
                run_id,
                Some(&format!("recover-del-{run_id}-{task_id}-{attempt_id}")),
                now_ms.saturating_add(1),
                Command::RecordDelivery {
                    task_id: task_id.to_string(),
                    attempt_id: attempt_id.clone(),
                },
            )
            .map_err(|e| format!("record delivery failed: {e}"))?;
        let _ = std::fs::remove_file(merge_receipt_path(&baseline_ws.git_dir, &merged_commit));
        let _ = store.set_queue_status(
            run_id,
            task_id,
            QueueStatus::Completed,
            None,
            now_ms.saturating_add(2),
        );
        let _ = store.checkpoint_wal();
        return Ok(serde_json::json!({
            "action": "reverify_merge",
            "taskId": task_id,
            "ok": true,
            "status": "delivered",
            "mergedCommit": merged_commit,
        }));
    }

    let artifacts_dir = db
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let rb_dir = artifacts_dir.join(format!("recover-rollback-{attempt_id}"));
    match rollback_merge_with_identity(&repo_dir, &baseline_ws, &merged_commit, Some(&rb_dir)) {
        Ok(rb) => {
            store
                .execute_command(
                    run_id,
                    Some(&format!("recover-rb-{run_id}-{task_id}-{attempt_id}")),
                    now_ms.saturating_add(1),
                    Command::RecordMerge {
                        task_id: task_id.to_string(),
                        attempt_id,
                        status: MergeStatus::RolledBack,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: rb.patch_path.clone(),
                        diagnostic: Some(
                            "recovered post-merge verification failed; rolled back cleanly".into(),
                        ),
                    },
                )
                .map_err(|e| format!("record rollback failed: {e}"))?;
            let _ = store.set_queue_status(
                run_id,
                task_id,
                QueueStatus::Failed,
                Some("recovered post-merge verification failed; rolled back cleanly"),
                now_ms.saturating_add(2),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "reverify_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rolled_back",
                "patchPath": rb.patch_path,
                "diagnosticPath": rb.diagnostic_path,
            }))
        }
        Err(rb_err) => {
            let (refusal_patch, refusal_diag) = match &rb_err {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            let msg =
                format!("recovered post-merge verification failed and rollback refused: {rb_err}");
            let _ = store.merge_queue_payload_json(
                run_id,
                task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": merged_commit,
                        "baselineCommit": baseline_ws.head.commit(),
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                now_ms.saturating_add(1),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "reverify_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rollback_refused",
                "error": msg,
                "patchPath": refusal_patch,
                "diagnosticPath": refusal_diag,
            }))
        }
    }
}

fn handle_rollback_merge(
    db: &std::path::Path,
    run_id: &str,
    task_id: &str,
    repo_override: Option<&std::path::Path>,
    now_ms: u64,
) -> Result<serde_json::Value, String> {
    use axon_cli::git_ops::{GitOpError, rollback_merge_with_identity};
    use axon_core::{Command, DeliveryStatus, MergeStatus};
    use axon_store::{QueueStatus, SqliteStore};

    let mut store = SqliteStore::open(db).map_err(|e| format!("open db failed: {e}"))?;
    let state = load_kernel_state_for_run(&store, run_id)?;
    let task = state
        .tasks
        .get(task_id)
        .ok_or_else(|| format!("task `{task_id}` not found in run `{run_id}`"))?;

    if task.four_state.merge_status == MergeStatus::RolledBack {
        return Ok(serde_json::json!({
            "action": "rollback_merge",
            "taskId": task_id,
            "ok": true,
            "status": "already_rolled_back",
        }));
    }
    if task.four_state.merge_status != MergeStatus::Applied
        || task.four_state.delivery_status == DeliveryStatus::Delivered
    {
        return Err(format!(
            "task `{task_id}` is not in an applied undelivered merge state (merge={:?}, delivery={:?})",
            task.four_state.merge_status, task.four_state.delivery_status
        ));
    }

    let PendingMergeContext {
        repo_dir,
        baseline_ws,
        merged_commit,
        attempt_id,
        ..
    } = resolve_pending_merge_context(&store, run_id, task_id, task, repo_override)?;
    let artifacts_dir = db
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let rb_dir = artifacts_dir.join(format!("recover-rollback-{attempt_id}"));
    match rollback_merge_with_identity(&repo_dir, &baseline_ws, &merged_commit, Some(&rb_dir)) {
        Ok(rb) => {
            store
                .execute_command(
                    run_id,
                    Some(&format!("recover-rb-{run_id}-{task_id}-{attempt_id}")),
                    now_ms,
                    Command::RecordMerge {
                        task_id: task_id.to_string(),
                        attempt_id,
                        status: MergeStatus::RolledBack,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: rb.patch_path.clone(),
                        diagnostic: Some("protected recovery rollback completed cleanly".into()),
                    },
                )
                .map_err(|e| format!("record rollback failed: {e}"))?;
            let next_q = if task.unknown_pending_reservations == 0 {
                QueueStatus::Failed
            } else {
                QueueStatus::ReconciliationPending
            };
            let _ = store.set_queue_status(
                run_id,
                task_id,
                next_q,
                Some("protected recovery rollback completed cleanly"),
                now_ms.saturating_add(1),
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "rollback_merge",
                "taskId": task_id,
                "ok": true,
                "status": "rolled_back",
                "baselineCommit": rb.baseline_commit,
                "rolledBackCommit": rb.rolled_back_commit,
                "patchPath": rb.patch_path,
                "diagnosticPath": rb.diagnostic_path,
            }))
        }
        Err(rb_err) => {
            let (refusal_patch, refusal_diag) = match &rb_err {
                GitOpError::RollbackRefused {
                    patch_path,
                    diagnostic_path,
                    ..
                } => (patch_path.clone(), diagnostic_path.clone()),
                _ => (None, None),
            };
            let msg = format!("protected recovery rollback refused: {rb_err}");
            let _ = store.merge_queue_payload_json(
                run_id,
                task_id,
                &serde_json::json!({
                    "rollbackRefusal": {
                        "reason": msg,
                        "mergedCommit": merged_commit,
                        "baselineCommit": baseline_ws.head.commit(),
                        "patchPath": refusal_patch,
                        "diagnosticPath": refusal_diag,
                    }
                }),
                now_ms,
            );
            let _ = store.checkpoint_wal();
            Ok(serde_json::json!({
                "action": "rollback_merge",
                "taskId": task_id,
                "ok": false,
                "status": "rollback_refused",
                "error": msg,
                "patchPath": refusal_patch,
                "diagnosticPath": refusal_diag,
            }))
        }
    }
}

fn cleanup_recorded_worktrees(
    store: &mut axon_store::SqliteStore,
    run_id: &str,
    payloads: &[(String, String, Option<String>)],
    now_ms: u64,
) -> (Vec<String>, Vec<axon_cli::git_ops::WorktreeCleanupRecord>) {
    use axon_cli::git_ops::{
        WorktreeCleanupRecord, WorktreeCleanupStatus, WorktreeInstanceRecord,
        safe_remove_owned_worktree,
    };

    let mut cleaned = Vec::new();
    let mut diagnostics = Vec::new();
    for (task_id, status, raw_opt) in payloads {
        if !matches!(
            status.as_str(),
            "reconciliation_pending" | "queued" | "failed"
        ) {
            continue;
        }
        let Some(raw) = raw_opt else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        let repo_str = val.get("repoDir").and_then(serde_json::Value::as_str);
        let wt_str = val.get("worktreePath").and_then(serde_json::Value::as_str);

        if let Some(prev_val) = val.get("worktreeCleanup")
            && let Ok(prev) = serde_json::from_value::<WorktreeCleanupRecord>(prev_val.clone())
            && matches!(
                prev.status,
                WorktreeCleanupStatus::Cleaned
                    | WorktreeCleanupStatus::AlreadyCleaned
                    | WorktreeCleanupStatus::AlreadyAbsent
            )
        {
            let target = wt_str.unwrap_or(&prev.path);
            if std::path::Path::new(target).exists() {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: prev.instance_id,
                    path: target.to_string(),
                    branch_ref: prev.branch_ref,
                    cleaned_at_ms: now_ms,
                    reason: "worktree instance was previously cleaned; current directory at path is not owned by this task".into(),
                    dirty_paths: Vec::new(),
                });
            } else {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::AlreadyCleaned,
                    instance_id: prev.instance_id,
                    path: target.to_string(),
                    branch_ref: prev.branch_ref,
                    cleaned_at_ms: prev.cleaned_at_ms,
                    reason: "worktree instance was already cleaned".into(),
                    dirty_paths: Vec::new(),
                });
            }
            continue;
        }

        let Some(repo_str) = repo_str else {
            continue;
        };
        let repo_dir = std::path::Path::new(repo_str);
        if !repo_dir.is_dir() {
            if let Some(wt) = wt_str {
                diagnostics.push(WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: String::new(),
                    cleaned_at_ms: now_ms,
                    reason: format!("repository directory `{repo_str}` is unavailable"),
                    dirty_paths: Vec::new(),
                });
            }
            continue;
        }

        let Some(instance_val) = val.get("worktreeInstance") else {
            if let Some(wt) = wt_str {
                let rec = WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: val
                        .get("branch")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    cleaned_at_ms: now_ms,
                    reason:
                        "missing worktreeInstance ownership metadata; refusing unverified removal"
                            .into(),
                    dirty_paths: Vec::new(),
                };
                let _ = store.merge_queue_payload_json(
                    run_id,
                    task_id,
                    &serde_json::json!({ "worktreeCleanup": rec }),
                    now_ms,
                );
                diagnostics.push(rec);
            }
            continue;
        };

        let Ok(record) = serde_json::from_value::<WorktreeInstanceRecord>(instance_val.clone())
        else {
            if let Some(wt) = wt_str {
                let rec = WorktreeCleanupRecord {
                    status: WorktreeCleanupStatus::Preserved,
                    instance_id: String::new(),
                    path: wt.to_string(),
                    branch_ref: String::new(),
                    cleaned_at_ms: now_ms,
                    reason: "corrupt worktreeInstance ownership metadata; refusing removal".into(),
                    dirty_paths: Vec::new(),
                };
                let _ = store.merge_queue_payload_json(
                    run_id,
                    task_id,
                    &serde_json::json!({ "worktreeCleanup": rec }),
                    now_ms,
                );
                diagnostics.push(rec);
            }
            continue;
        };

        let rec = safe_remove_owned_worktree(repo_dir, &record, false, now_ms);
        if rec.status == WorktreeCleanupStatus::Cleaned {
            cleaned.push(rec.path.clone());
        }
        let _ = store.merge_queue_payload_json(
            run_id,
            task_id,
            &serde_json::json!({ "worktreeCleanup": rec }),
            now_ms,
        );
        diagnostics.push(rec);
    }
    (cleaned, diagnostics)
}

#[cfg(test)]
mod recovery_tests {
    use super::RecordedVerification;
    use axon_cli::verifier::Verifier;
    use serde_json::json;

    #[test]
    fn reverify_requires_the_complete_recorded_plan() {
        let record = json!({
            "testFiles":["tests/floor.rs"], "verifier":"cargoStrict", "timeoutMs":120000
        });
        assert!(RecordedVerification::parse(None).is_err());
        for field in ["testFiles", "verifier", "timeoutMs"] {
            let mut missing = record.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                RecordedVerification::parse(Some(&missing)).is_err(),
                "{field}"
            );
        }
        for (key, value) in [
            ("testFiles", json!([])),
            ("testFiles", json!(["tests/floor.rs", null])),
            ("testFiles", json!(["tests/floor.rs", "tests/Floor.rs"])),
            ("testFiles", json!(["../tests/floor.rs"])),
            ("testFiles", json!(["src/lib.rs"])),
            ("verifier", json!("unsupported")),
            ("timeoutMs", json!(0)),
        ] {
            let mut invalid = record.clone();
            invalid[key] = value;
            assert!(
                RecordedVerification::parse(Some(&invalid)).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn reverify_keeps_the_explicit_backend_and_all_targets() {
        for verifier in [Verifier::CargoStrict, Verifier::Cargo, Verifier::Node] {
            let tests = if verifier == Verifier::Node {
                ["test/a.mjs", "test/b.mjs"]
            } else {
                ["tests/a.rs", "tests/b.rs"]
            };
            let record = json!({"verifier":verifier, "testFiles":tests, "timeoutMs":5000});
            let plan = RecordedVerification::parse(Some(&record)).unwrap();
            assert_eq!(plan.verifier, verifier);
            assert_eq!(plan.test_files, tests);
            assert_eq!(plan.timeout_ms, 5000);
        }
    }
}
