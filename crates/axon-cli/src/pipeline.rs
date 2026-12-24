//! Complete offline task execution pipeline (`axon run`).
//!
//! Wires `axon-provider` (scripted mock or loopback HTTP mock protocol) -> isolated Git worktree ->
//! validated file edits -> Node or Cargo verification -> `axon-core`/`axon-store` events &
//! budget ledger -> baseline-drift check -> CAS merge -> post-merge verification (or
//! non-destructive rollback) -> WAL checkpoint -> strict read-only replay verification.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use axon_bench::{BenchConfig, RunOutcome};
use axon_core::budget::SettlementHold;
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
    sha256_hex,
};
use axon_provider::{ProviderError, ProviderRequest};
use axon_store::{
    QueueStatus, SqliteStore, StoredDispatchStart, StoredDispatchVerification, VerificationOutcome,
};
use tempfile::TempDir;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, WorktreeGuard, capture_workspace_identity, commit_all,
    compute_repo_fingerprint, create_owned_worktree, merge_branch_safely_with_identity,
    merge_receipt_path, preserve_patch, rollback_merge_with_identity,
};

mod settlement_preflight;
#[cfg(test)]
mod tests;
mod types;

pub use settlement_preflight::{
    BudgetSettlementOutcome, CostProvenanceMode, ResolvedCost,
    assemble_frozen_prompt_with_stored_negatives, canonical_patch_sha256, finalize_attempt_budget,
    redact_and_record_negative_result, resolve_attempt_cost, run_dir_node_tests,
    run_l0_diff_preflight, safe_write_worktree_edits, stored_negatives_to_attempt_notes,
    task_profile_key_for_verifier,
};
use settlement_preflight::{
    CandidateCheck, Rejection, finish_pipeline_dispatch, prepare_candidate_with_store,
    record_failure_signature, record_worktree_cleanup, settle_failed_delivery,
    verification_failure_signature,
};
pub(crate) use types::wall_now_ms;
pub use types::{
    CandidatePayload, PipelineAttemptReport, PipelineError, PipelineMergeReport, PipelineOptions,
    PipelineProviderSource, PipelineReport, PipelineSettlementReport, ScriptedMockProvider,
    ScriptedProviderSpec, StrictEditList, TaskSpec,
};
use types::{InitializedPipelineProvider, init_pipeline_provider};

/// Execute the full offline task execution pipeline against `opts`.
pub fn run_task_pipeline(opts: &PipelineOptions) -> Result<PipelineReport, PipelineError> {
    run_task_pipeline_with_hook(opts, None)
}

/// Execute the full offline task execution pipeline with an optional hook invoked immediately
/// before baseline check and CAS merge (used by deterministic drift tests).
pub fn run_task_pipeline_with_hook(
    opts: &PipelineOptions,
    pre_merge_hook: Option<&dyn Fn(&Path)>,
) -> Result<PipelineReport, PipelineError> {
    let task_bytes = fs::read(&opts.task_path)?;
    let task_spec_hash = sha256_hex(&task_bytes);
    let task: TaskSpec = serde_json::from_slice(&task_bytes)?;
    let (test_ci, allow_ci) = task.validate()?;
    task.verifier.check_security(task.minimum_security)?;

    let InitializedPipelineProvider {
        provider: provider_box,
        script_hash: provider_script_hash,
        source_kind,
        cost_mode,
    } = init_pipeline_provider(&opts.provider)?;

    let baseline_ws = capture_workspace_identity(&opts.repo_dir)?;
    let baseline_commit = baseline_ws.head.commit().to_string();
    let repo_fp = compute_repo_fingerprint(&opts.repo_dir, &baseline_ws)?;
    let run_id = match &opts.idempotency_prefix {
        Some(prefix) if !prefix.trim().is_empty() => {
            format!("run_{}", &sha256_hex(prefix.as_bytes())[..24])
        }
        _ => format!("run_{}", Uuid::new_v4().simple()),
    };
    let idem_key = |suffix: &str| -> Option<String> {
        opts.idempotency_prefix
            .as_deref()
            .filter(|p| !p.trim().is_empty())
            .map(|p| format!("{p}:{suffix}"))
    };
    let create_title = format!(
        "{} [spec:{} repo:{}]",
        task.title,
        &task_spec_hash[..16.min(task_spec_hash.len())],
        &repo_fp[..16.min(repo_fp.len())]
    );

    let mut store = SqliteStore::open(&opts.db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 100;
        ts
    };

    let init_out = store.execute_command(
        &run_id,
        idem_key("init-run").as_deref(),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: task.budget_unit.clone(),
                is_real_currency: false,
                initial: task.initial_budget,
            }],
        },
    )?;

    let create_out = store.execute_command(
        &run_id,
        idem_key("create-task").as_deref(),
        next_ts(),
        Command::CreateTask {
            task_id: task.task_id.clone(),
            title: create_title,
        },
    )?;

    // If both init-run and create-task replayed idempotently with identical spec hash,
    // verify strictly read-only and return the existing run state without re-dispatching.
    if init_out.replayed_idempotently && create_out.replayed_idempotently {
        store.checkpoint_wal()?;
        let replay = SqliteStore::open_read_only(&opts.db_path)?.replay_verify(&run_id)?;
        let st = &create_out.state;
        let t = &st.tasks[&task.task_id];
        let acct = &st.budgets[&task.budget_unit];
        return Ok(PipelineReport {
            schema_version: 1,
            ok: replay.ok
                && t.four_state.delivery_status == DeliveryStatus::Delivered
                && acct.unknown_pending_count == 0,
            replayed_idempotently: true,
            run_id,
            task_id: task.task_id,
            task_spec_hash,
            repo: opts.repo_dir.display().to_string(),
            db: opts.db_path.display().to_string(),
            provider_script_hash,
            provider_source_kind: source_kind,
            worktree: String::new(),
            attempts: Vec::new(),
            verification: None,
            merge: PipelineMergeReport {
                status: t.four_state.merge_status,
                baseline_commit: t.baseline_commit.clone().unwrap_or(baseline_commit),
                observed_head: None,
                merged_commit: t.merged_commit.clone(),
                rolled_back: t.four_state.merge_status == MergeStatus::RolledBack,
                patch_path: t.patch_path.clone(),
                diagnostic: t.last_diagnostic.clone(),
            },
            post_merge_verify: None,
            settlement: PipelineSettlementReport {
                unit: acct.unit.clone(),
                is_real_currency: acct.is_real_currency,
                initial: acct.initial,
                available: acct.available,
                reserved: acct.reserved,
                settled: acct.settled,
                unknown_held: acct.unknown_held,
                unknown_pending_count: acct.unknown_pending_count,
                cost_known: false,
            },
            replay: Some(replay),
            delivery_status: t.four_state.delivery_status,
            errors: Vec::new(),
            artifacts: Vec::new(),
        });
    }

    let artifacts_dir = opts
        .db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let sandbox = TempDir::new()?;
    let bench_cfg = BenchConfig {
        timeout_ms: opts.timeout_ms.max(50),
        concurrency: 1,
        ..BenchConfig::default()
    };

    let mut attempt_reports = Vec::new();
    let mut errors = Vec::new();
    let mut artifacts = Vec::new();
    let mut last_verification: Option<RunOutcome> = None;
    let mut post_merge_verify: Option<RunOutcome> = None;
    let mut last_worktree = String::new();
    let mut merge_report = PipelineMergeReport {
        status: MergeStatus::Pending,
        baseline_commit: baseline_commit.clone(),
        observed_head: None,
        merged_commit: None,
        rolled_back: false,
        patch_path: None,
        diagnostic: None,
    };
    let mut current_state = create_out.state;
    let init_payload = serde_json::json!({
        "repoDir": opts.repo_dir.display().to_string(),
        "runId": run_id,
        "taskId": task.task_id,
        "pid": std::process::id(),
    })
    .to_string();
    store.enqueue_task(
        &run_id,
        &task.task_id,
        0,
        task.max_attempts.max(1),
        Some(&init_payload),
        wall_now_ms(),
    )?;
    let lease_ttl_ms = opts.timeout_ms.max(15_000).saturating_add(60_000);
    let worker_id = format!("run-pid-{}", std::process::id());
    let run_short: String = run_id.chars().take(12).collect();
    let task_profile_key = task_profile_key_for_verifier(task.verifier);
    let mut expected_min_tests: Option<u32> = task.min_tests_run;
    let mut failed_patches: BTreeMap<String, String> = BTreeMap::new();
    let mut last_failure_signature: Option<String> = None;
    let mut consecutive_same_signature: u32 = 0;

    for attempt_num in 1..=task.max_attempts {
        let acct = &current_state.budgets[&task.budget_unit];
        if acct.available < task.reserve_per_attempt {
            errors.push(format!(
                "insufficient budget before attempt {attempt_num}: available={}, needed={}",
                acct.available, task.reserve_per_attempt
            ));
            break;
        }

        let res_id = format!("res-{attempt_num}");
        let att_id = format!("att-{attempt_num}");
        let branch = format!("axon/{run_short}/{att_id}");

        let mut lease = store
            .claim_next_task(&run_id, &worker_id, wall_now_ms(), lease_ttl_ms, 1)?
            .ok_or_else(|| {
                PipelineError::InvalidTaskSpec(format!(
                    "scheduler failed to lease task `{}` for attempt {attempt_num}",
                    task.task_id
                ))
            })?;

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("reserve-{attempt_num}")).as_deref(),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: res_id.clone(),
                task_id: task.task_id.clone(),
                unit: task.budget_unit.clone(),
                amount: task.reserve_per_attempt,
            },
        )?;
        let dispatch_out = store.execute_command(
            &run_id,
            idem_key(&format!("dispatch-{attempt_num}")).as_deref(),
            next_ts(),
            Command::DispatchAttempt {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                reservation_id: res_id.clone(),
                baseline_commit: baseline_commit.clone(),
            },
        )?;
        current_state = dispatch_out.state;

        let wt_dir = sandbox.path().join(format!("wt-{attempt_num}"));
        last_worktree = wt_dir.display().to_string();
        let wt_record = match create_owned_worktree(
            &opts.repo_dir,
            &wt_dir,
            &branch,
            &baseline_commit,
            &run_id,
            &task.task_id,
            &att_id,
            wall_now_ms(),
        ) {
            Ok(rec) => rec,
            Err(err) => {
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&err.to_string()),
                    wall_now_ms(),
                );
                return Err(PipelineError::Git(err));
            }
        };
        let wt_guard = WorktreeGuard::new_owned(&opts.repo_dir, wt_record.clone());
        let attempt_payload = serde_json::json!({
            "repoDir": opts.repo_dir.display().to_string(),
            "worktreePath": wt_record.worktree_root.display().to_string(),
            "branch": branch,
            "attemptId": att_id,
            "reservationId": res_id,
            "pid": std::process::id(),
            "worktreeInstance": wt_record,
            "worktreeCleanup": serde_json::Value::Null,
        });
        store.merge_queue_payload_json(&run_id, &task.task_id, &attempt_payload, wall_now_ms())?;
        lease = store.mark_lease_dispatched(&lease, Some(&res_id), wall_now_ms())?;

        let req_id = format!("{run_id}-{att_id}");
        let slot_id = provider_box.name();
        let attempt_t0_ms = wall_now_ms();
        let mut dispatch_started = false;
        let cancel = AtomicBool::new(false);
        let req = ProviderRequest {
            request_id: req_id.clone(),
            idempotency_key: idem_key(&format!("provider-{attempt_num}")),
            model: task.model.clone(),
            messages: vec![axon_provider::ChatMessage {
                role: "user".into(),
                content: task.prompt.clone(),
            }],
            stream: false,
            max_tokens: None,
            timeout_ms: opts.timeout_ms.max(50),
            max_cost_tier: "free_pool".into(),
        };

        if !store.has_dispatch_request(&req_id)? {
            store.record_dispatch_start(&StoredDispatchStart {
                request_id: &req_id,
                backend_kind: "pipeline_provider",
                slot_id,
                family: "offline",
                model: &task.model,
                cost_tier: "free_pool",
                created_at_ms: attempt_t0_ms,
                run_id: Some(&run_id),
                logical_task_id: Some(&task.task_id),
                task_id: Some(&task.task_id),
                attempt_id: Some(&att_id),
                reservation_id: Some(&res_id),
                prefix_hash: None,
                prefix_bytes: 0,
                redaction_hits: 0,
                redaction_categories: None,
                routing_reason: None,
                routing_snapshot_sha256: None,
                task_profile_key: Some(task_profile_key),
            })?;
            dispatch_started = true;
        }

        let invoke_res = provider_box.invoke(&req, &cancel, &mut |_| {});
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let resp = match invoke_res {
            Ok(r) => r,
            Err(err) => {
                record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
                let msg = format!("provider error on attempt {attempt_num}: {err}");
                errors.push(msg.clone());
                let exec_status = if matches!(err, ProviderError::Timeout) {
                    ExecutionStatus::TimedOut
                } else {
                    ExecutionStatus::Failed
                };
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("finish-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: exec_status,
                        summary: msg.clone(),
                    },
                )?;
                let ambiguous = matches!(
                    err,
                    ProviderError::Timeout
                        | ProviderError::StreamTruncated { .. }
                        | ProviderError::Network(_)
                );
                let (settled, held_unknown) = if ambiguous {
                    let out = store.execute_command(
                        &run_id,
                        idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                        next_ts(),
                        Command::MarkBudgetUnknown {
                            reservation_id: res_id.clone(),
                            reason: msg.clone(),
                        },
                    )?;
                    current_state = out.state;
                    (None, Some(task.reserve_per_attempt))
                } else {
                    let out = store.execute_command(
                        &run_id,
                        idem_key(&format!("settle-err-{attempt_num}")).as_deref(),
                        next_ts(),
                        Command::SettleBudget {
                            reservation_id: res_id.clone(),
                            actual_amount: 0,
                            note: Some(msg.clone()),
                        },
                    )?;
                    current_state = out.state;
                    (Some(0), None)
                };
                let err_reason = if matches!(err, ProviderError::Timeout) {
                    "timeout"
                } else {
                    "provider_error"
                };
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    err_reason,
                    settled,
                    &task.budget_unit,
                    attempt_t0_ms,
                    Some(err_reason),
                    Some("transient"),
                    Some(err_reason),
                    0,
                )?;
                let next_q = if ambiguous {
                    QueueStatus::ReconciliationPending
                } else if attempt_num < task.max_attempts {
                    QueueStatus::Queued
                } else {
                    QueueStatus::Failed
                };
                let _ = store.complete_leased_task(&lease, next_q, Some(&msg), wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind,
                    reserved: task.reserve_per_attempt,
                    settled,
                    held_unknown,
                    edited_files: Vec::new(),
                    execution_status: exec_status,
                    verification_status: VerificationStatus::NotRun,
                    verification: None,
                    error: Some(msg),
                });
                if ambiguous {
                    break;
                }
                continue;
            }
        };

        let (payload, edited_files, patch_sha256) = match prepare_candidate_with_store(
            &resp.text,
            &wt_dir,
            &test_ci,
            allow_ci.as_ref(),
            attempt_num,
            &failed_patches,
            Some((&store, &baseline_commit)),
        )? {
            CandidateCheck::Ready(payload, paths, patch_sha256) => (payload, paths, patch_sha256),
            CandidateCheck::Rejected {
                mut message,
                kind,
                payload,
                edited_files,
                patch_sha256,
                failure_signature,
            } => {
                record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
                let mut early_stopped = false;
                if matches!(kind, Rejection::PreflightRetryable)
                    && let (Some(sha), Some(sig)) =
                        (patch_sha256.as_ref(), failure_signature.as_ref())
                {
                    failed_patches.insert(sha.clone(), sig.clone());
                }
                if matches!(
                    kind,
                    Rejection::DuplicateFailedPatch | Rejection::PreflightRetryable
                ) && let Some(sig) = failure_signature.as_deref()
                {
                    early_stopped = record_failure_signature(
                        sig,
                        &mut last_failure_signature,
                        &mut consecutive_same_signature,
                    );
                }
                if early_stopped && attempt_num < task.max_attempts {
                    message.push_str(&format!(
                        "; early-stopped after {consecutive_same_signature} consecutive identical failures [early_stop_same_signature]"
                    ));
                }
                store.execute_command(
                    &run_id,
                    idem_key(&format!("finish-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: ExecutionStatus::Failed,
                        summary: message.clone(),
                    },
                )?;
                let cost = resolve_attempt_cost(
                    cost_mode,
                    &task.budget_unit,
                    &resp.usage,
                    payload.as_ref().and_then(|p| p.actual_cost),
                    payload.as_ref().is_some_and(|p| p.mark_unknown),
                    payload.as_ref().and_then(|p| p.unknown_reason.as_deref()),
                );
                let (key, note) = match kind {
                    Rejection::Malformed => ("parse-err", "invalid candidate payload JSON"),
                    Rejection::Forbidden => ("edit-err", "rejected candidate edits"),
                    Rejection::NoChange => ("noop", "no-op candidate edit"),
                    Rejection::PreflightRetryable => ("l0-err", "L0 preflight rejected candidate"),
                    Rejection::DuplicateFailedPatch => {
                        ("dup-patch", "duplicate failed patch rejected before L1")
                    }
                };
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    task.reserve_per_attempt,
                    &cost,
                    note,
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    idem_key(&format!("settle-{key}-{attempt_num}")).as_deref(),
                    idem_key(&format!("unknown-{key}-{attempt_num}")).as_deref(),
                )?;
                let is_dup = matches!(kind, Rejection::DuplicateFailedPatch);
                let is_reward_tamper = message.contains("reward_tamper");
                let is_l0 = matches!(kind, Rejection::PreflightRetryable)
                    || message.contains("L0 preflight rejected");
                let fail_reason = if is_dup {
                    "duplicate_failed_patch"
                } else if is_reward_tamper {
                    "reward_tamper"
                } else if is_l0 {
                    "l0_rejected"
                } else {
                    "candidate_rejected"
                };
                let derived_sig = failure_signature.clone().unwrap_or_else(|| match kind {
                    Rejection::Malformed => "l0:malformed".to_string(),
                    Rejection::Forbidden if is_reward_tamper => "l0:reward_tamper".to_string(),
                    Rejection::Forbidden => "l0:forbidden".to_string(),
                    Rejection::NoChange => "l0:noop".to_string(),
                    Rejection::PreflightRetryable => "l0:preflight".to_string(),
                    Rejection::DuplicateFailedPatch => "l0:dup_patch".to_string(),
                });
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "failed",
                    settled,
                    &task.budget_unit,
                    attempt_t0_ms,
                    Some(fail_reason),
                    Some("capability"),
                    Some(fail_reason),
                    0,
                )?;
                if dispatch_started {
                    let v_outcome = if is_reward_tamper {
                        VerificationOutcome::RewardTamper
                    } else {
                        VerificationOutcome::VerifyFailed
                    };
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: v_outcome,
                            failure_signature: Some(&derived_sig),
                            tests_run: None,
                            baseline_tests_run: expected_min_tests,
                            verify_ms: Some(0),
                        },
                    )?;
                }
                if !is_dup
                    && matches!(kind, Rejection::PreflightRetryable | Rejection::Forbidden)
                    && let Some(sha) = patch_sha256.as_deref()
                {
                    let neg_stage = if is_reward_tamper {
                        "l0_reward_tamper"
                    } else {
                        "l0_preflight"
                    };
                    let neg_class = if is_reward_tamper {
                        "reward_tamper"
                    } else {
                        "capability"
                    };
                    redact_and_record_negative_result(
                        &store,
                        Some(&run_id),
                        Some(&task.task_id),
                        &baseline_commit,
                        sha,
                        neg_stage,
                        neg_class,
                        &derived_sig,
                        &message,
                        Some(slot_id),
                        wall_now_ms(),
                    )?;
                }
                let queue =
                    kind.queue_status(held_unknown, attempt_num, task.max_attempts, early_stopped);
                if queue != QueueStatus::Queued {
                    errors.push(message.clone());
                }
                let _ = store.complete_leased_task(&lease, queue, Some(&message), wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled,
                    held_unknown,
                    edited_files,
                    execution_status: ExecutionStatus::Failed,
                    verification_status: VerificationStatus::NotRun,
                    verification: None,
                    error: Some(message),
                });
                if queue == QueueStatus::Queued {
                    store.save_checkpoint(&run_id, next_ts())?;
                    continue;
                }
                break;
            }
        };

        let _ = commit_all(
            &wt_dir,
            payload
                .summary
                .as_deref()
                .unwrap_or("axon run candidate commit"),
        )?;
        let verify_res = task.verifier.run(&wt_dir, &task.test_files, &bench_cfg);
        record_worktree_cleanup(wt_guard, &mut store, &run_id, &task.task_id);
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let mut outcome = verify_res?;
        let prior_min_tests = expected_min_tests;
        let gate = task
            .verifier
            .evaluate_outcome("worktree", &outcome, expected_min_tests);
        if outcome.infra_error.is_none() && outcome.tests_run > 0 {
            expected_min_tests = Some(expected_min_tests.unwrap_or(0).max(outcome.tests_run));
        }
        if gate.test_count_regression {
            outcome.passed = false;
        }
        last_verification = Some(outcome.clone());

        let resolved_cost = resolve_attempt_cost(
            cost_mode,
            &task.budget_unit,
            &resp.usage,
            payload.actual_cost,
            payload.mark_unknown,
            payload.unknown_reason.as_deref(),
        );
        let decision = resolved_cost.pre_merge(
            task.reserve_per_attempt,
            current_state.budgets.get(&task.budget_unit),
        );

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("finish-{attempt_num}")).as_deref(),
            next_ts(),
            Command::FinishExecution {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: ExecutionStatus::Succeeded,
                summary: payload
                    .summary
                    .clone()
                    .unwrap_or_else(|| "candidate applied in isolated worktree".into()),
            },
        )?;

        let passed_clean = gate.passed;

        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("verify-{attempt_num}")).as_deref(),
            next_ts(),
            Command::RecordVerification {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: if passed_clean {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: outcome.exit_code,
                tests_run: outcome.tests_run,
                tests_failed: outcome.tests_failed,
                summary: task.verifier.summary_with_gate("worktree", &gate, &outcome),
            },
        )?;

        if !passed_clean {
            let sig = verification_failure_signature(&outcome, &gate);
            failed_patches.insert(patch_sha256.clone(), sig.clone());
            let early_stopped = record_failure_signature(
                &sig,
                &mut last_failure_signature,
                &mut consecutive_same_signature,
            );
            let (settled, held_unknown, err_opt) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                task.reserve_per_attempt,
                &resolved_cost,
                "attempt logical units",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                idem_key(&format!("settle-{attempt_num}")).as_deref(),
                idem_key(&format!("unknown-{attempt_num}")).as_deref(),
            )?;
            let fail_reason = if gate.test_count_regression {
                "reward_tamper"
            } else {
                "verify_failed"
            };
            finish_pipeline_dispatch(
                &store,
                &req_id,
                dispatch_started,
                "completed",
                settled,
                &task.budget_unit,
                attempt_t0_ms,
                Some(fail_reason),
                Some("capability"),
                Some(fail_reason),
                outcome.duration_ms,
            )?;
            if dispatch_started {
                let v_outcome = if gate.test_count_regression {
                    VerificationOutcome::RewardTamper
                } else {
                    VerificationOutcome::VerifyFailed
                };
                store.record_dispatch_verification(
                    &req_id,
                    &StoredDispatchVerification {
                        outcome: v_outcome,
                        failure_signature: Some(&sig),
                        tests_run: Some(outcome.tests_run),
                        baseline_tests_run: prior_min_tests,
                        verify_ms: Some(outcome.duration_ms),
                    },
                )?;
            }
            let neg_stage = if gate.test_count_regression {
                "l1_reward_tamper"
            } else {
                "l1_verify"
            };
            let neg_summary = gate
                .diagnostic
                .clone()
                .unwrap_or_else(|| task.verifier.summary_with_gate("worktree", &gate, &outcome));
            redact_and_record_negative_result(
                &store,
                Some(&run_id),
                Some(&task.task_id),
                &baseline_commit,
                &patch_sha256,
                neg_stage,
                if gate.test_count_regression {
                    "reward_tamper"
                } else {
                    "capability"
                },
                &sig,
                &neg_summary,
                Some(slot_id),
                wall_now_ms(),
            )?;
            let mut attempt_err = err_opt;
            if gate.test_count_regression && attempt_err.is_none() {
                attempt_err = gate.diagnostic.clone();
            }
            if early_stopped && attempt_num < task.max_attempts {
                let stop_msg = format!(
                    "early-stopped after {consecutive_same_signature} consecutive identical failures [early_stop_same_signature]: {sig}"
                );
                errors.push(stop_msg.clone());
                attempt_err = Some(match attempt_err {
                    Some(prev) => format!("{prev}; {stop_msg}"),
                    None => stop_msg,
                });
            }
            let stop_after = held_unknown.is_some() || early_stopped;
            let next_q = if held_unknown.is_some() {
                QueueStatus::ReconciliationPending
            } else if !early_stopped && attempt_num < task.max_attempts {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            let _ =
                store.complete_leased_task(&lease, next_q, attempt_err.as_deref(), wall_now_ms());
            attempt_reports.push(PipelineAttemptReport {
                attempt_id: att_id,
                attempt_number: attempt_num,
                branch,
                source_kind: resp.source_kind,
                reserved: task.reserve_per_attempt,
                settled,
                held_unknown,
                edited_files,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Failed,
                verification: Some(outcome),
                error: attempt_err,
            });
            if stop_after {
                break;
            }
            if attempt_num < task.max_attempts {
                let _ = store.save_checkpoint(&run_id, next_ts())?;
            }
            continue;
        }

        // Pre-merge budget gate: NEVER merge into the user repository when cost is unknown or exceeds available+reserved.
        let cost_amount = match decision {
            Ok(amount) => amount,
            Err(hold) => {
                let reason = match hold {
                    SettlementHold::Unknown(reason) => reason.to_owned(),
                    SettlementHold::Overrun { actual, capacity } => format!(
                        "budget overrun before merge: unit={}, reserved={}, actual={actual}, capacity={capacity}",
                        task.budget_unit, task.reserve_per_attempt
                    ),
                };
                fs::create_dir_all(&artifacts_dir)?;
                let patch_dest = artifacts_dir.join(format!("{att_id}-settlement-blocked.patch"));
                let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
                let diag_dest =
                    artifacts_dir.join(format!("{att_id}-settlement-blocked.diagnostic.txt"));
                let _ = fs::write(&diag_dest, &reason);
                artifacts.push(patch_dest.display().to_string());
                artifacts.push(diag_dest.display().to_string());
                merge_report.patch_path = Some(patch_dest.display().to_string());
                merge_report.diagnostic = Some(reason.clone());
                errors.push(reason.clone());
                let out = store.execute_command(
                    &run_id,
                    idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::MarkBudgetUnknown {
                        reservation_id: res_id.clone(),
                        reason: reason.clone(),
                    },
                )?;
                current_state = out.state;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    None,
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::ReconciliationPending,
                    Some(&reason),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: None,
                    held_unknown: Some(task.reserve_per_attempt),
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(reason),
                });
                break;
            }
        };

        // Verification passed -> optional pre-merge hook -> baseline check -> CAS merge.
        if let Some(hook) = pre_merge_hook {
            hook(&opts.repo_dir);
        }
        let observed_ws = capture_workspace_identity(&opts.repo_dir)?;
        let observed_head = observed_ws.head.commit().to_string();
        let baseline_clean = observed_ws == baseline_ws;
        let _ = store.execute_command(
            &run_id,
            idem_key(&format!("baseline-{attempt_num}")).as_deref(),
            next_ts(),
            Command::RecordBaselineCheck {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                observed_commit: observed_head.clone(),
                clean: baseline_clean,
                reason: if baseline_clean {
                    None
                } else {
                    Some(format!(
                        "workspace or branch drifted before merge: expected=({}), observed=({})",
                        baseline_ws.describe(),
                        observed_ws.describe()
                    ))
                },
            },
        )?;
        merge_report.observed_head = Some(observed_head.clone());

        if !baseline_clean {
            fs::create_dir_all(&artifacts_dir)?;
            let patch_dest = artifacts_dir.join(format!("{att_id}-drift.patch"));
            let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
            let diag = format!(
                "baseline/branch drift before merge: expected=({}), observed=({})",
                baseline_ws.describe(),
                observed_ws.describe()
            );
            let diag_dest = artifacts_dir.join(format!("{att_id}-drift.diagnostic.txt"));
            let _ = fs::write(&diag_dest, &diag);
            artifacts.push(patch_dest.display().to_string());
            artifacts.push(diag_dest.display().to_string());
            errors.push(diag.clone());
            let _ = store.execute_command(
                &run_id,
                idem_key(&format!("merge-{attempt_num}")).as_deref(),
                next_ts(),
                Command::RecordMerge {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: MergeStatus::Drifted,
                    merged_commit: None,
                    patch_path: Some(patch_dest.display().to_string()),
                    diagnostic: Some(diag.clone()),
                },
            )?;
            merge_report.status = MergeStatus::Drifted;
            merge_report.patch_path = Some(patch_dest.display().to_string());
            merge_report.diagnostic = Some(diag);
            settle_failed_delivery(
                &mut store,
                &run_id,
                &res_id,
                &mut next_ts,
                cost_amount,
                &mut current_state,
                idem_key(&format!("settle-{attempt_num}")).as_deref(),
            )?;
            finish_pipeline_dispatch(
                &store,
                &req_id,
                dispatch_started,
                "completed",
                Some(cost_amount),
                &task.budget_unit,
                attempt_t0_ms,
                None,
                None,
                None,
                outcome.duration_ms,
            )?;
            if dispatch_started {
                store.record_dispatch_verification(
                    &req_id,
                    &StoredDispatchVerification {
                        outcome: VerificationOutcome::VerifiedOk,
                        failure_signature: None,
                        tests_run: Some(outcome.tests_run),
                        baseline_tests_run: prior_min_tests,
                        verify_ms: Some(outcome.duration_ms),
                    },
                )?;
            }
            let _ = store.complete_leased_task(
                &lease,
                QueueStatus::Failed,
                merge_report.diagnostic.as_deref(),
                wall_now_ms(),
            );
            attempt_reports.push(PipelineAttemptReport {
                attempt_id: att_id,
                attempt_number: attempt_num,
                branch,
                source_kind: resp.source_kind,
                reserved: task.reserve_per_attempt,
                settled: Some(cost_amount),
                held_unknown: None,
                edited_files,
                execution_status: ExecutionStatus::Succeeded,
                verification_status: VerificationStatus::Passed,
                verification: Some(outcome),
                error: merge_report.diagnostic.clone(),
            });
            break;
        }

        fs::create_dir_all(&artifacts_dir)?;
        let patch_path = artifacts_dir.join(format!("{att_id}.patch"));
        let merge_outcome = merge_branch_safely_with_identity(
            &opts.repo_dir,
            &baseline_ws,
            &branch,
            &patch_path,
            &format!("merge: deliver verified {}/{}", task.task_id, att_id),
            None,
        )?;

        match merge_outcome {
            MergeOutcome::Applied { merged_commit } => {
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Applied,
                        merged_commit: Some(merged_commit.clone()),
                        patch_path: None,
                        diagnostic: None,
                    },
                )?;
                merge_report.status = MergeStatus::Applied;
                merge_report.merged_commit = Some(merged_commit.clone());
                let applied_merge_meta = serde_json::json!({
                    "appliedMerge": {
                        "repoDir": opts.repo_dir.display().to_string(),
                        "repoCommonDir": baseline_ws.repo_common_dir.display().to_string(),
                        "worktreeRoot": baseline_ws.worktree_root.display().to_string(),
                        "gitDir": baseline_ws.git_dir.display().to_string(),
                        "baselineCommit": baseline_commit,
                        "mergedCommit": merged_commit,
                        "targetHead": baseline_ws.head,
                        "mergeReceiptPath": merge_receipt_path(&baseline_ws.git_dir, &merged_commit).display().to_string(),
                        "attemptId": att_id,
                        "testFiles": task.test_files,
                        "verifier": task.verifier,
                        "timeoutMs": opts.timeout_ms.max(50),
                    }
                });
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &applied_merge_meta,
                    wall_now_ms(),
                );

                let mut pm = task
                    .verifier
                    .run(&opts.repo_dir, &task.test_files, &bench_cfg)?;
                let pm_gate = task
                    .verifier
                    .evaluate_outcome("post-merge", &pm, expected_min_tests);
                if pm_gate.test_count_regression {
                    pm.passed = false;
                }
                post_merge_verify = Some(pm.clone());
                let pm_passed = pm_gate.passed;

                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("post-merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: if pm_passed {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: task.verifier.summary_with_gate("post-merge", &pm_gate, &pm),
                    },
                )?;

                let total_verify_ms = outcome.duration_ms.saturating_add(pm.duration_ms);
                if !pm_passed {
                    let pm_sig = verification_failure_signature(&pm, &pm_gate);
                    let rb_dir = artifacts_dir.join(format!("rollback-{att_id}"));
                    let pm_reason = if pm_gate.test_count_regression {
                        pm_gate.diagnostic.clone().unwrap_or_else(|| {
                            "post-merge verification failed [test_count_regression]".into()
                        })
                    } else {
                        "post-merge verification failed".into()
                    };
                    match rollback_merge_with_identity(
                        &opts.repo_dir,
                        &baseline_ws,
                        &merged_commit,
                        Some(&rb_dir),
                    ) {
                        Ok(rb) => {
                            if let Some(p) = rb.patch_path.clone() {
                                artifacts.push(p.clone());
                                merge_report.patch_path = Some(p);
                            }
                            if let Some(d) = rb.diagnostic_path.clone() {
                                artifacts.push(d);
                            }
                            merge_report.status = MergeStatus::RolledBack;
                            merge_report.rolled_back = true;
                            merge_report.diagnostic =
                                Some(format!("{pm_reason}; rolled back cleanly"));
                            let _ = store.execute_command(
                                &run_id,
                                idem_key(&format!("rollback-{attempt_num}")).as_deref(),
                                next_ts(),
                                Command::RecordMerge {
                                    task_id: task.task_id.clone(),
                                    attempt_id: att_id.clone(),
                                    status: MergeStatus::RolledBack,
                                    merged_commit: Some(merged_commit.clone()),
                                    patch_path: merge_report.patch_path.clone(),
                                    diagnostic: merge_report.diagnostic.clone(),
                                },
                            )?;
                        }
                        Err(e) => {
                            let (refusal_patch, refusal_diag) = match &e {
                                GitOpError::RollbackRefused {
                                    patch_path,
                                    diagnostic_path,
                                    ..
                                } => (patch_path.clone(), diagnostic_path.clone()),
                                _ => (None, None),
                            };
                            if let Some(p) = refusal_patch.clone() {
                                artifacts.push(p.clone());
                                merge_report.patch_path = Some(p);
                            }
                            if let Some(d) = refusal_diag.clone() {
                                artifacts.push(d);
                            }
                            let msg = format!("{pm_reason}; post-merge rollback refused: {e}");
                            errors.push(msg.clone());
                            merge_report.status = MergeStatus::Applied;
                            merge_report.rolled_back = false;
                            merge_report.diagnostic = Some(msg.clone());
                            let _ = store.merge_queue_payload_json(
                                &run_id,
                                &task.task_id,
                                &serde_json::json!({
                                    "rollbackRefusal": {
                                        "reason": msg,
                                        "mergedCommit": merged_commit,
                                        "baselineCommit": baseline_commit,
                                        "patchPath": refusal_patch,
                                        "diagnosticPath": refusal_diag,
                                    }
                                }),
                                wall_now_ms(),
                            );
                        }
                    }
                    errors.push(format!("{pm_reason}; delivery blocked"));
                    settle_failed_delivery(
                        &mut store,
                        &run_id,
                        &res_id,
                        &mut next_ts,
                        cost_amount,
                        &mut current_state,
                        idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    )?;
                    let fail_reason = if !merge_report.rolled_back {
                        "rollback_failed"
                    } else if pm_gate.test_count_regression {
                        "reward_tamper"
                    } else {
                        "verify_failed"
                    };
                    finish_pipeline_dispatch(
                        &store,
                        &req_id,
                        dispatch_started,
                        "completed",
                        Some(cost_amount),
                        &task.budget_unit,
                        attempt_t0_ms,
                        Some(fail_reason),
                        Some("capability"),
                        Some(fail_reason),
                        total_verify_ms,
                    )?;
                    if dispatch_started {
                        let v_outcome = if !merge_report.rolled_back {
                            VerificationOutcome::RollbackFailed
                        } else if pm_gate.test_count_regression {
                            VerificationOutcome::RewardTamper
                        } else {
                            VerificationOutcome::VerifyFailed
                        };
                        store.record_dispatch_verification(
                            &req_id,
                            &StoredDispatchVerification {
                                outcome: v_outcome,
                                failure_signature: Some(&pm_sig),
                                tests_run: Some(pm.tests_run),
                                baseline_tests_run: prior_min_tests,
                                verify_ms: Some(total_verify_ms),
                            },
                        )?;
                    }
                    let neg_stage = if !merge_report.rolled_back {
                        "post_merge_rollback_failed"
                    } else {
                        "post_merge_verify"
                    };
                    let neg_class = if pm_gate.test_count_regression {
                        "reward_tamper"
                    } else if !merge_report.rolled_back {
                        "rollback_failed"
                    } else {
                        "capability"
                    };
                    redact_and_record_negative_result(
                        &store,
                        Some(&run_id),
                        Some(&task.task_id),
                        &baseline_commit,
                        &patch_sha256,
                        neg_stage,
                        neg_class,
                        &pm_sig,
                        &pm_reason,
                        Some(slot_id),
                        wall_now_ms(),
                    )?;
                    let _ = store.complete_leased_task(
                        &lease,
                        QueueStatus::Failed,
                        merge_report.diagnostic.as_deref(),
                        wall_now_ms(),
                    );
                    attempt_reports.push(PipelineAttemptReport {
                        attempt_id: att_id,
                        attempt_number: attempt_num,
                        branch,
                        source_kind: resp.source_kind,
                        reserved: task.reserve_per_attempt,
                        settled: Some(cost_amount),
                        held_unknown: None,
                        edited_files,
                        execution_status: ExecutionStatus::Succeeded,
                        verification_status: VerificationStatus::Passed,
                        verification: Some(outcome),
                        error: merge_report.diagnostic.clone(),
                    });
                    break;
                }

                // Settle budget FIRST; never record delivery if settlement fails or becomes unknown.
                match store.execute_command(
                    &run_id,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id.clone(),
                        actual_amount: cost_amount,
                        note: Some(format!("attempt {attempt_num} logical units")),
                    },
                ) {
                    Ok(_) => {}
                    Err(err) => {
                        let reason = format!("settlement failed after post-merge verify: {err}");
                        errors.push(reason.clone());
                        let rb_dir = artifacts_dir.join(format!("rollback-settle-{att_id}"));
                        match rollback_merge_with_identity(
                            &opts.repo_dir,
                            &baseline_ws,
                            &merged_commit,
                            Some(&rb_dir),
                        ) {
                            Ok(rb) => {
                                if let Some(p) = rb.patch_path.clone() {
                                    artifacts.push(p.clone());
                                    merge_report.patch_path = Some(p);
                                }
                                if let Some(d) = rb.diagnostic_path.clone() {
                                    artifacts.push(d);
                                }
                                merge_report.status = MergeStatus::RolledBack;
                                merge_report.rolled_back = true;
                                merge_report.diagnostic = Some(reason.clone());
                                let _ = store.execute_command(
                                    &run_id,
                                    idem_key(&format!("rollback-settle-{attempt_num}")).as_deref(),
                                    next_ts(),
                                    Command::RecordMerge {
                                        task_id: task.task_id.clone(),
                                        attempt_id: att_id.clone(),
                                        status: MergeStatus::RolledBack,
                                        merged_commit: Some(merged_commit.clone()),
                                        patch_path: merge_report.patch_path.clone(),
                                        diagnostic: Some(reason.clone()),
                                    },
                                )?;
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
                                if let Some(p) = refusal_patch.clone() {
                                    artifacts.push(p.clone());
                                    merge_report.patch_path = Some(p);
                                }
                                if let Some(d) = refusal_diag.clone() {
                                    artifacts.push(d);
                                }
                                let rb_msg =
                                    format!("rollback refused after settlement failure: {rb_err}");
                                errors.push(rb_msg.clone());
                                merge_report.status = MergeStatus::Applied;
                                merge_report.rolled_back = false;
                                merge_report.diagnostic = Some(rb_msg.clone());
                                let _ = store.merge_queue_payload_json(
                                    &run_id,
                                    &task.task_id,
                                    &serde_json::json!({
                                        "rollbackRefusal": {
                                            "reason": rb_msg,
                                            "mergedCommit": merged_commit,
                                            "baselineCommit": baseline_commit,
                                            "patchPath": refusal_patch,
                                            "diagnosticPath": refusal_diag,
                                        }
                                    }),
                                    wall_now_ms(),
                                );
                            }
                        }
                        let unk = store.execute_command(
                            &run_id,
                            idem_key(&format!("unknown-{attempt_num}")).as_deref(),
                            next_ts(),
                            Command::MarkBudgetUnknown {
                                reservation_id: res_id.clone(),
                                reason: reason.clone(),
                            },
                        )?;
                        current_state = unk.state;
                        let fail_reason = if !merge_report.rolled_back {
                            "rollback_failed"
                        } else {
                            "settlement_failed"
                        };
                        finish_pipeline_dispatch(
                            &store,
                            &req_id,
                            dispatch_started,
                            "completed",
                            None,
                            &task.budget_unit,
                            attempt_t0_ms,
                            Some(fail_reason),
                            Some("transient"),
                            Some(fail_reason),
                            total_verify_ms,
                        )?;
                        if dispatch_started {
                            let v_outcome = if !merge_report.rolled_back {
                                VerificationOutcome::RollbackFailed
                            } else {
                                VerificationOutcome::VerifyFailed
                            };
                            store.record_dispatch_verification(
                                &req_id,
                                &StoredDispatchVerification {
                                    outcome: v_outcome,
                                    failure_signature: Some("post_merge:settlement_failed"),
                                    tests_run: Some(pm.tests_run),
                                    baseline_tests_run: prior_min_tests,
                                    verify_ms: Some(total_verify_ms),
                                },
                            )?;
                        }
                        redact_and_record_negative_result(
                            &store,
                            Some(&run_id),
                            Some(&task.task_id),
                            &baseline_commit,
                            &patch_sha256,
                            "post_merge_settlement",
                            if !merge_report.rolled_back {
                                "rollback_failed"
                            } else {
                                "transient"
                            },
                            "post_merge:settlement_failed",
                            &reason,
                            Some(slot_id),
                            wall_now_ms(),
                        )?;
                        let _ = store.complete_leased_task(
                            &lease,
                            QueueStatus::ReconciliationPending,
                            Some(&reason),
                            wall_now_ms(),
                        );
                        attempt_reports.push(PipelineAttemptReport {
                            attempt_id: att_id,
                            attempt_number: attempt_num,
                            branch,
                            source_kind: resp.source_kind,
                            reserved: task.reserve_per_attempt,
                            settled: None,
                            held_unknown: Some(task.reserve_per_attempt),
                            edited_files,
                            execution_status: ExecutionStatus::Succeeded,
                            verification_status: VerificationStatus::Passed,
                            verification: Some(outcome),
                            error: Some(reason),
                        });
                        break;
                    }
                }
                let del_out = store.execute_command(
                    &run_id,
                    idem_key(&format!("deliver-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordDelivery {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                    },
                )?;
                current_state = del_out.state;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    total_verify_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(pm.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(total_verify_ms),
                        },
                    )?;
                }
                let _ =
                    store.complete_leased_task(&lease, QueueStatus::Completed, None, wall_now_ms());
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: None,
                });
                break;
            }
            MergeOutcome::Drifted {
                observed_head,
                patch_path: pp,
                diagnostic,
                ..
            } => {
                artifacts.push(pp.clone());
                errors.push(diagnostic.clone());
                merge_report.status = MergeStatus::Drifted;
                merge_report.observed_head = Some(observed_head);
                merge_report.patch_path = Some(pp.clone());
                merge_report.diagnostic = Some(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Drifted,
                        merged_commit: None,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic.clone()),
                    },
                )?;
                settle_failed_delivery(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                )?;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(diagnostic),
                });
                break;
            }
            MergeOutcome::Conflict {
                patch_path: pp,
                diagnostic,
            } => {
                artifacts.push(pp.clone());
                errors.push(diagnostic.clone());
                merge_report.status = MergeStatus::Conflict;
                merge_report.patch_path = Some(pp.clone());
                merge_report.diagnostic = Some(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    idem_key(&format!("merge-{attempt_num}")).as_deref(),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Conflict,
                        merged_commit: None,
                        patch_path: Some(pp),
                        diagnostic: Some(diagnostic.clone()),
                    },
                )?;
                settle_failed_delivery(
                    &mut store,
                    &run_id,
                    &res_id,
                    &mut next_ts,
                    cost_amount,
                    &mut current_state,
                    idem_key(&format!("settle-{attempt_num}")).as_deref(),
                )?;
                finish_pipeline_dispatch(
                    &store,
                    &req_id,
                    dispatch_started,
                    "completed",
                    Some(cost_amount),
                    &task.budget_unit,
                    attempt_t0_ms,
                    None,
                    None,
                    None,
                    outcome.duration_ms,
                )?;
                if dispatch_started {
                    store.record_dispatch_verification(
                        &req_id,
                        &StoredDispatchVerification {
                            outcome: VerificationOutcome::VerifiedOk,
                            failure_signature: None,
                            tests_run: Some(outcome.tests_run),
                            baseline_tests_run: prior_min_tests,
                            verify_ms: Some(outcome.duration_ms),
                        },
                    )?;
                }
                let _ = store.complete_leased_task(
                    &lease,
                    QueueStatus::Failed,
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempt_reports.push(PipelineAttemptReport {
                    attempt_id: att_id,
                    attempt_number: attempt_num,
                    branch,
                    source_kind: resp.source_kind,
                    reserved: task.reserve_per_attempt,
                    settled: Some(cost_amount),
                    held_unknown: None,
                    edited_files,
                    execution_status: ExecutionStatus::Succeeded,
                    verification_status: VerificationStatus::Passed,
                    verification: Some(outcome),
                    error: Some(diagnostic),
                });
                break;
            }
        }
    }

    let _ = store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;

    let replay = SqliteStore::open_read_only(&opts.db_path)?.replay_verify(&run_id)?;
    let final_task = &current_state.tasks[&task.task_id];
    let final_acct = &current_state.budgets[&task.budget_unit];
    let delivery_status = final_task.four_state.delivery_status;
    let ok = replay.ok
        && delivery_status == DeliveryStatus::Delivered
        && errors.is_empty()
        && final_acct.unknown_pending_count == 0;

    if !ok && errors.is_empty() {
        if let Some(last_err) = attempt_reports.iter().rev().find_map(|a| a.error.clone()) {
            errors.push(last_err);
        } else {
            errors.push(format!(
                "pipeline did not reach delivered state (deliveryStatus={delivery_status:?}, replayOk={})",
                replay.ok
            ));
        }
    }

    Ok(PipelineReport {
        schema_version: 1,
        ok,
        replayed_idempotently: false,
        run_id,
        task_id: task.task_id,
        task_spec_hash,
        repo: opts.repo_dir.display().to_string(),
        db: opts.db_path.display().to_string(),
        provider_script_hash,
        provider_source_kind: source_kind,
        worktree: last_worktree,
        attempts: attempt_reports,
        verification: last_verification,
        merge: merge_report,
        post_merge_verify,
        settlement: PipelineSettlementReport {
            unit: final_acct.unit.clone(),
            is_real_currency: final_acct.is_real_currency,
            initial: final_acct.initial,
            available: final_acct.available,
            reserved: final_acct.reserved,
            settled: final_acct.settled,
            unknown_held: final_acct.unknown_held,
            unknown_pending_count: final_acct.unknown_pending_count,
            cost_known: false,
        },
        replay: Some(replay),
        delivery_status,
        errors,
        artifacts,
    })
}
