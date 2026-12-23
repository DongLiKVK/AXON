//! Routed offline execution pipeline (`axon route run`).
//!
//! Combines `axon-router` (`DispatchGuard`, `RoutingStrategy`), `axon-provider`
//! (`GuardedProvider<LegacyAxonAdapter>`), isolated Git worktrees, Node or Cargo verification,
//! CAS baseline merge/rollback, conservative unknown-cost holds, and read-only replay.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use axon_bench::BenchConfig;
use axon_core::{
    BudgetUnitSpec, Command, DeliveryStatus, ExecutionStatus, MergeStatus, VerificationStatus,
};
use axon_provider::{
    BackpressureLimiter, CircuitBreaker, GuardedProvider, LegacyAxonAdapter, Provider,
    ProviderError, ProviderRequest, ProviderSourceKind,
};
use axon_router::{DispatchGuard, RoutingStrategy};
use axon_store::{QueueStatus, ReplayVerification, SqliteStore};
use serde::Serialize;
use tempfile::TempDir;
use thiserror::Error;
use uuid::Uuid;

use crate::git_ops::{
    GitOpError, MergeOutcome, WorktreeGuard, capture_workspace_identity, commit_all,
    create_owned_worktree, is_dirty_tracked, merge_branch_safely_with_identity, merge_receipt_path,
    preserve_patch, rollback_merge_with_identity,
};
use crate::pipeline::{
    CandidatePayload, CostProvenanceMode, PipelineError, ResolvedCost, TaskSpec,
    finalize_attempt_budget, resolve_attempt_cost, run_l0_diff_preflight,
    safe_write_worktree_edits, wall_now_ms,
};

#[derive(Debug, Error)]
pub enum RouteRunError {
    #[error("pipeline error: {0}")]
    Pipeline(#[from] PipelineError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("store error: {0}")]
    Store(#[from] axon_store::StoreError),

    #[error("git error: {0}")]
    Git(#[from] GitOpError),

    #[error("invalid loopback provider URL: {0}")]
    InvalidUrl(String),
}

/// Parameters for [`run_routed_pipeline`].
#[derive(Debug, Clone)]
pub struct RouteRunOptions {
    pub strategy: RoutingStrategy,
    pub task_path: PathBuf,
    pub repo_dir: PathBuf,
    pub db_path: PathBuf,
    pub provider_url: String,
    pub budget: u64,
    pub reserve_per_attempt: Option<u64>,
    pub timeout_ms: u64,
    pub max_concurrency: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutedAttemptEntry {
    pub attempt_number: u32,
    pub model: String,
    pub dispatch_key: String,
    pub source_kind: ProviderSourceKind,
    pub reserved: u64,
    pub settled: Option<u64>,
    pub held_unknown: Option<u64>,
    pub verification_passed: bool,
    pub cost_known: bool,
    pub error: Option<String>,
}

/// JSON report emitted by `axon route run --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteRunReport {
    pub schema_version: u32,
    pub ok: bool,
    #[serde(rename = "runId")]
    pub run_id: String,
    pub strategy: String,
    pub task_id: String,
    pub data_origin: String,
    pub delivery_status: DeliveryStatus,
    pub merge_status: MergeStatus,
    pub merged_commit: Option<String>,
    pub rolled_back: bool,
    pub budget_unit: String,
    pub initial_budget: u64,
    pub available_budget: u64,
    pub settled_budget: u64,
    pub unknown_held: u64,
    pub unknown_pending_count: u64,
    pub duplicate_dispatches_rejected: usize,
    pub attempts: Vec<RoutedAttemptEntry>,
    pub replay: ReplayVerification,
    pub errors: Vec<String>,
    #[serde(default)]
    pub artifacts: Vec<String>,
    #[serde(default)]
    pub recovery_commands: Vec<String>,
}

fn validate_loopback(url: &str) -> Result<(), RouteRunError> {
    let lower = url.to_ascii_lowercase();
    let ok = lower.starts_with("http://127.0.0.1:")
        || lower == "http://127.0.0.1"
        || lower.starts_with("http://127.0.0.1/")
        || lower.starts_with("http://localhost:")
        || lower == "http://localhost"
        || lower.starts_with("http://localhost/")
        || lower.starts_with("http://[::1]:")
        || lower == "http://[::1]"
        || lower.starts_with("http://[::1]/");
    if !ok {
        return Err(RouteRunError::InvalidUrl(format!(
            "`{url}` must target loopback HTTP in offline routed execution"
        )));
    }
    Ok(())
}

/// Execute one task under a `SingleModel` or `LowCostEscalate` strategy via loopback mock HTTP.
pub fn run_routed_pipeline(opts: &RouteRunOptions) -> Result<RouteRunReport, RouteRunError> {
    validate_loopback(&opts.provider_url)?;
    let task_bytes = fs::read(&opts.task_path)?;
    let task: TaskSpec = serde_json::from_slice(&task_bytes)?;
    let (test_ci, allow_ci): (BTreeSet<String>, Option<BTreeSet<String>>) = task.validate()?;

    task.verifier.check_security(task.minimum_security)?;
    let tiers: Vec<String> = match &opts.strategy {
        RoutingStrategy::SingleModel { model } => vec![model.clone()],
        RoutingStrategy::LowCostEscalate { tiers } => tiers.clone(),
    };
    let reserve = opts.reserve_per_attempt.unwrap_or(task.reserve_per_attempt);
    let max_attempts = match &opts.strategy {
        RoutingStrategy::SingleModel { .. } => task.max_attempts.max(1),
        RoutingStrategy::LowCostEscalate { .. } => (tiers.len() as u32).max(1),
    };

    let limiter = Arc::new(BackpressureLimiter::new(opts.max_concurrency.max(1)));
    let breaker = Arc::new(CircuitBreaker::new(2, 200));
    let provider = GuardedProvider::new(
        LegacyAxonAdapter::new_mock_protocol_client(opts.provider_url.clone()),
        limiter,
        breaker,
    );

    let baseline_ws = capture_workspace_identity(&opts.repo_dir)?;
    let baseline_commit = baseline_ws.head.commit().to_string();
    let run_id = format!("rroute_{}", Uuid::new_v4().simple());
    let mut store = SqliteStore::open(&opts.db_path)?;
    let mut ts = 1_000u64;
    let mut next_ts = || {
        ts += 100;
        ts
    };

    let _init = store.execute_command(
        &run_id,
        Some("init"),
        next_ts(),
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: task.budget_unit.clone(),
                is_real_currency: false,
                initial: opts.budget,
            }],
        },
    )?;
    let create = store.execute_command(
        &run_id,
        Some("create"),
        next_ts(),
        Command::CreateTask {
            task_id: task.task_id.clone(),
            title: task.title.clone(),
        },
    )?;

    let mut current_state = create.state;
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
        max_attempts,
        Some(&init_payload),
        wall_now_ms(),
    )?;
    let lease_ttl_ms = opts.timeout_ms.max(15_000).saturating_add(60_000);
    let worker_id = format!("route-pid-{}", std::process::id());
    let mut guard = DispatchGuard::default();
    let mut attempts = Vec::new();
    let mut errors = Vec::new();
    let mut artifacts = Vec::new();
    let mut recovery_commands = Vec::new();
    let mut merge_status = MergeStatus::Pending;
    let mut merged_commit = None;
    let mut rolled_back = false;
    let sandbox = TempDir::new()?;
    let artifacts_dir = opts
        .db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(format!("{run_id}-artifacts"));
    let bench_cfg = BenchConfig {
        timeout_ms: opts.timeout_ms.max(50),
        concurrency: 1,
        ..BenchConfig::default()
    };
    let run_short: String = run_id.chars().take(12).collect();

    for idx in 0..max_attempts {
        let model = match &opts.strategy {
            RoutingStrategy::SingleModel { .. } => &tiers[0],
            RoutingStrategy::LowCostEscalate { .. } => {
                &tiers[(idx as usize).min(tiers.len().saturating_sub(1))]
            }
        };
        let available = current_state
            .budgets
            .get(&task.budget_unit)
            .map_or(0, |b| b.available);
        if available < reserve {
            errors.push(format!(
                "budget cap stopped attempt {}: available={available}, needed={reserve}",
                idx + 1
            ));
            break;
        }
        let dispatch_key = format!("{model}#{}", idx + 1);
        if let Err(e) = guard.try_register(&task.task_id, &dispatch_key) {
            errors.push(e.to_string());
            continue;
        }

        let res_id = format!("res-{}", idx + 1);
        let att_id = format!("att-{}", idx + 1);
        let branch = format!("axon-route/{run_short}/{att_id}");

        let mut lease = store
            .claim_next_task(&run_id, &worker_id, wall_now_ms(), lease_ttl_ms, 1)?
            .ok_or_else(|| {
                RouteRunError::Pipeline(PipelineError::InvalidTaskSpec(format!(
                    "scheduler failed to lease task `{}` for attempt {}",
                    task.task_id,
                    idx + 1
                )))
            })?;

        let _ = store.execute_command(
            &run_id,
            Some(&format!("res-{}", idx + 1)),
            next_ts(),
            Command::ReserveBudget {
                reservation_id: res_id.clone(),
                task_id: task.task_id.clone(),
                unit: task.budget_unit.clone(),
                amount: reserve,
            },
        )?;
        let disp = store.execute_command(
            &run_id,
            Some(&format!("disp-{}", idx + 1)),
            next_ts(),
            Command::DispatchAttempt {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                reservation_id: res_id.clone(),
                baseline_commit: baseline_commit.clone(),
            },
        )?;
        current_state = disp.state;

        let wt_dir = sandbox.path().join(format!("wt-{}", idx + 1));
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
                return Err(RouteRunError::Git(err));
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

        let req = ProviderRequest {
            request_id: format!("{run_id}-{att_id}"),
            idempotency_key: Some(format!("{run_id}:{dispatch_key}")),
            model: model.clone(),
            messages: vec![axon_provider::ChatMessage {
                role: "user".into(),
                content: task.prompt.clone(),
            }],
            stream: false,
            max_tokens: None,
            timeout_ms: opts.timeout_ms.max(50),
            max_cost_tier: "free_pool".into(),
        };

        let invoke_res = provider.invoke(&req, &AtomicBool::new(false), &mut |_| {});
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let resp = match invoke_res {
            Ok(r) => r,
            Err(err) => {
                if let Some(cleanup_rec) = wt_guard.cleanup() {
                    let _ = store.merge_queue_payload_json(
                        &run_id,
                        &task.task_id,
                        &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                        wall_now_ms(),
                    );
                }
                let msg = format!("model `{model}` provider error: {err}");
                errors.push(msg.clone());
                let exec_status = if matches!(err, ProviderError::Timeout) {
                    ExecutionStatus::TimedOut
                } else {
                    ExecutionStatus::Failed
                };
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("fin-{}", idx + 1)),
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
                        Some(&format!("unk-{}", idx + 1)),
                        next_ts(),
                        Command::MarkBudgetUnknown {
                            reservation_id: res_id,
                            reason: msg.clone(),
                        },
                    )?;
                    current_state = out.state;
                    (None, Some(reserve))
                } else {
                    let out = store.execute_command(
                        &run_id,
                        Some(&format!("set-{}", idx + 1)),
                        next_ts(),
                        Command::SettleBudget {
                            reservation_id: res_id,
                            actual_amount: 0,
                            note: Some(msg.clone()),
                        },
                    )?;
                    current_state = out.state;
                    (Some(0), None)
                };
                let next_q = if ambiguous {
                    QueueStatus::ReconciliationPending
                } else if idx + 1 < max_attempts {
                    QueueStatus::Queued
                } else {
                    QueueStatus::Failed
                };
                let _ = store.complete_leased_task(&lease, next_q, Some(&msg), wall_now_ms());
                attempts.push(RoutedAttemptEntry {
                    attempt_number: idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    source_kind: ProviderSourceKind::Mock,
                    reserved: reserve,
                    settled,
                    held_unknown,
                    verification_passed: false,
                    cost_known: false,
                    error: Some(msg),
                });
                if ambiguous {
                    break;
                }
                continue;
            }
        };

        let cost_known_val = resolve_attempt_cost(
            CostProvenanceMode::UpstreamUsageOnly,
            &task.budget_unit,
            &resp.usage,
            None,
            false,
            None,
        );
        let payload: CandidatePayload = match serde_json::from_str(&resp.text) {
            Ok(p) => p,
            Err(e) => {
                if let Some(cleanup_rec) = wt_guard.cleanup() {
                    let _ = store.merge_queue_payload_json(
                        &run_id,
                        &task.task_id,
                        &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                        wall_now_ms(),
                    );
                }
                let msg = format!("invalid candidate JSON from `{model}`: {e}");
                errors.push(msg.clone());
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("fin-{}", idx + 1)),
                    next_ts(),
                    Command::FinishExecution {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: ExecutionStatus::Failed,
                        summary: msg.clone(),
                    },
                )?;
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    reserve,
                    &cost_known_val,
                    "routed invalid candidate JSON",
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    Some(&format!("set-parse-{}", idx + 1)),
                    Some(&format!("unk-parse-{}", idx + 1)),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&msg),
                    wall_now_ms(),
                );
                attempts.push(RoutedAttemptEntry {
                    attempt_number: idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    source_kind: resp.source_kind,
                    reserved: reserve,
                    settled,
                    held_unknown,
                    verification_passed: false,
                    cost_known: cost_known_val.is_known(),
                    error: Some(msg),
                });
                break;
            }
        };

        if let Err(e) = run_l0_diff_preflight(
            &wt_dir,
            &payload.edits.0,
            &test_ci,
            allow_ci.as_ref(),
        )
        .and_then(|()| {
            safe_write_worktree_edits(&wt_dir, &payload.edits.0, &test_ci, allow_ci.as_ref())
        }) {
            if let Some(cleanup_rec) = wt_guard.cleanup() {
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                    wall_now_ms(),
                );
            }
            errors.push(e.clone());
            let _ = store.execute_command(
                &run_id,
                Some(&format!("fin-{}", idx + 1)),
                next_ts(),
                Command::FinishExecution {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: ExecutionStatus::Failed,
                    summary: e.clone(),
                },
            )?;
            let edit_cost = resolve_attempt_cost(
                CostProvenanceMode::UpstreamUsageOnly,
                &task.budget_unit,
                &resp.usage,
                payload.actual_cost,
                payload.mark_unknown,
                payload.unknown_reason.as_deref(),
            );
            let (settled, held_unknown, _) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                reserve,
                &edit_cost,
                "routed rejected candidate edits",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                Some(&format!("set-edit-{}", idx + 1)),
                Some(&format!("unk-edit-{}", idx + 1)),
            )?;
            let _ = store.complete_leased_task(
                &lease,
                if held_unknown.is_some() {
                    QueueStatus::ReconciliationPending
                } else {
                    QueueStatus::Failed
                },
                Some(&e),
                wall_now_ms(),
            );
            attempts.push(RoutedAttemptEntry {
                attempt_number: idx + 1,
                model: model.clone(),
                dispatch_key,
                source_kind: resp.source_kind,
                reserved: reserve,
                settled,
                held_unknown,
                verification_passed: false,
                cost_known: edit_cost.is_known(),
                error: Some(e),
            });
            break;
        }
        if !is_dirty_tracked(&wt_dir)? {
            if let Some(cleanup_rec) = wt_guard.cleanup() {
                let _ = store.merge_queue_payload_json(
                    &run_id,
                    &task.task_id,
                    &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                    wall_now_ms(),
                );
            }
            let msg = format!(
                "candidate edits produced no file changes (empty diff) from `{model}` on attempt {}",
                idx + 1
            );
            errors.push(msg.clone());
            let _ = store.execute_command(
                &run_id,
                Some(&format!("fin-{}", idx + 1)),
                next_ts(),
                Command::FinishExecution {
                    task_id: task.task_id.clone(),
                    attempt_id: att_id.clone(),
                    status: ExecutionStatus::Failed,
                    summary: msg.clone(),
                },
            )?;
            let noop_cost = resolve_attempt_cost(
                CostProvenanceMode::UpstreamUsageOnly,
                &task.budget_unit,
                &resp.usage,
                payload.actual_cost,
                payload.mark_unknown,
                payload.unknown_reason.as_deref(),
            );
            let (settled, held_unknown, _) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                reserve,
                &noop_cost,
                "routed no-op candidate edit",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                Some(&format!("set-noop-{}", idx + 1)),
                Some(&format!("unk-noop-{}", idx + 1)),
            )?;
            let stop_after = held_unknown.is_some();
            let _ = store.complete_leased_task(
                &lease,
                if stop_after {
                    QueueStatus::ReconciliationPending
                } else if idx + 1 < max_attempts {
                    QueueStatus::Queued
                } else {
                    QueueStatus::Failed
                },
                Some(&msg),
                wall_now_ms(),
            );
            attempts.push(RoutedAttemptEntry {
                attempt_number: idx + 1,
                model: model.clone(),
                dispatch_key,
                source_kind: resp.source_kind,
                reserved: reserve,
                settled,
                held_unknown,
                verification_passed: false,
                cost_known: noop_cost.is_known(),
                error: Some(msg),
            });
            if stop_after {
                break;
            }
            continue;
        }
        let _ = commit_all(&wt_dir, &format!("route({model}): candidate {}", idx + 1))?;
        let ver = task.verifier.run(&wt_dir, &task.test_files, &bench_cfg);
        if let Some(cleanup_rec) = wt_guard.cleanup() {
            let _ = store.merge_queue_payload_json(
                &run_id,
                &task.task_id,
                &serde_json::json!({ "worktreeCleanup": cleanup_rec }),
                wall_now_ms(),
            );
        }
        if let Ok(renewed) = store.heartbeat_lease(&lease, wall_now_ms(), lease_ttl_ms) {
            lease = renewed;
        }
        let ver = ver?;
        let ver_passed = ver.infra_error.is_none()
            && ver.passed
            && ver.exit_code == Some(0)
            && ver.tests_run > 0
            && ver.tests_failed == 0;

        let _ = store.execute_command(
            &run_id,
            Some(&format!("fin-{}", idx + 1)),
            next_ts(),
            Command::FinishExecution {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: ExecutionStatus::Succeeded,
                summary: format!("model={model} applied"),
            },
        )?;
        let _ = store.execute_command(
            &run_id,
            Some(&format!("ver-{}", idx + 1)),
            next_ts(),
            Command::RecordVerification {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                status: if ver_passed {
                    VerificationStatus::Passed
                } else {
                    VerificationStatus::Failed
                },
                exit_code: ver.exit_code,
                tests_run: ver.tests_run,
                tests_failed: ver.tests_failed,
                summary: format!("model={model} worktree {}", task.verifier.label()),
            },
        )?;

        let resolved_cost = resolve_attempt_cost(
            CostProvenanceMode::UpstreamUsageOnly,
            &task.budget_unit,
            &resp.usage,
            payload.actual_cost,
            payload.mark_unknown,
            payload.unknown_reason.as_deref(),
        );
        let settleable_cap = current_state
            .budgets
            .get(&task.budget_unit)
            .map_or(0, |b| b.available.saturating_add(reserve));
        let overrun_reason = match &resolved_cost {
            ResolvedCost::Confirmed { amount, .. } if *amount > settleable_cap => Some(format!(
                "budget overrun in unit {}: reserved={reserve}, actual={amount}, capacity={settleable_cap}",
                task.budget_unit
            )),
            _ => None,
        };
        let is_unknown =
            matches!(resolved_cost, ResolvedCost::Unknown { .. }) || overrun_reason.is_some();

        if !ver_passed {
            let (settled, held_unknown, err_opt) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                reserve,
                &resolved_cost,
                &format!("routed attempt {model}"),
                &mut next_ts,
                &mut errors,
                &mut current_state,
                Some(&format!("set-{}", idx + 1)),
                Some(&format!("unk-{}", idx + 1)),
            )?;
            let stop_after = held_unknown.is_some();
            let next_q = if stop_after {
                QueueStatus::ReconciliationPending
            } else if idx + 1 < max_attempts {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            let _ = store.complete_leased_task(&lease, next_q, err_opt.as_deref(), wall_now_ms());
            attempts.push(RoutedAttemptEntry {
                attempt_number: idx + 1,
                model: model.clone(),
                dispatch_key,
                source_kind: resp.source_kind,
                reserved: reserve,
                settled,
                held_unknown,
                verification_passed: false,
                cost_known: resolved_cost.is_known(),
                error: err_opt,
            });
            if stop_after {
                break;
            }
            continue;
        }

        // Pre-merge budget gate: NEVER merge when cost is unknown, conflicting, wrong-unit, or over total budget.
        if is_unknown {
            let reason = overrun_reason
                .clone()
                .or_else(|| match &resolved_cost {
                    ResolvedCost::Unknown { reason } => Some(reason.clone()),
                    ResolvedCost::Confirmed { .. } => None,
                })
                .unwrap_or_else(|| "provider omitted cost; holding reservation".into());
            fs::create_dir_all(&artifacts_dir)?;
            let patch_dest = artifacts_dir.join(format!("{att_id}-settlement-blocked.patch"));
            let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
            let diag_dest = artifacts_dir.join(format!("{att_id}-settlement-blocked.diag.txt"));
            let _ = fs::write(&diag_dest, &reason);
            let out = store.execute_command(
                &run_id,
                Some(&format!("unk-{}", idx + 1)),
                next_ts(),
                Command::MarkBudgetUnknown {
                    reservation_id: res_id,
                    reason: reason.clone(),
                },
            )?;
            current_state = out.state;
            errors.push(reason.clone());
            let _ = store.complete_leased_task(
                &lease,
                QueueStatus::ReconciliationPending,
                Some(&reason),
                wall_now_ms(),
            );
            attempts.push(RoutedAttemptEntry {
                attempt_number: idx + 1,
                model: model.clone(),
                dispatch_key,
                source_kind: resp.source_kind,
                reserved: reserve,
                settled: None,
                held_unknown: Some(reserve),
                verification_passed: true,
                cost_known: resolved_cost.is_known(),
                error: Some(reason),
            });
            break;
        }

        let observed_ws = capture_workspace_identity(&opts.repo_dir)?;
        let observed_head = observed_ws.head.commit().to_string();
        let clean = observed_ws == baseline_ws;
        let _ = store.execute_command(
            &run_id,
            Some(&format!("base-{}", idx + 1)),
            next_ts(),
            Command::RecordBaselineCheck {
                task_id: task.task_id.clone(),
                attempt_id: att_id.clone(),
                observed_commit: observed_head,
                clean,
                reason: if clean {
                    None
                } else {
                    Some(format!(
                        "baseline/branch drifted: expected=({}), observed=({})",
                        baseline_ws.describe(),
                        observed_ws.describe()
                    ))
                },
            },
        )?;
        if !clean {
            fs::create_dir_all(&artifacts_dir)?;
            let patch_dest = artifacts_dir.join(format!("{att_id}-drift.patch"));
            let _ = preserve_patch(&opts.repo_dir, &baseline_commit, &branch, &patch_dest);
            let diag = format!(
                "baseline/branch drifted before routed merge: expected=({}), observed=({})",
                baseline_ws.describe(),
                observed_ws.describe()
            );
            let diag_dest = artifacts_dir.join(format!("{att_id}-drift.diag.txt"));
            let _ = fs::write(&diag_dest, &diag);
            merge_status = MergeStatus::Drifted;
            errors.push(diag.clone());
            let _ = store.execute_command(
                &run_id,
                Some(&format!("merge-{}", idx + 1)),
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
            let (settled, held_unknown, _) = finalize_attempt_budget(
                &mut store,
                &run_id,
                &res_id,
                &task.budget_unit,
                reserve,
                &resolved_cost,
                "routed baseline/branch drift",
                &mut next_ts,
                &mut errors,
                &mut current_state,
                Some(&format!("set-drift-{}", idx + 1)),
                Some(&format!("unk-drift-{}", idx + 1)),
            )?;
            let _ = store.complete_leased_task(
                &lease,
                if held_unknown.is_some() {
                    QueueStatus::ReconciliationPending
                } else {
                    QueueStatus::Failed
                },
                Some(&diag),
                wall_now_ms(),
            );
            attempts.push(RoutedAttemptEntry {
                attempt_number: idx + 1,
                model: model.clone(),
                dispatch_key,
                source_kind: resp.source_kind,
                reserved: reserve,
                settled,
                held_unknown,
                verification_passed: true,
                cost_known: resolved_cost.is_known(),
                error: Some(diag),
            });
            break;
        }

        fs::create_dir_all(&artifacts_dir)?;
        let patch_path = artifacts_dir.join(format!("{att_id}.patch"));
        match merge_branch_safely_with_identity(
            &opts.repo_dir,
            &baseline_ws,
            &branch,
            &patch_path,
            &format!("merge(route): {}/{att_id}", task.task_id),
            None,
        )? {
            MergeOutcome::Applied { merged_commit: mc } => {
                merge_status = MergeStatus::Applied;
                merged_commit = Some(mc.clone());
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("merge-{}", idx + 1)),
                    next_ts(),
                    Command::RecordMerge {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: MergeStatus::Applied,
                        merged_commit: Some(mc.clone()),
                        patch_path: None,
                        diagnostic: None,
                    },
                )?;
                let applied_merge_meta = serde_json::json!({
                    "appliedMerge": {
                        "repoDir": opts.repo_dir.display().to_string(),
                        "repoCommonDir": baseline_ws.repo_common_dir.display().to_string(),
                        "worktreeRoot": baseline_ws.worktree_root.display().to_string(),
                        "gitDir": baseline_ws.git_dir.display().to_string(),
                        "baselineCommit": baseline_commit,
                        "mergedCommit": mc,
                        "targetHead": baseline_ws.head,
                        "mergeReceiptPath": merge_receipt_path(&baseline_ws.git_dir, &mc).display().to_string(),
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
                let pm = task
                    .verifier
                    .run(&opts.repo_dir, &task.test_files, &bench_cfg)?;
                let pm_ok = pm.infra_error.is_none()
                    && pm.passed
                    && pm.exit_code == Some(0)
                    && pm.tests_run > 0
                    && pm.tests_failed == 0;
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("pm-{}", idx + 1)),
                    next_ts(),
                    Command::RecordPostMergeVerification {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id.clone(),
                        status: if pm_ok {
                            VerificationStatus::Passed
                        } else {
                            VerificationStatus::Failed
                        },
                        exit_code: pm.exit_code,
                        tests_run: pm.tests_run,
                        tests_failed: pm.tests_failed,
                        summary: format!("routed post-merge {}", task.verifier.label()),
                    },
                )?;
                if !pm_ok {
                    let rb_dir = artifacts_dir.join(format!("rollback-{att_id}"));
                    let diag = match rollback_merge_with_identity(
                        &opts.repo_dir,
                        &baseline_ws,
                        &mc,
                        Some(&rb_dir),
                    ) {
                        Ok(rb) => {
                            if let Some(p) = rb.patch_path.clone() {
                                artifacts.push(p);
                            }
                            if let Some(d) = rb.diagnostic_path.clone() {
                                artifacts.push(d);
                            }
                            merge_status = MergeStatus::RolledBack;
                            rolled_back = true;
                            let d = "routed post-merge verification failed; rolled back cleanly"
                                .to_string();
                            let _ = store.execute_command(
                                &run_id,
                                Some(&format!("rb-{}", idx + 1)),
                                next_ts(),
                                Command::RecordMerge {
                                    task_id: task.task_id.clone(),
                                    attempt_id: att_id.clone(),
                                    status: MergeStatus::RolledBack,
                                    merged_commit: Some(mc),
                                    patch_path: rb.patch_path,
                                    diagnostic: Some(d.clone()),
                                },
                            )?;
                            d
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
                                artifacts.push(p);
                            }
                            if let Some(d) = refusal_diag.clone() {
                                artifacts.push(d);
                            }
                            merge_status = MergeStatus::Applied;
                            rolled_back = false;
                            let msg = format!("post-merge rollback refused: {rb_err}");
                            errors.push(msg.clone());
                            let db_str = opts.db_path.display().to_string();
                            recovery_commands.push(format!(
                                "axon inspect --db \"{db_str}\" --run-id \"{run_id}\" --format text"
                            ));
                            recovery_commands.push(format!(
                                "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --rollback-merge \"{}\" --json",
                                task.task_id
                            ));
                            let _ = store.merge_queue_payload_json(
                                &run_id,
                                &task.task_id,
                                &serde_json::json!({
                                    "rollbackRefusal": {
                                        "reason": msg,
                                        "mergedCommit": mc,
                                        "baselineCommit": baseline_commit,
                                        "patchPath": refusal_patch,
                                        "diagnosticPath": refusal_diag,
                                    }
                                }),
                                wall_now_ms(),
                            );
                            "routed post-merge verification failed; delivery blocked".to_string()
                        }
                    };
                    errors.push(diag.clone());
                    let (settled, held_unknown, _) = finalize_attempt_budget(
                        &mut store,
                        &run_id,
                        &res_id,
                        &task.budget_unit,
                        reserve,
                        &resolved_cost,
                        "routed post-merge rollback",
                        &mut next_ts,
                        &mut errors,
                        &mut current_state,
                        Some(&format!("set-rb-{}", idx + 1)),
                        Some(&format!("unk-rb-{}", idx + 1)),
                    )?;
                    let _ = store.complete_leased_task(
                        &lease,
                        if held_unknown.is_some() {
                            QueueStatus::ReconciliationPending
                        } else {
                            QueueStatus::Failed
                        },
                        Some(&diag),
                        wall_now_ms(),
                    );
                    attempts.push(RoutedAttemptEntry {
                        attempt_number: idx + 1,
                        model: model.clone(),
                        dispatch_key,
                        source_kind: resp.source_kind,
                        reserved: reserve,
                        settled,
                        held_unknown,
                        verification_passed: true,
                        cost_known: resolved_cost.is_known(),
                        error: Some(diag),
                    });
                    break;
                }
                // Settle budget FIRST; never record delivery if settlement fails.
                let amt = resolved_cost.confirmed_amount().unwrap_or(0);
                match store.execute_command(
                    &run_id,
                    Some(&format!("set-{}", idx + 1)),
                    next_ts(),
                    Command::SettleBudget {
                        reservation_id: res_id.clone(),
                        actual_amount: amt,
                        note: Some(format!("routed delivery via {model}")),
                    },
                ) {
                    Ok(_) => {}
                    Err(err) => {
                        let reason = format!("routed settlement failed after post-merge: {err}");
                        errors.push(reason.clone());
                        let rb_dir = artifacts_dir.join(format!("rollback-settle-{att_id}"));
                        match rollback_merge_with_identity(
                            &opts.repo_dir,
                            &baseline_ws,
                            &mc,
                            Some(&rb_dir),
                        ) {
                            Ok(rb) => {
                                if let Some(p) = rb.patch_path.clone() {
                                    artifacts.push(p);
                                }
                                if let Some(d) = rb.diagnostic_path.clone() {
                                    artifacts.push(d);
                                }
                                merge_status = MergeStatus::RolledBack;
                                rolled_back = true;
                                let _ = store.execute_command(
                                    &run_id,
                                    Some(&format!("rb-settle-{}", idx + 1)),
                                    next_ts(),
                                    Command::RecordMerge {
                                        task_id: task.task_id.clone(),
                                        attempt_id: att_id.clone(),
                                        status: MergeStatus::RolledBack,
                                        merged_commit: Some(mc),
                                        patch_path: rb.patch_path,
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
                                    artifacts.push(p);
                                }
                                if let Some(d) = refusal_diag.clone() {
                                    artifacts.push(d);
                                }
                                merge_status = MergeStatus::Applied;
                                rolled_back = false;
                                let rb_msg = format!(
                                    "rollback refused after routed settlement failure: {rb_err}"
                                );
                                errors.push(rb_msg.clone());
                                let db_str = opts.db_path.display().to_string();
                                recovery_commands.push(format!(
                                    "axon inspect --db \"{db_str}\" --run-id \"{run_id}\" --format text"
                                ));
                                recovery_commands.push(format!(
                                    "axon recover --db \"{db_str}\" --run-id \"{run_id}\" --rollback-merge \"{}\" --json",
                                    task.task_id
                                ));
                                let _ = store.merge_queue_payload_json(
                                    &run_id,
                                    &task.task_id,
                                    &serde_json::json!({
                                        "rollbackRefusal": {
                                            "reason": rb_msg,
                                            "mergedCommit": mc,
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
                            Some(&format!("unk-{}", idx + 1)),
                            next_ts(),
                            Command::MarkBudgetUnknown {
                                reservation_id: res_id,
                                reason: reason.clone(),
                            },
                        )?;
                        current_state = unk.state;
                        let _ = store.complete_leased_task(
                            &lease,
                            QueueStatus::ReconciliationPending,
                            Some(&reason),
                            wall_now_ms(),
                        );
                        attempts.push(RoutedAttemptEntry {
                            attempt_number: idx + 1,
                            model: model.clone(),
                            dispatch_key,
                            source_kind: resp.source_kind,
                            reserved: reserve,
                            settled: None,
                            held_unknown: Some(reserve),
                            verification_passed: true,
                            cost_known: resolved_cost.is_known(),
                            error: Some(reason),
                        });
                        break;
                    }
                }
                let del = store.execute_command(
                    &run_id,
                    Some(&format!("del-{}", idx + 1)),
                    next_ts(),
                    Command::RecordDelivery {
                        task_id: task.task_id.clone(),
                        attempt_id: att_id,
                    },
                )?;
                current_state = del.state;
                let _ =
                    store.complete_leased_task(&lease, QueueStatus::Completed, None, wall_now_ms());
                attempts.push(RoutedAttemptEntry {
                    attempt_number: idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    source_kind: resp.source_kind,
                    reserved: reserve,
                    settled: Some(amt),
                    held_unknown: None,
                    verification_passed: true,
                    cost_known: true,
                    error: None,
                });
                break;
            }
            MergeOutcome::Drifted {
                patch_path: pp,
                diagnostic,
                ..
            } => {
                merge_status = MergeStatus::Drifted;
                errors.push(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("merge-{}", idx + 1)),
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
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    reserve,
                    &resolved_cost,
                    "routed merge drift",
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    Some(&format!("set-mdrift-{}", idx + 1)),
                    Some(&format!("unk-mdrift-{}", idx + 1)),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempts.push(RoutedAttemptEntry {
                    attempt_number: idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    source_kind: resp.source_kind,
                    reserved: reserve,
                    settled,
                    held_unknown,
                    verification_passed: true,
                    cost_known: resolved_cost.is_known(),
                    error: Some(diagnostic),
                });
                break;
            }
            MergeOutcome::Conflict {
                patch_path: pp,
                diagnostic,
            } => {
                merge_status = MergeStatus::Conflict;
                errors.push(diagnostic.clone());
                let _ = store.execute_command(
                    &run_id,
                    Some(&format!("merge-{}", idx + 1)),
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
                let (settled, held_unknown, _) = finalize_attempt_budget(
                    &mut store,
                    &run_id,
                    &res_id,
                    &task.budget_unit,
                    reserve,
                    &resolved_cost,
                    "routed merge conflict",
                    &mut next_ts,
                    &mut errors,
                    &mut current_state,
                    Some(&format!("set-mconf-{}", idx + 1)),
                    Some(&format!("unk-mconf-{}", idx + 1)),
                )?;
                let _ = store.complete_leased_task(
                    &lease,
                    if held_unknown.is_some() {
                        QueueStatus::ReconciliationPending
                    } else {
                        QueueStatus::Failed
                    },
                    Some(&diagnostic),
                    wall_now_ms(),
                );
                attempts.push(RoutedAttemptEntry {
                    attempt_number: idx + 1,
                    model: model.clone(),
                    dispatch_key,
                    source_kind: resp.source_kind,
                    reserved: reserve,
                    settled,
                    held_unknown,
                    verification_passed: true,
                    cost_known: resolved_cost.is_known(),
                    error: Some(diagnostic),
                });
                break;
            }
        }
    }

    let _ = store.save_checkpoint(&run_id, next_ts())?;
    store.checkpoint_wal()?;
    let replay = SqliteStore::open_read_only(&opts.db_path)?.replay_verify(&run_id)?;
    let t = &current_state.tasks[&task.task_id];
    let acct = &current_state.budgets[&task.budget_unit];
    let ok = replay.ok
        && t.four_state.delivery_status == DeliveryStatus::Delivered
        && acct.unknown_pending_count == 0
        && errors.is_empty();

    Ok(RouteRunReport {
        schema_version: 1,
        ok,
        run_id,
        strategy: opts.strategy.label(),
        task_id: task.task_id,
        data_origin: "offline_loopback_mock".into(),
        delivery_status: t.four_state.delivery_status,
        merge_status,
        merged_commit,
        rolled_back,
        budget_unit: acct.unit.clone(),
        initial_budget: acct.initial,
        available_budget: acct.available,
        settled_budget: acct.settled,
        unknown_held: acct.unknown_held,
        unknown_pending_count: acct.unknown_pending_count,
        duplicate_dispatches_rejected: guard.rejected_count(),
        attempts,
        replay,
        errors,
        artifacts,
        recovery_commands,
    })
}
