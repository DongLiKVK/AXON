//! Synoe handoff orchestration: contract rejection projection, durable correlation,
//! persistent budget wiring, candidate inspection, async phase execution, and reconciliation.

use super::{Pool, phase_exec};
use crate::harness::{
    budget_store::BudgetStore,
    phase,
    phase_budget::{BudgetEnforcementCapability, PhaseBudgetLedger},
    phase_candidate::{
        CandidateArtifact, build_runtime_test_evidence, evaluate_phase_acceptability,
    },
    phase_candidate_assemble::{WriterBranchInput, assemble_worktree_candidates},
    phase_contract::ContractRejection,
    phase_projection::{ProjectionInput, ProjectionState, build_synoe_projection},
    phase_reconcile::{
        BeginDecision, CorrelationLock, CorrelationRecord, CorrelationRequest, CorrelationState,
        ExecutionPath, PhaseReconciler,
    },
    phase_recovery::PhaseReceiptJournal,
    session_bind::SessionBinding,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
};

pub(super) struct AsyncPhaseShared {
    pub(super) state: ProjectionState,
    pub(super) observation_degraded: bool,
    pub(super) terminal_response: Option<Value>,
}

pub(super) struct AsyncPhaseHandle {
    pub(super) job_id: String,
    pub(super) base_projection: Value,
    pub(super) shared: Arc<Mutex<AsyncPhaseShared>>,
    pub(super) join: Option<JoinHandle<()>>,
}

impl AsyncPhaseHandle {
    pub(super) fn poll_response(&mut self) -> Value {
        let finished = self.join.as_ref().is_some_and(JoinHandle::is_finished);
        if finished && let Some(handle) = self.join.take() {
            let _ = handle.join();
        }
        let guard = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(term) = guard.terminal_response.clone() {
            return term;
        }
        let mut proj = self.base_projection.clone();
        proj["state"] = json!(guard.state.as_str());
        proj["eventKind"] = json!(guard.state.event_kind());
        proj["verified"] = json!(false);
        proj["independentReviewIssued"] = json!(false);
        proj["autoMerged"] = json!(false);
        if let Some(rec) = proj.get_mut("reconciliation").and_then(Value::as_object_mut) {
            rec.insert("acceptanceState".into(), json!(guard.state.as_str()));
            rec.insert("observationDegraded".into(), json!(guard.observation_degraded));
            rec.insert("jobId".into(), json!(self.job_id));
            rec.insert("executionPath".into(), json!("async"));
        }
        json!({
            "jobId": self.job_id,
            "status": guard.state.as_str(),
            "acceptanceState": guard.state.as_str(),
            "observationDegraded": guard.observation_degraded,
            "executionPath": "async",
            "receiptState": "active",
            "verified": false,
            "reconciliation": proj["reconciliation"].clone(),
            "synoeProjection": proj
        })
    }
}

pub(super) fn resolve_journal_dir(binding: &SessionBinding, root: &Path) -> PathBuf {
    PhaseReceiptJournal::resolve_journal_dir(root, binding.journal_dir())
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&str, Value> = map
                .iter()
                .map(|(k, v)| (k.as_str(), canonicalize_json(v)))
                .collect();
            Value::Object(sorted.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

pub(super) fn canonical_request_sha256(raw: &Value) -> String {
    let bytes = serde_json::to_vec(&canonicalize_json(raw)).unwrap_or_default();
    axon_core::sha256_hex(&bytes)
}

pub(super) fn exec_path_str(path: ExecutionPath) -> &'static str {
    match path {
        ExecutionPath::DirectReturn => "direct_return",
        ExecutionPath::Async => "async",
    }
}

pub(super) fn projection_from_correlation(state: CorrelationState) -> ProjectionState {
    match state {
        CorrelationState::PreDispatch | CorrelationState::DispatchUnknown => {
            ProjectionState::DispatchUnknown
        }
        CorrelationState::Accepted => ProjectionState::Accepted,
        CorrelationState::Running => ProjectionState::Running,
        CorrelationState::CompletedUnverified => ProjectionState::CompletedUnverified,
        CorrelationState::Failed => ProjectionState::Failed,
        CorrelationState::Stopped => ProjectionState::Stopped,
        CorrelationState::RejectedPreflight => ProjectionState::RejectedPreflight,
    }
}

fn correlation_from_projection(state: ProjectionState) -> CorrelationState {
    match state {
        ProjectionState::Accepted => CorrelationState::Accepted,
        ProjectionState::Running => CorrelationState::Running,
        ProjectionState::DispatchUnknown => CorrelationState::DispatchUnknown,
        ProjectionState::CompletedUnverified => CorrelationState::CompletedUnverified,
        ProjectionState::Failed => CorrelationState::Failed,
        ProjectionState::Stopped => CorrelationState::Stopped,
        ProjectionState::RejectedPreflight => CorrelationState::RejectedPreflight,
    }
}

pub(super) fn build_projection_from_record(
    rec: &CorrelationRecord,
    state_override: Option<ProjectionState>,
    obs_override: Option<bool>,
) -> Value {
    let state = state_override.unwrap_or_else(|| projection_from_correlation(rec.state));
    let exec_path = exec_path_str(rec.execution_path);
    let obs = obs_override.unwrap_or(rec.observation_degraded);
    if rec.state.is_terminal()
        && state_override.is_none()
        && let Some(mut saved) = rec
            .terminal_report
            .as_ref()
            .and_then(|r| r.get("synoeProjection"))
            .filter(|p| p.is_object())
            .cloned()
    {
        saved["verified"] = json!(false);
        saved["independentReviewIssued"] = json!(false);
        saved["autoMerged"] = json!(false);
        if let Some(rec_obj) = saved.get_mut("reconciliation").and_then(Value::as_object_mut) {
            if let Some(o) = obs_override {
                rec_obj.insert("observationDegraded".into(), json!(o));
            }
            if rec.execution_path == ExecutionPath::DirectReturn {
                rec_obj.insert("jobId".into(), Value::Null);
            }
        }
        return saved;
    }
    let saved_cand: Option<CandidateArtifact> = rec
        .terminal_report
        .as_ref()
        .and_then(|r| r.get("candidate"))
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let saved_ev: Option<crate::harness::phase_candidate::TestEvidenceSummary> = rec
        .terminal_report
        .as_ref()
        .and_then(|r| r.get("testEvidence"))
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let acc_state = if state == ProjectionState::DispatchUnknown {
        "unknown"
    } else if let Some(saved_acc) = rec
        .terminal_report
        .as_ref()
        .and_then(|r| r.pointer("/plannerFault/acceptanceState"))
        .and_then(Value::as_str)
    {
        saved_acc
    } else {
        state.as_str()
    };
    build_synoe_projection(ProjectionInput {
        project: rec.project.as_deref(),
        goal_id: rec.goal_id.as_deref(),
        run_id: rec.run_id.as_deref(),
        attempt_id: rec.attempt_id.as_deref(),
        epoch: rec.epoch,
        baseline_commit: rec.base_head.as_deref(),
        root_fingerprint: &rec.workspace_root_hash,
        phase_id: Some(&rec.phase_id),
        idempotency_key: rec.idempotency_key.as_deref(),
        request_sha256: &rec.request_sha256,
        execution_path: exec_path,
        job_id: rec.job_id.as_deref(),
        state,
        acceptance_state: acc_state,
        observation_degraded: obs,
        execution_source: None,
        report: rec.terminal_report.as_ref(),
        candidate: saved_cand.as_ref(),
        test_evidence: saved_ev.as_ref(),
    })
}

pub(super) fn rejection_with_projection(
    rej: &ContractRejection,
    binding: &SessionBinding,
    raw_args: &Value,
    req_sha: &str,
) -> String {
    let mut report = rej.to_report_json();
    let exec_path = if raw_args.get("async").and_then(Value::as_bool) == Some(true) {
        "async"
    } else {
        "direct_return"
    };
    let get_str = |k: &str| raw_args.get(k).and_then(Value::as_str);
    let proj = build_synoe_projection(ProjectionInput {
        project: get_str("project").or_else(|| binding.project()),
        goal_id: get_str("goalId"),
        run_id: get_str("runId"),
        attempt_id: get_str("attemptId"),
        epoch: raw_args.get("epoch").and_then(Value::as_u64),
        baseline_commit: binding.initial_head(),
        root_fingerprint: binding.root_fingerprint(),
        phase_id: get_str("phaseId"),
        idempotency_key: get_str("idempotencyKey"),
        request_sha256: req_sha,
        execution_path: exec_path,
        job_id: None,
        state: ProjectionState::RejectedPreflight,
        acceptance_state: "rejected_preflight",
        observation_degraded: false,
        execution_source: get_str("executionSource"),
        report: Some(&report),
        candidate: None,
        test_evidence: None,
    });
    report["executionPath"] = json!(exec_path);
    report["jobId"] = Value::Null;
    report["acceptableForPreaccept"] = json!(false);
    report["rejectionReasons"] = proj["rejectionReasons"].clone();
    report["synoeProjection"] = proj;
    if rej.reason_code == "hard_token_cap_unsupported" {
        use crate::harness::planner_fault::*;
        let diag = PlannerFaultDiagnostic {
            reason_code: PlannerFaultCode::BudgetBlocked,
            stage: FailureStage::Preflight,
            http_status: None,
            request_sent: false,
            acceptance_state: AcceptanceState::ConfirmedNotAccepted,
            usage_state: UsageState::ZeroConfirmed,
            retryable: false,
            retry_after_ms: None,
            recommended_action: RecommendedAction::CheckBudget,
            summary: rej.message.clone(),
            original_failure_reason: Some("budget_hard_cap_unsupported".to_owned()),
            retry_stop_reason: Some("budget_hard_cap_unsupported".to_owned()),
            reconciliation: ReconciliationIdentity {
                phase_id: get_str("phaseId").unwrap_or("ephemeral").to_owned(),
                request_sha256: req_sha.to_owned(),
                ..Default::default()
            },
            reported_usage: None,
        };
        report["plannerFault"] = json!(diag);
        report["terminationReason"] = json!("budget_hard_cap_unsupported");
    }
    report.to_string()
}

pub(super) fn attach_status_binding(
    payload: &mut Value,
    binding: &SessionBinding,
    root: &Path,
    mode: &str,
    hard_cap_supported: bool,
    reconcile_req: Option<&Value>,
    async_phases: &HashMap<String, AsyncPhaseHandle>,
) -> Result<(), String> {
    let now_sec = SessionBinding::now_unix_sec();
    let meta = binding.status_payload(now_sec, mode, hard_cap_supported);
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("sessionBinding".into(), meta["sessionBinding"].clone());
        obj.insert("capabilities".into(), meta["capabilities"].clone());
    }
    let Some(rec_args) = reconcile_req else {
        return Ok(());
    };
    let Some(rec_obj) = rec_args.as_object() else {
        return Err("reconcile must be an object".into());
    };
    for key in rec_obj.keys() {
        if !matches!(key.as_str(), "phaseId" | "idempotencyKey" | "jobId") {
            return Err(format!("unknown reconcile field `{key}`"));
        }
    }
    let get_opt = |k: &str| rec_obj.get(k).and_then(Value::as_str);
    let reconciler = PhaseReconciler::new(resolve_journal_dir(binding, root));
    let found = reconciler.reconcile_lookup(
        binding.root_fingerprint(),
        get_opt("phaseId"),
        get_opt("idempotencyKey"),
        get_opt("jobId"),
    )?;
    let Some(rec) = found else {
        payload["reconciliation"] = Value::Null;
        return Ok(());
    };
    let (state_ov, obs_ov) = rec
        .job_id
        .as_deref()
        .and_then(|jid| async_phases.get(jid))
        .map(|h| {
            let g = h.shared.lock().unwrap_or_else(|e| e.into_inner());
            (Some(g.state), Some(g.observation_degraded))
        })
        .unwrap_or((None, None));
    let proj = build_projection_from_record(&rec, state_ov, obs_ov);
    payload["reconciliation"] = proj["reconciliation"].clone();
    payload["synoeProjection"] = proj;
    Ok(())
}

pub(super) fn has_correlation_key(meta: &phase_exec::PhaseMeta) -> bool {
    meta.idempotency_key.is_some() || meta.phase_id.is_some()
}

pub(super) fn open_phase_ledger(
    binding: &SessionBinding,
    root: &Path,
    meta: &phase_exec::PhaseMeta,
    capability: BudgetEnforcementCapability,
) -> Result<PhaseBudgetLedger, String> {
    let scope = meta
        .run_id
        .as_deref()
        .or(meta.phase_id.as_deref());
    let Some(scope_key) = scope else {
        return Ok(PhaseBudgetLedger::new(
            meta.max_total_tokens,
            meta.require_hard_cap,
            capability,
        ));
    };
    let store = BudgetStore::new(resolve_journal_dir(binding, root));
    let (ledger, _) = store.load_ledger(
        binding.root_fingerprint(),
        scope_key,
        meta.max_total_tokens,
        meta.require_hard_cap,
        capability,
    )?;
    Ok(ledger)
}

pub(super) enum CorrelationGate {
    Proceed {
        reconciler: PhaseReconciler,
        guard: CorrelationLock,
        key: String,
    },
    ReturnEarly(String),
}

fn digest_conflict_reply(
    req: &CorrelationRequest,
    meta: &phase_exec::PhaseMeta,
    exec_path: ExecutionPath,
    expected: String,
    actual: String,
    existing_state: CorrelationState,
) -> String {
    let mut report = json!({
        "status": "stopped",
        "terminationReason": "idempotency_key_conflict",
        "error": "idempotency key already bound to a different request digest",
        "expectedRequestSha256": expected,
        "actualRequestSha256": actual,
        "existingState": existing_state.as_str(),
        "verified": false,
        "costTier": "free_pool",
        "executionPath": exec_path_str(exec_path),
        "jobId": Value::Null,
        "replayed": false,
        "newTokensUsed": 0,
    });
    let proj = build_synoe_projection(ProjectionInput {
        project: req.project.as_deref(),
        goal_id: req.goal_id.as_deref(),
        run_id: req.run_id.as_deref(),
        attempt_id: req.attempt_id.as_deref(),
        epoch: req.epoch,
        baseline_commit: req.base_head.as_deref(),
        root_fingerprint: &req.workspace_root_hash,
        phase_id: Some(&req.phase_id),
        idempotency_key: req.idempotency_key.as_deref(),
        request_sha256: &req.request_sha256,
        execution_path: exec_path_str(exec_path),
        job_id: None,
        state: ProjectionState::Stopped,
        acceptance_state: "stopped",
        observation_degraded: false,
        execution_source: meta.execution_source.as_deref(),
        report: Some(&report),
        candidate: None,
        test_evidence: None,
    });
    report["reconciliation"] = proj["reconciliation"].clone();
    report["synoeProjection"] = proj;
    report.to_string()
}

fn non_fresh_correlation_reply(
    decision: BeginDecision,
    req: &CorrelationRequest,
    meta: &phase_exec::PhaseMeta,
    exec_path: ExecutionPath,
) -> String {
    match decision {
        BeginDecision::ProceedFresh { .. } => unreachable!(),
        BeginDecision::DigestConflict {
            expected,
            actual,
            existing_state,
        } => digest_conflict_reply(req, meta, exec_path, expected, actual, existing_state),
        BeginDecision::ReplayTerminal(rec) => {
            let mut rep = rec.terminal_report.clone().unwrap_or_else(|| {
                json!({ "status": "stopped", "verified": false, "costTier": "free_pool" })
            });
            rep["replayed"] = json!(true);
            rep["newTokensUsed"] = json!(0);
            if rep.get("synoeProjection").is_none() {
                let proj = build_projection_from_record(&rec, None, None);
                rep["reconciliation"] = proj["reconciliation"].clone();
                rep["synoeProjection"] = proj;
            }
            rep.to_string()
        }
        BeginDecision::ActiveInFlight(rec) => {
            let proj = build_projection_from_record(&rec, None, None);
            let job_id = if rec.execution_path == ExecutionPath::DirectReturn {
                Value::Null
            } else {
                json!(rec.job_id)
            };
            json!({
                "status": rec.state.as_str(),
                "verified": false,
                "costTier": "free_pool",
                "executionPath": exec_path_str(rec.execution_path),
                "jobId": job_id,
                "replayed": false,
                "newTokensUsed": 0,
                "reconciliation": proj["reconciliation"].clone(),
                "synoeProjection": proj,
            })
            .to_string()
        }
        BeginDecision::BlockedUnknown(rec) => {
            let proj = build_projection_from_record(&rec, Some(ProjectionState::DispatchUnknown), Some(true));
            let job_id = if rec.execution_path == ExecutionPath::DirectReturn {
                Value::Null
            } else {
                json!(rec.job_id)
            };
            json!({
                "status": "stopped",
                "terminationReason": "dispatch_unknown",
                "error": "prior invocation acceptance is unknown; refusing duplicate dispatch",
                "verified": false,
                "costTier": "free_pool",
                "executionPath": exec_path_str(rec.execution_path),
                "jobId": job_id,
                "replayed": false,
                "newTokensUsed": 0,
                "reconciliation": proj["reconciliation"].clone(),
                "synoeProjection": proj,
            })
            .to_string()
        }
        BeginDecision::Corrupt(msg) => json!({
            "status": "stopped",
            "terminationReason": "recovery_blocked",
            "error": msg,
            "verified": false,
            "costTier": "free_pool",
            "executionPath": exec_path_str(exec_path),
            "jobId": Value::Null,
            "replayed": false,
            "newTokensUsed": 0,
        })
        .to_string(),
    }
}

pub(super) fn begin_correlation(
    binding: &SessionBinding,
    root: &Path,
    meta: &phase_exec::PhaseMeta,
    req_sha: &str,
    exec_path: ExecutionPath,
) -> CorrelationGate {
    let reconciler = PhaseReconciler::new(resolve_journal_dir(binding, root));
    let phase_id = meta.phase_id.clone().unwrap_or_else(|| "ephemeral".into());
    let req = CorrelationRequest {
        phase_id,
        idempotency_key: meta.idempotency_key.clone(),
        request_sha256: req_sha.to_owned(),
        workspace_root_hash: binding.root_fingerprint().to_owned(),
        project: meta.project.clone().or_else(|| binding.project().map(str::to_owned)),
        goal_id: meta.goal_id.clone(),
        run_id: meta.run_id.clone(),
        attempt_id: meta.attempt_id.clone(),
        epoch: meta.epoch,
        base_head: binding.initial_head().map(str::to_owned),
        execution_path: exec_path,
        now_sec: SessionBinding::now_unix_sec(),
    };
    let key = req.effective_key();
    match reconciler.begin_correlated_phase(&req) {
        BeginDecision::ProceedFresh { guard, .. } => CorrelationGate::Proceed {
            reconciler,
            guard,
            key,
        },
        other => CorrelationGate::ReturnEarly(non_fresh_correlation_reply(other, &req, meta, exec_path)),
    }
}

fn text_implies_unknown_acceptance(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("timed out while polling job")
        || lower.contains("disconnected_after_send")
        || lower.contains("connection dropped after request was sent")
        || lower.contains("timed out after request was sent")
        || lower.contains("acceptance unknown")
}

pub(super) fn is_dispatch_unknown(report: &Value) -> bool {
    if report.pointer("/plannerFault/acceptanceState").and_then(Value::as_str) == Some("unknown")
        || report.get("terminationReason").and_then(Value::as_str) == Some("dispatch_unknown")
    {
        return true;
    }
    report
        .get("tasks")
        .and_then(Value::as_array)
        .is_some_and(|tasks| {
            tasks.iter().any(|t| {
                t.pointer("/receipt/fault/acceptanceState").and_then(Value::as_str)
                    == Some("unknown")
                    || t.get("error")
                        .and_then(Value::as_str)
                        .is_some_and(text_implies_unknown_acceptance)
                    || t.get("attemptErrors")
                        .and_then(Value::as_array)
                        .is_some_and(|errs| {
                            errs.iter()
                                .filter_map(Value::as_str)
                                .any(text_implies_unknown_acceptance)
                        })
            })
        })
}

fn owned_files_for_writer_task(report: &Value, task: &Value) -> Vec<String> {
    let tid = task.get("taskId").and_then(Value::as_str).unwrap_or("");
    task.get("receipt")
        .and_then(|r| r.get("ownedFiles"))
        .or_else(|| task.get("ownedFiles"))
        .or_else(|| {
            report
                .get("plan")
                .and_then(Value::as_array)
                .and_then(|plan| {
                    plan.iter()
                        .find(|p| p.get("taskId").and_then(Value::as_str) == Some(tid))
                })
                .and_then(|p| p.get("ownedFiles"))
        })
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn task_role_str<'a>(report: &'a Value, task: &'a Value) -> &'a str {
    let tid = task.get("taskId").and_then(Value::as_str).unwrap_or("");
    task.get("role")
        .and_then(Value::as_str)
        .or_else(|| {
            report
                .get("plan")
                .and_then(Value::as_array)
                .and_then(|plan| {
                    plan.iter()
                        .find(|p| p.get("taskId").and_then(Value::as_str) == Some(tid))
                })
                .and_then(|p| p.get("role"))
                .and_then(Value::as_str)
        })
        .unwrap_or("")
}

fn inspect_phase_candidates(binding: &SessionBinding, report: &Value) -> Option<CandidateArtifact> {
    let base_head = binding.initial_head()?;
    let tasks = report.get("tasks").and_then(Value::as_array)?;
    let mut entries: Vec<WriterBranchInput> = Vec::new();
    for task in tasks {
        if !task_role_str(report, task).eq_ignore_ascii_case("writer") {
            continue;
        }
        let task_id = task
            .get("taskId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let worktree_path = task
            .get("receipt")
            .and_then(|r| r.get("worktreePath"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let task_completed = task.get("status").and_then(Value::as_str) == Some("completed");
        entries.push(WriterBranchInput {
            task_id,
            worktree_path,
            owned_files: owned_files_for_writer_task(report, task),
            task_completed,
        });
    }
    if entries.is_empty() {
        return None;
    }
    let live_head = binding.live_head();
    assemble_worktree_candidates(base_head, live_head.as_deref(), &entries)
}

fn derive_acceptance_state(report: &Value, state: ProjectionState) -> &str {
    if state == ProjectionState::DispatchUnknown {
        return "unknown";
    }
    if let Some(acc) = report
        .pointer("/plannerFault/acceptanceState")
        .and_then(Value::as_str)
    {
        return acc;
    }
    if let Some(tasks) = report.get("tasks").and_then(Value::as_array) {
        for task in tasks {
            if let Some(acc) = task
                .pointer("/receipt/fault/acceptanceState")
                .and_then(Value::as_str)
                && matches!(acc, "unknown" | "confirmed_not_accepted")
            {
                return acc;
            }
        }
    }
    state.as_str()
}

pub(super) fn finalize_and_project_report(
    binding: &SessionBinding,
    meta: &phase_exec::PhaseMeta,
    req_sha: &str,
    exec_path: &str,
    job_id: Option<&str>,
    report: &mut Value,
) -> ProjectionState {
    let candidate = inspect_phase_candidates(binding, report);
    let (_acc_ok, acc_reasons) = evaluate_phase_acceptability(report, candidate.as_ref());
    let evidence = build_runtime_test_evidence(report, candidate.as_ref(), &acc_reasons);
    let state = if is_dispatch_unknown(report) {
        ProjectionState::DispatchUnknown
    } else {
        match report.get("status").and_then(Value::as_str) {
            Some("completed") => ProjectionState::CompletedUnverified,
            Some("stopped") => ProjectionState::Stopped,
            _ => ProjectionState::Failed,
        }
    };
    let acceptance_state = derive_acceptance_state(report, state).to_owned();
    let effective_job_id = if exec_path == "direct_return" {
        None
    } else {
        job_id
    };
    let proj = build_synoe_projection(ProjectionInput {
        project: meta.project.as_deref().or_else(|| binding.project()),
        goal_id: meta.goal_id.as_deref(),
        run_id: meta.run_id.as_deref(),
        attempt_id: meta.attempt_id.as_deref(),
        epoch: meta.epoch,
        baseline_commit: binding.initial_head(),
        root_fingerprint: binding.root_fingerprint(),
        phase_id: meta.phase_id.as_deref(),
        idempotency_key: meta.idempotency_key.as_deref(),
        request_sha256: req_sha,
        execution_path: exec_path,
        job_id: effective_job_id,
        state,
        acceptance_state: &acceptance_state,
        observation_degraded: state == ProjectionState::DispatchUnknown,
        execution_source: meta.execution_source.as_deref(),
        report: Some(report),
        candidate: candidate.as_ref(),
        test_evidence: Some(&evidence),
    });
    report["verified"] = json!(false);
    report["executionPath"] = json!(exec_path);
    report["jobId"] = effective_job_id.map_or(Value::Null, |id| json!(id));
    report["candidate"] = proj["candidate"].clone();
    report["testEvidence"] = proj["testEvidence"].clone();
    report["executorSummary"] = proj["executor"].clone();
    report["acceptableForPreaccept"] = proj["acceptableForPreaccept"].clone();
    report["rejectionReasons"] = proj["rejectionReasons"].clone();
    if report.get("reconciliation").is_none() {
        report["reconciliation"] = proj["reconciliation"].clone();
    }
    report["synoeProjection"] = proj;
    state
}

pub(super) fn record_phase_outcome(
    reconciler: &PhaseReconciler,
    ws: &str,
    key: &str,
    exec_path: ExecutionPath,
    job_id: Option<&str>,
    state: ProjectionState,
    report: &Value,
) {
    let now_sec = SessionBinding::now_unix_sec();
    let effective_job = (exec_path == ExecutionPath::Async).then_some(job_id).flatten();
    if state == ProjectionState::DispatchUnknown {
        let _ = reconciler.record_dispatch_unknown(
            ws,
            key,
            json!({ "reason": report.get("error").cloned().unwrap_or(Value::Null) }),
            now_sec,
        );
        return;
    }
    let _ = reconciler.record_accepted(ws, key, effective_job, true, now_sec);
    let term_state = correlation_from_projection(state);
    if term_state.is_terminal() {
        let _ = reconciler.record_terminal(ws, key, term_state, report.clone(), now_sec);
    }
}

pub(super) fn reconcile_job_status(
    binding: &SessionBinding,
    root: &Path,
    job_id: &str,
) -> Option<String> {
    let reconciler = PhaseReconciler::new(resolve_journal_dir(binding, root));
    let Ok(Some(rec)) = reconciler.reconcile_lookup(binding.root_fingerprint(), None, None, Some(job_id))
    else {
        return None;
    };
    if rec.state.is_terminal() {
        let proj = build_projection_from_record(&rec, None, None);
        return Some(
            json!({
                "jobId": job_id,
                "status": rec.state.as_str(),
                "verified": false,
                "replayed": true,
                "executionPath": exec_path_str(rec.execution_path),
                "reconciliation": proj["reconciliation"].clone(),
                "phaseReport": rec.terminal_report.clone().unwrap_or(Value::Null),
                "synoeProjection": proj,
            })
            .to_string(),
        );
    }
    let proj = build_projection_from_record(&rec, Some(ProjectionState::DispatchUnknown), Some(true));
    Some(
        json!({
            "jobId": job_id,
            "status": "dispatch_unknown",
            "acceptanceState": "unknown",
            "observationDegraded": true,
            "verified": false,
            "executionPath": exec_path_str(rec.execution_path),
            "reconciliation": proj["reconciliation"].clone(),
            "synoeProjection": proj,
        })
        .to_string(),
    )
}

pub(super) fn run_phase_sync(
    pool: &mut Pool,
    request: phase::PhaseRequest,
    meta: &phase_exec::PhaseMeta,
    _raw_args: &Value,
    req_sha: &str,
    job_id: Option<&str>,
    exec_path: ExecutionPath,
    ledger: PhaseBudgetLedger,
) -> Result<(Value, ProjectionState), String> {
    let root = pool.root.clone();
    let writer_enabled = pool.effective_writer_enabled();
    let native_writer_enabled = pool.native_writer_enabled();
    let recon_base = crate::harness::planner_fault::ReconciliationIdentity {
        phase_id: meta.phase_id.clone().unwrap_or_else(|| "ephemeral".into()),
        request_sha256: req_sha.to_owned(),
        ..Default::default()
    };
    let (plan, planner) = match request {
        phase::PhaseRequest::Loop(_) => unreachable!(),
        phase::PhaseRequest::Plan(plan) => (plan, None),
        phase::PhaseRequest::Goal(goal) => match phase_exec::run_phase_planner_with_retry(
            pool,
            &root,
            writer_enabled,
            native_writer_enabled,
            &goal,
            &ledger,
            &recon_base,
        )? {
            Ok((plan, receipt)) => (plan, Some(receipt)),
            Err(mut report) => {
                let state = finalize_and_project_report(
                    &pool.binding,
                    meta,
                    req_sha,
                    exec_path_str(exec_path),
                    job_id,
                    &mut report,
                );
                return Ok((report, state));
            }
        },
    };
    let planner_tokens = planner
        .as_ref()
        .map_or(Some(0), phase::extract_receipt_tokens);
    let raw_plan =
        serde_json::to_value(plan).map_err(|_| "cannot encode phase plan".to_string())?;
    let report = phase::run_metered_phase_with_ledger(
        &root,
        writer_enabled,
        native_writer_enabled,
        raw_plan,
        &ledger,
        |task, _attempt, prompt, hints| {
            pool.dispatch_and_poll(
                super::task_from_phase(task, prompt),
                hints,
                &format!("phase task `{}`", task.task_id),
            )
        },
    )?;
    let mut report =
        serde_json::to_value(report).map_err(|_| "cannot encode phase report".to_string())?;
    report["planningMode"] = json!(if planner.is_some() {
        "axon"
    } else {
        "provided"
    });
    if let Some(receipt) = planner {
        report["plannerJobId"] = receipt["jobId"].clone();
        report["plannerModel"] = receipt["model"].clone();
        report["plannerTokensUsed"] = json!(planner_tokens);
    }
    let state = finalize_and_project_report(
        &pool.binding,
        meta,
        req_sha,
        exec_path_str(exec_path),
        job_id,
        &mut report,
    );
    Ok((report, state))
}

struct AsyncJobCtx {
    job_id: String,
    ws: String,
    key: String,
    req_sha: String,
    raw_args: Value,
    meta: phase_exec::PhaseMeta,
    request: phase::PhaseRequest,
    ledger: PhaseBudgetLedger,
    reconciler: Option<PhaseReconciler>,
    journal_ctx: Option<phase_exec::JournalCtx>,
    recon_base: crate::harness::planner_fault::ReconciliationIdentity,
    base_projection: Value,
    shared: Arc<Mutex<AsyncPhaseShared>>,
}

fn async_error_response(ctx: &AsyncJobCtx, err: String) -> (ProjectionState, Value, Value) {
    let state = if text_implies_unknown_acceptance(&err) {
        ProjectionState::DispatchUnknown
    } else {
        ProjectionState::Failed
    };
    let mut err_proj = ctx.base_projection.clone();
    err_proj["state"] = json!(state.as_str());
    err_proj["eventKind"] = json!(state.event_kind());
    err_proj["acceptableForPreaccept"] = json!(false);
    err_proj["verified"] = json!(false);
    err_proj["independentReviewIssued"] = json!(false);
    err_proj["autoMerged"] = json!(false);
    if let Some(rec) = err_proj.get_mut("reconciliation").and_then(Value::as_object_mut) {
        rec.insert(
            "acceptanceState".into(),
            json!(if state == ProjectionState::DispatchUnknown { "unknown" } else { state.as_str() }),
        );
        rec.insert("observationDegraded".into(), json!(state == ProjectionState::DispatchUnknown));
    }
    let err_report = json!({
        "status": if state == ProjectionState::DispatchUnknown { "stopped" } else { "failed" },
        "error": err,
        "verified": false,
        "costTier": "free_pool",
        "executionPath": "async",
        "jobId": ctx.job_id,
        "reconciliation": err_proj["reconciliation"].clone(),
        "synoeProjection": err_proj,
    });
    let resp = json!({
        "jobId": ctx.job_id,
        "status": state.as_str(),
        "error": err,
        "verified": false,
        "executionPath": "async",
        "observationDegraded": state == ProjectionState::DispatchUnknown,
        "reconciliation": err_report["reconciliation"].clone(),
        "synoeProjection": err_report["synoeProjection"].clone(),
        "phaseReport": err_report,
    });
    (state, err_report, resp)
}

fn spawn_async_worker(mut worker_pool: Pool, ctx: AsyncJobCtx) -> JoinHandle<()> {
    thread::spawn(move || {
        {
            let mut g = ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
            g.state = ProjectionState::Running;
        }
        if let Some(ref r) = ctx.reconciler {
            let _ = r.record_running(&ctx.ws, &ctx.key, SessionBinding::now_unix_sec());
        }
        let res = run_phase_sync(
            &mut worker_pool,
            ctx.request.clone(),
            &ctx.meta,
            &ctx.raw_args,
            &ctx.req_sha,
            Some(&ctx.job_id),
            ExecutionPath::Async,
            ctx.ledger.clone(),
        );
        let (state, response) = match res {
            Ok((mut report, state)) => {
                if let Some(ref jctx) = ctx.journal_ctx {
                    phase_exec::persist_phase_receipt(
                        &jctx.journal,
                        &jctx.binding,
                        &ctx.recon_base,
                        &mut report,
                    );
                }
                if let Some(ref r) = ctx.reconciler {
                    record_phase_outcome(
                        r,
                        &ctx.ws,
                        &ctx.key,
                        ExecutionPath::Async,
                        Some(&ctx.job_id),
                        state,
                        &report,
                    );
                }
                let resp = json!({
                    "jobId": ctx.job_id,
                    "status": state.as_str(),
                    "verified": false,
                    "executionPath": "async",
                    "observationDegraded": state == ProjectionState::DispatchUnknown,
                    "reconciliation": report["reconciliation"].clone(),
                    "synoeProjection": report["synoeProjection"].clone(),
                    "phaseReport": report,
                });
                (state, resp)
            }
            Err(err) => {
                let (state, mut err_report, resp) = async_error_response(&ctx, err);
                if let Some(ref jctx) = ctx.journal_ctx {
                    phase_exec::persist_phase_receipt(
                        &jctx.journal,
                        &jctx.binding,
                        &ctx.recon_base,
                        &mut err_report,
                    );
                }
                if let Some(ref r) = ctx.reconciler {
                    if state == ProjectionState::DispatchUnknown {
                        let _ = r.record_dispatch_unknown(
                            &ctx.ws,
                            &ctx.key,
                            json!({ "reason": err_report["error"].clone() }),
                            SessionBinding::now_unix_sec(),
                        );
                    } else {
                        let _ = r.record_terminal(
                            &ctx.ws,
                            &ctx.key,
                            CorrelationState::Failed,
                            err_report,
                            SessionBinding::now_unix_sec(),
                        );
                    }
                }
                (state, resp)
            }
        };
        let mut g = ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        g.state = state;
        g.observation_degraded = state == ProjectionState::DispatchUnknown;
        g.terminal_response = Some(response);
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn launch_async_phase(
    pool: &mut Pool,
    request: phase::PhaseRequest,
    meta: phase_exec::PhaseMeta,
    raw_args: Value,
    req_sha: String,
    ledger: PhaseBudgetLedger,
    corr: Option<(PhaseReconciler, CorrelationLock, String)>,
    journal_ctx: Option<phase_exec::JournalCtx>,
    recon_base: crate::harness::planner_fault::ReconciliationIdentity,
) -> Result<String, String> {
    let job_id = format!("phase_{}", uuid::Uuid::new_v4().simple());
    let ws = pool.binding.root_fingerprint().to_owned();
    let key = corr
        .as_ref()
        .map(|(_, _, k)| k.clone())
        .or_else(|| meta.idempotency_key.clone())
        .or_else(|| meta.phase_id.clone())
        .unwrap_or_else(|| job_id.clone());
    if let Some((reconciler, _guard, ck)) = &corr {
        reconciler.record_accepted(&ws, ck, Some(&job_id), false, SessionBinding::now_unix_sec())?;
    }
    let corr_reconciler = corr.map(|(r, _guard, _ck)| r);
    let shared = Arc::new(Mutex::new(AsyncPhaseShared {
        state: ProjectionState::Accepted,
        observation_degraded: false,
        terminal_response: None,
    }));
    let worker_pool = Pool::for_async_worker(
        pool.root.clone(),
        pool.port,
        pool.allow_writer,
        pool.native.clone(),
        pool.binding.clone(),
    );
    let proj = build_synoe_projection(ProjectionInput {
        project: meta.project.as_deref().or_else(|| pool.binding.project()),
        goal_id: meta.goal_id.as_deref(),
        run_id: meta.run_id.as_deref(),
        attempt_id: meta.attempt_id.as_deref(),
        epoch: meta.epoch,
        baseline_commit: pool.binding.initial_head(),
        root_fingerprint: pool.binding.root_fingerprint(),
        phase_id: meta.phase_id.as_deref(),
        idempotency_key: meta.idempotency_key.as_deref(),
        request_sha256: &req_sha,
        execution_path: "async",
        job_id: Some(&job_id),
        state: ProjectionState::Accepted,
        acceptance_state: "accepted",
        observation_degraded: false,
        execution_source: meta.execution_source.as_deref(),
        report: None,
        candidate: None,
        test_evidence: None,
    });
    let handle = spawn_async_worker(
        worker_pool,
        AsyncJobCtx {
            job_id: job_id.clone(),
            ws,
            key: key.clone(),
            req_sha: req_sha.clone(),
            raw_args,
            meta,
            request,
            ledger,
            reconciler: corr_reconciler,
            journal_ctx,
            recon_base,
            base_projection: proj.clone(),
            shared: Arc::clone(&shared),
        },
    );
    pool.async_phases.insert(
        job_id.clone(),
        AsyncPhaseHandle {
            job_id: job_id.clone(),
            base_projection: proj.clone(),
            shared,
            join: Some(handle),
        },
    );
    Ok(json!({
        "status": "accepted",
        "executionPath": "async",
        "jobId": job_id,
        "verified": false,
        "costTier": "free_pool",
        "reconciliation": proj["reconciliation"].clone(),
        "synoeProjection": proj,
    })
    .to_string())
}
