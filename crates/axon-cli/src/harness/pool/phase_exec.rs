//! Phase budget binding, planner fault extraction, retry gating, and receipt persistence helpers.

use super::{Pool, Task};
use crate::harness::{phase, phase_budget, phase_recovery, planner_fault};
use serde_json::{Value, json};
use std::path::Path;
use std::time::Instant;

fn hash_binding_path(
    digest_buf: &mut Vec<u8>,
    root: &Path,
    tag: &str,
    rel: &str,
) -> Result<(), String> {
    let norm = rel.replace('\\', "/").to_ascii_lowercase();
    let full = root.join(rel);
    match std::fs::read(&full) {
        Ok(bytes) => {
            digest_buf.push(0);
            digest_buf.extend_from_slice(
                format!(
                    "{tag}:{norm}:{}:{}",
                    bytes.len(),
                    axon_core::sha256_hex(&bytes)
                )
                .as_bytes(),
            );
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            digest_buf.push(0);
            digest_buf.extend_from_slice(format!("{tag}_MISSING:{norm}").as_bytes());
            Ok(())
        }
        Err(_) => Err(format!("unreadable bound file `{rel}`")),
    }
}

pub(super) fn build_phase_binding(
    root: &Path,
    meta: &PhaseMeta,
    phase_id: &str,
    raw_args: &Value,
) -> Result<phase_recovery::PhaseBinding, String> {
    let canonical = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let workspace_root_hash = axon_core::sha256_hex(canonical.to_string_lossy().as_bytes());
    let goal_text = raw_args
        .get("goal")
        .and_then(Value::as_str)
        .unwrap_or("provided_plan");
    let goal_hash = axon_core::sha256_hex(goal_text.as_bytes());
    let base_head = std::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "HEAD^{commit}"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let mut digest_buf = serde_json::to_vec(raw_args).unwrap_or_default();
    for rel in &meta.input_files {
        hash_binding_path(&mut digest_buf, root, "FILE", rel)?;
    }
    for rel in &meta.writable_files {
        hash_binding_path(&mut digest_buf, root, "WRITABLE", rel)?;
    }
    for (files, query) in &meta.query_bindings {
        digest_buf.push(0);
        match crate::harness::scan::scan(root, query, files) {
            Ok(snippets) => digest_buf.extend_from_slice(
                format!(
                    "QUERY:{query}:{}",
                    axon_core::sha256_hex(snippets.as_bytes())
                )
                .as_bytes(),
            ),
            Err(_) => digest_buf.extend_from_slice(format!("QUERY_ERR:{query}").as_bytes()),
        }
    }
    Ok(phase_recovery::PhaseBinding {
        workspace_root_hash,
        goal_hash,
        phase_id: phase_id.to_owned(),
        base_head,
        input_digest: axon_core::sha256_hex(&digest_buf),
    })
}

pub(super) fn recovery_block_report(
    phase_id: &str,
    goal_max: Option<u64>,
    block: phase_recovery::RecoveryBlock,
) -> Value {
    use phase_recovery::RecoveryBlock;
    use planner_fault::*;
    let (summary, recon) = match block {
        RecoveryBlock::CorruptReceipt { message } => (
            redact_diagnostic_text(&message),
            ReconciliationIdentity {
                phase_id: phase_id.to_owned(),
                ..Default::default()
            },
        ),
        RecoveryBlock::BindingMismatch { mismatched_fields } => (
            format!("phase binding mismatch: {}", mismatched_fields.join(", ")),
            ReconciliationIdentity {
                phase_id: phase_id.to_owned(),
                ..Default::default()
            },
        ),
        RecoveryBlock::UnknownAcceptanceBlocked {
            reconciliation,
            message,
        } => (redact_diagnostic_text(&message), reconciliation),
        RecoveryBlock::IoError(message) => (
            redact_diagnostic_text(&message),
            ReconciliationIdentity {
                phase_id: phase_id.to_owned(),
                ..Default::default()
            },
        ),
    };
    let diag = PlannerFaultDiagnostic {
        reason_code: PlannerFaultCode::RecoveryBlocked,
        stage: FailureStage::PersistReceipt,
        http_status: None,
        request_sent: false,
        acceptance_state: AcceptanceState::Unknown,
        usage_state: UsageState::Unknown,
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::Reconcile,
        summary: summary.clone(),
        original_failure_reason: Some(summary),
        retry_stop_reason: Some("recovery_blocked".to_owned()),
        reconciliation: recon.clone(),
        reported_usage: None,
    };
    json!({
        "status": "stopped",
        "terminationReason": "recovery_blocked",
        "error": diag.summary,
        "verified": false,
        "costTier": "free_pool",
        "maxTotalTokens": goal_max,
        "totalTokensUsed": 0,
        "usageComplete": false,
        "replayed": false,
        "newTokensUsed": 0,
        "plannerFault": diag,
        "reconciliation": recon,
        "tasks": [],
        "plan": []
    })
}

pub(super) fn persist_phase_receipt(
    journal: &phase_recovery::PhaseReceiptJournal,
    binding: &phase_recovery::PhaseBinding,
    recon: &planner_fault::ReconciliationIdentity,
    report: &mut Value,
) {
    use phase_recovery::{PersistedPhaseReceipt, PhaseJournalState};
    let state = match report["status"].as_str() {
        Some("completed") => PhaseJournalState::Completed,
        Some("stopped") => PhaseJournalState::Stopped,
        _ => PhaseJournalState::Failed,
    };
    let mut completed_writes = Vec::new();
    for task in report["tasks"].as_array().into_iter().flatten() {
        let Some(rec) = task.get("receipt") else {
            continue;
        };
        let wt = rec
            .get("worktreePath")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let Some(files) = rec.get("changedFiles").and_then(Value::as_array) {
            for f in files.iter().filter_map(Value::as_str) {
                if !wt.is_empty() {
                    let entry = match std::fs::read(Path::new(wt).join(f)) {
                        Ok(bytes) => format!("{wt}::{f}::{}", axon_core::sha256_hex(&bytes)),
                        Err(_) => format!("{wt}::{f}"),
                    };
                    completed_writes.push(entry);
                } else {
                    completed_writes.push(f.to_owned());
                }
            }
        }
    }
    let effective_recon = report
        .get("reconciliation")
        .and_then(|v| {
            serde_json::from_value::<planner_fault::ReconciliationIdentity>(v.clone()).ok()
        })
        .unwrap_or_else(|| recon.clone());
    let rec = PersistedPhaseReceipt {
        schema_version: phase_recovery::SCHEMA_VERSION,
        binding: binding.clone(),
        state,
        reconciliation: effective_recon,
        report: report.clone(),
        receipt_sha256: String::new(),
        completed_writes,
    };
    if let Ok(hash) = journal.record_terminal(rec) {
        report["receiptSha256"] = json!(hash);
    }
    report["replayed"] = json!(false);
    report["newTokensUsed"] = if report["usageComplete"] == true {
        report["totalTokensUsed"].clone()
    } else {
        Value::Null
    };
}

pub(super) fn planner_failure_report(
    goal: &phase::PhaseGoal,
    ledger: &phase_budget::PhaseBudgetLedger,
    diag: planner_fault::PlannerFaultDiagnostic,
    planner_job_id: Value,
    planner_model: Value,
    planner_tokens: Option<u64>,
) -> Value {
    let snap = ledger.snapshot();
    let over = goal
        .max_total_tokens
        .is_some_and(|cap| snap.known_spent_floor >= cap);
    let term = if over {
        "budget_token_limit_exceeded"
    } else if goal.max_total_tokens.is_some() && !snap.usage_complete {
        "budget_usage_unknown"
    } else {
        diag.reason_code.as_str()
    };
    let status = if over
        || (goal.max_total_tokens.is_some() && !snap.usage_complete)
        || diag.retry_stop_reason.is_some()
    {
        "stopped"
    } else {
        "failed"
    };
    json!({
        "status": status,
        "terminationReason": term,
        "error": diag.summary,
        "verified": false,
        "costTier": "free_pool",
        "planningMode": "axon",
        "plannerJobId": planner_job_id,
        "plannerModel": planner_model,
        "plannerTokensUsed": planner_tokens,
        "totalTokensUsed": snap.known_spent_floor,
        "usageComplete": snap.usage_complete,
        "maxTotalTokens": goal.max_total_tokens,
        "budget": snap,
        "plannerFault": diag,
        "originalFailureReason": diag.original_failure_reason,
        "retryStopReason": diag.retry_stop_reason,
        "reconciliation": diag.reconciliation,
        "tasks": [],
        "plan": []
    })
}

pub(super) fn extract_planner_fault(
    receipt: &Value,
    recon: &planner_fault::ReconciliationIdentity,
    err_msg: &str,
) -> planner_fault::PlannerFaultDiagnostic {
    use planner_fault::*;
    let mut r = recon.clone();
    if r.job_id.is_none() {
        r.job_id = extract_server_job_id(receipt);
    }
    if let Some(existing) = receipt
        .get("fault")
        .and_then(|v| serde_json::from_value::<PlannerFaultDiagnostic>(v.clone()).ok())
    {
        return existing.with_reconciliation(r);
    }
    let msg = redact_diagnostic_text(err_msg);
    let lower = err_msg.to_ascii_lowercase();
    let (code, acc, usage, action) = if lower.contains("empty") {
        (
            PlannerFaultCode::EmptyPlan,
            AcceptanceState::AcceptedFailed,
            UsageState::Unknown,
            RecommendedAction::FixInput,
        )
    } else if lower.contains("no exact free slot") || lower.contains("no free slot") {
        (
            PlannerFaultCode::ConnectFailed,
            AcceptanceState::ConfirmedNotAccepted,
            UsageState::ZeroConfirmed,
            RecommendedAction::Retry,
        )
    } else {
        (
            PlannerFaultCode::InvalidPlan,
            AcceptanceState::AcceptedFailed,
            UsageState::Unknown,
            RecommendedAction::FixInput,
        )
    };
    PlannerFaultDiagnostic {
        reason_code: code,
        stage: FailureStage::ValidatePlan,
        http_status: None,
        request_sent: acc != AcceptanceState::ConfirmedNotAccepted,
        acceptance_state: acc,
        usage_state: usage,
        retryable: acc == AcceptanceState::ConfirmedNotAccepted,
        retry_after_ms: None,
        recommended_action: action,
        summary: msg,
        original_failure_reason: None,
        retry_stop_reason: None,
        reconciliation: r,
        reported_usage: None,
    }
}

pub(super) fn budget_block_report(
    goal: &phase::PhaseGoal,
    ledger: &phase_budget::PhaseBudgetLedger,
    recon: planner_fault::ReconciliationIdentity,
    block: &phase_budget::BudgetBlock,
    last_orig: Option<&str>,
) -> Value {
    use planner_fault::*;
    let stop_reason = if !ledger.is_usage_complete() {
        RetryStopReason::BudgetUsageUnknown
    } else {
        RetryStopReason::BudgetExceeded
    };
    let diag = PlannerFaultDiagnostic {
        reason_code: PlannerFaultCode::BudgetBlocked,
        stage: FailureStage::Preflight,
        http_status: None,
        request_sent: false,
        acceptance_state: AcceptanceState::ConfirmedNotAccepted,
        usage_state: if ledger.is_usage_complete() {
            UsageState::ZeroConfirmed
        } else {
            UsageState::Unknown
        },
        retryable: false,
        retry_after_ms: None,
        recommended_action: RecommendedAction::CheckBudget,
        summary: block.message.clone(),
        original_failure_reason: Some(last_orig.unwrap_or(block.reason_code.as_str()).to_owned()),
        retry_stop_reason: Some(stop_reason.as_str().to_owned()),
        reconciliation: recon,
        reported_usage: None,
    };
    planner_failure_report(goal, ledger, diag, Value::Null, Value::Null, None)
}

fn handle_completed_planner_receipt(
    root: &Path,
    writer_enabled: bool,
    native_writer_enabled: bool,
    goal: &phase::PhaseGoal,
    ledger: &phase_budget::PhaseBudgetLedger,
    recon: planner_fault::ReconciliationIdentity,
    receipt: Value,
    tokens: Option<u64>,
) -> std::result::Result<(phase::PhasePlan, Value), Value> {
    use planner_fault::{UsageState, classify_empty_plan};
    let raw_out = receipt["output"].as_str().unwrap_or_default();
    let is_empty_tasks = serde_json::from_str::<Value>(raw_out)
        .ok()
        .and_then(|v| v.get("tasks").and_then(Value::as_array).map(Vec::is_empty))
        == Some(true);
    if is_empty_tasks {
        let diag = classify_empty_plan(if tokens.is_some() {
            UsageState::Known
        } else {
            UsageState::Unknown
        })
        .with_reconciliation(recon);
        return Err(planner_failure_report(
            goal,
            ledger,
            diag,
            receipt["jobId"].clone(),
            receipt["model"].clone(),
            tokens,
        ));
    }
    match phase::parse_generated_plan_with_mode(
        root,
        writer_enabled,
        native_writer_enabled,
        goal,
        raw_out,
    ) {
        Ok(plan) => Ok((plan, receipt)),
        Err(err) => {
            let diag = extract_planner_fault(&receipt, &recon, &err);
            Err(planner_failure_report(
                goal,
                ledger,
                diag,
                receipt["jobId"].clone(),
                receipt["model"].clone(),
                tokens,
            ))
        }
    }
}

pub(super) fn run_phase_planner_with_retry(
    pool: &mut Pool,
    root: &Path,
    writer_enabled: bool,
    native_writer_enabled: bool,
    goal: &phase::PhaseGoal,
    ledger: &phase_budget::PhaseBudgetLedger,
    recon_base: &planner_fault::ReconciliationIdentity,
) -> Result<std::result::Result<(phase::PhasePlan, Value), Value>, String> {
    use phase_budget::{BudgetStage, PhaseBudgetLedger, ReserveRequest, usage_sample_from_value};
    use planner_fault::{RetryDecision, RetryPolicy, evaluate_retry_decision};
    let prompt = phase::planner_prompt(root, goal, writer_enabled)
        .map_err(|error| format!("cannot build phase plan prompt: {error}"))?;
    let policy = RetryPolicy {
        max_retries: goal.max_retries,
        base_backoff_ms: 25,
        max_backoff_ms: 1_000,
        deadline_ms: goal.retry_deadline_ms.unwrap_or(10_000),
        verified_server_idempotent: false,
    };
    let start = Instant::now();
    let wire_planner_prompt = format!("{}{prompt}", super::WORKER_PROMPT_PREFIX);
    let est_in = PhaseBudgetLedger::estimate_input_tokens(&wire_planner_prompt);
    let mut last_orig: Option<String> = None;

    for attempt in 1..=(goal.max_retries.saturating_add(1)) {
        let call_id = format!("{}:planner:{attempt}", recon_base.phase_id);
        let mut recon = recon_base.clone();
        recon.attempt_id = call_id.clone();
        recon.idempotency_key = call_id.clone();
        let reservation = match ledger.try_reserve(ReserveRequest {
            call_id: call_id.clone(),
            stage: BudgetStage::Planner,
            estimated_input_tokens: est_in,
            desired_output_cap: None,
            min_output_tokens: 1,
            explicit_reserve: None,
        }) {
            Ok(r) => r,
            Err(block) => {
                return Ok(Err(budget_block_report(
                    goal,
                    ledger,
                    recon,
                    &block,
                    last_orig.as_deref(),
                )));
            }
        };
        let hints = phase::DispatchHints {
            remaining_tokens: goal.max_total_tokens.map(|_| {
                reservation
                    .estimated_input_tokens
                    .saturating_add(reservation.max_output_tokens)
            }),
            max_output_tokens: goal.max_total_tokens.map(|_| reservation.max_output_tokens),
            idempotency_key: Some(call_id.clone()),
            ..Default::default()
        };
        let receipt = run_phase_planner_once(pool, goal, &prompt, &hints)?;
        let is_failed = receipt["status"] != "completed";
        let output_nonempty = receipt
            .get("output")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        let settled = ledger.settle_with_outcome(
            &call_id,
            BudgetStage::Planner,
            usage_sample_from_value(&receipt),
            is_failed,
            output_nonempty,
        );
        let tokens = if settled.usage_complete || settled.charged_tokens > 0 {
            phase::extract_receipt_tokens(&receipt)
        } else {
            None
        };
        if receipt["status"] == "completed" {
            return Ok(handle_completed_planner_receipt(
                root,
                writer_enabled,
                native_writer_enabled,
                goal,
                ledger,
                recon,
                receipt,
                tokens,
            ));
        }
        let err_msg = receipt["error"].as_str().unwrap_or("phase planner failed");
        let mut diag = extract_planner_fault(&receipt, &recon, err_msg);
        let orig = last_orig.get_or_insert_with(|| diag.reason_code.as_str().to_owned());
        diag.original_failure_reason = Some(orig.clone());
        let budget_allows = planner_budget_allows(goal, ledger, est_in);
        let decision = evaluate_retry_decision(
            &diag,
            &policy,
            attempt,
            start.elapsed().as_millis() as u64,
            budget_allows,
        );
        match decision {
            RetryDecision::RetryAfter { delay_ms } if delay_ms > 0 => {
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            }
            RetryDecision::RetryAfter { .. } => {}
            RetryDecision::Stop { .. } => {
                return Ok(Err(planner_failure_report(
                    goal,
                    ledger,
                    diag.apply_retry_stop(&decision),
                    receipt["jobId"].clone(),
                    receipt["model"].clone(),
                    tokens,
                )));
            }
        }
    }
    Err("planner retry loop terminated unexpectedly".into())
}

fn planner_budget_allows(
    goal: &phase::PhaseGoal,
    ledger: &phase_budget::PhaseBudgetLedger,
    est_in: u64,
) -> Result<(), &'static str> {
    if goal.max_total_tokens.is_some() && !ledger.is_usage_complete() {
        Err("budget_usage_unknown")
    } else if ledger
        .remaining_available()
        .is_some_and(|r| r < est_in.saturating_add(1))
    {
        Err("budget_token_limit_exceeded")
    } else {
        Ok(())
    }
}

fn run_phase_planner_once(
    pool: &mut Pool,
    goal: &phase::PhaseGoal,
    prompt: &str,
    hints: &phase::DispatchHints,
) -> Result<Value, String> {
    for model in [
        goal.planner_model.as_deref(),
        goal.worker_model
            .as_deref()
            .filter(|m| goal.lock_worker_model && Some(*m) != goal.planner_model.as_deref()),
    ]
    .into_iter()
    .flatten()
    .map(str::trim)
    {
        let available = if let Some(native) = &pool.native {
            native
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .has_idle_model(model)
        } else if let Some(port) = pool.port {
            let status = crate::harness::transport::call(
                port,
                "axon_status",
                json!({"workspaceKey": pool.root, "checkModel": model}),
            )?;
            let summary = &status["pool"]["summary"];
            summary["exactModelLock"] == true && summary["modelAvailable"] == true
        } else {
            false
        };
        if !available {
            return Ok(
                json!({"status":"failed","error":format!("no exact free slot for {model}"),
                "usage":{"promptTokens":0,"completionTokens":0,"totalTokens":0,"usageKnown":true}}),
            );
        }
    }
    let task = Task {
        prompt: prompt.to_owned(),
        role: super::Role::Readonly,
        owned_files: Vec::new(),
        query: String::new(),
        files: Vec::new(),
        model: goal.planner_model.clone(),
    };
    Ok(pool
        .dispatch_and_poll(task, hints, "phase planner")
        .unwrap_or_else(|err| {
            let (phase::AttemptError::Fatal(reason) | phase::AttemptError::Retryable(reason)) = err;
            json!({"status":"failed", "error":reason})
        }))
}

pub(super) struct PhaseMeta {
    pub(super) phase_id: Option<String>,
    pub(super) max_total_tokens: Option<u64>,
    pub(super) require_hard_cap: bool,
    pub(super) input_files: Vec<String>,
    pub(super) writable_files: Vec<String>,
    pub(super) query_bindings: Vec<(Vec<String>, String)>,
    pub(super) project: Option<String>,
    pub(super) goal_id: Option<String>,
    pub(super) run_id: Option<String>,
    pub(super) attempt_id: Option<String>,
    pub(super) epoch: Option<u64>,
    #[allow(dead_code)]
    pub(super) expected_head: Option<String>,
    pub(super) idempotency_key: Option<String>,
    pub(super) async_mode: bool,
    pub(super) execution_source: Option<String>,
}

fn dedup_sorted(items: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = items.into_iter().collect();
    out.sort_by_key(|s| s.to_ascii_lowercase());
    out.dedup_by(|a, b| a.eq_ignore_ascii_case(b));
    out
}

pub(super) fn extract_phase_meta(request: &phase::PhaseRequest) -> Option<PhaseMeta> {
    match request {
        phase::PhaseRequest::Loop(_) => None,
        phase::PhaseRequest::Goal(g) => Some(PhaseMeta {
            phase_id: g.phase_id.clone(),
            max_total_tokens: g.max_total_tokens,
            require_hard_cap: g.require_hard_token_cap,
            input_files: dedup_sorted(g.context_files.clone()),
            writable_files: dedup_sorted(g.writable_files.clone()),
            query_bindings: Vec::new(),
            project: g.project.clone(),
            goal_id: g.goal_id.clone(),
            run_id: g.run_id.clone(),
            attempt_id: g.attempt_id.clone(),
            epoch: g.epoch,
            expected_head: g.expected_head.clone(),
            idempotency_key: g.idempotency_key.clone(),
            async_mode: g.async_mode.unwrap_or(false),
            execution_source: g.execution_source.clone(),
        }),
        phase::PhaseRequest::Plan(p) => {
            let mut inputs = Vec::new();
            let mut writables = Vec::new();
            let mut queries = Vec::new();
            for t in &p.tasks {
                inputs.extend(t.files.iter().cloned());
                writables.extend(t.owned_files.iter().cloned());
                if !t.query.is_empty() && !t.files.is_empty() {
                    queries.push((t.files.clone(), t.query.clone()));
                }
            }
            Some(PhaseMeta {
                phase_id: p.phase_id.clone(),
                max_total_tokens: p.max_total_tokens,
                require_hard_cap: p.require_hard_token_cap,
                input_files: dedup_sorted(inputs),
                writable_files: dedup_sorted(writables),
                query_bindings: queries,
                project: p.project.clone(),
                goal_id: p.goal_id.clone(),
                run_id: p.run_id.clone(),
                attempt_id: p.attempt_id.clone(),
                epoch: p.epoch,
                expected_head: p.expected_head.clone(),
                idempotency_key: p.idempotency_key.clone(),
                async_mode: p.async_mode.unwrap_or(false),
                execution_source: p.execution_source.clone(),
            })
        }
    }
}

pub(super) struct JournalCtx {
    pub(super) journal: phase_recovery::PhaseReceiptJournal,
    pub(super) binding: phase_recovery::PhaseBinding,
}

fn check_saved_writer_worktrees(
    saved: &phase_recovery::PersistedPhaseReceipt,
) -> Result<(), String> {
    if saved.completed_writes.is_empty() {
        return Ok(());
    }
    for task in saved.report["tasks"].as_array().into_iter().flatten() {
        if task.get("role").and_then(Value::as_str) != Some("writer") {
            continue;
        }
        if let Some(wt) = task
            .get("receipt")
            .and_then(|r| r.get("worktreePath"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            && !Path::new(wt).is_dir()
        {
            return Err("saved writer worktree is missing on disk".to_owned());
        }
    }
    for entry in &saved.completed_writes {
        let mut parts = entry.splitn(3, "::");
        let (Some(wt), Some(file), Some(expected_sha)) = (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if wt.is_empty() || file.is_empty() || expected_sha.len() != 64 {
            continue;
        }
        let target = Path::new(wt).join(file);
        match std::fs::read(&target) {
            Ok(bytes) if axon_core::sha256_hex(&bytes) == expected_sha => {}
            _ => {
                return Err("saved writer candidate file changed or missing on disk".to_owned());
            }
        }
    }
    Ok(())
}

pub(super) fn open_phase_journal(
    root: &Path,
    override_dir: Option<&Path>,
    meta: &PhaseMeta,
    raw_args: &Value,
    recon_base: &planner_fault::ReconciliationIdentity,
) -> std::result::Result<Option<JournalCtx>, String> {
    let Some(pid) = meta.phase_id.as_deref() else {
        return Ok(None);
    };
    let dir = phase_recovery::PhaseReceiptJournal::resolve_journal_dir(root, override_dir);
    let journal = phase_recovery::PhaseReceiptJournal::new(dir);
    let binding = match build_phase_binding(root, meta, pid, raw_args) {
        Ok(b) => b,
        Err(msg) => {
            let rep = recovery_block_report(
                pid,
                meta.max_total_tokens,
                phase_recovery::RecoveryBlock::IoError(msg),
            );
            return Err(serde_json::to_string(&rep).unwrap_or_default());
        }
    };
    match journal.begin_attempt(&binding, recon_base, false) {
        Ok(phase_recovery::RecoveryAction::ProceedFresh) => {
            Ok(Some(JournalCtx { journal, binding }))
        }
        Ok(phase_recovery::RecoveryAction::ReplayCompleted(saved)) => {
            if let Err(msg) = check_saved_writer_worktrees(&saved) {
                let rep = recovery_block_report(
                    pid,
                    meta.max_total_tokens,
                    phase_recovery::RecoveryBlock::CorruptReceipt { message: msg },
                );
                return Err(serde_json::to_string(&rep).unwrap_or_default());
            }
            let mut rep = saved.report;
            rep["replayed"] = json!(true);
            rep["newTokensUsed"] = json!(0);
            rep["receiptSha256"] = json!(saved.receipt_sha256);
            Err(serde_json::to_string(&rep).unwrap_or_default())
        }
        Ok(phase_recovery::RecoveryAction::ReplayTerminal(saved)) => {
            let mut rep = saved.report;
            rep["replayed"] = json!(true);
            rep["newTokensUsed"] = json!(0);
            rep["receiptSha256"] = json!(saved.receipt_sha256);
            Err(serde_json::to_string(&rep).unwrap_or_default())
        }
        Err(block) => {
            let rep = recovery_block_report(pid, meta.max_total_tokens, block);
            Err(serde_json::to_string(&rep).unwrap_or_default())
        }
    }
}
