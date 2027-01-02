#![allow(dead_code)]
//! Synoe handoff projection (`axon.handoff/1`) with fail-closed acceptability and path redaction.
//!
//! All terminal outputs keep `verified: false`, `independentReviewIssued: false`, and
//! `autoMerged: false`. `reconciliation.jobId` is strictly `null` for `direct_return` executions.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::phase_candidate::{
    CandidateArtifact, TestEvidenceSummary, evaluate_phase_acceptability,
};

const SCHEMA_VERSION: &str = "axon.handoff/1";
const MAX_SAFE_TEXT_LEN: usize = 160;
const REDACTED: &str = "[redacted]";

/// Normalized lifecycle state emitted in the Synoe handoff projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionState {
    Accepted,
    Running,
    DispatchUnknown,
    CompletedUnverified,
    Failed,
    Stopped,
    RejectedPreflight,
}

impl ProjectionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Running => "running",
            Self::DispatchUnknown => "dispatch_unknown",
            Self::CompletedUnverified => "completed_unverified",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
            Self::RejectedPreflight => "rejected_preflight",
        }
    }

    pub fn event_kind(self) -> &'static str {
        match self {
            Self::Accepted => "axon.dispatch_accepted",
            Self::Running => "axon.execution_running",
            Self::DispatchUnknown => "axon.dispatch_unknown",
            Self::CompletedUnverified | Self::Failed | Self::Stopped => "axon.execution_terminal",
            Self::RejectedPreflight => "axon.preflight_rejected",
        }
    }
}

/// Borrowed inputs used to construct a redacted `axon.handoff/1` projection.
#[derive(Debug, Clone, Copy)]
pub struct ProjectionInput<'a> {
    pub project: Option<&'a str>,
    pub goal_id: Option<&'a str>,
    pub run_id: Option<&'a str>,
    pub attempt_id: Option<&'a str>,
    pub epoch: Option<u64>,
    pub baseline_commit: Option<&'a str>,
    pub root_fingerprint: &'a str,
    pub phase_id: Option<&'a str>,
    pub idempotency_key: Option<&'a str>,
    pub request_sha256: &'a str,
    pub execution_path: &'a str,
    pub job_id: Option<&'a str>,
    pub state: ProjectionState,
    pub acceptance_state: &'a str,
    pub observation_degraded: bool,
    pub execution_source: Option<&'a str>,
    pub report: Option<&'a Value>,
    pub candidate: Option<&'a CandidateArtifact>,
    pub test_evidence: Option<&'a TestEvidenceSummary>,
}

fn contains_windows_drive_path(text: &str) -> bool {
    let bytes = text.as_bytes();
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i].is_ascii_alphabetic()
            && bytes[i + 1] == b':'
            && (bytes[i + 2] == b'\\' || bytes[i + 2] == b'/')
        {
            return true;
        }
    }
    text.contains(r"\\?\") || text.contains(r"\\")
}

fn contains_posix_abs_path(text: &str) -> bool {
    const ROOTS: &[&str] = &[
        "/home/", "/users/", "/tmp/", "/var/", "/etc/", "/opt/", "/root/", "/mnt/", "/proc/",
        "/usr/", "/private/", "/volumes/",
    ];
    let lower = text.to_ascii_lowercase();
    ROOTS.iter().any(|prefix| lower.contains(prefix))
}

fn is_unsafe_text(text: &str) -> bool {
    if text.len() > MAX_SAFE_TEXT_LEN || text.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return true;
    }
    let lower = text.to_ascii_lowercase();
    const SECRET_MARKERS: &[&str] = &[
        "sk-",
        "secret_",
        "bearer ",
        "authorization",
        "x-api-key",
        "ghp_",
        "glpat-",
        "api_key=",
        "http://",
        "https://",
        "ws://",
        "wss://",
    ];
    SECRET_MARKERS.iter().any(|m| lower.contains(m))
        || contains_windows_drive_path(text)
        || contains_posix_abs_path(text)
}

fn redact_text(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if is_unsafe_text(trimmed) {
        REDACTED.to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn redact_opt(raw: Option<&str>) -> Value {
    match raw {
        Some(s) if !s.trim().is_empty() => Value::String(redact_text(s)),
        _ => Value::Null,
    }
}

fn push_unique(list: &mut Vec<String>, reason: &str) {
    let clean = redact_text(reason);
    if !clean.is_empty() && !list.iter().any(|r| r == &clean) {
        list.push(clean);
    }
}

fn extract_executor(input: &ProjectionInput<'_>) -> Value {
    let source = input
        .execution_source
        .or_else(|| {
            input
                .report
                .and_then(|r| r.get("executionSource"))
                .and_then(Value::as_str)
        });
    let planner_model = input
        .report
        .and_then(|r| r.get("plannerModel"))
        .and_then(Value::as_str);

    let mut worker_models = BTreeSet::new();
    let mut attempts: u64 = input
        .report
        .and_then(|r| r.get("attempts"))
        .and_then(|v| v.as_u64().or_else(|| v.as_array().map(|a| a.len() as u64)))
        .unwrap_or(0);

    if let Some(report) = input.report {
        if let Some(plan) = report.get("plan").and_then(Value::as_array) {
            for entry in plan {
                if let Some(model) = entry.get("model").and_then(Value::as_str) {
                    let clean = redact_text(model);
                    if !clean.is_empty() && clean != REDACTED {
                        worker_models.insert(clean);
                    }
                }
            }
        }
        if let Some(tasks) = report.get("tasks").and_then(Value::as_array) {
            let mut task_attempts = 0u64;
            for task in tasks {
                task_attempts = task_attempts.saturating_add(
                    task.get("attempts").and_then(Value::as_u64).unwrap_or(0),
                );
                if let Some(model) = task
                    .get("receipt")
                    .and_then(|rec| rec.get("model"))
                    .and_then(Value::as_str)
                    .or_else(|| task.get("model").and_then(Value::as_str))
                {
                    let clean = redact_text(model);
                    if !clean.is_empty() && clean != REDACTED {
                        worker_models.insert(clean);
                    }
                }
            }
            if task_attempts > attempts {
                attempts = task_attempts;
            }
        }
    }

    json!({
        "source": redact_opt(source),
        "plannerModel": redact_opt(planner_model),
        "workerModels": worker_models.into_iter().collect::<Vec<_>>(),
        "attempts": attempts,
    })
}

fn extract_usage(report: Option<&Value>) -> Value {
    let Some(report) = report else {
        return json!({
            "knownSpentFloor": 0u64,
            "reservedTokens": 0u64,
            "failedAttemptsTokens": 0u64,
            "usageComplete": false,
            "unknownReason": "report_unavailable",
            "costKnown": false,
        });
    };
    let budget = report.get("budget").or_else(|| report.get("usage"));
    let known_spent_floor = budget
        .and_then(|b| b.get("knownSpentFloor"))
        .or_else(|| report.get("knownSpentFloor"))
        .or_else(|| report.get("totalTokensUsed"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reserved_tokens = budget
        .and_then(|b| b.get("reservedTokens"))
        .or_else(|| report.get("reservedTokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let failed_attempts_tokens = budget
        .and_then(|b| b.get("failedAttemptsTokens"))
        .or_else(|| report.get("failedAttemptsTokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let usage_complete = report
        .get("usageComplete")
        .or_else(|| budget.and_then(|b| b.get("usageComplete")))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let explicit_reason = budget
        .and_then(|b| b.get("unknownReason"))
        .or_else(|| report.get("unknownReason"))
        .or_else(|| budget.and_then(|b| b.get("stopReason")))
        .and_then(Value::as_str);
    let unknown_reason = if usage_complete {
        redact_opt(None)
    } else {
        redact_opt(explicit_reason.or(Some("usage_incomplete")))
    };

    json!({
        "knownSpentFloor": known_spent_floor,
        "reservedTokens": reserved_tokens,
        "failedAttemptsTokens": failed_attempts_tokens,
        "usageComplete": usage_complete,
        "unknownReason": unknown_reason,
        "costKnown": false,
    })
}

fn redacted_candidate(cand: Option<&CandidateArtifact>) -> Value {
    let Some(c) = cand else {
        return Value::Null;
    };
    let mut sanitized = c.clone();
    sanitized.changed_files = sanitized
        .changed_files
        .into_iter()
        .map(|f| redact_text(&f))
        .collect();
    sanitized.rejection_reasons = sanitized
        .rejection_reasons
        .into_iter()
        .map(|r| redact_text(&r))
        .collect();
    for branch in &mut sanitized.branches {
        branch.changed_files = branch
            .changed_files
            .iter()
            .map(|f| redact_text(f))
            .collect();
        branch.rejection_reasons = branch
            .rejection_reasons
            .iter()
            .map(|r| redact_text(r))
            .collect();
    }
    serde_json::to_value(sanitized).unwrap_or(Value::Null)
}

fn redacted_test_evidence(ev: Option<&TestEvidenceSummary>) -> Value {
    let Some(ev) = ev else {
        return Value::Null;
    };
    let mut sanitized = ev.clone();
    for item in &mut sanitized.items {
        item.name = redact_text(&item.name);
        item.summary = redact_text(&item.summary);
    }
    serde_json::to_value(sanitized).unwrap_or(Value::Null)
}

fn evaluate_projection_reasons(input: &ProjectionInput<'_>) -> Vec<String> {
    let mut reasons = Vec::new();
    if input.state != ProjectionState::CompletedUnverified {
        push_unique(&mut reasons, &format!("state_{}", input.state.as_str()));
    }
    if input.observation_degraded {
        push_unique(&mut reasons, "observation_degraded");
    }
    match input.report {
        Some(report) => {
            let (ok, report_reasons) = evaluate_phase_acceptability(report, input.candidate);
            if !ok {
                for r in report_reasons {
                    push_unique(&mut reasons, &r);
                }
            }
        }
        None => {
            push_unique(&mut reasons, "missing_report");
            if let Some(cand) = input.candidate
                && !cand.acceptable_for_preaccept
            {
                for r in &cand.rejection_reasons {
                    push_unique(&mut reasons, r);
                }
            }
        }
    }
    if let Some(ev) = input.test_evidence
        && (!ev.all_passed || ev.total_failed > 0)
    {
        push_unique(&mut reasons, "test_evidence_not_all_passed");
    }
    reasons
}

/// Build the redacted `axon.handoff/1` JSON projection for Synoe reconciliation.
pub fn build_synoe_projection(input: ProjectionInput<'_>) -> Value {
    let rejection_reasons = evaluate_projection_reasons(&input);
    let acceptable_for_preaccept = rejection_reasons.is_empty();
    let candidate_bound = input.candidate.is_some_and(|c| c.acceptable_for_preaccept);
    let job_id = if input.execution_path == "direct_return" {
        Value::Null
    } else {
        redact_opt(input.job_id)
    };
    let candidate_json = redacted_candidate(input.candidate);

    json!({
        "schemaVersion": SCHEMA_VERSION,
        "binding": {
            "project": redact_opt(input.project),
            "goalId": redact_opt(input.goal_id),
            "runId": redact_opt(input.run_id),
            "attemptId": redact_opt(input.attempt_id),
            "epoch": input.epoch,
            "baselineCommit": redact_opt(input.baseline_commit),
            "rootFingerprint": redact_text(input.root_fingerprint),
        },
        "state": input.state.as_str(),
        "eventKind": input.state.event_kind(),
        "reconciliation": {
            "phaseId": redact_opt(input.phase_id),
            "idempotencyKey": redact_opt(input.idempotency_key),
            "requestSha256": redact_text(input.request_sha256),
            "executionPath": redact_text(input.execution_path),
            "jobId": job_id,
            "acceptanceState": redact_text(input.acceptance_state),
            "observationDegraded": input.observation_degraded,
        },
        "executor": extract_executor(&input),
        "usage": extract_usage(input.report),
        "candidate": candidate_json,
        "candidateBound": candidate_bound,
        "testEvidence": redacted_test_evidence(input.test_evidence),
        "acceptableForPreaccept": acceptable_for_preaccept,
        "rejectionReasons": rejection_reasons,
        "verified": false,
        "independentReviewIssued": false,
        "autoMerged": false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::phase_candidate::TestEvidenceItem;

    fn sample_candidate(acceptable: bool) -> CandidateArtifact {
        CandidateArtifact {
            base_head: "a".repeat(40),
            candidate_commit: acceptable.then(|| "b".repeat(40)),
            candidate_tree: acceptable.then(|| "c".repeat(40)),
            diff_sha256: acceptable.then(|| "d".repeat(64)),
            diff_bytes: u64::from(acceptable) * 42,
            changed_files: if acceptable { vec!["src/lib.rs".into()] } else { Vec::new() },
            worktree_fingerprint: "e".repeat(64),
            has_changes: acceptable,
            acceptable_for_preaccept: acceptable,
            rejection_reasons: if acceptable { Vec::new() } else { vec!["empty_worktree".into()] },
            assembly_mode: Some(if acceptable { "single_worktree" } else { "blocked" }.into()),
            branches: Vec::new(),
        }
    }

    fn base_input<'a>(
        state: ProjectionState,
        execution_path: &'a str,
        report: Option<&'a Value>,
        candidate: Option<&'a CandidateArtifact>,
        test_evidence: Option<&'a TestEvidenceSummary>,
    ) -> ProjectionInput<'a> {
        ProjectionInput {
            project: Some("axon"),
            goal_id: Some("goal-01"),
            run_id: Some("run_abcd1234"),
            attempt_id: Some("att-1"),
            epoch: Some(1),
            baseline_commit: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            root_fingerprint: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            phase_id: Some("phase-1"),
            idempotency_key: Some("idem-1"),
            request_sha256: "1111111111111111111111111111111111111111111111111111111111111111",
            execution_path,
            job_id: Some("job-should-be-null-for-direct"),
            state,
            acceptance_state: "completed_unverified",
            observation_degraded: false,
            execution_source: Some("synoe_live"),
            report,
            candidate,
            test_evidence,
        }
    }

    #[test]
    fn direct_return_forces_null_job_id_and_hardcoded_invariants() {
        let report = json!({
            "status": "completed",
            "usageComplete": true,
            "plannerModel": "planner-x",
            "tasks": [{
                "taskId": "t1",
                "role": "writer",
                "status": "completed",
                "attempts": 1,
                "ownedFiles": ["src/lib.rs"],
                "receipt": { "model": "worker-y", "changedFiles": ["src/lib.rs"] }
            }],
            "budget": {
                "knownSpentFloor": 120,
                "reservedTokens": 30,
                "failedAttemptsTokens": 0
            }
        });
        let cand = sample_candidate(true);
        let ev = TestEvidenceSummary {
            items: vec![TestEvidenceItem {
                source: "real_process".into(),
                name: "phase_tasks".into(),
                evidence_kind: "phase_check".into(),
                status: "passed".into(),
                exit_code: None,
                collected: 1,
                passed: 1,
                failed: 0,
                skipped: 0,
                truncated: false,
                evidence_sha256: None,
                summary: "1/1 passed".into(),
            }],
            total_collected: 1,
            total_passed: 1,
            total_failed: 0,
            all_passed: true,
            has_unverified_items: false,
            phase_checks_passed: true,
            project_tests_executed: false,
            project_tests_passed: None,
        };
        let proj = build_synoe_projection(base_input(
            ProjectionState::CompletedUnverified,
            "direct_return",
            Some(&report),
            Some(&cand),
            Some(&ev),
        ));
        assert_eq!(proj["schemaVersion"], "axon.handoff/1");
        assert_eq!(proj["state"], "completed_unverified");
        assert_eq!(proj["eventKind"], "axon.execution_terminal");
        assert!(proj["reconciliation"]["jobId"].is_null());
        assert_eq!(proj["candidateBound"], true);
        assert_eq!(proj["acceptableForPreaccept"], true);
        assert_eq!(proj["verified"], false);
        assert_eq!(proj["independentReviewIssued"], false);
        assert_eq!(proj["autoMerged"], false);
        assert_eq!(proj["usage"]["knownSpentFloor"], 120);
        assert_eq!(proj["usage"]["costKnown"], false);
        assert_eq!(proj["executor"]["workerModels"], json!(["worker-y"]));
    }

    #[test]
    fn async_keeps_job_id_and_non_terminal_states_map_event_kinds() {
        let proj = build_synoe_projection(base_input(
            ProjectionState::DispatchUnknown,
            "async",
            None,
            None,
            None,
        ));
        assert_eq!(proj["state"], "dispatch_unknown");
        assert_eq!(proj["eventKind"], "axon.dispatch_unknown");
        assert_eq!(proj["reconciliation"]["jobId"], "job-should-be-null-for-direct");
        assert_eq!(proj["acceptableForPreaccept"], false);
        assert_eq!(proj["usage"]["usageComplete"], false);
        assert_eq!(proj["usage"]["unknownReason"], "report_unavailable");
        assert_eq!(ProjectionState::Accepted.event_kind(), "axon.dispatch_accepted");
        assert_eq!(ProjectionState::Running.event_kind(), "axon.execution_running");
        assert_eq!(ProjectionState::RejectedPreflight.event_kind(), "axon.preflight_rejected");
    }

    #[test]
    fn redacts_host_paths_and_secrets_from_summaries_and_reasons() {
        let mut cand = sample_candidate(false);
        cand.rejection_reasons = vec![
            r"D:\Synoe\secret_token=sk-123456".into(),
            "/home/alice/repo/src/lib.rs".into(),
        ];
        let ev = TestEvidenceSummary {
            items: vec![TestEvidenceItem {
                source: "real_process".into(),
                name: "check".into(),
                evidence_kind: "phase_check".into(),
                status: "failed".into(),
                exit_code: Some(1),
                collected: 1,
                passed: 0,
                failed: 1,
                skipped: 0,
                truncated: false,
                evidence_sha256: None,
                summary: r"failed at C:\Users\admin\key.txt".into(),
            }],
            total_collected: 1,
            total_passed: 0,
            total_failed: 1,
            all_passed: false,
            has_unverified_items: true,
            phase_checks_passed: false,
            project_tests_executed: false,
            project_tests_passed: None,
        };
        let proj = build_synoe_projection(base_input(
            ProjectionState::CompletedUnverified,
            "direct_return",
            None,
            Some(&cand),
            Some(&ev),
        ));
        let rendered = serde_json::to_string(&proj).expect("serialize");
        assert!(!rendered.contains(r"D:\Synoe"));
        assert!(!rendered.contains("sk-123456"));
        assert!(!rendered.contains("/home/alice"));
        assert!(!rendered.contains(r"C:\Users\admin"));
        assert_eq!(proj["acceptableForPreaccept"], false);
        assert_eq!(proj["candidateBound"], false);
    }
}
