use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path};

use axon_bench::{BenchConfig, RunOutcome, run_task_variant, validate_relative_path};
use axon_core::budget::{SettlementHold, decide_settlement};
use axon_core::{Command, sha256_hex};
use axon_provider::{CostVisibility, UsageReport};
use axon_store::{
    NewNegativeResult, QueueStatus, SqliteStore, StageTimings, StoredDispatchFinish,
    StoredNegativeResult,
};

use super::types::{
    CandidatePayload, MAX_CONSECUTIVE_SAME_SIGNATURE, PipelineError, norm_ci, wall_now_ms,
};
use crate::git_ops::{WorktreeGuard, is_dirty_tracked};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CostProvenanceMode {
    /// Local `--provider-script` mock fixture where candidate `actualCost` is part of the fixture.
    LocalScriptFixture,
    /// Loopback/remote HTTP provider where only authoritative upstream `usage` may confirm cost.
    UpstreamUsageOnly,
}

/// Verified provenance result for one attempt's billing cost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedCost {
    Confirmed { amount: u64, source: &'static str },
    Unknown { reason: String },
}

impl ResolvedCost {
    pub(super) fn pre_merge(
        &self,
        reserved: u64,
        account: Option<&axon_core::BudgetAccount>,
    ) -> Result<u64, SettlementHold<'_>> {
        // A missing account has no pre-merge capacity, even for the reservation.
        let (reserved, available) = account.map_or((0, 0), |b| (reserved, b.available));
        decide_settlement(reserved, available, self.usage())
    }

    fn usage(&self) -> Result<u64, &str> {
        match self {
            Self::Confirmed { amount, .. } => Ok(*amount),
            Self::Unknown { reason } => Err(reason),
        }
    }

    pub fn confirmed_amount(&self) -> Option<u64> {
        self.usage().ok()
    }

    pub fn is_known(&self) -> bool {
        matches!(self, Self::Confirmed { .. })
    }
}

/// Resolve an attempt's billing cost without letting candidate payload text override upstream
/// usage reports or ignoring unit mismatches / missing costs.
pub fn resolve_attempt_cost(
    mode: CostProvenanceMode,
    expected_unit: &str,
    usage: &UsageReport,
    payload_actual_cost: Option<u64>,
    payload_mark_unknown: bool,
    payload_unknown_reason: Option<&str>,
) -> ResolvedCost {
    if payload_mark_unknown {
        return ResolvedCost::Unknown {
            reason: payload_unknown_reason
                .unwrap_or("attempt explicitly marked unknown")
                .to_string(),
        };
    }
    match &usage.cost {
        CostVisibility::Known { unit, amount } => {
            if unit != expected_unit {
                return ResolvedCost::Unknown {
                    reason: format!(
                        "cost unit mismatch: expected `{expected_unit}`, provider reported `{unit}`"
                    ),
                };
            }
            if let Some(body_amt) = payload_actual_cost
                && body_amt != *amount
            {
                return ResolvedCost::Unknown {
                    reason: format!(
                        "conflicting cost reports: provider usage reported {amount} {unit}, candidate body reported {body_amt}"
                    ),
                };
            }
            ResolvedCost::Confirmed {
                amount: *amount,
                source: "provider_usage",
            }
        }
        CostVisibility::Unknown { reason } => match mode {
            CostProvenanceMode::UpstreamUsageOnly => ResolvedCost::Unknown {
                reason: match payload_actual_cost {
                    Some(body_amt) => {
                        format!("{reason}; refusing untrusted candidate body actualCost={body_amt}")
                    }
                    None => reason.clone(),
                },
            },
            CostProvenanceMode::LocalScriptFixture => {
                if let Some(body_amt) = payload_actual_cost {
                    ResolvedCost::Confirmed {
                        amount: body_amt,
                        source: "local_script_fixture",
                    }
                } else {
                    ResolvedCost::Unknown {
                        reason: reason.clone(),
                    }
                }
            }
        },
    }
}

/// Tuple `(settled_amount, held_unknown_amount, error_message)` returned by [`finalize_attempt_budget`].
pub type BudgetSettlementOutcome = (Option<u64>, Option<u64>, Option<String>);

/// Settle a confirmed cost when within `reserved + available`, or hold the reservation as
/// `UnknownPending` if cost is unknown or would overrun the account balance.
#[allow(clippy::too_many_arguments)]
pub fn finalize_attempt_budget(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    budget_unit: &str,
    reserved: u64,
    cost: &ResolvedCost,
    note: &str,
    next_ts: &mut impl FnMut() -> u64,
    errors: &mut Vec<String>,
    current_state: &mut axon_core::KernelState,
    settle_key: Option<&str>,
    unknown_key: Option<&str>,
) -> Result<BudgetSettlementOutcome, PipelineError> {
    let available = current_state
        .budgets
        .get(budget_unit)
        .map_or(0, |b| b.available);
    let (usage, note) = match cost {
        ResolvedCost::Confirmed { amount, source } => {
            (Ok(*amount), Some(format!("{note} ({source})")))
        }
        ResolvedCost::Unknown { reason } => (Err(reason.as_str()), None),
    };
    let reason = match decide_settlement(reserved, available, usage) {
        Ok(amount) => {
            match store.execute_command(
                run_id,
                settle_key,
                next_ts(),
                Command::SettleBudget {
                    reservation_id: res_id.to_string(),
                    actual_amount: amount,
                    note,
                },
            ) {
                Ok(out) => {
                    *current_state = out.state;
                    return Ok((Some(amount), None, None));
                }
                Err(axon_store::StoreError::Core(
                    err @ axon_core::CoreError::BudgetOverrun { .. },
                )) => err.to_string(),
                Err(e) => return Err(PipelineError::Store(e)),
            }
        }
        Err(SettlementHold::Overrun { actual, .. }) => format!(
            "budget overrun in unit {budget_unit}: reserved {reserved}, actual {actual}, available {available}"
        ),
        Err(SettlementHold::Unknown(reason)) => reason.to_owned(),
    };
    errors.push(reason.clone());
    let out = store.execute_command(
        run_id,
        unknown_key,
        next_ts(),
        Command::MarkBudgetUnknown {
            reservation_id: res_id.to_string(),
            reason: reason.clone(),
        },
    )?;
    *current_state = out.state;
    Ok((None, Some(reserved), Some(reason)))
}

// Only reachable after the pre-merge gate accepted a confirmed amount.
// Preserve the original error propagation for failed delivery paths.
pub(super) fn settle_failed_delivery(
    store: &mut SqliteStore,
    run_id: &str,
    res_id: &str,
    next_ts: &mut impl FnMut() -> u64,
    cost_amount: u64,
    current_state: &mut axon_core::KernelState,
    settle_key: Option<&str>,
) -> Result<(), PipelineError> {
    let out = store.execute_command(
        run_id,
        settle_key,
        next_ts(),
        Command::SettleBudget {
            reservation_id: res_id.to_string(),
            actual_amount: cost_amount,
            note: Some("pipeline logical cost".into()),
        },
    )?;
    *current_state = out.state;
    Ok(())
}

pub(super) fn record_worktree_cleanup(
    guard: WorktreeGuard<'_>,
    store: &mut SqliteStore,
    run_id: &str,
    task_id: &str,
) {
    if let Some(record) = guard.cleanup() {
        let _ = store.merge_queue_payload_json(
            run_id,
            task_id,
            &serde_json::json!({ "worktreeCleanup": record }),
            wall_now_ms(),
        );
    }
}

/// Map a pipeline verifier to its canonical online routing task profile key.
pub fn task_profile_key_for_verifier(verifier: crate::verifier::Verifier) -> &'static str {
    match verifier {
        crate::verifier::Verifier::Cargo | crate::verifier::Verifier::CargoStrict => {
            axon_router::TASK_PROFILE_WRITER_RUST
        }
        crate::verifier::Verifier::Node => axon_router::TASK_PROFILE_WRITER_JS,
    }
}

/// Convert persisted `negative_results` rows (fetched `ORDER BY id DESC`) into
/// chronological, L0-redacted [`axon_context::NegativeAttemptNote`] items capped at
/// `max_items.min(axon_context::DEFAULT_MAX_NEGATIVE_ITEMS)`.
pub fn stored_negatives_to_attempt_notes(
    rows: &[StoredNegativeResult],
    max_items: usize,
) -> Vec<axon_context::NegativeAttemptNote> {
    let cap = max_items.min(axon_context::DEFAULT_MAX_NEGATIVE_ITEMS);
    if rows.is_empty() || cap == 0 {
        return Vec::new();
    }
    let take = rows.len().min(cap);
    rows[..take]
        .iter()
        .rev()
        .enumerate()
        .map(|(idx, row)| {
            let (failure_signature, _, _) =
                axon_security::l0_redact::redact_text_lossless(&row.failure_signature);
            let (summary, _, _) =
                axon_security::l0_redact::redact_text_lossless(&row.sanitized_summary);
            let patch_sha256_short: String = row.patch_sha256.chars().take(12).collect();
            axon_context::NegativeAttemptNote {
                attempt_number: (idx + 1) as u32,
                patch_sha256_short,
                failure_stage: row.failure_stage.clone(),
                failure_signature,
                summary,
            }
        })
        .collect()
}

/// Assemble a KV-Cache-stable frozen prompt with persisted negative results appended
/// strictly to `mutable_suffix` so `prefix_hash` and `prefix_bytes` stay identical.
pub fn assemble_frozen_prompt_with_stored_negatives(
    system_constraints: &str,
    packed: &axon_context::PackedContext,
    task_suffix: &str,
    stored: &[StoredNegativeResult],
) -> axon_context::FrozenPromptAssembly {
    let notes = stored_negatives_to_attempt_notes(stored, axon_context::DEFAULT_MAX_NEGATIVE_ITEMS);
    axon_context::assemble_frozen_prompt_with_negatives(
        system_constraints,
        packed,
        task_suffix,
        &notes,
    )
}

/// Redact sensitive patterns via L0 before persisting a bounded negative-result record.
/// Never persists raw source code or full prompts.
#[allow(clippy::too_many_arguments)]
pub fn redact_and_record_negative_result(
    store: &SqliteStore,
    run_id: Option<&str>,
    logical_task_id: Option<&str>,
    repo_baseline: &str,
    patch_sha256: &str,
    failure_stage: &str,
    failure_class: &str,
    failure_signature: &str,
    summary: &str,
    slot_id: Option<&str>,
    created_at_ms: u64,
) -> Result<i64, PipelineError> {
    let (redacted_stage, _, _) = axon_security::l0_redact::redact_text_lossless(failure_stage);
    let (redacted_class, _, _) = axon_security::l0_redact::redact_text_lossless(failure_class);
    let (redacted_sig, _, _) = axon_security::l0_redact::redact_text_lossless(failure_signature);
    let (redacted_summary, _, _) = axon_security::l0_redact::redact_text_lossless(summary);
    let redacted_slot = slot_id.map(|s| axon_security::l0_redact::redact_text_lossless(s).0);
    let row_id = store.record_negative_result(&NewNegativeResult {
        run_id,
        logical_task_id,
        repo_baseline,
        patch_sha256,
        failure_stage: &redacted_stage,
        failure_class: &redacted_class,
        failure_signature: &redacted_sig,
        summary: &redacted_summary,
        slot_id: redacted_slot.as_deref(),
        created_at_ms,
    })?;
    Ok(row_id)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn finish_pipeline_dispatch(
    store: &SqliteStore,
    request_id: &str,
    dispatch_started: bool,
    status: &str,
    settled: Option<u64>,
    budget_unit: &str,
    attempt_t0_ms: u64,
    error_code: Option<&str>,
    failure_class: Option<&str>,
    failure_reason: Option<&str>,
    verify_ms: u64,
) -> Result<(), PipelineError> {
    if !dispatch_started {
        return Ok(());
    }
    let finished_at_ms = wall_now_ms();
    let latency_ms = finished_at_ms.saturating_sub(attempt_t0_ms);
    store.record_dispatch_finish(&StoredDispatchFinish {
        request_id,
        status,
        prompt_tokens: None,
        completion_tokens: None,
        total_tokens: None,
        cached_prompt_tokens: None,
        finish_reason: None,
        cost_known: settled.is_some(),
        cost_unit: settled.map(|_| budget_unit),
        cost_amount: settled,
        latency_ms,
        error_code,
        finished_at_ms,
        empty_output: false,
        failure_class,
        failure_reason,
        timings: StageTimings {
            verify_ms,
            ..StageTimings::default()
        },
        redaction_hits: None,
        redaction_categories: None,
        routing_reason: None,
        routing_snapshot_sha256: None,
    })?;
    Ok(())
}

/// Compute a canonical order- and line-ending-independent SHA-256 digest for candidate edits.
pub fn canonical_patch_sha256(edits: &[(String, String)]) -> String {
    let mut normalized: Vec<(String, String)> = edits
        .iter()
        .map(|(raw_path, content)| {
            let norm_path = axon_core::path::normalize_owned_path(raw_path)
                .unwrap_or_else(|_| raw_path.replace('\\', "/"));
            (norm_path, content.replace("\r\n", "\n"))
        })
        .collect();
    normalized.sort();
    let mut buf = Vec::new();
    for (path, content) in normalized {
        buf.extend_from_slice(&(path.len() as u64).to_le_bytes());
        buf.extend_from_slice(path.as_bytes());
        buf.extend_from_slice(&(content.len() as u64).to_le_bytes());
        buf.extend_from_slice(content.as_bytes());
    }
    sha256_hex(&buf)
}

pub(super) fn record_failure_signature(
    sig: &str,
    last_sig: &mut Option<String>,
    streak: &mut u32,
) -> bool {
    if last_sig.as_deref() == Some(sig) {
        *streak = streak.saturating_add(1);
    } else {
        *last_sig = Some(sig.to_string());
        *streak = 1;
    }
    *streak >= MAX_CONSECUTIVE_SAME_SIGNATURE
}

pub(super) fn verification_failure_signature(
    outcome: &RunOutcome,
    gate: &crate::verifier::VerificationGate,
) -> String {
    if gate.test_count_regression {
        return format!(
            "verify:test_count_regression:run={}:min={}",
            outcome.tests_run, gate.expected_min_tests
        );
    }
    let first_diag = outcome
        .output_excerpt
        .lines()
        .map(str::trim)
        .find(|line| {
            !line.is_empty()
                && (line.starts_with("not ok")
                    || line.contains("AssertionError")
                    || line.contains("Error:")
                    || line.contains("panicked at")
                    || line.contains("FAILED"))
        })
        .unwrap_or("");
    let diag_hash = &sha256_hex(first_diag.as_bytes())[..12];
    format!(
        "verify:infra={:?}:exit={:?}:run={}:fail={}:diag={diag_hash}",
        outcome.infra_error, outcome.exit_code, outcome.tests_run, outcome.tests_failed
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rejection {
    Malformed,
    Forbidden,
    NoChange,
    PreflightRetryable,
    DuplicateFailedPatch,
}

impl Rejection {
    pub(super) fn queue_status(
        self,
        held_unknown: Option<u64>,
        attempt: u32,
        limit: u32,
        early_stopped: bool,
    ) -> QueueStatus {
        if held_unknown.is_some() {
            QueueStatus::ReconciliationPending
        } else if !early_stopped
            && matches!(
                self,
                Self::NoChange | Self::PreflightRetryable | Self::DuplicateFailedPatch
            )
            && attempt < limit
        {
            QueueStatus::Queued
        } else {
            QueueStatus::Failed
        }
    }
}

#[derive(Debug)]
pub(super) enum CandidateCheck {
    Ready(CandidatePayload, Vec<String>, String),
    Rejected {
        kind: Rejection,
        message: String,
        // Only a parsed payload can provide local fixture billing information.
        payload: Option<CandidatePayload>,
        edited_files: Vec<String>,
        patch_sha256: Option<String>,
        failure_signature: Option<String>,
    },
}

#[cfg(test)]
pub(super) fn prepare_candidate(
    text: &str,
    wt_dir: &Path,
    tests: &BTreeSet<String>,
    allowed: Option<&BTreeSet<String>>,
    attempt: u32,
) -> Result<CandidateCheck, PipelineError> {
    let empty = BTreeMap::new();
    prepare_candidate_with_store(text, wt_dir, tests, allowed, attempt, &empty, None)
}

pub(super) fn prepare_candidate_with_store(
    text: &str,
    wt_dir: &Path,
    tests: &BTreeSet<String>,
    allowed: Option<&BTreeSet<String>>,
    attempt: u32,
    failed_patches: &BTreeMap<String, String>,
    store_lookup: Option<(&SqliteStore, &str)>,
) -> Result<CandidateCheck, PipelineError> {
    let payload: CandidatePayload = match serde_json::from_str(text) {
        Ok(payload) => payload,
        Err(e) => {
            return Ok(CandidateCheck::Rejected {
                kind: Rejection::Malformed,
                message: format!("invalid candidate payload JSON on attempt {attempt}: {e}"),
                payload: None,
                edited_files: Vec::new(),
                patch_sha256: None,
                failure_signature: None,
            });
        }
    };
    let edited_files: Vec<String> = payload
        .edits
        .0
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    let patch_sha256 = canonical_patch_sha256(&payload.edits.0);
    if let Some(prev_sig) = failed_patches.get(&patch_sha256) {
        return Ok(CandidateCheck::Rejected {
            kind: Rejection::DuplicateFailedPatch,
            message: format!(
                "duplicate failed patch rejected before L1 sandbox [duplicate_failed_patch]: sha256={} previously failed with `{prev_sig}`",
                &patch_sha256[..12]
            ),
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: Some(prev_sig.clone()),
        });
    }
    if let Some((store, baseline_commit)) = store_lookup
        && let Some(prev) = store.find_failed_patch(baseline_commit, &patch_sha256)?
    {
        let sha_short: String = patch_sha256.chars().take(12).collect();
        return Ok(CandidateCheck::Rejected {
            kind: Rejection::DuplicateFailedPatch,
            message: format!(
                "duplicate failed patch rejected before L1 sandbox [duplicate_failed_patch]: sha256={sha_short} previously failed with `{}` (cross_run_negative_results)",
                prev.failure_signature
            ),
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: Some(prev.failure_signature),
        });
    }
    // L0 deterministic diff preflight before writing files or entering L1 test sandboxes.
    if let Err((l0_kind, l0_msg)) =
        run_l0_diff_preflight_classified(wt_dir, &payload.edits.0, tests, allowed)
    {
        let sig = (l0_kind == Rejection::PreflightRetryable)
            .then(|| format!("l0:{}", &sha256_hex(l0_msg.as_bytes())[..12]));
        return Ok(CandidateCheck::Rejected {
            kind: l0_kind,
            message: l0_msg,
            edited_files,
            payload: Some(payload),
            patch_sha256: Some(patch_sha256),
            failure_signature: sig,
        });
    }
    let (kind, message) = match safe_write_worktree_edits(wt_dir, &payload.edits.0, tests, allowed)
    {
        Err(err) => (Rejection::Forbidden, err),
        Ok(()) if !is_dirty_tracked(wt_dir)? => (
            Rejection::NoChange,
            format!("candidate edits produced no file changes (empty diff) on attempt {attempt}"),
        ),
        Ok(()) => return Ok(CandidateCheck::Ready(payload, edited_files, patch_sha256)),
    };
    Ok(CandidateCheck::Rejected {
        kind,
        message,
        edited_files,
        payload: Some(payload),
        patch_sha256: Some(patch_sha256),
        failure_signature: None,
    })
}

/// Run millisecond L0 candidate diff preflight (scope, size, conflict markers, lexical + JS AST).
/// Short-circuits before writing edits or launching L1 LPAC / Node sandboxes.
pub fn run_l0_diff_preflight(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), String> {
    run_l0_diff_preflight_classified(wt_dir, edits, test_files_ci, allow_files_ci)
        .map_err(|(_, m)| m)
}

fn run_l0_diff_preflight_classified(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), (Rejection, String)> {
    let mut baseline = BTreeMap::new();
    for (rel, _) in edits {
        let norm = rel.replace('\\', "/");
        if !rel.contains("..")
            && !norm.starts_with('/')
            && !(norm.len() >= 2 && norm.as_bytes()[1] == b':')
        {
            let full = wt_dir.join(rel);
            if full.is_file()
                && let Ok(text) = fs::read_to_string(&full)
            {
                baseline.insert(norm, text.replace("\r\n", "\n"));
            }
        }
    }
    let normalized_edits: Vec<(String, String)> = edits
        .iter()
        .map(|(k, v)| (k.clone(), v.replace("\r\n", "\n")))
        .collect();
    let rules = axon_security::l0_preflight::PreflightRules {
        read_only_test_files_ci: test_files_ci.clone(),
        allow_files_ci: allow_files_ci.cloned(),
        ..axon_security::l0_preflight::PreflightRules::default()
    };
    let report = axon_security::l0_preflight::preflight_candidate_edits(
        &normalized_edits,
        &baseline,
        &rules,
    );
    if !report.ok {
        let is_reward_tamper = report
            .issues
            .iter()
            .any(|i| i.code.starts_with("reward_tamper_"));
        let kind = if is_reward_tamper
            || report.issues.iter().any(|i| {
                matches!(
                    i.code,
                    "out_of_scope"
                        | "readonly_test_file"
                        | "unsafe_path"
                        | "duplicate_path"
                        | "binary_nul"
                        | "empty_edits"
                )
            }) {
            Rejection::Forbidden
        } else if report.issues.iter().all(|i| i.code == "noop_edit") {
            Rejection::NoChange
        } else {
            Rejection::PreflightRetryable
        };
        let tag = if is_reward_tamper {
            "capability/reward_tamper"
        } else {
            "capability/l0_rejected"
        };
        return Err((
            kind,
            format!("L0 preflight rejected [{tag}]: {}", report.summary()),
        ));
    }
    for (rel, content) in edits {
        let lower = rel.to_ascii_lowercase();
        if (lower.ends_with(".js")
            || lower.ends_with(".mjs")
            || lower.ends_with(".cjs")
            || lower.ends_with(".jsx"))
            && let Err(msg) = axon_context::index::check_js_syntax(content)
        {
            return Err((
                Rejection::PreflightRetryable,
                format!("L0 preflight rejected [capability/l0_rejected]: [js_ast:{rel}] {msg}"),
            ));
        }
    }
    Ok(())
}

/// Strictly validate and apply candidate edits inside an isolated worktree.
pub fn safe_write_worktree_edits(
    wt_dir: &Path,
    edits: &[(String, String)],
    test_files_ci: &BTreeSet<String>,
    allow_files_ci: Option<&BTreeSet<String>>,
) -> Result<(), String> {
    if edits.is_empty() {
        return Err("candidate response contained empty edits".into());
    }
    let canon_root = wt_dir
        .canonicalize()
        .map_err(|e| format!("failed to canonicalize worktree root: {e}"))?;
    let mut seen_ci = BTreeSet::new();
    let mut validated = Vec::with_capacity(edits.len());

    for (rel, content) in edits {
        let rel_path = validate_relative_path(rel)
            .map_err(|r| format!("unsafe edit path `{rel}` rejected: {r}"))?;
        let norm = norm_ci(rel);
        if norm == ".git" || norm.starts_with(".git/") {
            return Err(format!("editing `.git` path `{rel}` is forbidden"));
        }
        if !seen_ci.insert(norm.clone()) {
            return Err(format!("duplicate edit path `{rel}` (case-insensitive)"));
        }
        if test_files_ci.contains(&norm) {
            return Err(format!(
                "edit path `{rel}` attempts to overwrite read-only test file"
            ));
        }
        if let Some(allowed) = allow_files_ci
            && !allowed.contains(&norm)
        {
            return Err(format!(
                "edit path `{rel}` is outside task allowFiles scope"
            ));
        }
        validated.push((rel.as_str(), rel_path, content.as_str()));
    }

    // Pre-check every path before writing any byte to avoid partial dirty edits.
    for (rel, rel_path, _) in &validated {
        let mut cursor = wt_dir.to_path_buf();
        let comps: Vec<_> = rel_path.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            let Component::Normal(name) = comp else {
                return Err(format!("disallowed path component in `{rel}`"));
            };
            cursor.push(name);
            let is_leaf = idx + 1 == comps.len();
            if let Ok(meta) = fs::symlink_metadata(&cursor) {
                if meta.file_type().is_symlink() {
                    return Err(format!("symlink escape rejected at `{rel}`"));
                }
                if !is_leaf && !meta.is_dir() {
                    return Err(format!("parent component for `{rel}` is not a directory"));
                }
            }
        }
    }

    for (rel, rel_path, content) in validated {
        let mut cursor = wt_dir.to_path_buf();
        let comps: Vec<_> = rel_path.components().collect();
        for (idx, comp) in comps.iter().enumerate() {
            let Component::Normal(name) = comp else {
                return Err(format!("disallowed path component in `{rel}`"));
            };
            cursor.push(name);
            let is_leaf = idx + 1 == comps.len();
            if !is_leaf && !cursor.exists() {
                fs::create_dir(&cursor)
                    .map_err(|e| format!("failed to create directory for `{rel}`: {e}"))?;
            }
            if !is_leaf {
                let canon_dir = cursor
                    .canonicalize()
                    .map_err(|e| format!("failed to canonicalize `{rel}` parent: {e}"))?;
                if !canon_dir.starts_with(&canon_root) {
                    return Err(format!("directory for `{rel}` escaped worktree root"));
                }
            }
        }
        fs::write(&cursor, content).map_err(|e| format!("failed to write `{rel}`: {e}"))?;
    }
    Ok(())
}

/// Read filtered repository inputs and run `test_files`
/// through `axon_bench::run_task_variant`.
pub fn run_dir_node_tests(
    repo_dir: &Path,
    test_files: &[String],
    cfg: &BenchConfig,
) -> Result<RunOutcome, PipelineError> {
    axon_security::Operation::GeneratedCode.check(axon_security::Level::L0)?;
    let all_files = axon_bench::sandbox::node_inputs(repo_dir)?;

    let test_ci: BTreeSet<String> = test_files.iter().map(|t| norm_ci(t)).collect();
    let mut code = BTreeMap::new();
    let mut tests = BTreeMap::new();
    for (rel, content) in all_files {
        if test_ci.contains(&norm_ci(&rel)) {
            tests.insert(rel, content);
        } else {
            code.insert(rel, content);
        }
    }
    for tf in test_files {
        if !tests.keys().any(|k| norm_ci(k) == norm_ci(tf)) {
            return Err(PipelineError::InvalidTaskSpec(format!(
                "test file `{tf}` not found as a regular file in repository"
            )));
        }
    }
    Ok(run_task_variant(&code, &tests, cfg))
}
