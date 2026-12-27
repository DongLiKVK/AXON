//! Mission planning, cost/lease gating, checkpoint persistence, and trace helpers.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use axon_core::path::normalize_owned_path;
use axon_router::{BillingKind, PoolTier, RunMode};
use axon_security::l0_redact::redact_text_lossless;
use axon_store::worktree_git::git_text;
use axon_store::{MissionCheckpointRow, WaveLeaseAcquisition};
use serde_json::Value;

use crate::mission::{
    MissionManager, MissionPhase, MissionRecord, NeedsActionPayload, TaskTraceEntry,
    VerificationLevel,
};
use crate::scheduler::{
    AdmissionCheck, DispatchReceipt, DispatchRequest, PoolScheduler, WriterDispatchRequest,
    WriterPermits, wall_now_ms,
};
use axon_pool_transport::config::CostTier;
use axon_pool_worktree::fast_path::{FastPathDecision, PublicApiGuard};
use axon_pool_worktree::test_guard::{TestAuditReport, is_test_file_path};

use super::{COST_GATE_KIND, MissionRuntime, OwnedMissionRuntime};

const MAX_REPO_HABITS_BYTES: usize = 4 * 1024;
const WRITER_PERMIT_WAIT_MS: u64 = 30_000;
const FILE_BUDGET_SECTION_HEADER: &str = "## File Budget Constraints";

/// Format concise pre-write file-budget guidance for owned `.rs` files near or above threshold.
pub fn format_file_budget_guidance(repo_root: &Path, owned_files: &[String]) -> Option<String> {
    let hints = axon_pool_worktree::file_budget::inspect_owned_file_budgets(repo_root, owned_files);
    if hints.is_empty() {
        return None;
    }
    let mut lines = Vec::with_capacity(hints.len() + 3);
    lines.push(FILE_BUDGET_SECTION_HEADER.to_string());
    lines.push(
        "The following owned file(s) are near or above the maintainability threshold:".to_string(),
    );
    for hint in hints {
        lines.push(format!(
            "- `{}`: {} / {} prod lines (remaining: {})",
            hint.path, hint.prod_lines, hint.ceiling, hint.headroom
        ));
    }
    lines.push(
        "Rule: new functionality MUST go into a new cohesive sibling submodule in the same directory; keep the existing file as thin glue only. Do NOT raise `scripts/file_budget.json` or weaken existing tests."
            .to_string(),
    );
    Some(lines.join("\n"))
}

/// Idempotently append file-budget guidance to a writer prompt when any owned file needs it.
pub fn inject_file_budget_guidance(
    prompt: &str,
    repo_root: &Path,
    owned_files: &[String],
) -> String {
    if prompt.contains(FILE_BUDGET_SECTION_HEADER) {
        return prompt.to_string();
    }
    match format_file_budget_guidance(repo_root, owned_files) {
        Some(guidance) => format!("{prompt}\n\n{guidance}"),
        None => prompt.to_string(),
    }
}

/// Resolved target files and optional public-API guard for a mission wave.
#[derive(Debug, Clone)]
pub(super) struct TargetPlan {
    pub(super) files: Vec<String>,
    pub(super) api_guard: Option<PublicApiGuard>,
}

pub(super) fn check_cost_gate(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
) -> Option<NeedsActionPayload> {
    let run_mode = rt.scheduler.config().mission.run_mode;
    if run_mode == RunMode::Max
        || rt
            .missions
            .is_approved(mission_id, session_id, COST_GATE_KIND, &today_day_key())
    {
        return None;
    }
    let slots = collect_enabled_writer_slots(rt.scheduler);
    let has_free_or_pkg = slots
        .iter()
        .any(|(b, _)| matches!(b, BillingKind::FreeCredits | BillingKind::PackageCredits));
    let has_free_non_apex = slots
        .iter()
        .any(|(b, t)| *b != BillingKind::Payg && *t != PoolTier::Apex);
    match run_mode {
        RunMode::Economy if !has_free_or_pkg => Some(cost_gate_payload(
            "Economy mode requires a free/package writer slot; approve PAYG escalation?",
            Some(PoolTier::Workhorse),
            Some(BillingKind::Payg),
        )),
        RunMode::Auto if !has_free_non_apex => {
            let best = slots
                .first()
                .copied()
                .unwrap_or((BillingKind::Payg, PoolTier::Apex));
            if best.0 == BillingKind::Payg || best.1 == PoolTier::Apex {
                Some(cost_gate_payload(
                    "Auto mode requires approval before using PAYG or Apex writer slots.",
                    Some(best.1),
                    Some(best.0),
                ))
            } else {
                None
            }
        }
        _ => None,
    }
}

pub(super) fn collect_enabled_writer_slots(
    scheduler: &PoolScheduler,
) -> Vec<(BillingKind, PoolTier)> {
    let cfg = scheduler.config();
    let mut out = Vec::new();
    for ep in &cfg.endpoints {
        let key_ok = ep
            .api_key_env
            .as_deref()
            .is_none_or(|env| scheduler.has_api_key(env));
        if ep.writer_capable() && key_ok {
            out.push((ep.effective_billing(), ep.effective_pool_tier()));
        }
    }
    if scheduler.cli_driver().is_available() {
        for acc in &cfg.cli_accounts {
            if acc.enabled && !acc.isolation.eq_ignore_ascii_case("readonly") {
                out.push((acc.effective_billing(), acc.effective_pool_tier()));
            }
        }
    }
    out.sort();
    out
}

pub(super) fn resolve_target_files(
    rt: &OwnedMissionRuntime,
    rec: &MissionRecord,
    fp: &FastPathDecision,
    prompt: &str,
    cancel: &AtomicBool,
) -> Result<Option<TargetPlan>, String> {
    if let FastPathDecision::Direct {
        file_path,
        api_guard,
        ..
    } = fp
    {
        return Ok(Some(TargetPlan {
            files: vec![file_path.clone()],
            api_guard: api_guard.clone(),
        }));
    }
    let repo = Path::new(&rec.workspace_root);
    let planned = plan_files_readonly(
        rt,
        repo,
        prompt,
        &rec.focus_files,
        effective_cost_tier(rt, rec),
        cancel,
    )
    .unwrap_or_default();
    if !planned.is_empty() {
        return Ok(Some(TargetPlan {
            files: planned,
            api_guard: None,
        }));
    }
    let na = NeedsActionPayload {
        action_type: "clarification".to_string(),
        prompt_for_user: "Unable to determine target files; specify focusFiles and resume."
            .to_string(),
        options: vec!["provide_files".to_string(), "cancel".to_string()],
        required_tier: None,
        required_billing: None,
    };
    let updated = rt
        .missions
        .update(&rec.mission_id, |r| {
            r.phase = MissionPhase::CheckpointSaved;
            r.needs_action = Some(na);
            r.stage_summary = "awaiting target file clarification".to_string();
        })
        .unwrap_or_else(|| rec.clone());
    save_checkpoint(&rt.scheduler, &updated, "needs_action", &rt.daemon_epoch)?;
    Ok(None)
}

pub(super) fn plan_files_readonly(
    rt: &OwnedMissionRuntime,
    repo_root: &Path,
    prompt: &str,
    fallback: &[String],
    max_cost_tier: CostTier,
    cancel: &AtomicBool,
) -> Result<Vec<String>, String> {
    let plan_prompt = format!(
        "Return ONLY JSON {{\"files\": [\"rel/path\"]}} listing repository-relative files to edit.\nTask:\n{prompt}"
    );
    let req = DispatchRequest::simple(plan_prompt, max_cost_tier);
    if let Ok(receipt) = rt.scheduler.dispatch_readonly(&req, cancel)
        && let Some(files) = parse_planned_files(&receipt.text, repo_root)
        && !files.is_empty()
    {
        return Ok(files);
    }
    let valid: Vec<String> = fallback
        .iter()
        .filter_map(|p| normalize_owned_path(p.trim()).ok())
        .collect();
    Ok(valid)
}

pub(super) fn parse_planned_files(raw: &str, repo_root: &Path) -> Option<Vec<String>> {
    let start = raw.find('{')?;
    let end = raw.rfind('}')?;
    let val: Value = serde_json::from_str(&raw[start..=end]).ok()?;
    let arr = val.get("files")?.as_array()?;
    let mut out = Vec::new();
    for item in arr {
        if let Some(s) = item.as_str()
            && let Ok(norm) = normalize_owned_path(s.trim())
            && repo_root.join(&norm).exists()
        {
            out.push(norm);
        }
    }
    out.sort();
    out.dedup();
    Some(out)
}

pub(super) fn acquire_leases_with_retry(
    rt: &OwnedMissionRuntime,
    repo_root: &Path,
    mission_id: &str,
    owned_files: &[String],
    cancel: &AtomicBool,
) -> Result<bool, String> {
    for attempt in 0..5 {
        if cancel.load(Ordering::SeqCst) {
            return Err("cancelled".to_string());
        }
        let acq = {
            let mut ledger = rt
                .scheduler
                .ledger
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            ledger
                .acquire_wave_leases_atomic(
                    repo_root,
                    owned_files,
                    mission_id,
                    0,
                    &rt.daemon_epoch,
                    wall_now_ms(),
                )
                .map_err(|e| e.to_string())?
        };
        match acq {
            WaveLeaseAcquisition::Acquired(_) => return Ok(true),
            WaveLeaseAcquisition::Contended {
                conflicting_path,
                held_by_mission,
                ..
            } => {
                if attempt < 4 {
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
                let na = NeedsActionPayload {
                    action_type: "lease_contended".to_string(),
                    prompt_for_user: format!(
                        "File `{conflicting_path}` is leased by `{held_by_mission}`."
                    ),
                    options: vec!["retry".to_string(), "cancel".to_string()],
                    required_tier: None,
                    required_billing: None,
                };
                if let Some(updated) = rt.missions.update(mission_id, |r| {
                    r.phase = MissionPhase::CheckpointSaved;
                    r.needs_action = Some(na);
                    r.stage_summary = format!("lease contended on `{conflicting_path}`");
                }) {
                    save_checkpoint(&rt.scheduler, &updated, "needs_action", &rt.daemon_epoch)?;
                }
                return Ok(false);
            }
        }
    }
    Ok(false)
}

pub(super) fn wait_for_writer_permit<'a>(
    scheduler: &'a PoolScheduler,
    req: &WriterDispatchRequest,
    cancel: &AtomicBool,
) -> Result<(WriterPermits<'a>, u64), String> {
    let start = Instant::now();
    let deadline = start + Duration::from_millis(WRITER_PERMIT_WAIT_MS);
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err("cancelled".to_string());
        }
        let epoch = scheduler.slot_release_epoch();
        match scheduler.try_reserve_writer_permit(req, wall_now_ms()) {
            Ok(p) => return Ok((p, start.elapsed().as_millis() as u64)),
            Err(AdmissionCheck::PermanentUnavailable(msg)) => return Err(msg),
            Err(AdmissionCheck::BusyWaitable | AdmissionCheck::ReadyNow) => {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err("timed out waiting for writer permit".to_string());
                }
                scheduler.wait_for_slot_release(epoch, rem.min(Duration::from_millis(250)));
            }
        }
    }
}

pub(super) fn compute_verification_level(
    has_verify_cmd: bool,
    verify_passed: bool,
    audit: &TestAuditReport,
    changed_files: &[String],
) -> VerificationLevel {
    if !has_verify_cmd || !verify_passed {
        return VerificationLevel::CompileOnlyNeedsManualCheck;
    }
    let has_new_or_touched_tests =
        audit.touched_existing_tests || changed_files.iter().any(|p| is_test_file_path(p));
    if has_new_or_touched_tests {
        VerificationLevel::VerifiedUnit
    } else {
        VerificationLevel::VerifiedExistingTestsOnly
    }
}

pub(super) fn resolve_git_repo_head(workspace_key: &str) -> Result<(PathBuf, String), String> {
    let trimmed = require_non_empty(workspace_key, "workspace_key")?;
    let canon = Path::new(&trimmed)
        .canonicalize()
        .map_err(|_| "cannot resolve workspace_key".to_string())?;
    let top = git_text(
        &canon,
        &["rev-parse", "--path-format=absolute", "--show-toplevel"],
    )
    .map_err(|e| format!("workspace_key is not a valid git repository: {e}"))?;
    let canon_top = Path::new(top.trim())
        .canonicalize()
        .map_err(|_| "cannot resolve git toplevel".to_string())?;
    if canon_top != canon {
        return Err("workspace_key must be a Git repository root".to_string());
    }
    let head = git_text(&canon, &["rev-parse", "--verify", "HEAD^{commit}"])
        .map_err(|e| format!("invalid git HEAD: {e}"))?;
    Ok((canon, head.trim().to_string()))
}

pub(super) fn load_repo_habits(repo_root: &Path) -> Option<String> {
    let raw = fs::read(repo_root.join("repo-habits.md")).ok()?;
    let slice = &raw[..raw.len().min(MAX_REPO_HABITS_BYTES)];
    let (redacted, _, _) = redact_text_lossless(&String::from_utf8_lossy(slice));
    let cleaned = strip_recursion_mentions(&redacted);
    (!cleaned.is_empty()).then_some(cleaned)
}

pub(super) fn build_mission_prompt(prompt: &str, notes: &[String], habits: Option<&str>) -> String {
    let mut out = strip_recursion_mentions(prompt);
    if !notes.is_empty() {
        out.push_str("\n\n## Steering Notes\n");
        for n in notes {
            out.push_str("- ");
            out.push_str(&strip_recursion_mentions(n));
            out.push('\n');
        }
    }
    if let Some(h) = habits {
        out.push_str("\n\n## Repository Habits\n");
        out.push_str(h);
    }
    out
}

pub(super) fn strip_recursion_mentions(text: &str) -> String {
    text.lines()
        .filter(|l| {
            let low = l.to_ascii_lowercase();
            !low.contains("axon_mission")
                && !low.contains("axon_dispatch")
                && !l.contains("递归派工")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

pub(super) fn clamp_mission_cost_tier(
    policy_max: CostTier,
    run_mode: RunMode,
    approved: bool,
    requested: Option<CostTier>,
) -> CostTier {
    let base = if run_mode == RunMode::Economy && !approved {
        CostTier::FreePool.min(policy_max)
    } else {
        policy_max
    };
    requested.map_or(base, |cap| base.min(cap))
}

pub(super) fn effective_cost_tier(rt: &OwnedMissionRuntime, rec: &MissionRecord) -> CostTier {
    let cfg = rt.scheduler.config();
    let approved = rt.missions.is_approved(
        &rec.mission_id,
        &rec.session_id,
        COST_GATE_KIND,
        &today_day_key(),
    );
    clamp_mission_cost_tier(
        cfg.policy.max_cost_tier,
        cfg.mission.run_mode,
        approved,
        rec.max_cost_tier,
    )
}

pub(super) fn cost_gate_payload(
    prompt: &str,
    tier: Option<PoolTier>,
    billing: Option<BillingKind>,
) -> NeedsActionPayload {
    NeedsActionPayload {
        action_type: COST_GATE_KIND.to_string(),
        prompt_for_user: prompt.to_string(),
        options: vec!["once".to_string(), "today".to_string(), "deny".to_string()],
        required_tier: tier.map(|t| t.as_str().to_string()),
        required_billing: billing.map(|b| b.as_str().to_string()),
    }
}

pub(super) fn save_checkpoint(
    scheduler: &PoolScheduler,
    rec: &MissionRecord,
    status: &str,
    daemon_epoch: &str,
) -> Result<(), String> {
    let state_json = serde_json::to_string(rec).map_err(|e| e.to_string())?;
    let row = MissionCheckpointRow {
        mission_id: rec.mission_id.clone(),
        session_id: rec.session_id.clone(),
        repo_root: rec.workspace_root.clone(),
        state_json,
        status: status.to_string(),
        updated_at_ms: wall_now_ms(),
    };
    let mut ledger = scheduler.ledger.lock().unwrap_or_else(|e| e.into_inner());
    ledger
        .save_mission_checkpoint_and_release_leases(&row, daemon_epoch)
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) fn delete_checkpoint(scheduler: &PoolScheduler, mission_id: &str) -> Result<(), String> {
    let ledger = scheduler.ledger.lock().unwrap_or_else(|e| e.into_inner());
    ledger
        .delete_mission_checkpoint(mission_id)
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) fn release_leases(
    scheduler: &PoolScheduler,
    mission_id: &str,
    daemon_epoch: &str,
) -> Result<(), String> {
    let ledger = scheduler.ledger.lock().unwrap_or_else(|e| e.into_inner());
    ledger
        .release_mission_leases(mission_id, daemon_epoch)
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) fn ensure_record_loaded(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
) -> Result<MissionRecord, String> {
    if let Some(rec) = rt.missions.get(mission_id) {
        return Ok(rec);
    }
    let row = rt
        .scheduler
        .ledger
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .load_mission_checkpoint(mission_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("unknown mission `{mission_id}`"))?;
    let rec: MissionRecord = serde_json::from_str(&row.state_json).map_err(|e| e.to_string())?;
    rt.missions.insert_mission(rec.clone());
    Ok(rec)
}

pub(super) fn reset_and_queue(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    summary: &str,
) -> Result<Arc<AtomicBool>, String> {
    let cancel = rt
        .missions
        .cancel_flag(mission_id)
        .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
    cancel.store(false, Ordering::SeqCst);
    rt.missions.update(mission_id, |r| {
        r.phase = MissionPhase::Queued;
        r.needs_action = None;
        r.error = None;
        r.finished_at_ms = None;
        r.stage_summary = summary.to_string();
    });
    Ok(cancel)
}

pub(super) fn push_trace(
    mgr: &MissionManager,
    mission_id: &str,
    receipt: &DispatchReceipt,
    phase: &str,
    file: Option<String>,
) {
    mgr.update(mission_id, |r| {
        r.task_traces.push(TaskTraceEntry {
            task_id: receipt.request_id.clone(),
            file_path: file,
            slot_id: Some(receipt.slot_id.clone()),
            model: Some(receipt.model.clone()),
            family: Some(receipt.family.clone()),
            phase: phase.to_string(),
            attempt: r.task_traces.len() as u32 + 1,
            latency_ms: receipt.latency_ms,
            summary: format!("{} ({})", receipt.slot_id, receipt.finish_reason),
        });
    });
}

pub(super) fn push_failed_trace(
    mgr: &MissionManager,
    mission_id: &str,
    task_id: &str,
    phase: &str,
    file: Option<String>,
    latency_ms: u64,
    summary: &str,
) {
    let (redacted, _, _) = redact_text_lossless(summary);
    let compact: String = redacted.chars().take(240).collect();
    mgr.update(mission_id, |r| {
        r.task_traces.push(TaskTraceEntry {
            task_id: task_id.to_string(),
            file_path: file,
            slot_id: None,
            model: None,
            family: None,
            phase: phase.to_string(),
            attempt: r.task_traces.len() as u32 + 1,
            latency_ms,
            summary: compact,
        });
    });
}

pub(super) fn require_non_empty(val: &str, name: &str) -> Result<String, String> {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        Err(format!("{name} must not be empty"))
    } else {
        Ok(trimmed.to_string())
    }
}

pub(super) fn today_day_key() -> String {
    format!("day_{}", wall_now_ms() / 86_400_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamp_mission_cost_tier_enforces_requested_free_pool_cap() {
        assert_eq!(
            clamp_mission_cost_tier(
                CostTier::PaidLow,
                RunMode::Auto,
                false,
                Some(CostTier::FreePool),
            ),
            CostTier::FreePool
        );
        assert_eq!(
            clamp_mission_cost_tier(
                CostTier::FreePool,
                RunMode::Max,
                true,
                Some(CostTier::PaidLow),
            ),
            CostTier::FreePool
        );
        assert_eq!(
            clamp_mission_cost_tier(CostTier::PaidLow, RunMode::Auto, false, None),
            CostTier::PaidLow
        );
        assert_eq!(
            clamp_mission_cost_tier(CostTier::PaidLow, RunMode::Economy, false, None),
            CostTier::FreePool
        );
    }
}
