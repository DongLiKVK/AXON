//! v4.1 Phase 3 mission execution loop, cost/approval gating, staging, audit, and landing.

mod planning;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uuid::Uuid;

use crate::mission::{
    ApprovalChoice, MAX_REPLAN_ROUNDS, MAX_TRANSIENT_RETRIES, MissionManager, MissionPhase,
    MissionRecord, SteerMode,
};
use crate::mission_audit::{
    AuditNextStep, MAX_AUDIT_ROUNDS, audit_exclude_families, build_review_audit_prompt,
    decide_audit_next_step, parse_audit_verdict, should_run_review_audit,
};
use crate::scheduler::{
    DispatchBudgetSpec, DispatchReceipt, DispatchRequest, PoolScheduler, WriterDispatchRequest,
    wall_now_ms,
};
use axon_pool_transport::PoolError;
use axon_pool_worktree::build_cache::{
    BuildCachePool, BuildCacheSlotGuard, attach_readonly_node_modules, detach_readonly_node_modules,
};
use axon_pool_worktree::fast_path::{
    FastPathDecision, PublicApiGuard, evaluate_direct_fast_path, extract_seed_patch,
    verify_public_api_guard,
};
use axon_pool_worktree::merge_queue::{
    MergeLandingOutcome, MergeLandingRequest, RepoMergeQueueRegistry, UndoTarget,
    default_protected_branches, land_staging_mission, safe_undo_mission,
};
use axon_pool_worktree::staging::{
    WaveStagingCommit, archive_and_reset_staging, commit_wave_to_staging, init_staging_ref,
    mission_branch_name, update_ref,
};
use axon_pool_worktree::test_guard::{
    TestAuditReport, audit_test_anti_dilution, validate_mission_verify_command,
};
use axon_pool_worktree::worktree::{IsolatedWorktree, WorktreeChangeReport};

use planning::*;
pub use planning::{format_file_budget_guidance, inject_file_budget_guidance};

const VERIFY_TIMEOUT_MS: u64 = 120_000;
const COST_GATE_KIND: &str = "cost_gate";

type WriterAttemptResult = (
    IsolatedWorktree,
    DispatchReceipt,
    Result<WorktreeChangeReport, PoolError>,
);

/// Borrowed runtime dependencies required to start or control missions.
#[derive(Debug, Clone)]
pub struct MissionRuntime<'a> {
    pub scheduler: &'a Arc<PoolScheduler>,
    pub missions: &'a Arc<MissionManager>,
    pub build_cache: &'a Arc<BuildCachePool>,
    pub merge_queues: &'a Arc<RepoMergeQueueRegistry>,
    pub worktree_dir: &'a Path,
    pub daemon_epoch: &'a str,
    pub writer_enabled: bool,
}

/// Owned runtime bundle moved into background mission execution threads.
#[derive(Debug, Clone)]
pub(super) struct OwnedMissionRuntime {
    pub(super) scheduler: Arc<PoolScheduler>,
    pub(super) missions: Arc<MissionManager>,
    pub(super) build_cache: Arc<BuildCachePool>,
    pub(super) merge_queues: Arc<RepoMergeQueueRegistry>,
    pub(super) worktree_dir: PathBuf,
    pub(super) daemon_epoch: String,
}

impl OwnedMissionRuntime {
    fn from_ref(rt: &MissionRuntime<'_>) -> Self {
        Self {
            scheduler: Arc::clone(rt.scheduler),
            missions: Arc::clone(rt.missions),
            build_cache: Arc::clone(rt.build_cache),
            merge_queues: Arc::clone(rt.merge_queues),
            worktree_dir: rt.worktree_dir.to_path_buf(),
            daemon_epoch: rt.daemon_epoch.to_string(),
        }
    }
}

/// Input parameters for starting a new v4.1 mission.
#[derive(Debug, Clone)]
pub struct MissionRunInput {
    pub session_id: String,
    pub workspace_key: String,
    pub prompt: String,
    pub focus_files: Vec<String>,
    pub verify_command: Option<String>,
    pub is_high_risk: bool,
    pub skip_sync_map: bool,
    pub max_cost_tier: Option<axon_pool_transport::config::CostTier>,
}

/// Start a new mission: validate inputs, run `<30ms` fast-path gate, check v4.1 cost gate,
/// and either save a checkpoint or spawn the background execution pipeline.
pub fn start_mission(rt: &MissionRuntime<'_>, input: MissionRunInput) -> Result<Value, String> {
    let session_id = require_non_empty(&input.session_id, "session_id")?;
    let prompt = require_non_empty(&input.prompt, "prompt")?;
    if let Some(ref cmd) = input.verify_command {
        validate_mission_verify_command(cmd)?;
    }
    if !rt.writer_enabled {
        return Err("writer lane is disabled on this daemon".to_string());
    }
    let (repo_root, base_head) = resolve_git_repo_head(&input.workspace_key)?;
    let mission_id = format!("m_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let fp = evaluate_direct_fast_path(&repo_root, &prompt, &input.focus_files);
    let fast_path_used = matches!(fp, FastPathDecision::Direct { .. });
    let fast_path_reason = match &fp {
        FastPathDecision::RouteToPlanner { reason, .. } => Some(reason.clone()),
        FastPathDecision::Direct { .. } => None,
    };
    let now = wall_now_ms();
    let mut rec = MissionRecord {
        mission_id: mission_id.clone(),
        session_id: session_id.clone(),
        workspace_root: repo_root.to_string_lossy().into_owned(),
        prompt,
        focus_files: input.focus_files,
        verify_command: input.verify_command,
        base_head: Some(base_head),
        phase: MissionPhase::Queued,
        stage_summary: "queued".to_string(),
        fast_path_used,
        skip_sync_map: input.skip_sync_map,
        max_cost_tier: input.max_cost_tier,
        created_at_ms: now,
        updated_at_ms: now,
        ..MissionRecord::default()
    };

    if let Some(na) = check_cost_gate(rt, &mission_id, &session_id) {
        rec.phase = MissionPhase::CheckpointSaved;
        rec.stage_summary = "awaiting cost gate approval".to_string();
        rec.needs_action = Some(na.clone());
        rt.missions.insert_mission(rec.clone());
        save_checkpoint(rt.scheduler, &rec, "needs_action", rt.daemon_epoch)?;
        return Ok(json!({
            "ok": true, "missionId": mission_id, "state": "needs_action",
            "phase": "checkpoint_saved", "fastPathUsed": fast_path_used,
            "fastPathReason": fast_path_reason, "needsAction": na
        }));
    }

    let cancel = rt.missions.insert_mission(rec);
    spawn_mission_worker(rt, mission_id.clone(), input.is_high_risk, Some(fp), cancel);
    Ok(json!({
        "ok": true, "missionId": mission_id, "state": "running",
        "fastPathUsed": fast_path_used, "fastPathReason": fast_path_reason,
        "phase": "queued"
    }))
}

fn cancel_if_present(rt: &MissionRuntime<'_>, mission_id: &str) {
    if let Some(flag) = rt.missions.cancel_flag(mission_id) {
        flag.store(true, Ordering::SeqCst);
    }
}

/// Steer an active or paused mission (`Amend` keeps staging ref; `Restart` archives & resets it).
pub fn steer_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
    prompt: &str,
    mode: SteerMode,
) -> Result<Value, String> {
    let _ = require_non_empty(session_id, "session_id")?;
    let note = require_non_empty(prompt, "prompt")?;
    let rec = rt
        .missions
        .get(mission_id)
        .ok_or_else(|| format!("unknown mission `{mission_id}`"))?;
    cancel_if_present(rt, mission_id);
    rt.missions.push_steering_note(mission_id, note);
    let summary = match mode {
        SteerMode::Amend => "steering amendment queued (staging preserved)".to_string(),
        SteerMode::Restart => {
            let repo = Path::new(&rec.workspace_root);
            let head = rec.base_head.as_deref().unwrap_or("HEAD");
            let (_, new_ref) = archive_and_reset_staging(repo, mission_id, wall_now_ms(), head)
                .map_err(|e| e.to_string())?;
            let _ = release_leases(rt.scheduler, mission_id, rt.daemon_epoch);
            rt.missions.update(mission_id, |r| {
                r.staging_ref = Some(new_ref);
                r.changed_files.clear();
            });
            "steering restart applied (staging archived and reset)".to_string()
        }
    };
    let updated = rt
        .missions
        .update(mission_id, |r| r.stage_summary = summary.clone())
        .unwrap_or(rec);
    Ok(json!({
        "ok": true, "missionId": mission_id, "mode": mode.as_str(),
        "phase": updated.phase.as_str(), "stageSummary": summary
    }))
}

/// Pause a mission, cancelling any in-flight attempt and persisting a checkpoint with leases freed.
pub fn pause_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
) -> Result<Value, String> {
    let _ = require_non_empty(session_id, "session_id")?;
    let rec = rt
        .missions
        .get(mission_id)
        .ok_or_else(|| format!("unknown mission `{mission_id}`"))?;
    cancel_if_present(rt, mission_id);
    let updated = rt
        .missions
        .update(mission_id, |r| {
            r.phase = MissionPhase::CheckpointSaved;
            r.stage_summary = "paused by user".to_string();
        })
        .unwrap_or(rec);
    save_checkpoint(rt.scheduler, &updated, "paused", rt.daemon_epoch)?;
    Ok(json!({
        "ok": true, "missionId": mission_id, "state": "needs_action", "phase": "checkpoint_saved"
    }))
}

/// Resume a checkpointed mission after cost approval or user clarification.
pub fn resume_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
    approval: Option<ApprovalChoice>,
    clarification_reply: Option<&str>,
) -> Result<Value, String> {
    let sid = require_non_empty(session_id, "session_id")?;
    ensure_record_loaded(rt, mission_id)?;
    let day = today_day_key();
    if approval == Some(ApprovalChoice::Deny) {
        rt.missions
            .grant_approval(mission_id, &sid, ApprovalChoice::Deny, COST_GATE_KIND, &day);
        let _ = release_leases(rt.scheduler, mission_id, rt.daemon_epoch);
        let _ = delete_checkpoint(rt.scheduler, mission_id);
        rt.missions.update(mission_id, |r| {
            r.phase = MissionPhase::Cancelled;
            r.needs_action = None;
            r.stage_summary = "cost gate denied by user".to_string();
        });
        return Ok(json!({
            "ok": true, "missionId": mission_id, "state": "terminal", "phase": "cancelled"
        }));
    }
    if let Some(choice) = approval {
        rt.missions
            .grant_approval(mission_id, &sid, choice, COST_GATE_KIND, &day);
    }
    if let Some(reply) = clarification_reply.map(str::trim).filter(|s| !s.is_empty()) {
        rt.missions
            .push_steering_note(mission_id, reply.to_string());
    }
    let _ = delete_checkpoint(rt.scheduler, mission_id);
    let cancel = reset_and_queue(rt, mission_id, "resumed")?;
    spawn_mission_worker(rt, mission_id.to_string(), false, None, cancel);
    Ok(json!({ "ok": true, "missionId": mission_id, "state": "running", "phase": "queued" }))
}

/// Rework a completed or failed mission with optional follow-up instructions.
pub fn rework_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
    prompt: Option<&str>,
) -> Result<Value, String> {
    let _ = require_non_empty(session_id, "session_id")?;
    ensure_record_loaded(rt, mission_id)?;
    if let Some(p) = prompt.map(str::trim).filter(|s| !s.is_empty()) {
        rt.missions.push_steering_note(mission_id, p.to_string());
    }
    let cancel = reset_and_queue(rt, mission_id, "rework queued")?;
    spawn_mission_worker(rt, mission_id.to_string(), false, None, cancel);
    Ok(json!({ "ok": true, "missionId": mission_id, "state": "running", "phase": "queued" }))
}

/// Safely undo a landed mission commit (via `git revert`) or landed mission branch.
pub fn undo_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
) -> Result<Value, String> {
    let _ = require_non_empty(session_id, "session_id")?;
    let rec = rt
        .missions
        .get(mission_id)
        .ok_or_else(|| format!("unknown mission `{mission_id}`"))?;
    let target = match rec.phase {
        MissionPhase::Merged => UndoTarget::MergedCommit {
            commit_sha: rec
                .landing_ref
                .clone()
                .ok_or("missing landing_ref for merged mission")?,
        },
        MissionPhase::LandedOnBranch => UndoTarget::LandedBranch {
            branch: rec.landing_branch.clone().ok_or("missing landing_branch")?,
        },
        _ => return Err("mission has no landed commit or branch to undo".to_string()),
    };
    let outcome = safe_undo_mission(
        rt.merge_queues,
        Path::new(&rec.workspace_root),
        rt.worktree_dir,
        mission_id,
        &target,
        rec.verify_command.as_deref(),
        VERIFY_TIMEOUT_MS,
        None,
        wall_now_ms(),
    )
    .map_err(|e| e.to_string())?;
    Ok(json!({ "ok": true, "missionId": mission_id, "outcome": outcome }))
}

/// Cancel a mission, release all file leases, remove any checkpoint, and mark `Cancelled`.
pub fn cancel_mission(
    rt: &MissionRuntime<'_>,
    mission_id: &str,
    session_id: &str,
) -> Result<Value, String> {
    let _ = require_non_empty(session_id, "session_id")?;
    if rt.missions.get(mission_id).is_none() {
        return Err(format!("unknown mission `{mission_id}`"));
    }
    cancel_if_present(rt, mission_id);
    let _ = release_leases(rt.scheduler, mission_id, rt.daemon_epoch);
    let _ = delete_checkpoint(rt.scheduler, mission_id);
    rt.missions.update(mission_id, |r| {
        r.phase = MissionPhase::Cancelled;
        r.needs_action = None;
        r.stage_summary = "cancelled".to_string();
    });
    Ok(json!({ "ok": true, "missionId": mission_id, "state": "terminal", "phase": "cancelled" }))
}

fn spawn_mission_worker(
    rt: &MissionRuntime<'_>,
    mission_id: String,
    is_high_risk: bool,
    fp: Option<FastPathDecision>,
    cancel: Arc<AtomicBool>,
) {
    let owned = OwnedMissionRuntime::from_ref(rt);
    thread::spawn(move || {
        if let Err(err) = execute_mission_pipeline(&owned, &mission_id, is_high_risk, fp, &cancel) {
            let _ = release_leases(&owned.scheduler, &mission_id, &owned.daemon_epoch);
            let is_cancelled = cancel.load(Ordering::SeqCst);
            owned.missions.update(&mission_id, |r| {
                if !r.phase.is_terminal() && r.phase != MissionPhase::CheckpointSaved {
                    r.phase = if is_cancelled {
                        MissionPhase::Cancelled
                    } else {
                        MissionPhase::Failed
                    };
                    r.error = Some(err.clone());
                    r.stage_summary = if is_cancelled {
                        "cancelled".to_string()
                    } else {
                        err
                    };
                }
            });
        }
    });
}

struct MissionCtx<'a> {
    rt: &'a OwnedMissionRuntime,
    rec: &'a MissionRecord,
    repo_root: &'a Path,
    base_head: &'a str,
    cancel: &'a AtomicBool,
}

fn acquire_verify_build_cache<'a>(
    ctx: &MissionCtx<'a>,
) -> Result<Option<BuildCacheSlotGuard<'a>>, String> {
    if ctx.rec.verify_command.is_some() {
        ctx.rt
            .build_cache
            .acquire(ctx.repo_root)
            .map(Some)
            .map_err(|e| e.to_string())
    } else {
        Ok(None)
    }
}

fn execute_mission_pipeline(
    rt: &OwnedMissionRuntime,
    mission_id: &str,
    is_high_risk: bool,
    initial_fp: Option<FastPathDecision>,
    cancel: &AtomicBool,
) -> Result<(), String> {
    let rec = rt
        .missions
        .get(mission_id)
        .ok_or("mission record missing")?;
    let repo_root = PathBuf::from(&rec.workspace_root);
    let base_head = rec.base_head.clone().ok_or("missing base_head")?;
    let habits = load_repo_habits(&repo_root);
    let notes = rt.missions.take_steering_notes(mission_id);
    let base_prompt = build_mission_prompt(&rec.prompt, &notes, habits.as_deref());
    let staging_ref = match rec.staging_ref.clone() {
        Some(existing) => existing,
        None => init_staging_ref(&repo_root, mission_id, &base_head).map_err(|e| e.to_string())?,
    };
    rt.missions.update(mission_id, |r| {
        r.staging_ref = Some(staging_ref);
        r.phase = MissionPhase::Routing;
        r.progress_pct = 10;
        r.stage_summary = "routing target files".to_string();
    });
    let fp = initial_fp
        .unwrap_or_else(|| evaluate_direct_fast_path(&repo_root, &base_prompt, &rec.focus_files));
    let Some(TargetPlan {
        files: mut owned_files,
        mut api_guard,
    }) = resolve_target_files(rt, &rec, &fp, &base_prompt, cancel)?
    else {
        return Ok(());
    };
    if !acquire_leases_with_retry(rt, &repo_root, mission_id, &owned_files, cancel)? {
        return Ok(());
    }
    let ctx = MissionCtx {
        rt,
        rec: &rec,
        repo_root: &repo_root,
        base_head: &base_head,
        cancel,
    };
    let (wave, audit_rep, writer_fam, writer_verified) =
        match run_writer_with_replan(&ctx, &base_prompt, &mut owned_files, &mut api_guard) {
            Ok(res) => res,
            Err(err) => {
                let _ = release_leases(&rt.scheduler, mission_id, &rt.daemon_epoch);
                return Err(err);
            }
        };
    let diverged = run_audit_loop(
        &ctx,
        &owned_files,
        &wave,
        &audit_rep,
        writer_fam.as_deref(),
        habits.as_deref(),
        is_high_risk,
    )?;
    let _ = release_leases(&rt.scheduler, mission_id, &rt.daemon_epoch);
    if diverged {
        return Ok(());
    }
    land_and_finalize(&ctx, &audit_rep, writer_verified)
}

fn run_writer_with_replan(
    ctx: &MissionCtx<'_>,
    prompt: &str,
    owned_files: &mut Vec<String>,
    api_guard: &mut Option<PublicApiGuard>,
) -> Result<(WaveStagingCommit, TestAuditReport, Option<String>, bool), String> {
    let mut replan_round = 0u32;
    let mut active_prompt = prompt.to_string();
    loop {
        if ctx.cancel.load(Ordering::SeqCst) {
            return Err("cancelled".to_string());
        }
        ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
            r.phase = MissionPhase::Executing;
            r.progress_pct = 35;
            r.stage_summary = format!("executing writer ({} file(s))", owned_files.len());
        });
        let (wt, receipt, inspect) = run_isolated_writer(ctx, &active_prompt, owned_files)?;
        let report = match inspect {
            Ok(rep) => rep,
            Err(err) => {
                let err_str = err.to_string();
                let stat =
                    axon_store::worktree_git::git_text(wt.worktree_path(), &["diff", "--stat"])
                        .unwrap_or_default();
                let stat_trimmed = stat.trim();
                let summary = if stat_trimmed.is_empty() {
                    err_str.clone()
                } else {
                    format!("{err_str} | diff --stat: {stat_trimmed}")
                };
                push_failed_trace(
                    &ctx.rt.missions,
                    &ctx.rec.mission_id,
                    &receipt.request_id,
                    "writer_inspect_failed",
                    owned_files.first().cloned(),
                    receipt.latency_ms,
                    &summary,
                );
                wt.cleanup();
                return Err(err_str);
            }
        };
        if let Some(guard) = api_guard.as_ref()
            && !verify_public_api_guard(wt.worktree_path(), guard).map_err(|e| e.to_string())?
        {
            replan_round += 1;
            active_prompt =
                replan_after_api_change(ctx, prompt, wt, guard, replan_round, owned_files)?;
            *api_guard = None;
            continue;
        }
        return audit_and_commit_wave(ctx, owned_files, wt, report, receipt);
    }
}

fn replan_after_api_change(
    ctx: &MissionCtx<'_>,
    prompt: &str,
    wt: IsolatedWorktree,
    guard: &PublicApiGuard,
    replan_round: u32,
    owned_files: &mut Vec<String>,
) -> Result<String, String> {
    let seed = extract_seed_patch(
        wt.worktree_path(),
        &guard.file_path,
        "public_api_changed",
        8192,
    )
    .map_err(|e| e.to_string())?;
    wt.cleanup();
    let _ = release_leases(&ctx.rt.scheduler, &ctx.rec.mission_id, &ctx.rt.daemon_epoch);
    if replan_round > MAX_REPLAN_ROUNDS {
        return Err("public API changed and replan round limit exceeded".to_string());
    }
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = MissionPhase::ReplanWithSeed;
        r.replan_rounds = replan_round;
        r.stage_summary = format!("replanning with seed patch (round {replan_round})");
    });
    let next_prompt = format!(
        "{prompt}\n\n## Seed Patch (public API changed)\n{}",
        seed.seed_patch
    );
    *owned_files = plan_files_readonly(
        ctx.rt,
        ctx.repo_root,
        &next_prompt,
        owned_files,
        effective_cost_tier(ctx.rt, ctx.rec),
        ctx.cancel,
    )?;
    if !acquire_leases_with_retry(
        ctx.rt,
        ctx.repo_root,
        &ctx.rec.mission_id,
        owned_files,
        ctx.cancel,
    )? {
        return Err("lease contended during replan".to_string());
    }
    Ok(next_prompt)
}

fn audit_and_commit_wave(
    ctx: &MissionCtx<'_>,
    owned_files: &[String],
    wt: IsolatedWorktree,
    report: WorktreeChangeReport,
    receipt: DispatchReceipt,
) -> Result<(WaveStagingCommit, TestAuditReport, Option<String>, bool), String> {
    let mut all_changed = report.changed_files;
    all_changed.extend(report.untracked_files);
    all_changed.sort();
    all_changed.dedup();
    let test_audit = audit_test_anti_dilution(
        ctx.repo_root,
        ctx.base_head,
        wt.worktree_path(),
        &all_changed,
    )
    .map_err(|e| e.to_string())?;
    if !test_audit.passed {
        wt.cleanup();
        let msg = test_audit
            .violations
            .iter()
            .map(|v| format!("{}: {}", v.file_path, v.detail))
            .collect::<Vec<_>>()
            .join("; ");
        return Err(format!("test anti-dilution guard rejected changes: {msg}"));
    }
    let msg = format!("axon({}): wave commit", ctx.rec.mission_id);
    let wave = commit_wave_to_staging(
        ctx.repo_root,
        &ctx.rt.worktree_dir,
        &ctx.rec.mission_id,
        wt.worktree_path(),
        owned_files,
        &msg,
    );
    wt.cleanup();
    let wave = wave.map_err(|e| e.to_string())?;
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = MissionPhase::StageCommitted;
        r.progress_pct = 70;
        r.changed_files = wave.changed_files.clone();
        r.stage_summary = "wave committed to staging".to_string();
    });
    Ok((
        wave,
        test_audit,
        Some(receipt.family),
        receipt.verify_passed.unwrap_or(false),
    ))
}

fn build_writer_request(
    rec: &MissionRecord,
    attempt: u32,
    prompt: &str,
    owned_files: &[String],
    tier: axon_pool_transport::config::CostTier,
    excluded_slots: &[String],
) -> WriterDispatchRequest {
    let mut wreq = WriterDispatchRequest::simple(
        format!("{}_w{}", rec.mission_id, attempt),
        prompt.to_string(),
        owned_files.to_vec(),
        tier,
    );
    wreq.budget = Some(DispatchBudgetSpec::logical_default(&wreq.request_id));
    wreq.verify_command = rec.verify_command.clone();
    wreq.logical_task_id = Some(rec.mission_id.clone());
    wreq.exclude_slots = excluded_slots.to_vec();
    wreq
}

fn is_fatal_writer_err(err: &PoolError) -> bool {
    matches!(
        err,
        PoolError::Cancelled | PoolError::L0SecretBlocked { .. } | PoolError::InvalidRequest(_)
    )
}

const WRITER_EXECUTION_DISCIPLINE: &str = "\n\n## Execution Discipline\nYou are executing inside an isolated Git worktree. Edit the owned file(s) directly on disk before finishing; do not merely describe a proposed patch or run verification without saving your changes.";

fn build_guarded_writer_prompt(prompt: &str, repo_root: &Path, owned_files: &[String]) -> String {
    let guarded = inject_file_budget_guidance(prompt, repo_root, owned_files);
    if guarded.contains("## Execution Discipline") {
        guarded
    } else {
        format!("{guarded}{WRITER_EXECUTION_DISCIPLINE}")
    }
}

fn run_isolated_writer(
    ctx: &MissionCtx<'_>,
    prompt: &str,
    owned_files: &[String],
) -> Result<WriterAttemptResult, String> {
    let tier = effective_cost_tier(ctx.rt, ctx.rec);
    let guarded_prompt = build_guarded_writer_prompt(prompt, ctx.repo_root, owned_files);
    let mut last_err = String::from("writer failed");
    let mut excluded_slots: Vec<String> = Vec::new();
    for attempt in 0..=MAX_TRANSIENT_RETRIES {
        if ctx.cancel.load(Ordering::SeqCst) {
            return Err("cancelled".to_string());
        }
        ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
            r.phase = MissionPhase::Executing;
            r.progress_pct = 35;
            r.stage_summary = format!(
                "executing writer (attempt {}/{}, {} file(s))",
                attempt + 1,
                MAX_TRANSIENT_RETRIES + 1,
                owned_files.len()
            );
        });
        let mut wreq = build_writer_request(
            ctx.rec,
            attempt,
            &guarded_prompt,
            owned_files,
            tier,
            &excluded_slots,
        );
        wreq.verify_timeout_ms = Some(VERIFY_TIMEOUT_MS);
        let (permits, wait_ms) = wait_for_writer_permit(&ctx.rt.scheduler, &wreq, ctx.cancel)?;
        let t0 = Instant::now();
        let wt =
            IsolatedWorktree::create_for_owned(ctx.repo_root, &ctx.rt.worktree_dir, owned_files)
                .map_err(|e| e.to_string())?;
        let wt_ms = t0.elapsed().as_millis() as u64;
        let _ = attach_readonly_node_modules(ctx.repo_root, wt.worktree_path());
        let cache_guard = acquire_verify_build_cache(ctx)?;
        wreq.cargo_target_dir = cache_guard
            .as_ref()
            .map(|g| g.cargo_target_dir().to_path_buf());
        let attempt_t0 = Instant::now();
        let res = ctx.rt.scheduler.dispatch_writer_with_permits(
            &wreq,
            wt.worktree_path(),
            ctx.base_head,
            wt_ms,
            permits,
            wait_ms,
            ctx.cancel,
        );
        drop(cache_guard);
        let _ = detach_readonly_node_modules(wt.worktree_path());
        match res {
            Ok(receipt) => {
                push_trace(
                    &ctx.rt.missions,
                    &ctx.rec.mission_id,
                    &receipt,
                    "writer",
                    owned_files.first().cloned(),
                );
                let inspect_res = wt.inspect_changes(owned_files);
                if let Err(PoolError::Worktree(ref msg)) = inspect_res
                    && msg.contains("writer produced no changes")
                {
                    push_failed_trace(
                        &ctx.rt.missions,
                        &ctx.rec.mission_id,
                        &wreq.request_id,
                        "writer_empty_diff",
                        owned_files.first().cloned(),
                        attempt_t0.elapsed().as_millis() as u64,
                        msg,
                    );
                    wt.cleanup();
                    last_err = msg.clone();
                    if attempt < MAX_TRANSIENT_RETRIES {
                        excluded_slots.push(receipt.slot_id.clone());
                        ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
                            r.stage_summary =
                                format!("failing over after empty diff from {}", receipt.slot_id);
                        });
                        continue;
                    }
                    return Err(last_err);
                }
                return Ok((wt, receipt, inspect_res));
            }
            Err(err) => {
                wt.cleanup();
                last_err = err.to_string();
                push_failed_trace(
                    &ctx.rt.missions,
                    &ctx.rec.mission_id,
                    &wreq.request_id,
                    "writer_failed",
                    owned_files.first().cloned(),
                    attempt_t0.elapsed().as_millis() as u64,
                    &last_err,
                );
                if is_fatal_writer_err(&err) || attempt == MAX_TRANSIENT_RETRIES {
                    return Err(last_err);
                }
                ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
                    r.phase = MissionPhase::ShortBackoff;
                    r.stage_summary = format!("retrying writer (attempt {})", attempt + 1);
                });
                thread::sleep(Duration::from_millis(250 * u64::from(attempt + 1)));
            }
        }
    }
    Err(last_err)
}

fn run_audit_loop(
    ctx: &MissionCtx<'_>,
    owned_files: &[String],
    wave: &WaveStagingCommit,
    audit_rep: &TestAuditReport,
    writer_family: Option<&str>,
    habits: Option<&str>,
    is_high_risk: bool,
) -> Result<bool, String> {
    let run_mode = ctx.rt.scheduler.config().mission.run_mode;
    if !should_run_review_audit(
        run_mode,
        is_high_risk,
        audit_rep.touched_existing_tests,
        wave.changed_files.len(),
    ) {
        return Ok(false);
    }
    let mut same_slot_fix_used = false;
    let mut diff_summary = wave.diff_summary.clone();
    let mut current_sha = wave.commit_sha.clone();
    for round in 1..=MAX_AUDIT_ROUNDS {
        if ctx.cancel.load(Ordering::SeqCst) {
            return Err("cancelled".to_string());
        }
        ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
            r.phase = MissionPhase::ReviewAudit;
            r.audit_rounds = round;
            r.progress_pct = 80;
            r.stage_summary = format!("running independent review audit (round {round})");
        });
        let audit_prompt = build_review_audit_prompt(
            &ctx.rec.prompt,
            &diff_summary,
            audit_rep.touched_existing_tests,
            habits,
        );
        let mut req = DispatchRequest::simple(audit_prompt, effective_cost_tier(ctx.rt, ctx.rec));
        req.budget = Some(DispatchBudgetSpec::logical_default(&req.request_id));
        req.exclude_families = audit_exclude_families(writer_family);
        let Ok(receipt) = ctx.rt.scheduler.dispatch_readonly(&req, ctx.cancel) else {
            return Ok(false);
        };
        let verdict = parse_audit_verdict(&receipt.text);
        match decide_audit_next_step(
            &verdict,
            same_slot_fix_used,
            round,
            round >= MAX_AUDIT_ROUNDS,
        ) {
            AuditNextStep::CommitToStaging => return Ok(false),
            AuditNextStep::SameSlotFix { feedback } | AuditNextStep::Escalate { feedback } => {
                let is_fix = !same_slot_fix_used;
                same_slot_fix_used = true;
                let next_wave = apply_audit_fix(ctx, owned_files, &feedback, round, is_fix)?;
                diff_summary = next_wave.diff_summary;
                current_sha = next_wave.commit_sha;
            }
            AuditNextStep::LandOnBranchDiverged { summary, .. } => {
                land_diverged_branch(ctx, &current_sha, &summary)?;
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn apply_audit_fix(
    ctx: &MissionCtx<'_>,
    owned_files: &[String],
    feedback: &str,
    round: u32,
    is_fix: bool,
) -> Result<WaveStagingCommit, String> {
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = if is_fix {
            MissionPhase::SameSlotFix
        } else {
            MissionPhase::Escalate
        };
        r.same_slot_fix_used = true;
        r.stage_summary = "applying review audit feedback".to_string();
    });
    let fix_prompt = format!("{}\n\n## Review Audit Feedback\n{feedback}", ctx.rec.prompt);
    let (wt, _, _) = run_isolated_writer(ctx, &fix_prompt, owned_files)?;
    let msg = format!("axon({}): audit fix round {round}", ctx.rec.mission_id);
    let next_wave = commit_wave_to_staging(
        ctx.repo_root,
        &ctx.rt.worktree_dir,
        &ctx.rec.mission_id,
        wt.worktree_path(),
        owned_files,
        &msg,
    );
    wt.cleanup();
    next_wave.map_err(|e| e.to_string())
}

fn land_diverged_branch(
    ctx: &MissionCtx<'_>,
    current_sha: &str,
    summary: &str,
) -> Result<(), String> {
    let branch = mission_branch_name(&ctx.rec.mission_id).map_err(|e| e.to_string())?;
    update_ref(ctx.repo_root, &format!("refs/heads/{branch}"), current_sha)
        .map_err(|e| e.to_string())?;
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = MissionPhase::LandedOnBranch;
        r.progress_pct = 100;
        r.landing_ref = Some(current_sha.to_string());
        r.landing_branch = Some(branch.clone());
        r.outcome = Some("review_diverged".to_string());
        r.undo_command = Some(format!("git branch -D {branch}"));
        r.stage_summary = format!("landed on branch `{branch}` (review_diverged: {summary})");
    });
    Ok(())
}

fn land_and_finalize(
    ctx: &MissionCtx<'_>,
    audit_rep: &TestAuditReport,
    writer_verified: bool,
) -> Result<(), String> {
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = MissionPhase::Merging;
        r.progress_pct = 90;
        r.stage_summary = "merging staging ref".to_string();
    });
    let cache_guard = acquire_verify_build_cache(ctx)?;
    let req = MergeLandingRequest {
        mission_id: ctx.rec.mission_id.clone(),
        repo_root: ctx.repo_root.to_path_buf(),
        worktree_base_dir: ctx.rt.worktree_dir.clone(),
        base_head: ctx.base_head.to_string(),
        commit_message: format!("axon({}): mission landing", ctx.rec.mission_id),
        protected_branches: default_protected_branches(),
        verify_command: ctx.rec.verify_command.clone(),
        verify_timeout_ms: VERIFY_TIMEOUT_MS,
        skip_sync_map: ctx.rec.skip_sync_map,
        cargo_target_dir: cache_guard
            .as_ref()
            .map(|g| g.cargo_target_dir().to_path_buf()),
        now_ms: wall_now_ms(),
    };
    let outcome =
        land_staging_mission(&ctx.rt.merge_queues, &req, None).map_err(|e| e.to_string())?;
    drop(cache_guard);
    let (phase, outcome_str, verified, sha, branch, undo, summary, changed) = match outcome {
        MergeLandingOutcome::Merged {
            commit_sha,
            changed_files,
            branch,
            ..
        } => (
            MissionPhase::Merged,
            "merged".to_string(),
            true,
            commit_sha.clone(),
            branch,
            format!("git revert --no-edit {commit_sha}"),
            format!("merged {commit_sha}"),
            changed_files,
        ),
        MergeLandingOutcome::LandedOnBranch {
            branch,
            commit_sha,
            reason,
            detail,
            changed_files,
        } => {
            let ok = writer_verified && reason != "post_merge_verify_failed";
            let undo = format!("git branch -D {branch}");
            let sum = format!("landed on `{branch}` ({reason}: {detail})");
            (
                MissionPhase::LandedOnBranch,
                reason,
                ok,
                commit_sha,
                branch,
                undo,
                sum,
                changed_files,
            )
        }
    };
    let vlevel = compute_verification_level(
        ctx.rec.verify_command.is_some(),
        verified,
        audit_rep,
        &changed,
    );
    ctx.rt.missions.update(&ctx.rec.mission_id, |r| {
        r.phase = phase;
        r.progress_pct = 100;
        r.outcome = Some(outcome_str);
        r.verification_level = Some(vlevel);
        r.changed_files = changed;
        r.landing_ref = Some(sha);
        r.landing_branch = Some(branch);
        r.undo_command = Some(undo);
        r.stage_summary = summary;
    });
    Ok(())
}
