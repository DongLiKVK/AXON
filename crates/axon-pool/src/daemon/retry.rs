//! Incremental failed-writer retry support (`axon_retry`) for the daemon MCP server.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::config::CostTier;
use crate::retry_support::{build_retry_prompt, fold_failure_output_fallback};
use crate::scheduler::wall_now_ms;

use super::DaemonState;
use super::dispatch::dispatch_writer_from_retry;

#[derive(Debug, Clone)]
pub(in crate::daemon) struct WriterRetryMeta {
    pub(in crate::daemon) prompt: String,
    pub(in crate::daemon) repo_root: PathBuf,
    pub(in crate::daemon) owned_files: Vec<String>,
    pub(in crate::daemon) reference_files: Vec<String>,
    pub(in crate::daemon) max_cost_tier: CostTier,
    pub(in crate::daemon) model: Option<String>,
    pub(in crate::daemon) family: Option<String>,
    pub(in crate::daemon) slot_id: Option<String>,
    pub(in crate::daemon) max_tokens: Option<u32>,
    pub(in crate::daemon) min_output_tokens: Option<u32>,
    pub(in crate::daemon) timeout_ms: Option<u64>,
    pub(in crate::daemon) verify_command: Option<String>,
    pub(in crate::daemon) max_turns: Option<usize>,
    pub(in crate::daemon) overlay_uncommitted: bool,
    pub(in crate::daemon) keep_worktree: bool,
    pub(in crate::daemon) keep_failed_worktree: Option<bool>,
    pub(in crate::daemon) exclude_slots: Vec<String>,
    pub(in crate::daemon) exclude_models: Vec<String>,
    pub(in crate::daemon) exclude_families: Vec<String>,
    #[allow(dead_code)]
    pub(in crate::daemon) context_symbols: Vec<String>,
    #[allow(dead_code)]
    pub(in crate::daemon) context_budget_bytes: usize,
    pub(in crate::daemon) failed_worktree_path: Option<PathBuf>,
    pub(in crate::daemon) failed_slot_id: Option<String>,
    pub(in crate::daemon) failure_reason: Option<String>,
    pub(in crate::daemon) verify_output: Option<String>,
    pub(in crate::daemon) failed_worktree_expires_ms: Option<u64>,
}

pub(super) fn should_retain_failed_worktree(
    keep_failed_opt: Option<bool>,
    failure_reason: &str,
) -> bool {
    match keep_failed_opt {
        Some(explicit) => explicit,
        None => matches!(failure_reason, "verify_failed" | "max_turns_exceeded"),
    }
}

pub(super) fn retry_tool_spec() -> Value {
    json!({
        "name": "axon_retry",
        "description": "Incrementally retry a failed writer job reusing its retained failed worktree edits, folding failure diagnostics via output_fold, and excluding the failed slot by default. Locks maxCostTier to free_pool by default.",
        "inputSchema": {
            "type": "object",
            "required": ["jobId"],
            "properties": {
                "jobId": { "type": "string", "minLength": 1 },
                "hint": { "type": "string" },
                "excludeFailedSlot": { "type": "boolean", "default": true },
                "slotId": { "type": "string", "minLength": 1, "description": "Optional exact endpoint or CLI slot ID pin for retry/escalation; never overrides maxCostTier." },
                "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"], "default": "free_pool" },
                "async": { "type": "boolean", "default": true },
                "keepFailedWorktree": { "type": "boolean" },
                "timeoutMs": { "type": "integer", "minimum": 50, "maximum": 600000 },
                "maxTurns": { "type": "integer", "minimum": 1, "maximum": 32 },
                "verifyCommand": { "type": "string" }
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "parentJobId", "excludedSlots"],
            "properties": {
                "ok": { "type": "boolean" },
                "jobId": { "type": "string" },
                "status": { "type": "string" },
                "parentJobId": { "type": "string" },
                "excludedSlots": { "type": "array", "items": { "type": "string" } },
                "job": { "type": "object" }
            }
        },
        "annotations": {
            "readOnlyHint": false,
            "destructiveHint": false,
            "idempotentHint": false,
            "openWorldHint": true
        }
    })
}

fn load_failed_writer_meta(
    state: &DaemonState,
    parent_job_id: &str,
) -> Result<(WriterRetryMeta, String), String> {
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let job = jobs
        .map
        .get(parent_job_id)
        .ok_or_else(|| format!("unknown jobId `{parent_job_id}`"))?;
    if job.role != "writer" {
        return Err(format!("job `{parent_job_id}` is not a writer job"));
    }
    if job.status != "failed" {
        return Err(format!(
            "job `{parent_job_id}` is not failed (status={})",
            job.status
        ));
    }
    let meta = job
        .retry_meta
        .as_deref()
        .cloned()
        .ok_or_else(|| format!("job `{parent_job_id}` has no retry metadata"))?;
    Ok((meta, job.error.clone().unwrap_or_default()))
}

fn apply_retry_overrides(
    args: &Value,
    meta: &mut WriterRetryMeta,
    requested_tier: CostTier,
    exclude_failed_slot: bool,
) -> Result<(), String> {
    if let Some(vcmd) = args
        .get("verifyCommand")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let decision = axon_security::l0_command::check_shell_command(vcmd);
        if !decision.allowed {
            return Err(format!(
                "verifyCommand blocked by L0 command guard ({:?}): {}",
                decision.rule_id,
                decision.reason.unwrap_or_default()
            ));
        }
        meta.verify_command = Some(vcmd.to_string());
    }
    if let Some(ms) = args.get("timeoutMs").and_then(Value::as_u64) {
        if ms < 50 {
            return Err("invalid timeoutMs: expected integer >= 50".into());
        }
        meta.timeout_ms = Some(ms.min(600_000));
    }
    if let Some(n) = args
        .get("maxTurns")
        .and_then(Value::as_u64)
        .and_then(|v| usize::try_from(v).ok())
    {
        if !(1..=32).contains(&n) {
            return Err("maxTurns must be in 1..=32".into());
        }
        meta.max_turns = Some(n);
    }
    if let Some(kf) = args.get("keepFailedWorktree").and_then(Value::as_bool) {
        meta.keep_failed_worktree = Some(kf);
    }
    meta.max_cost_tier = requested_tier;
    if exclude_failed_slot
        && let Some(ref failed_slot) = meta.failed_slot_id
        && !meta.exclude_slots.iter().any(|s| s == failed_slot)
    {
        meta.exclude_slots.push(failed_slot.clone());
    }
    let explicit_slot = args
        .get("slotId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(pin) = explicit_slot {
        meta.exclude_slots.retain(|s| !s.eq_ignore_ascii_case(&pin));
        meta.slot_id = Some(pin);
    } else if exclude_failed_slot {
        meta.slot_id = None;
    }
    Ok(())
}

pub(super) fn tool_retry(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let parent_job_id = args
        .get("jobId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "axon_retry requires non-empty jobId".to_string())?
        .to_string();
    let exclude_failed_slot = args
        .get("excludeFailedSlot")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let hint = args
        .get("hint")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let is_async = args.get("async").and_then(Value::as_bool).unwrap_or(true);
    let tier_str = args
        .get("maxCostTier")
        .and_then(Value::as_str)
        .unwrap_or("free_pool");
    let requested_tier =
        CostTier::parse(tier_str).ok_or_else(|| format!("invalid maxCostTier `{tier_str}`"))?;
    let sched_ceiling = state.scheduler().config().policy.max_cost_tier;
    if requested_tier > sched_ceiling {
        return Err(format!(
            "requested maxCostTier `{}` exceeds policy ceiling `{}`",
            requested_tier.as_str(),
            sched_ceiling.as_str()
        ));
    }

    let (mut meta, fallback_err) = load_failed_writer_meta(state, &parent_job_id)?;
    let now_ms = wall_now_ms();
    if let Some(exp) = meta.failed_worktree_expires_ms
        && exp <= now_ms
    {
        return Err(format!(
            "retained failed worktree for `{parent_job_id}` has expired"
        ));
    }
    let failed_wt = meta
        .failed_worktree_path
        .clone()
        .filter(|p| p.is_dir())
        .ok_or_else(|| format!("no retained failed worktree available for `{parent_job_id}`"))?;

    apply_retry_overrides(args, &mut meta, requested_tier, exclude_failed_slot)?;
    let raw_failure = meta
        .verify_output
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(fallback_err.as_str());
    let folded_error = if let Some(ref folder) = state.hooks.output_folder {
        folder(raw_failure, meta.verify_command.as_deref())
    } else {
        fold_failure_output_fallback(raw_failure, meta.verify_command.as_deref())
    };
    let excluded_slots = meta.exclude_slots.clone();
    let retry_prompt = build_retry_prompt(&meta.prompt, &folded_error, &[], hint.as_deref());
    let mut resp = dispatch_writer_from_retry(
        state,
        meta,
        failed_wt,
        retry_prompt,
        folded_error,
        hint,
        is_async,
    )?;
    if let Some(obj) = resp.as_object_mut() {
        obj.insert("parentJobId".into(), json!(parent_job_id));
        obj.insert("excludedSlots".into(), json!(excluded_slots));
    }
    Ok(resp)
}
