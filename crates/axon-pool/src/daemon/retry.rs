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
    pub(in crate::daemon) reconciliation_verdict:
        Option<crate::write_receipt_reconcile::WriteReceiptVerdict>,
    pub(in crate::daemon) operation_id: Option<String>,
}

pub(super) fn should_retain_failed_worktree(
    keep_failed_opt: Option<bool>,
    failure_reason: &str,
) -> bool {
    match keep_failed_opt {
        Some(explicit) => explicit,
        None => matches!(
            failure_reason,
            "verify_failed" | "max_turns_exceeded" | "write_receipt_indeterminate"
        ),
    }
}

pub(super) fn apply_reconcile_diag_to_job(
    job: &mut super::DaemonJob,
    diag: Option<&crate::retry_support::WriterFailureDiag>,
) {
    let Some(d) = diag else {
        return;
    };
    if let Some(ref mut meta) = job.retry_meta {
        meta.reconciliation_verdict = d.reconciliation_verdict;
        meta.operation_id = d.operation_id.clone();
    }
    if d.reconciliation_verdict
        == Some(crate::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate)
    {
        job.blocking_state = Some(super::lifecycle::ServerBlockingState::NeedsHuman);
        job.blocking_reason = Some(
            "external write receipt state is indeterminate; verify worktree and ledger before retrying"
                .into(),
        );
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
    let live_verdict = meta.reconciliation_verdict.or_else(|| {
        meta.failed_worktree_path
            .as_deref()
            .and_then(crate::retry_support::read_writer_failure_diag)
            .and_then(|d| d.reconciliation_verdict)
    });
    match live_verdict {
        Some(crate::write_receipt_reconcile::WriteReceiptVerdict::Indeterminate) => {
            return Err(format!(
                "cannot retry job `{parent_job_id}`: external write receipt status is indeterminate (needs verification); blind retry is forbidden"
            ));
        }
        Some(crate::write_receipt_reconcile::WriteReceiptVerdict::AlreadyCommitted) => {
            return Ok(json!({
                "ok": true,
                "skipped": true,
                "parentJobId": parent_job_id,
                "excludedSlots": [],
                "status": "already_committed",
                "reason": "write already confirmed committed in ledger; skipping duplicate retry"
            }));
        }
        Some(crate::write_receipt_reconcile::WriteReceiptVerdict::ConfirmedNotApplied) | None => {}
    }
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
    let should_fold = state
        .policy_profile
        .snapshot()
        .profile
        .should_fold_output(raw_failure);
    let folded_error = if !should_fold {
        raw_failure.to_string()
    } else if let Some(ref folder) = state.hooks.output_folder {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PoolConfig, PoolPolicy};
    use crate::daemon::{DaemonHardeningConfig, DaemonJob, DaemonState};
    use crate::ledger::PoolLedger;
    use crate::scheduler::PoolScheduler;
    use crate::write_receipt_reconcile::WriteReceiptVerdict;
    use std::sync::atomic::AtomicBool;
    use tempfile::TempDir;

    fn make_failed_meta(
        repo_root: PathBuf,
        verdict: Option<WriteReceiptVerdict>,
    ) -> WriterRetryMeta {
        WriterRetryMeta {
            prompt: "edit".into(),
            repo_root,
            owned_files: vec!["a.rs".into()],
            reference_files: Vec::new(),
            max_cost_tier: CostTier::FreePool,
            model: None,
            family: None,
            slot_id: None,
            max_tokens: None,
            min_output_tokens: None,
            timeout_ms: None,
            verify_command: None,
            max_turns: None,
            overlay_uncommitted: false,
            keep_worktree: true,
            keep_failed_worktree: None,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            context_symbols: Vec::new(),
            context_budget_bytes: 4096,
            failed_worktree_path: None,
            failed_slot_id: None,
            failure_reason: None,
            verify_output: None,
            failed_worktree_expires_ms: None,
            reconciliation_verdict: verdict,
            operation_id: Some("op-test".into()),
        }
    }

    fn make_test_state(tmp: &TempDir) -> Arc<DaemonState> {
        let cfg = PoolConfig {
            policy: PoolPolicy {
                allow_external_writer: true,
                host_guard_enabled: false,
                ..PoolPolicy::default()
            },
            ..PoolConfig::default()
        };
        let ledger = PoolLedger::open(&tmp.path().join("ledger.sqlite")).unwrap();
        let sched = Arc::new(PoolScheduler::new(cfg, ledger).unwrap());
        let opts = crate::daemon::DaemonOptions {
            host: "127.0.0.1".into(),
            port: 0,
            state_dir: tmp.path().join("state"),
            worktree_dir: tmp.path().join("wt"),
            config_path: tmp.path().join("pool.toml"),
            db_path: tmp.path().join("ledger.sqlite"),
            allow_writer: true,
            probe_on_start: false,
            inline_utf16_limit: crate::daemon::DEFAULT_INLINE_UTF16_LIMIT,
            mcp_token: None,
        };
        let (_listener, _meta, state) = super::super::prepare_daemon(
            opts,
            sched,
            crate::context_pack::DaemonHooks::default(),
            DaemonHardeningConfig::default(),
        )
        .unwrap();
        state
    }

    #[test]
    fn indeterminate_retains_worktree_and_blocks_retry_while_committed_skips() {
        assert!(should_retain_failed_worktree(
            None,
            "write_receipt_indeterminate"
        ));
        assert!(!should_retain_failed_worktree(
            Some(false),
            "write_receipt_indeterminate"
        ));

        let tmp = TempDir::new().unwrap();
        let state = make_test_state(&tmp);
        let now = wall_now_ms();
        {
            let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
            for (job_id, verdict) in [
                ("job-indet", Some(WriteReceiptVerdict::Indeterminate)),
                ("job-committed", Some(WriteReceiptVerdict::AlreadyCommitted)),
            ] {
                jobs.insert(DaemonJob {
                    job_id: job_id.into(),
                    role: "writer",
                    title: job_id.into(),
                    status: "failed",
                    stage: "failed".into(),
                    slot_id: None,
                    slot_display_name: None,
                    family: None,
                    model: None,
                    cost_tier: None,
                    backend_kind: None,
                    result: None,
                    error: Some("timeout".into()),
                    workspace_root: Some(tmp.path().to_path_buf()),
                    owned_files: vec!["a.rs".into()],
                    worktree_path: None,
                    enqueued_at_ms: now,
                    started_at_ms: Some(now),
                    queue_wait_ms: 0,
                    finished_at_ms: Some(now),
                    stage_changed_at_ms: now,
                    last_activity_at_ms: now,
                    tool_calls: 0,
                    last_tool_name: None,
                    stream_bytes: 0,
                    heartbeat_count: 0,
                    last_event: None,
                    cancel_flag: Arc::new(AtomicBool::new(false)),
                    cancel_requested_at_ms: None,
                    retry_meta: Some(Box::new(make_failed_meta(
                        tmp.path().to_path_buf(),
                        verdict,
                    ))),
                    blocking_state: None,
                    blocking_reason: None,
                    archived: false,
                    swarm_id: None,
                    parent_job_id: None,
                    prefill_elapsed_ms: None,
                    estimated_context_tokens: None,
                    warnings: Vec::new(),
                });
            }
        }

        let indet_err = tool_retry(&json!({"jobId": "job-indet"}), &state).unwrap_err();
        assert!(indet_err.contains("indeterminate"));
        assert!(indet_err.contains("blind retry is forbidden"));

        let skipped = tool_retry(&json!({"jobId": "job-committed"}), &state).unwrap();
        assert_eq!(skipped["ok"], true);
        assert_eq!(skipped["skipped"], true);
        assert_eq!(skipped["status"], "already_committed");
    }
}
