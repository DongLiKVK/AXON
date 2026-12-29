//! Compact/verbose `axon_status` reporting and transparent `axon_apply_worktree`
//! post-apply verification helpers for the daemon MCP server.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::AtomicBool;

use serde_json::{Map, Value, json};

use axon_pool_scheduler::scheduler::{PoolStatusReport, wall_now_ms};
use axon_pool_transport::config::CostTier;
use axon_pool_transport::ledger::DispatchLogEntry;

use super::super::DaemonState;

pub(super) fn daemon_status_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["ok", "pool"],
        "properties": {
            "ok": { "type": "boolean" },
            "pool": {
                "type": "object",
                "required": ["mode", "summary"],
                "properties": {
                    "mode": { "type": "string" },
                    "verbose": { "type": "boolean" },
                    "summary": {
                        "type": "object",
                        "properties": {
                            "exactModelLock": { "type":"boolean" },
                            "modelAvailable": { "type":"boolean" },
                            "readyForDispatch": { "type": "boolean" },
                            "writerEnabled": { "type": "boolean" },
                            "freeReadonlyIdle": { "type": "integer" },
                            "freeWriterIdle": { "type": "integer" },
                            "eligibleHttpWriterSlots": { "type": "integer" },
                            "runningJobs": { "type": "integer" },
                            "queuedJobs": { "type": "integer" },
                            "maxQueueDepth": { "type": "integer" },
                            "maxGlobalConcurrency": { "type": "integer" },
                            "maxCliConcurrency": { "type": "integer" },
                            "effectiveGlobalConcurrency": { "type": "integer" },
                            "effectiveWriterConcurrency": { "type": "integer" },
                            "hostPressureState": { "type": ["string", "null"] },
                            "hostPressureReason": { "type": ["string", "null"] }
                        }
                    },
                    "readySlots": { "type": "object" },
                    "degradedSlots": { "type": "array" },
                    "activeJobs": { "type": "array" },
                    "slotProfiles": { "type": "array" },
                    "hostGuard": { "type": ["object", "null"] },
                    "endpoints": { "type": "array" },
                    "cliAccounts": { "type": "array" },
                    "ledger": { "type": "object" }
                }
            }
        }
    })
}

pub(super) fn status_tool_spec() -> Value {
    json!({
        "name": "axon_status",
        "description": "Inspect pure-Rust compute pool readiness, available free_pool slots, and active jobs. Returns a compact <=3KB summary by default; pass verbose=true for full endpoints, cliAccounts, and ledger details.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workspaceKey": { "type": "string", "description": "Optional workspace root path." },
                "checkModel": { "type":"string" },
                "verbose": {
                    "type": "boolean",
                    "default": false,
                    "description": "When false (default), returns a compact <=3KB summary; set true for full endpoints, cliAccounts, and ledger details."
                }
            }
        },
        "outputSchema": daemon_status_output_schema(),
        "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false }
    })
}

pub(super) fn apply_worktree_tool_spec() -> Value {
    json!({
        "name": "axon_apply_worktree",
        "description": "Apply verified candidate edits from a retained isolated writer worktree back into workspaceKey (confined to daemon worktree dir, ownedFiles-scoped, dirty-tree/CAS guarded, optional expectedRepoHead and verifyCommand/postMergeVerifyCommand checks). Reports explicit verifyStatus and verifyDetail.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workspaceKey": { "type": "string", "minLength": 1 },
                "worktreePath": { "type": "string", "minLength": 1 },
                "jobId": {
                    "type": "string",
                    "description": "Optional dispatch jobId/requestId so post-apply verification feedback is linked directly in dispatch_log."
                },
                "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                "expectedRepoHead": { "type": "string", "minLength": 7 },
                "cleanupWorktree": { "type": "boolean", "default": true },
                "verifyCommand": {
                    "type": "string",
                    "description": "Optional trusted verification command run in workspaceKey after applying edits (L0 command guarded)."
                },
                "postMergeVerifyCommand": {
                    "type": "string",
                    "description": "Optional post-apply verification command run after verifyCommand (L0 command guarded)."
                },
                "verifyTimeoutMs": {
                    "type": "integer",
                    "minimum": 100,
                    "maximum": 600000,
                    "default": 120000
                }
            },
            "required": ["workspaceKey", "worktreePath", "ownedFiles"]
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "workspaceKey", "worktreePath", "repoHead", "appliedFiles", "deletedFiles", "cleanedUp", "verified", "verifyStatus", "verifyDetail"],
            "properties": {
                "ok": { "type": "boolean" },
                "workspaceKey": { "type": "string" },
                "worktreePath": { "type": "string" },
                "repoHead": { "type": "string" },
                "appliedFiles": { "type": "array", "items": { "type": "string" } },
                "deletedFiles": { "type": "array", "items": { "type": "string" } },
                "cleanedUp": { "type": "boolean" },
                "verified": { "type": "boolean" },
                "verifyStatus": { "type": "string", "enum": ["passed", "skipped_no_command", "failed"] },
                "verifyDetail": { "type": "string" }
            }
        },
        "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false }
    })
}

fn collect_compact_active_jobs(state: &DaemonState, now_ms: u64) -> Value {
    let raw_active: Vec<(String, &'static str, &'static str, Option<String>, u64)> = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map
            .values()
            .filter(|j| matches!(j.status, "running" | "queued"))
            .map(|j| {
                let start = j.started_at_ms.unwrap_or(j.enqueued_at_ms);
                (
                    j.job_id.clone(),
                    j.role,
                    j.status,
                    j.slot_id.clone(),
                    now_ms.saturating_sub(start),
                )
            })
            .collect()
    };
    let mut active_jobs = Vec::with_capacity(raw_active.len());
    for (job_id, role, status, slot_id, elapsed_ms) in raw_active {
        let mut entry = json!({
            "jobId": job_id,
            "role": role,
            "status": status,
            "slotId": slot_id,
            "elapsedMs": elapsed_ms,
        });
        if status == "queued" {
            entry["queuePosition"] = json!(super::super::dispatch::queue_position(state, &job_id));
        }
        active_jobs.push(entry);
    }
    json!(active_jobs)
}

fn build_compact_status_sections(
    state: &DaemonState,
    pool: &PoolStatusReport,
    now_ms: u64,
) -> (Value, Value, Value) {
    let sched = state.scheduler();
    let cfg = sched.config();
    let ep_cfg_map: HashMap<&str, _> = cfg.endpoints.iter().map(|e| (e.id.as_str(), e)).collect();
    let cli_cfg_map: HashMap<&str, _> = cfg
        .cli_accounts
        .iter()
        .map(|a| (a.account.as_str(), a))
        .collect();

    let mut ready_writer = Vec::new();
    let mut ready_readonly = Vec::new();
    let mut ready_paid = Vec::new();
    let mut ready_meta: BTreeMap<String, Value> = BTreeMap::new();
    let mut degraded = Vec::new();

    for ep in &pool.endpoints {
        let ep_ready = ep.eligible_under_policy
            && ep.cooldown_until_ms <= now_ms
            && ep.circuit_state != "open"
            && ep.in_flight < ep.max_concurrency;
        if ep_ready {
            if ep.cost_tier == CostTier::FreePool {
                ready_readonly.push(ep.id.clone());
                if ep.writer_capable {
                    ready_writer.push(ep.id.clone());
                }
            } else {
                ready_paid.push(ep.id.clone());
            }
            let (supports_tools, cap_tier) = ep_cfg_map
                .get(ep.id.as_str())
                .map(|c| (c.supports_tools, c.effective_pool_tier().as_str()))
                .unwrap_or((ep.writer_capable, "workhorse"));
            ready_meta.insert(
                ep.id.clone(),
                json!({
                    "model": ep.model,
                    "supportsTools": supports_tools,
                    "capabilityTier": cap_tier,
                }),
            );
        }
        if ep.cooldown_until_ms > now_ms || ep.circuit_state != "closed" {
            let slot_state = if ep.cooldown_until_ms > now_ms {
                "cooldown"
            } else {
                ep.circuit_state
            };
            let rem_sec = ep
                .cooldown_until_ms
                .saturating_sub(now_ms)
                .saturating_add(999)
                / 1000;
            degraded.push(json!({
                "slotId": ep.id,
                "state": slot_state,
                "cooldownRemainingSec": rem_sec,
            }));
        }
    }

    for acc in &pool.cli_accounts {
        let slot_id = format!("cli:{}", acc.account);
        if acc.enabled
            && matches!(acc.driver_state, "ready" | "conserve" | "unprobed")
            && acc.in_flight < acc.max_concurrency
        {
            ready_readonly.push(slot_id.clone());
            if acc.writer_capable {
                ready_writer.push(slot_id.clone());
            }
            let cap_tier = cli_cfg_map
                .get(acc.account.as_str())
                .map(|c| c.effective_pool_tier().as_str())
                .unwrap_or("workhorse");
            ready_meta.insert(
                slot_id.clone(),
                json!({
                    "model": acc.model,
                    "supportsTools": acc.writer_capable,
                    "capabilityTier": cap_tier,
                }),
            );
        }
        if matches!(
            acc.driver_state,
            "cooldown" | "unavailable" | "blocked_human" | "hold"
        ) {
            degraded.push(json!({
                "slotId": slot_id,
                "state": acc.driver_state,
                "cooldownRemainingSec": 0,
            }));
        }
    }

    let mut ready_slots = json!({
        "writer": ready_writer,
        "readonly": ready_readonly,
    });
    if !ready_paid.is_empty() {
        ready_slots["paid"] = json!(ready_paid);
    }
    if !ready_meta.is_empty() {
        let meta_map: Map<String, Value> = ready_meta.into_iter().collect();
        ready_slots["meta"] = Value::Object(meta_map);
    }
    (
        ready_slots,
        json!(degraded),
        collect_compact_active_jobs(state, now_ms),
    )
}

fn summarize_role_rows(rows: &[&DispatchLogEntry]) -> Value {
    let samples = rows.len();
    if samples == 0 {
        return json!({
            "samples": 0,
            "successRate": 0.0,
            "timeoutRate": 0.0,
            "p50Ms": 0,
            "p95Ms": 0,
        });
    }
    let mut successes = 0usize;
    let mut timeouts = 0usize;
    let mut latencies = Vec::with_capacity(samples);
    for row in rows {
        if row.status == "completed"
            && !row.empty_output
            && !matches!(
                row.verification_outcome.as_str(),
                "verify_failed" | "reward_tamper" | "rollback_failed"
            )
        {
            successes += 1;
        }
        if row.status == "timeout"
            || row.error_code.as_deref() == Some("timeout")
            || row.failure_reason.as_deref() == Some("timeout")
        {
            timeouts += 1;
        }
        latencies.push(row.latency_ms);
    }
    latencies.sort_unstable();
    let pct = |p: usize| {
        latencies[(samples * p)
            .div_ceil(100)
            .saturating_sub(1)
            .min(samples - 1)]
    };
    let rate = |c: usize| ((c as f64 / samples as f64) * 1000.0).round() / 1000.0;
    json!({
        "samples": samples,
        "successRate": rate(successes),
        "timeoutRate": rate(timeouts),
        "p50Ms": pct(50),
        "p95Ms": pct(95),
    })
}

fn aggregate_slot_role_profiles(
    rows: &[DispatchLogEntry],
    now_ms: u64,
    window_ms: u64,
    max_rows: usize,
) -> Vec<Value> {
    let cutoff = now_ms.saturating_sub(window_ms);
    let mut recent: Vec<&DispatchLogEntry> = rows
        .iter()
        .filter(|r| r.status != "running" && r.finished_at_ms.unwrap_or(r.created_at_ms) >= cutoff)
        .collect();
    recent.sort_by_key(|r| std::cmp::Reverse(r.finished_at_ms.unwrap_or(r.created_at_ms)));
    recent.truncate(max_rows);

    let mut by_slot: BTreeMap<String, Vec<&DispatchLogEntry>> = BTreeMap::new();
    for row in recent {
        by_slot.entry(row.slot_id.clone()).or_default().push(row);
    }

    let mut out: Vec<(usize, String, Value)> = Vec::with_capacity(by_slot.len());
    for (slot_id, slot_rows) in by_slot {
        let mut writer_rows = Vec::new();
        let mut readonly_rows = Vec::new();
        let mut task_counts: BTreeMap<&str, usize> = BTreeMap::new();
        for &row in &slot_rows {
            let key = row
                .task_profile_key
                .as_deref()
                .filter(|k| !k.trim().is_empty())
                .unwrap_or("unknown");
            *task_counts.entry(key).or_insert(0) += 1;
            let is_writer = row.backend_kind.contains("writer")
                || row
                    .task_profile_key
                    .as_deref()
                    .is_some_and(|k| k.starts_with("writer"));
            if is_writer {
                writer_rows.push(row);
            } else {
                readonly_rows.push(row);
            }
        }
        let dominant_profile = task_counts
            .into_iter()
            .max_by(|(ka, ca), (kb, cb)| ca.cmp(cb).then_with(|| kb.cmp(ka)))
            .map(|(k, _)| k)
            .unwrap_or("unknown");
        let mut entry = summarize_role_rows(&slot_rows);
        entry["slotId"] = json!(slot_id);
        entry["taskProfile"] = json!(dominant_profile);
        entry["writer"] = summarize_role_rows(&writer_rows);
        entry["readonly"] = summarize_role_rows(&readonly_rows);
        out.push((slot_rows.len(), slot_id, entry));
    }
    out.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    out.into_iter().map(|(_, _, v)| v).collect()
}

fn shrink_compact_status(resp: &mut Value, max_bytes: usize) {
    while serde_json::to_vec(resp)
        .map(|b| b.len())
        .unwrap_or(usize::MAX)
        > max_bytes
    {
        let popped_profile = resp
            .pointer_mut("/pool/slotProfiles")
            .and_then(Value::as_array_mut)
            .and_then(|arr| arr.pop())
            .is_some();
        if popped_profile {
            continue;
        }
        let popped_meta = resp
            .pointer_mut("/pool/readySlots/meta")
            .and_then(Value::as_object_mut)
            .and_then(|map| {
                let last_key = map.keys().next_back().cloned()?;
                map.remove(&last_key)
            })
            .is_some();
        if !popped_meta {
            break;
        }
    }
}

pub(super) fn tool_status(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let verbose = args
        .get("verbose")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let now_ms = wall_now_ms();
    let sched = state.scheduler();
    let pool = sched.status(now_ms).map_err(|e| e.to_string())?;
    let (free_read, free_write) = sched
        .free_lane_counts(now_ms, state.writer_enabled)
        .map_err(|e| e.to_string())?;
    let (running_jobs, queued_jobs) = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        (jobs.running_count(), jobs.queued_count())
    };
    let max_queue_depth = sched.config().policy.max_queue_depth;
    let ready = free_read > 0 || free_write > 0;
    let mut summary = json!({
        "readyForDispatch": ready,
        "exactModelLock": true,
        "writerEnabled": state.writer_enabled,
        "freeReadonlyIdle": free_read,
        "freeWriterIdle": free_write,
        "eligibleHttpWriterSlots": pool.eligible_http_writer_slots,
        "runningJobs": running_jobs,
        "queuedJobs": queued_jobs,
        "maxQueueDepth": max_queue_depth,
        "maxGlobalConcurrency": pool.max_global_concurrency,
        "maxCliConcurrency": pool.max_cli_concurrency,
        "effectiveGlobalConcurrency": pool
            .host_guard
            .as_ref()
            .map_or(pool.max_global_concurrency, |h| h.effective_global_concurrency),
        "effectiveWriterConcurrency": pool
            .host_guard
            .as_ref()
            .map_or(pool.max_global_concurrency, |h| h.effective_writer_concurrency),
        "hostPressureState": pool.host_guard.as_ref().map(|h| h.state.as_str()),
        "hostPressureReason": pool.host_guard.as_ref().and_then(|h| h.reason.as_deref()),
    });
    if let Some(model) = args.get("checkModel").and_then(Value::as_str) {
        let mut req =
            axon_pool_scheduler::scheduler::DispatchRequest::simple("check", CostTier::FreePool);
        req.model = Some(model.to_owned());
        summary["modelAvailable"] = json!(sched.exact_free_slot(&req, false).is_some());
    }
    let (ready_slots, degraded_slots, active_jobs) =
        build_compact_status_sections(state, &pool, now_ms);
    let mut pool_obj = json!({
        "mode": "rust_daemon",
        "verbose": verbose,
        "summary": summary,
        "readySlots": ready_slots,
        "degradedSlots": degraded_slots,
        "activeJobs": active_jobs,
    });
    let mut slot_profiles = sched
        .ledger
        .lock()
        .ok()
        .and_then(|l| {
            l.recent_dispatches(axon_pool_transport::slot_profile::DEFAULT_PROFILE_MAX_ROWS)
                .ok()
        })
        .map(|rows| {
            aggregate_slot_role_profiles(
                &rows,
                now_ms,
                axon_pool_transport::slot_profile::DEFAULT_PROFILE_WINDOW_MS,
                axon_pool_transport::slot_profile::DEFAULT_PROFILE_MAX_ROWS,
            )
        })
        .unwrap_or_default();
    if verbose {
        pool_obj["slotProfiles"] = Value::Array(slot_profiles);
        pool_obj["hostGuard"] = json!(pool.host_guard);
        pool_obj["endpoints"] = json!(pool.endpoints);
        pool_obj["cliAccounts"] = json!(pool.cli_accounts);
        pool_obj["ledger"] = json!(pool.ledger);
        return Ok(json!({ "ok": true, "pool": pool_obj }));
    }
    slot_profiles.truncate(axon_pool_transport::slot_profile::DEFAULT_COMPACT_MAX_PROFILES);
    pool_obj["slotProfiles"] = Value::Array(slot_profiles);
    let mut resp = json!({ "ok": true, "pool": pool_obj });
    shrink_compact_status(&mut resp, 3072);
    Ok(resp)
}

pub(super) fn collect_apply_verify_commands(args: &Value) -> Result<(Vec<String>, u64), String> {
    let mut commands: Vec<String> = Vec::new();
    for key in ["verifyCommand", "postMergeVerifyCommand"] {
        if let Some(raw) = args.get(key).and_then(Value::as_str) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && !commands.iter().any(|existing| existing == trimmed) {
                let decision = axon_security::l0_command::check_shell_command(trimmed);
                if !decision.allowed {
                    return Err(format!(
                        "{key} blocked by L0 command guard ({:?}): {}",
                        decision.rule_id,
                        decision.reason.unwrap_or_default()
                    ));
                }
                commands.push(trimmed.to_string());
            }
        }
    }
    let timeout_ms = args
        .get("verifyTimeoutMs")
        .and_then(Value::as_u64)
        .unwrap_or(120_000)
        .clamp(100, 600_000);
    Ok((commands, timeout_ms))
}

pub(super) fn run_post_apply_verification(
    repo_root: &Path,
    commands: &[String],
    timeout_ms: u64,
    shutdown: &AtomicBool,
) -> (bool, String, String, u64) {
    if commands.is_empty() {
        return (
            false,
            "skipped_no_command".into(),
            "no verifyCommand supplied; edits applied without running verification".into(),
            0,
        );
    }
    let mut total_ms = 0u64;
    for cmd in commands {
        match axon_pool_worktree::http_writer::execute_verify_command(
            repo_root, cmd, timeout_ms, shutdown,
        ) {
            Ok(out) if out.ok => {
                total_ms = total_ms.saturating_add(out.elapsed_ms);
            }
            Ok(out) => {
                total_ms = total_ms.saturating_add(out.elapsed_ms);
                let sig =
                    axon_pool_scheduler::scheduler_writer_policy::extract_verify_failure_signature(
                        &out.redacted_output,
                        out.timed_out,
                    );
                return (
                    false,
                    "failed".into(),
                    format!(
                        "verifyCommand failed (exit={:?}, timedOut={}, elapsed={}ms): {sig}",
                        out.exit_code, out.timed_out, out.elapsed_ms
                    ),
                    total_ms,
                );
            }
            Err(err) => {
                return (
                    false,
                    "failed".into(),
                    format!("verifyCommand execution error: {err}"),
                    total_ms,
                );
            }
        }
    }
    (
        true,
        "passed".into(),
        format!("verifyCommand passed in {total_ms}ms (exit=0)"),
        total_ms,
    )
}

fn resolve_apply_request_id(
    state: &DaemonState,
    worktree_path: &str,
    explicit_job_id: Option<&str>,
) -> Option<String> {
    let explicit = explicit_job_id.map(str::trim).filter(|s| !s.is_empty());
    let target_canon = Path::new(worktree_path).canonicalize().ok();
    let target_norm =
        axon_store::worktree_git::normalize_fs_path(Path::new(worktree_path)).to_ascii_lowercase();
    let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
    let job_req_id = |job: &super::super::DaemonJob| -> String {
        job.result
            .as_ref()
            .and_then(|r| r.get("attemptId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| job.job_id.clone())
    };
    if let Some(jid) = explicit {
        return Some(
            jobs.map
                .get(jid)
                .map(job_req_id)
                .unwrap_or_else(|| jid.to_string()),
        );
    }
    jobs.map
        .values()
        .find(|job| {
            let Some(wt) = job.worktree_path.as_deref() else {
                return false;
            };
            if let (Some(tc), Ok(jc)) = (target_canon.as_ref(), wt.canonicalize()) {
                return tc == &jc;
            }
            axon_store::worktree_git::normalize_fs_path(wt).to_ascii_lowercase() == target_norm
        })
        .map(job_req_id)
}

/// Write post-apply verification feedback into `dispatch_log` without marking skipped applies as verified.
pub(super) fn record_apply_verification_feedback(
    state: &DaemonState,
    worktree_path: &str,
    explicit_job_id: Option<&str>,
    verify_status: &str,
    verify_detail: &str,
    verify_ms: Option<u64>,
) -> bool {
    let (outcome, sig) = match verify_status {
        "passed" => (axon_store::VerificationOutcome::VerifiedOk, None),
        "failed" => (
            axon_store::VerificationOutcome::VerifyFailed,
            Some(verify_detail),
        ),
        _ => return false,
    };
    let Some(request_id) = resolve_apply_request_id(state, worktree_path, explicit_job_id) else {
        return false;
    };
    let job_status = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        jobs.map
            .get(explicit_job_id.unwrap_or(request_id.as_str()))
            .map(|j| j.status)
            .or_else(|| {
                jobs.map
                    .values()
                    .find(|j| {
                        j.result
                            .as_ref()
                            .and_then(|r| r.get("attemptId"))
                            .and_then(Value::as_str)
                            == Some(request_id.as_str())
                    })
                    .map(|j| j.status)
            })
    };
    if let Some(status) = job_status
        && super::super::dispatch::allow_verification_outcome_for_status(status, outcome).is_err()
    {
        return false;
    }
    let update = axon_store::StoredDispatchVerification {
        outcome,
        failure_signature: sig,
        tests_run: None,
        baseline_tests_run: None,
        verify_ms,
    };
    matches!(
        state.scheduler().record_verification(&request_id, &update),
        Ok(true)
    )
}

pub(super) fn apply_batch_tool_spec() -> Value {
    json!({
        "name": "axon_apply_batch",
        "description": "Batch-apply multiple disjoint isolated writer worktrees with one combined verification command and automatic bisection to isolate any failing slice. Pair with rolling axon_wait(mode=\"any\") and worktree.diffBrief inspection for single-verify batch landing.",
        "inputSchema": {
            "type": "object",
            "required": ["workspaceKey", "items"],
            "properties": {
                "workspaceKey": { "type": "string", "minLength": 1 },
                "items": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 32,
                    "items": {
                        "type": "object",
                        "required": ["worktreePath", "ownedFiles"],
                        "properties": {
                            "worktreePath": { "type": "string", "minLength": 1 },
                            "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                            "jobId": { "type": "string" }
                        }
                    }
                },
                "expectedRepoHead": { "type": "string", "minLength": 7 },
                "cleanupWorktrees": { "type": "boolean", "default": true },
                "verifyCommand": { "type": "string" },
                "postMergeVerifyCommand": { "type": "string" },
                "verifyTimeoutMs": { "type": "integer", "minimum": 100, "maximum": 600000, "default": 120000 }
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "workspaceKey", "repoHead", "appliedItems", "rejectedItems", "verifyInvocations", "bisected", "verified", "verifyStatus", "verifyDetail"],
            "properties": {
                "ok": { "type": "boolean" },
                "workspaceKey": { "type": "string" },
                "repoHead": { "type": "string" },
                "appliedItems": { "type": "array" },
                "rejectedItems": { "type": "array" },
                "verifyInvocations": { "type": "integer" },
                "bisected": { "type": "boolean" },
                "verified": { "type": "boolean" },
                "verifyStatus": { "type": "string" },
                "verifyDetail": { "type": "string" }
            }
        },
        "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false }
    })
}

pub(super) fn tool_apply_batch(args: &Value, state: &DaemonState) -> Result<Value, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let workspace_raw = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "axon_apply_batch requires workspaceKey".to_string())?;
    let raw_items = args
        .get("items")
        .and_then(Value::as_array)
        .ok_or_else(|| "axon_apply_batch requires items array".to_string())?;
    let mut items = Vec::with_capacity(raw_items.len());
    for (idx, item) in raw_items.iter().enumerate() {
        let wt = item
            .get("worktreePath")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| format!("items[{idx}] requires worktreePath"))?;
        let owned_raw: Vec<String> = item
            .get("ownedFiles")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let owned_files = axon_pool_worktree::worktree::validate_owned_files(&owned_raw)
            .map_err(|e| e.to_string())?;
        items.push(axon_pool_scheduler::apply_batch::BatchApplyItemInput {
            worktree_path: wt.to_string(),
            owned_files,
            job_id: item
                .get("jobId")
                .and_then(Value::as_str)
                .map(str::to_string),
        });
    }
    let repo_root = Path::new(workspace_raw)
        .canonicalize()
        .map_err(|_| "cannot resolve workspaceKey".to_string())?;
    {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        for item in &items {
            if jobs.has_active_overlap(&repo_root, &item.owned_files) {
                return Err("ownedFiles overlap with an active writer job".into());
            }
        }
    }
    let expected_repo_head = args
        .get("expectedRepoHead")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let cleanup_worktrees = args
        .get("cleanupWorktrees")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let (verify_cmds, verify_timeout_ms) = collect_apply_verify_commands(args)?;
    let report = axon_pool_scheduler::apply_batch::apply_candidate_batch(
        &repo_root,
        &state.worktree_dir,
        &items,
        expected_repo_head,
        cleanup_worktrees,
        &verify_cmds,
        verify_timeout_ms,
        &state.shutdown,
    )
    .map_err(|e| e.to_string())?;
    let mut recorded_count = 0usize;
    let applied_verify_status = if report.verify_status == "partial" {
        "passed"
    } else {
        report.verify_status.as_str()
    };
    for applied in &report.applied_items {
        if record_apply_verification_feedback(
            state,
            &applied.worktree_path,
            applied.job_id.as_deref(),
            applied_verify_status,
            &report.verify_detail,
            None,
        ) {
            recorded_count += 1;
        }
    }
    for rejected in &report.rejected_items {
        if record_apply_verification_feedback(
            state,
            &rejected.worktree_path,
            rejected.job_id.as_deref(),
            "failed",
            &rejected.reason,
            None,
        ) {
            recorded_count += 1;
        }
    }
    let mut val = serde_json::to_value(report).map_err(|e| e.to_string())?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert("verificationRecorded".into(), json!(recorded_count));
    }
    Ok(val)
}
