//! Daemon lifecycle hardening: pre-isolation OS sandbox probe gate, MCP `restrictedScopes`
//! projection/preflight, swarm cascade retirement, and authoritative blocking/archive states.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use axon_pool_scheduler::scheduler::wall_now_ms;

use super::dispatch::{finish_cancelled, remove_from_queue};
use super::http_api::check_ui_or_control_auth;
use super::{DaemonHardeningConfig, DaemonState};

/// Startup reconciliation summary for persisted managed jobs and task queue rows.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartupReconciliationReport {
    pub checked_managed_jobs: usize,
    pub marked_exited_runs: Vec<String>,
    pub live_in_flight_runs: Vec<String>,
    pub reclaimed_expired_leases: usize,
    pub skipped_user_cancelled_tasks: Vec<String>,
}

fn is_pid_currently_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let filter = format!("PID eq {pid}");
        let Ok(out) = std::process::Command::new("tasklist")
            .args(["/FI", &filter, "/NH", "/FO", "CSV"])
            .creation_flags(0x0800_0000)
            .output()
        else {
            // Fail safe: if we cannot probe liveness, treat as potentially alive.
            return true;
        };
        if !out.status.success() {
            return true;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let marker = format!(",\"{pid}\",");
        text.lines().any(|line| line.contains(&marker))
    }
    #[cfg(unix)]
    {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = pid;
        false
    }
}

/// Reconcile persisted `managed_jobs` and expired leases on daemon startup.
/// Tasks marked `user_cancelled` are never automatically re-enqueued.
pub fn reconcile_managed_jobs_on_startup(
    ledger: &mut axon_pool_transport::ledger::PoolLedger,
    now_ms: u64,
) -> StartupReconciliationReport {
    let mut report = StartupReconciliationReport::default();
    let store = ledger.store_mut();
    let active_jobs = store.list_managed_jobs(true).unwrap_or_default();
    let mut run_ids = BTreeSet::new();
    for job in active_jobs {
        report.checked_managed_jobs += 1;
        run_ids.insert(job.run_id.clone());
        if is_pid_currently_alive(job.pid) {
            report.live_in_flight_runs.push(job.run_id);
        } else {
            let _ = store.update_managed_job_status(
                &job.run_id,
                axon_store::ManagedJobStatus::Exited,
                Some("process no longer alive during daemon startup reconciliation"),
                now_ms,
            );
            report.marked_exited_runs.push(job.run_id);
        }
    }
    if let Ok(queue_runs) = store.list_queue_run_ids() {
        run_ids.extend(queue_runs);
    }
    for run_id in run_ids {
        if let Ok(reclaim) = store.reclaim_expired_leases(&run_id, now_ms) {
            report.reclaimed_expired_leases += reclaim.expired_leases;
            report
                .skipped_user_cancelled_tasks
                .extend(reclaim.skipped_user_cancelled_tasks);
        }
    }
    report
}

/// Authoritative server-side blocking state surfaced on job snapshots and dashboard cards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerBlockingState {
    NeedsHuman,
    Stopped,
}

#[derive(Debug, Default)]
struct SwarmRegistryInner {
    parent_swarms: HashMap<String, BTreeSet<String>>,
    swarm_cancels: HashMap<String, Vec<Arc<AtomicBool>>>,
    retired_swarms: HashMap<String, (String, u64)>,
}

/// Tracks parent-to-swarm associations and irreversibly retires swarms on parent cancel/archive.
#[derive(Debug, Default)]
pub struct SwarmRetirementRegistry {
    inner: Mutex<SwarmRegistryInner>,
}

impl SwarmRetirementRegistry {
    /// Register a child job's `cancel_flag` under `(parent_job_id, swarm_id)`.
    /// Rejects registration if `swarm_id` has already been retired.
    pub fn register_swarm(
        &self,
        parent_job_id: &str,
        swarm_id: &str,
        cancel_flag: Arc<AtomicBool>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.retired_swarms.contains_key(swarm_id) {
            return Err(format!(
                "swarm `{swarm_id}` is retired; refusing orphan wakeup"
            ));
        }
        inner
            .parent_swarms
            .entry(parent_job_id.to_string())
            .or_default()
            .insert(swarm_id.to_string());
        inner
            .swarm_cancels
            .entry(swarm_id.to_string())
            .or_default()
            .push(cancel_flag);
        Ok(())
    }

    /// Retire all swarms associated with `parent_job_id`, signal every child `cancel_flag`,
    /// and return the sorted list of retired swarm IDs.
    pub fn retire_for_parent(&self, parent_job_id: &str, reason: &str, now_ms: u64) -> Vec<String> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(swarms) = inner.parent_swarms.get(parent_job_id).cloned() else {
            return Vec::new();
        };
        let mut retired = Vec::with_capacity(swarms.len());
        for swarm_id in swarms {
            inner
                .retired_swarms
                .insert(swarm_id.clone(), (reason.to_string(), now_ms));
            if let Some(flags) = inner.swarm_cancels.get(&swarm_id) {
                for flag in flags {
                    flag.store(true, Ordering::Release);
                }
            }
            retired.push(swarm_id);
        }
        retired.sort();
        retired.dedup();
        retired
    }

    /// Returns `true` if `swarm_id` has been retired.
    pub fn is_retired(&self, swarm_id: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.retired_swarms.contains_key(swarm_id)
    }
}

/// Gate isolated writer delegation behind the native OS sandbox probe.
/// Never falls back to a shared directory when the probe fails or cleanup is UNKNOWN/FAILED.
pub fn check_pre_isolation_sandbox_probe(hardening: &DaemonHardeningConfig) -> Result<(), String> {
    if !hardening.enforce_sandbox_probe {
        return Ok(());
    }
    let report = match hardening.sandbox_probe_hook.as_ref() {
        Some(hook) => hook(),
        None => axon_security::probe_native_sandbox_cached(),
    };
    let cleanup_bad = matches!(
        report.cleanup_state,
        axon_security::SandboxCleanupState::Unknown(_)
            | axon_security::SandboxCleanupState::Failed(_)
    );
    if !report.ok || cleanup_bad {
        let detail = report
            .reason
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("cleanup={:?}", report.cleanup_state));
        return Err(format!(
            "refusing isolated delegation: native OS sandbox probe failed or cleanup returned UNKNOWN (shared-directory fallback forbidden): {detail}"
        ));
    }
    Ok(())
}

/// Filter and narrow MCP `tools/list` declarations according to `restrictedScopes`.
pub fn apply_scope_projection_to_tools(
    tools: Vec<Value>,
    restricted_scopes: &[String],
) -> Vec<Value> {
    let proj = axon_security::scope_projection::compile_scope_projection(restricted_scopes);
    if proj.is_unrestricted() {
        return tools;
    }
    let allowed_roles: Vec<&str> = proj.allowed_dispatch_roles().to_vec();
    let allowed_tiers: Vec<&str> = proj.allowed_cost_tiers().to_vec();

    let mut out = Vec::with_capacity(tools.len());
    for mut tool in tools {
        let name = tool.get("name").and_then(Value::as_str).unwrap_or("");
        if proj.is_tool_allowed(name).is_err() {
            continue;
        }
        if matches!(name, "axon_dispatch" | "axon_dispatch_batch")
            && let Some(props) = tool
                .pointer_mut("/inputSchema/properties")
                .and_then(Value::as_object_mut)
        {
            if let Some(role_obj) = props.get_mut("role").and_then(Value::as_object_mut) {
                role_obj.insert("enum".to_string(), json!(allowed_roles));
                if proj.readonly_only {
                    role_obj.insert("default".to_string(), json!("readonly"));
                }
            }
            if let Some(tier_obj) = props.get_mut("maxCostTier").and_then(Value::as_object_mut) {
                tier_obj.insert("enum".to_string(), json!(allowed_tiers));
            }
            if proj.no_verify_command {
                props.remove("verifyCommand");
            }
        } else if let Some(props) = tool
            .pointer_mut("/inputSchema/properties")
            .and_then(Value::as_object_mut)
        {
            if let Some(tier_obj) = props.get_mut("maxCostTier").and_then(Value::as_object_mut) {
                tier_obj.insert("enum".to_string(), json!(allowed_tiers));
            }
            if proj.no_verify_command {
                props.remove("verifyCommand");
            }
        }
        if let Some(obj) = tool.as_object_mut() {
            obj.insert(
                "x-restrictedScopes".to_string(),
                json!(proj.restricted_scopes),
            );
        }
        out.push(tool);
    }
    out
}

fn collect_string_list(val: &Value, key: &str, out: &mut Vec<String>) {
    if let Some(arr) = val.get(key).and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                out.push(s.to_string());
            }
        }
    }
}

/// Strictly preflight an MCP `tools/call` invocation against `restrictedScopes`.
pub fn preflight_mcp_args(
    tool_name: &str,
    args: &Value,
    restricted_scopes: &[String],
) -> Result<(), String> {
    let proj = axon_security::scope_projection::compile_scope_projection(restricted_scopes);
    if proj.is_unrestricted() {
        return Ok(());
    }
    let role = args.get("role").and_then(Value::as_str);
    let max_cost_tier = args.get("maxCostTier").and_then(Value::as_str);
    let has_verify_command = args
        .get("verifyCommand")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
        || args
            .get("verifyCommands")
            .and_then(Value::as_array)
            .is_some_and(|arr| !arr.is_empty());

    let mut paths = Vec::new();
    collect_string_list(args, "ownedFiles", &mut paths);
    collect_string_list(args, "focusFiles", &mut paths);
    collect_string_list(args, "referenceFiles", &mut paths);
    for nested_key in ["items", "tasks"] {
        if let Some(arr) = args.get(nested_key).and_then(Value::as_array) {
            for item in arr {
                collect_string_list(item, "ownedFiles", &mut paths);
                collect_string_list(item, "focusFiles", &mut paths);
                collect_string_list(item, "referenceFiles", &mut paths);
                if tool_name.eq_ignore_ascii_case("axon_dispatch_batch") {
                    let item_role = item.get("role").and_then(Value::as_str).or(role);
                    let item_tier = item
                        .get("maxCostTier")
                        .and_then(Value::as_str)
                        .or(max_cost_tier);
                    let item_verify = item
                        .get("verifyCommand")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty());
                    let mut item_paths = Vec::new();
                    collect_string_list(item, "ownedFiles", &mut item_paths);
                    collect_string_list(item, "focusFiles", &mut item_paths);
                    collect_string_list(item, "referenceFiles", &mut item_paths);
                    proj.check_tool_call(
                        tool_name,
                        item_role,
                        item_tier,
                        item_verify,
                        &item_paths,
                        None,
                    )
                    .map_err(|v| v.to_string())?;
                }
            }
        }
    }

    let mission_action = if tool_name.eq_ignore_ascii_case("axon_mission") {
        args.get("action").and_then(Value::as_str)
    } else {
        None
    };

    proj.check_tool_call(
        tool_name,
        role,
        max_cost_tier,
        has_verify_command,
        &paths,
        mission_action,
    )
    .map_err(|v| v.to_string())
}

/// Retire all swarms belonging to `parent_job_id` and cascade-cancel any active child jobs.
pub(super) fn cascade_retire_parent_swarms(
    state: &DaemonState,
    parent_job_id: &str,
    reason: &str,
    now_ms: u64,
) -> Vec<String> {
    let retired = state
        .swarms
        .retire_for_parent(parent_job_id, reason, now_ms);
    if retired.is_empty() {
        return retired;
    }
    let retired_set: BTreeSet<&str> = retired.iter().map(String::as_str).collect();
    let mut queued_children = Vec::new();
    let mut any_changed = false;
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        for job in jobs.map.values_mut() {
            if job.job_id == parent_job_id {
                continue;
            }
            let in_retired_swarm = job
                .swarm_id
                .as_deref()
                .is_some_and(|sid| retired_set.contains(sid));
            if !in_retired_swarm {
                continue;
            }
            match job.status {
                "queued" => {
                    job.cancel_flag.store(true, Ordering::Release);
                    job.blocking_state = Some(ServerBlockingState::Stopped);
                    job.blocking_reason = Some(format!("parent job {parent_job_id} {reason}"));
                    queued_children.push(job.job_id.clone());
                    any_changed = true;
                }
                "running" => {
                    job.cancel_flag.store(true, Ordering::Release);
                    job.cancel_requested_at_ms = Some(now_ms);
                    job.stage = "cancelling".to_string();
                    job.stage_changed_at_ms = now_ms;
                    job.last_activity_at_ms = now_ms;
                    job.blocking_state = Some(ServerBlockingState::Stopped);
                    job.blocking_reason = Some(format!("parent job {parent_job_id} {reason}"));
                    job.last_event = Some("父任务已终止，正在级联取消".into());
                    any_changed = true;
                }
                _ => {}
            }
        }
        if any_changed {
            state.job_events.notify_all();
        }
    }
    for child_id in queued_children {
        remove_from_queue(state, &child_id);
        finish_cancelled(state, &child_id);
    }
    if any_changed {
        state.scheduler().notify_all_waiters();
    }
    retired
}

/// Handle `POST /api/jobs/{id}/archive` (auth-guarded).
pub(super) fn handle_job_archive_impl(
    job_id: &str,
    headers: &HashMap<String, String>,
    state: &DaemonState,
) -> (u16, &'static str, Value) {
    if let Err(err) = check_ui_or_control_auth(headers, state) {
        return err;
    }
    let now = wall_now_ms();
    let mut was_queued = false;
    {
        let mut jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = jobs.map.get_mut(job_id) else {
            return (
                404,
                "Not Found",
                json!({"ok": false, "error": format!("unknown jobId `{job_id}`")}),
            );
        };
        job.archived = true;
        match job.status {
            "queued" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("archived by user".into());
                was_queued = true;
            }
            "running" => {
                job.cancel_flag.store(true, Ordering::Release);
                job.cancel_requested_at_ms = Some(now);
                job.stage = "cancelling".to_string();
                job.stage_changed_at_ms = now;
                job.last_activity_at_ms = now;
                job.blocking_state = Some(ServerBlockingState::Stopped);
                job.blocking_reason = Some("archived by user".into());
                job.last_event = Some("任务已归档，正在终止".into());
            }
            _ => {}
        }
        state.job_events.notify_all();
    }
    if was_queued {
        remove_from_queue(state, job_id);
        finish_cancelled(state, job_id);
        state.scheduler().notify_all_waiters();
    }
    let retired = cascade_retire_parent_swarms(state, job_id, "parent_archived", now);
    (
        200,
        "OK",
        json!({
            "ok": true,
            "jobId": job_id,
            "archived": true,
            "retiredSwarms": retired,
        }),
    )
}

pub(super) fn build_running_job_json(
    item: &super::jobs_api::ListJobItem,
    effective_status: &str,
    activity_state: &str,
    last_activity_ms: u64,
    elapsed_ms: u64,
    idle_ms: u64,
    touched_files: Vec<String>,
) -> Value {
    json!({
        "jobId": item.job_id,
        "role": item.role,
        "title": item.title,
        "status": effective_status,
        "stage": item.stage,
        "stageLabel": super::dispatch::stage_label_zh(&item.stage),
        "activityState": activity_state,
        "slotId": item.slot_id,
        "slotDisplayName": item.slot_display_name,
        "family": item.family,
        "model": item.model,
        "costTier": item.cost_tier,
        "backendKind": item.backend_kind,
        "enqueuedAtMs": item.enqueued_at_ms,
        "startedAtMs": item.started_at_ms,
        "queueWaitMs": item.queue_wait_ms,
        "stageChangedAtMs": item.stage_changed_at_ms,
        "lastActivityAtMs": last_activity_ms,
        "elapsedMs": elapsed_ms,
        "idleMs": idle_ms,
        "toolCalls": item.tool_calls,
        "lastToolName": item.last_tool_name,
        "streamBytes": item.stream_bytes,
        "heartbeatCount": item.heartbeat_count,
        "lastEvent": item.last_event,
        "ownedFiles": item.owned_files,
        "touchedFiles": touched_files,
        "blockingState": item.blocking_state,
        "blockingReason": item.blocking_reason,
        "archived": item.archived,
        "prefillElapsedMs": item.prefill_elapsed_ms,
        "estimatedContextTokens": item.estimated_context_tokens,
    })
}

pub(super) fn build_queued_job_json(
    item: &super::jobs_api::ListJobItem,
    queue_pos: Option<usize>,
    queued_ms: u64,
) -> Value {
    json!({
        "jobId": item.job_id,
        "role": item.role,
        "title": item.title,
        "status": "queued",
        "stage": item.stage,
        "stageLabel": super::dispatch::stage_label_zh(&item.stage),
        "activityState": "queued",
        "slotId": item.slot_id,
        "slotDisplayName": item.slot_display_name,
        "family": item.family,
        "model": item.model,
        "costTier": item.cost_tier,
        "backendKind": item.backend_kind,
        "enqueuedAtMs": item.enqueued_at_ms,
        "queuePosition": queue_pos,
        "queuedMs": queued_ms,
        "stageChangedAtMs": item.stage_changed_at_ms,
        "lastActivityAtMs": item.last_activity_at_ms,
        "lastEvent": item.last_event,
        "ownedFiles": item.owned_files,
        "blockingState": item.blocking_state,
        "blockingReason": item.blocking_reason,
        "archived": item.archived,
        "prefillElapsedMs": item.prefill_elapsed_ms,
        "estimatedContextTokens": item.estimated_context_tokens,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_security::{SandboxCleanupState, SandboxProbeReport};

    #[test]
    fn swarm_registry_retires_and_rejects_orphan_wakeup() {
        let reg = SwarmRetirementRegistry::default();
        let flag = Arc::new(AtomicBool::new(false));
        reg.register_swarm("parent_1", "swarm_a", Arc::clone(&flag))
            .unwrap();
        assert!(!reg.is_retired("swarm_a"));
        let retired = reg.retire_for_parent("parent_1", "parent_cancelled", 1000);
        assert_eq!(retired, vec!["swarm_a"]);
        assert!(flag.load(Ordering::Acquire));
        assert!(reg.is_retired("swarm_a"));
        let err = reg
            .register_swarm("parent_1", "swarm_a", Arc::new(AtomicBool::new(false)))
            .unwrap_err();
        assert!(err.contains("retired"));
    }

    #[test]
    fn sandbox_probe_blocks_failed_or_unknown_cleanup() {
        let unknown_cfg = DaemonHardeningConfig {
            restricted_scopes: Vec::new(),
            enforce_sandbox_probe: true,
            sandbox_probe_hook: Some(Arc::new(|| SandboxProbeReport {
                ok: true,
                cleanup_state: SandboxCleanupState::Unknown("cleanup uncertain".into()),
                probe_duration_ms: 5,
                reason: Some("cleanup uncertain".into()),
                cached: false,
            })),
        };
        assert!(check_pre_isolation_sandbox_probe(&unknown_cfg).is_err());

        let clean_cfg = DaemonHardeningConfig {
            restricted_scopes: Vec::new(),
            enforce_sandbox_probe: true,
            sandbox_probe_hook: Some(Arc::new(|| SandboxProbeReport {
                ok: true,
                cleanup_state: SandboxCleanupState::Clean,
                probe_duration_ms: 3,
                reason: None,
                cached: false,
            })),
        };
        assert!(check_pre_isolation_sandbox_probe(&clean_cfg).is_ok());
    }

    #[test]
    fn scope_projection_narrows_tools_and_blocks_disallowed_calls() {
        let scopes = vec![
            "readonly_only".to_string(),
            "no_paid_tier".to_string(),
            "no_verify_command".to_string(),
        ];
        let tools = vec![
            json!({
                "name": "axon_dispatch",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "role": {"type": "string", "enum": ["readonly", "writer"]},
                        "maxCostTier": {"type": "string", "enum": ["free_pool", "paid_low"]},
                        "verifyCommand": {"type": "string"}
                    }
                }
            }),
            json!({"name": "axon_apply_worktree", "inputSchema": {"type": "object"}}),
        ];
        let projected = apply_scope_projection_to_tools(tools, &scopes);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0]["name"], "axon_dispatch");
        assert_eq!(
            projected[0]["inputSchema"]["properties"]["role"]["enum"],
            json!(["readonly"])
        );
        assert_eq!(
            projected[0]["inputSchema"]["properties"]["maxCostTier"]["enum"],
            json!(["free_pool"])
        );
        assert!(
            projected[0]["inputSchema"]["properties"]
                .get("verifyCommand")
                .is_none()
        );
        assert!(preflight_mcp_args("axon_dispatch", &json!({"role": "writer"}), &scopes).is_err());
        assert!(
            preflight_mcp_args(
                "axon_dispatch",
                &json!({"role": "readonly", "maxCostTier": "free_pool"}),
                &scopes
            )
            .is_ok()
        );
    }
}
