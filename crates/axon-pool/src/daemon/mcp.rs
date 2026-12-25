use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::scheduler::wall_now_ms;
use crate::worktree::{apply_candidate_worktree, validate_owned_files};

use super::dispatch::tool_dispatch_arc;
use super::jobs_api::{JobSnapshot, slice_utf16, snapshot_job_for_json, wait_for_jobs};
use super::{DAEMON_MCP_INSTRUCTIONS, DaemonState};

pub(super) fn handle_mcp_request(body: &[u8], state: &Arc<DaemonState>) -> Option<Value> {
    let req: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(_) => return Some(rpc_error(&Value::Null, -32700, "Parse error")),
    };
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        return Some(rpc_error(&id, -32600, "Missing method"));
    };
    if req.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        return Some(rpc_error(&id, -32600, "Invalid JSON-RPC request"));
    }
    // JSON-RPC 2.0 notifications omit `id` and receive HTTP 202 Accepted with an empty body.
    let id = req.get("id").cloned()?;
    let params = req.get("params").unwrap_or(&Value::Null);
    let resp = match method {
        "initialize" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": params.get("protocolVersion").and_then(Value::as_str).unwrap_or("2025-11-25"),
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "axon-pool-daemon", "version": env!("CARGO_PKG_VERSION") },
                "instructions": DAEMON_MCP_INSTRUCTIONS
            }
        }),
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "tools": daemon_tools_list() }
        }),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(&id, -32602, "Expected tool name"));
            };
            let args = params.get("arguments").unwrap_or(&Value::Null);
            let payload = match name {
                "axon_status" => tool_status(state),
                "axon_dispatch" => tool_dispatch_arc(args, state),
                "axon_job_status" => tool_job_status(args, state),
                "axon_wait" => tool_wait(args, state),
                "axon_read_output" => tool_read_output(args, state),
                "axon_apply_worktree" => tool_apply_worktree(args, state),
                "axon_mission" => super::mission_mcp::tool_mission(args, state),
                "axon_mission_watch" => super::mission_mcp::tool_mission_watch(args, state),
                _ => Err(format!("unknown tool `{name}`")),
            };
            let (is_error, json_val) = match payload {
                Ok(v) => (false, v),
                Err(msg) => (true, json!({"ok": false, "error": msg})),
            };
            let mut result = json!({
                "isError": is_error,
                "content": [{
                    "type": "text",
                    "text": serde_json::to_string(&json_val).unwrap_or_else(|_| r#"{"ok":false}"#.into())
                }]
            });
            if !is_error && json_val.is_object() {
                result["structuredContent"] = json_val;
            }
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            })
        }
        _ => rpc_error(&id, -32601, "Method not found"),
    };
    Some(resp)
}

fn daemon_job_snapshot_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["jobId", "status"],
        "properties": {
            "jobId": { "type": "string" },
            "status": {
                "type": "string",
                "enum": ["queued", "running", "completed", "failed"]
            },
            "queuePosition": { "type": ["integer", "null"] },
            "queuedMs": { "type": "integer" },
            "queueWaitMs": { "type": "integer" },
            "result": { "type": ["object", "null"] },
            "error": { "type": "string" }
        }
    })
}

fn daemon_status_output_schema() -> Value {
    json!({
        "type": "object",
        "required": ["ok", "pool"],
        "properties": {
            "ok": { "type": "boolean" },
            "pool": {
                "type": "object",
                "required": ["mode", "summary", "endpoints", "cliAccounts", "ledger"],
                "properties": {
                    "mode": { "type": "string" },
                    "summary": {
                        "type": "object",
                        "properties": {
                            "readyForDispatch": { "type": "boolean" },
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
                    "hostGuard": { "type": ["object", "null"] },
                    "endpoints": { "type": "array" },
                    "cliAccounts": { "type": "array" },
                    "ledger": { "type": "object" }
                }
            }
        }
    })
}

fn dispatch_tool_spec() -> Value {
    json!({
        "name": "axon_dispatch",
        "description": "Offload multi-file investigation, independent review, or parallel analysis to free_pool (role='readonly', default async=true) to save lead quota; use role='writer' with isolation='worktree', keepWorktree=true, and disjoint ownedFiles only when writerEnabled is true (never auto-merges). Never send secrets, forbid worker recursion, and never exceed free_pool without explicit user approval.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "workspaceKey": { "type": "string" },
                "prompt": { "type": "string", "minLength": 1 },
                "role": { "type": "string", "enum": ["readonly", "writer"], "default": "readonly" },
                "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"], "default": "free_pool" },
                "async": { "type": "boolean", "default": true },
                "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                "isolation": { "type": "string", "enum": ["worktree"], "default": "worktree" },
                "keepWorktree": { "type": "boolean", "default": true },
                "model": { "type": "string" },
                "family": { "type": "string" },
                "slotId": { "type": "string", "minLength": 1, "description": "Optional exact endpoint or CLI slot ID pin; never overrides maxCostTier." },
                "maxTokens": { "type": "integer", "minimum": 1 },
                "minOutputTokens": { "type": "integer", "minimum": 1 },
                "allowTruncated": { "type": "boolean", "default": false },
                "excludeSlots": { "type": "array", "items": { "type": "string" } },
                "excludeModels": { "type": "array", "items": { "type": "string" } },
                "excludeFamilies": { "type": "array", "items": { "type": "string" } },
                "verifyCommand": {
                    "type": "string",
                    "description": "Optional trusted shell command run by run_verify inside the isolated writer worktree (validated by L0 command guard)."
                },
                "maxTurns": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 32,
                    "description": "Optional maximum tool-calling turns for HTTP writers."
                }
            },
            "required": ["prompt"]
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok"],
            "properties": {
                "ok": { "type": "boolean" },
                "jobId": { "type": "string" },
                "status": { "type": "string" },
                "queuePosition": { "type": ["integer", "null"] },
                "job": daemon_job_snapshot_output_schema()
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

fn daemon_tools_list() -> Vec<Value> {
    let mut tools = vec![
        json!({
            "name": "axon_status",
            "description": "Inspect pure-Rust compute pool readiness, available free_pool slots, and writerEnabled status. Call first (read-only, no extra prompts) before dispatching work.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspaceKey": { "type": "string", "description": "Optional workspace root path." }
                }
            },
            "outputSchema": daemon_status_output_schema(),
            "annotations": { "readOnlyHint": true, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false }
        }),
        dispatch_tool_spec(),
        json!({
            "name": "axon_job_status",
            "description": "Poll an async pool job receipt by jobId until a terminal state. Reject empty receipts and independently verify results before accepting.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "jobId": { "type": "string", "minLength": 1 }
                },
                "required": ["jobId"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "job"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "job": daemon_job_snapshot_output_schema()
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_wait",
            "description": "Wait via Condvar wakeup (zero busy-polling) until any or all tracked async jobIds reach a terminal state (completed or failed) or timeoutMs elapses. Returns ready, pending, and unknown job snapshots in the same schema as axon_job_status.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "required": ["jobIds"],
                "properties": {
                    "jobIds": {
                        "type": "array",
                        "items": { "type": "string", "minLength": 1 },
                        "minItems": 1,
                        "maxItems": 32
                    },
                    "mode": { "type": "string", "enum": ["any", "all"], "default": "any" },
                    "timeoutMs": { "type": "integer", "minimum": 0, "maximum": 600000, "default": 30000 }
                }
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "mode", "timedOut", "shuttingDown", "waitedMs", "ready", "pending", "unknown"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "mode": { "type": "string", "enum": ["any", "all"] },
                    "timedOut": { "type": "boolean" },
                    "shuttingDown": { "type": "boolean" },
                    "waitedMs": { "type": "integer" },
                    "ready": { "type": "array", "items": daemon_job_snapshot_output_schema() },
                    "pending": { "type": "array", "items": daemon_job_snapshot_output_schema() },
                    "unknown": { "type": "array", "items": { "type": "string" } }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_read_output",
            "description": "Read a UTF-16 paginated full output handle when an axon_job_status result is truncated.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "handle": { "type": "string", "minLength": 1 },
                    "offset": { "type": "integer", "minimum": 0, "default": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 65536, "default": 16000 }
                },
                "required": ["handle"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "handle", "offset", "totalChars", "hasMore", "nextOffset", "chunk"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "handle": { "type": "string" },
                    "offset": { "type": "integer" },
                    "totalChars": { "type": "integer" },
                    "hasMore": { "type": "boolean" },
                    "nextOffset": { "type": ["integer", "null"] },
                    "chunk": { "type": "string" }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        }),
        json!({
            "name": "axon_apply_worktree",
            "description": "Apply verified candidate edits from a retained isolated writer worktree back into workspaceKey (confined to daemon worktree dir, ownedFiles-scoped, dirty-tree guarded, optional expectedRepoHead check). Always returns verified:false.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspaceKey": { "type": "string", "minLength": 1 },
                    "worktreePath": { "type": "string", "minLength": 1 },
                    "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
                    "expectedRepoHead": { "type": "string", "minLength": 7 },
                    "cleanupWorktree": { "type": "boolean", "default": true }
                },
                "required": ["workspaceKey", "worktreePath", "ownedFiles"]
            },
            "outputSchema": {
                "type": "object",
                "required": ["ok", "workspaceKey", "worktreePath", "repoHead", "appliedFiles", "deletedFiles", "cleanedUp", "verified"],
                "properties": {
                    "ok": { "type": "boolean" },
                    "workspaceKey": { "type": "string" },
                    "worktreePath": { "type": "string" },
                    "repoHead": { "type": "string" },
                    "appliedFiles": { "type": "array", "items": { "type": "string" } },
                    "deletedFiles": { "type": "array", "items": { "type": "string" } },
                    "cleanedUp": { "type": "boolean" },
                    "verified": { "type": "boolean" }
                }
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false }
        }),
    ];
    tools.extend(super::mission_mcp::mission_tools_list());
    tools
}

fn tool_status(state: &DaemonState) -> Result<Value, String> {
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
    Ok(json!({
        "ok": true,
        "pool": {
            "mode": "rust_daemon",
            "summary": {
                "readyForDispatch": ready,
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
            },
            "hostGuard": pool.host_guard,
            "endpoints": pool.endpoints,
            "cliAccounts": pool.cli_accounts,
            "ledger": pool.ledger,
        }
    }))
}
fn tool_apply_worktree(args: &Value, state: &DaemonState) -> Result<Value, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let workspace_raw = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "axon_apply_worktree requires workspaceKey".to_string())?;
    let worktree_raw = args
        .get("worktreePath")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "axon_apply_worktree requires worktreePath".to_string())?;
    let owned_raw: Vec<String> = args
        .get("ownedFiles")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let owned_files = validate_owned_files(&owned_raw).map_err(|e| e.to_string())?;
    let expected_repo_head = args
        .get("expectedRepoHead")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let cleanup_worktree = args
        .get("cleanupWorktree")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    let repo_root = Path::new(workspace_raw)
        .canonicalize()
        .map_err(|_| "cannot resolve workspaceKey".to_string())?;
    {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.has_active_overlap(&repo_root, &owned_files) {
            return Err("ownedFiles overlap with an active writer job".into());
        }
    }

    let report = apply_candidate_worktree(
        &repo_root,
        Path::new(worktree_raw),
        &state.worktree_dir,
        &owned_files,
        expected_repo_head,
        cleanup_worktree,
    )
    .map_err(|e| e.to_string())?;
    serde_json::to_value(report).map_err(|e| e.to_string())
}
fn tool_wait(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let raw_items = args
        .get("jobIds")
        .and_then(Value::as_array)
        .ok_or_else(|| "missing or invalid `jobIds` (expected array of strings)".to_string())?;
    let mut raw_ids = Vec::with_capacity(raw_items.len());
    for item in raw_items {
        let Some(id) = item.as_str() else {
            return Err("invalid `jobIds` item (expected string)".to_string());
        };
        raw_ids.push(id.to_string());
    }

    let mode = match args.get("mode") {
        None => "any",
        Some(v) => match v.as_str() {
            Some("any") => "any",
            Some("all") => "all",
            Some(other) => {
                return Err(format!("invalid mode `{other}` (expected `any` or `all`)"));
            }
            None => {
                return Err("invalid `mode` (expected `any` or `all`)".to_string());
            }
        },
    };

    let timeout_ms = match args.get("timeoutMs") {
        None => 30_000u64,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| "invalid `timeoutMs` (expected non-negative integer)".to_string())?
            .min(600_000),
    };

    wait_for_jobs(state, &raw_ids, mode, timeout_ms)
}

pub(super) fn tool_job_status(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let job_id = args
        .get("jobId")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing jobId".to_string())?;
    let snap = {
        let jobs = state.jobs.lock().unwrap_or_else(|e| e.into_inner());
        let job = jobs
            .map
            .get(job_id)
            .ok_or_else(|| format!("unknown jobId `{job_id}`"))?;
        JobSnapshot::from_job(job)
    };
    let job_json = snapshot_job_for_json(state, snap);
    Ok(json!({
        "ok": true,
        "job": job_json,
    }))
}

fn tool_read_output(args: &Value, state: &DaemonState) -> Result<Value, String> {
    let handle = args
        .get("handle")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing handle".to_string())?;
    let offset = args.get("offset").and_then(Value::as_u64).unwrap_or(0);
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(16_000)
        .clamp(1, 65_536);
    let text = state
        .outputs
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(handle)
        .ok_or_else(|| format!("unknown output handle `{handle}`"))?;
    let (chunk, total_chars, has_more, next_offset) =
        slice_utf16(&text, offset, limit).map_err(|e| e.to_string())?;
    Ok(json!({
        "ok": true,
        "handle": handle,
        "offset": offset,
        "totalChars": total_chars,
        "hasMore": has_more,
        "nextOffset": next_offset,
        "chunk": chunk,
    }))
}
fn rpc_error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}
