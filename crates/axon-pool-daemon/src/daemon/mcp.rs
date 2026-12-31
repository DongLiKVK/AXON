use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use axon_pool_worktree::worktree::{apply_candidate_worktree, validate_owned_files};

use super::dispatch::tool_dispatch_arc;
use super::jobs_api::{JobSnapshot, slice_utf16, snapshot_job_for_json, wait_for_jobs};
use super::{DAEMON_MCP_INSTRUCTIONS, DaemonState};

#[path = "mcp_job_ops.rs"]
mod job_ops;
#[path = "mcp_status_verify.rs"]
mod status_verify;

const MCP_JOB_OPS_INSTRUCTIONS: &str = " Inspect retained writer diffs with `axon_read_diff` \
(optional `file`, UTF-16 `offset`/`limit`), cancel queued/running jobs or swarms idempotently \
with `axon_cancel` (`jobId` or `swarmId`), and clean up abandoned retained worktrees with \
`axon_discard_worktree`.";

fn effective_mcp_instructions() -> String {
    format!("{DAEMON_MCP_INSTRUCTIONS}{MCP_JOB_OPS_INSTRUCTIONS}")
}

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
                "instructions": effective_mcp_instructions()
            }
        }),
        "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": super::lifecycle::apply_scope_projection_to_tools(
                    daemon_tools_list(),
                    &state.hardening.restricted_scopes,
                )
            }
        }),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(rpc_error(&id, -32602, "Expected tool name"));
            };
            let args = params.get("arguments").unwrap_or(&Value::Null);
            let payload = if let Err(msg) =
                super::lifecycle::preflight_mcp_args(name, args, &state.hardening.restricted_scopes)
            {
                Err(msg)
            } else {
                match name {
                    "axon_status" => status_verify::tool_status(args, state),
                    "axon_dispatch" => tool_dispatch_arc(args, state),
                    "axon_dispatch_batch" => super::dispatch::tool_dispatch_batch(args, state),
                    "axon_job_status" => tool_job_status(args, state),
                    "axon_wait" => tool_wait(args, state),
                    "axon_read_output" => tool_read_output(args, state),
                    "axon_read_diff" => job_ops::tool_read_diff(args, state),
                    "axon_cancel" => job_ops::tool_cancel(args, state),
                    "axon_discard_worktree" => job_ops::tool_discard_worktree(args, state),
                    "axon_apply_worktree" => tool_apply_worktree(args, state),
                    "axon_retry" => super::retry::tool_retry(args, state),
                    "axon_apply_batch" => status_verify::tool_apply_batch(args, state),
                    "axon_mission" => super::mission_mcp::tool_mission(args, state),
                    "axon_mission_watch" => super::mission_mcp::tool_mission_watch(args, state),
                    _ => Err(format!("unknown tool `{name}`")),
                }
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

fn dispatch_tool_spec() -> Value {
    let mut input_schema = json!({
        "type": "object",
        "properties": {
            "workspaceKey": { "type": "string" },
            "prompt": { "type": "string", "minLength": 1 },
            "role": { "type": "string", "enum": ["readonly", "writer"], "default": "readonly" },
            "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"], "default": "free_pool" },
            "async": { "type": "boolean", "default": true },
            "taskKind": { "type": "string", "minLength": 1, "maxLength": 48, "description": "Optional semantic task kind (e.g. architect, debug, audit, review, summarize, fast) mapped to capability tier routing." },
            "minCapability": { "type": "string", "enum": ["light", "standard", "deep"], "description": "Optional explicit minimum semantic capability tier (overrides taskKind inference; respects slotId pins)." },
            "enableReadonlyTools": { "type": "boolean", "default": false, "description": "When role='readonly' and workspaceKey is set, run zero-worktree explorer mode exposing only read_file, search_text, and list_files (no edit_file/run_verify, tiered L0 redaction)." },
            "outputSchema": { "type": "object", "description": "Optional JSON Schema for role='readonly' responses; empty or schema-invalid JSON automatically rotates to another slot and retries once." },
            "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
            "referenceFiles": { "type": "array", "items": { "type": "string" }, "maxItems": 8, "description": "Optional read-only repo-relative files (supports optional path:start-end line slices) preloaded into context for readonly/writer dispatches without allowing edits; required when readonly CLI slots must inspect repository files (no disk tools)." },
            "isolation": { "type": "string", "enum": ["worktree"], "default": "worktree" },
            "keepWorktree": { "type": "boolean", "default": true },
            "model": { "type": "string" },
            "phaseTokenLimit": { "type": "integer", "minimum": 1 },
            "exactModel": { "type": "string", "description": "Require model equality and pin one matching free slot before dispatch." },
            "family": { "type": "string" },
            "slotId": { "type": "string", "minLength": 1, "description": "Optional exact endpoint or CLI slot ID pin; never overrides maxCostTier." },
            "maxTokens": { "type": "integer", "minimum": 1 },
            "minOutputTokens": { "type": "integer", "minimum": 1 },
            "allowTruncated": { "type": "boolean", "default": false },
            "timeoutMs": { "type": "integer", "minimum": 50, "maximum": 600000, "description": "Optional per-attempt execution timeout override in ms (50..=600000)." },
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
            },
            "overlayUncommitted": {
                "type": "boolean",
                "default": false,
                "description": "Allow writer dispatch over uncommitted/untracked ownedFiles by snapshotting them into the isolated worktree base (blocks referee-protected paths)."
            },
            "keepFailedWorktree": { "type": "boolean", "description": "Retain failed writer worktree snapshot for axon_retry (defaults to auto-retaining verify_failed and max_turns_exceeded)." },
            "contextSymbols": { "type": "array", "items": { "type": "string" }, "maxItems": 32, "description": "Optional Rust symbol names to auto-pack in the background (definition, caller signatures, minimal tests) into the prompt." },
            "contextBudgetBytes": { "type": "integer", "minimum": 256, "maximum": 65536, "default": 16384, "description": "Optional byte budget cap for auto-packed contextSymbols." },
            "race": { "type": "integer", "minimum": 1, "maximum": 3, "default": 1, "description": "Free-pool-only multi-family concurrent racing count (1..=3). Hard-rejected for any paid maxCostTier." },
            "hedgeAfterMs": { "type": "integer", "minimum": 0, "maximum": 300000, "description": "Optional tail-latency speculative hedging threshold in ms (0 disables; 50..=300000 enables early isolated hedge copy on an idle alternate slot; free_pool writers default to adaptive 90000ms)." },
            "swarmId": { "type": "string", "minLength": 1, "description": "Optional swarm identifier linking child jobs to a parent lifecycle; retired swarms are rejected." },
            "parentJobId": { "type": "string", "minLength": 1, "description": "Optional parent job ID whose cancellation or archival cascade-retires associated swarms." }
        },
        "required": ["prompt"]
    });
    if let Some(props) = input_schema["properties"].as_object_mut() {
        props.insert(
            "bestOfN".to_string(),
            json!({ "type": "integer", "minimum": 1, "maximum": 3, "default": 1, "description": "Bounded parallel writer Best-of-N (1..=3, requires verifyCommand; first verified worktree wins and cancels/cleans losers)." }),
        );
        props.insert(
            "bonStrategy".to_string(),
            json!({ "type": "string", "enum": ["first_pass", "verify_and_judge"], "default": "first_pass", "description": "Writer Best-of-N selection strategy (default first_pass; verify_and_judge runs S* comparative review when >=2 candidates pass verifyCommand)." }),
        );
    }
    json!({
        "name": "axon_dispatch",
        "description": "Offload multi-file investigation, independent review, or parallel analysis to free_pool (role='readonly', default async=true) to save lead quota. Note: role='readonly' slots (especially CLI readonly slots) have NO disk/file-reading tools by default; pass referenceFiles (supports path:start-end line slices) or contextSymbols, OR set enableReadonlyTools=true with workspaceKey for zero-worktree readonly explorer mode (read_file + search_text + list_files only). Optional taskKind/minCapability guide capability-tier routing, and readonly outputSchema enforces JSON validation with 1x automatic slot-rotation retry. Use role='writer' with isolation='worktree', keepWorktree=true, disjoint ownedFiles, precise contextSymbols, and a minimal single-crate verifyCommand only when writerEnabled is true (never auto-merges). Free-pool writers enable adaptive tail-latency hedging by default (override via hedgeAfterMs, 0 disables). Never send secrets, forbid worker recursion, and never exceed free_pool without explicit user approval.",
        "inputSchema": input_schema,
        "outputSchema": {
            "type": "object",
            "required": ["ok"],
            "properties": {
                "ok": { "type": "boolean" },
                "jobId": { "type": "string" },
                "status": { "type": "string" },
                "queuePosition": { "type": ["integer", "null"] },
                "warnings": { "type": "array", "items": { "type": "string" } },
                "readonlyDiskTools": { "type": "boolean" },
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
        status_verify::status_tool_spec(),
        dispatch_tool_spec(),
        super::dispatch::dispatch_batch_tool_spec(),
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
            "description": "Wait via Condvar wakeup (zero busy-polling) until any or all tracked async jobIds reach a terminal state (completed or failed) or timeoutMs elapses. Prefer mode=\"any\" (default) for rolling streaming pipelines — inspect each completed job's worktree.diffBrief, land verified slices with axon_apply_batch, and refill idle slots immediately instead of blocking on mode=\"all\".",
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
        job_ops::read_diff_tool_spec(),
        job_ops::cancel_tool_spec(),
        job_ops::discard_worktree_tool_spec(),
        status_verify::apply_worktree_tool_spec(),
        super::retry::retry_tool_spec(),
        status_verify::apply_batch_tool_spec(),
    ];
    tools.extend(super::mission_mcp::mission_tools_list());
    tools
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

    let (verify_cmds, verify_timeout_ms) = status_verify::collect_apply_verify_commands(args)?;
    let mut report = apply_candidate_worktree(
        &repo_root,
        Path::new(worktree_raw),
        &state.worktree_dir,
        &owned_files,
        expected_repo_head,
        cleanup_worktree,
    )
    .map_err(|e| e.to_string())?;
    let explicit_job_id = args.get("jobId").and_then(Value::as_str);
    let (verified, verify_status, verify_detail, verify_ms) =
        status_verify::run_post_apply_verification(
            &repo_root,
            &verify_cmds,
            verify_timeout_ms,
            &state.shutdown,
        );
    let verification_recorded = status_verify::record_apply_verification_feedback(
        state,
        worktree_raw,
        explicit_job_id,
        &verify_status,
        &verify_detail,
        (verify_ms > 0).then_some(verify_ms),
    );
    report.verified = verified;
    report.verify_status = verify_status;
    report.verify_detail = verify_detail;
    let mut val = serde_json::to_value(report).map_err(|e| e.to_string())?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert("verificationRecorded".into(), json!(verification_recorded));
    }
    Ok(val)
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
    let mut job_json = snapshot_job_for_json(state, snap);
    // Failed attempts (including empty/truncated output) may have no result.
    // Use the job-scoped ledger, never add the final receipt to its own total.
    if matches!(
        job_json["status"].as_str(),
        Some("completed" | "failed" | "cancelled")
    ) && let Ok(cost) = state
        .scheduler()
        .summarize_logical_task_cost(&format!("ltask_{job_id}"))
        && cost.total_attempts > 0
        && (cost.total_attempts > 1 || !job_json["result"]["usage"].is_object())
        && cost.total_tokens > 0
    {
        job_json["usage"] = json!({"totalTokens": cost.total_tokens, "usageKnown": true});
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_tools_list_includes_control_closure_tools_with_schemas() {
        let tools = daemon_tools_list();
        for expected in ["axon_read_diff", "axon_cancel", "axon_discard_worktree"] {
            let tool = tools
                .iter()
                .find(|t| t["name"] == expected)
                .unwrap_or_else(|| panic!("missing tool `{expected}`"));
            assert!(!tool["description"].as_str().unwrap_or("").is_empty());
            assert_eq!(tool["inputSchema"]["type"], "object");
            assert_eq!(tool["outputSchema"]["type"], "object");
            assert!(
                !tool["outputSchema"]["required"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
            assert!(tool["outputSchema"].get("additionalProperties").is_none());
            assert!(tool["annotations"].is_object());
        }
    }

    #[test]
    fn mcp_instructions_and_status_schema_document_new_controls() {
        let instructions = effective_mcp_instructions();
        for kw in [
            "axon_status",
            "axon_read_diff",
            "axon_cancel",
            "axon_discard_worktree",
        ] {
            assert!(instructions.contains(kw), "missing `{kw}` in instructions");
        }
        let schema = status_verify::daemon_status_output_schema();
        assert_eq!(
            schema["properties"]["pool"]["properties"]["summary"]["properties"]["writerEnabled"]["type"],
            "boolean"
        );
    }

    #[test]
    fn mcp_job_ops_rejects_invalid_cancel_and_diff_filter_args() {
        assert!(job_ops::parse_cancel_target(&json!({})).is_err());
        assert!(job_ops::parse_cancel_target(&json!({"jobId": "j1", "swarmId": "s1"})).is_err());
        assert!(matches!(
            job_ops::parse_cancel_target(&json!({"jobId": "j1"})),
            Ok(job_ops::CancelTarget::Job("j1"))
        ));
        assert!(matches!(
            job_ops::parse_cancel_target(&json!({"swarmId": "s1"})),
            Ok(job_ops::CancelTarget::Swarm("s1"))
        ));

        assert!(job_ops::parse_diff_file_filter(&json!({"file": "../etc/passwd"})).is_err());
        assert!(job_ops::parse_diff_file_filter(&json!({"file": "/abs/path.rs"})).is_err());
        assert_eq!(
            job_ops::parse_diff_file_filter(&json!({"file": "src/lib.rs"})).unwrap(),
            Some("src/lib.rs".into())
        );
    }
}
