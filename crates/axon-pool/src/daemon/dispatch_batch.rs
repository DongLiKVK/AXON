//! Batch fan-out (`axon_dispatch_batch`) sharing workspace/swarm/tier defaults across tasks.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::super::DaemonState;
use super::tool_dispatch_arc;

const MAX_BATCH_TASKS: usize = 32;

const SHARED_DEFAULT_KEYS: &[&str] = &[
    "workspaceKey",
    "swarmId",
    "parentJobId",
    "maxCostTier",
    "role",
    "taskKind",
    "minCapability",
    "keepWorktree",
    "keepFailedWorktree",
    "overlayUncommitted",
    "timeoutMs",
    "hedgeAfterMs",
    "maxTurns",
];

fn batch_task_item_schema() -> Value {
    json!({
        "type": "object",
        "required": ["prompt"],
        "properties": {
            "label": { "type": "string" },
            "prompt": { "type": "string", "minLength": 1 },
            "role": { "type": "string", "enum": ["readonly", "writer"] },
            "ownedFiles": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 32 },
            "referenceFiles": { "type": "array", "items": { "type": "string" }, "maxItems": 8 },
            "contextSymbols": { "type": "array", "items": { "type": "string" }, "maxItems": 32 },
            "verifyCommand": { "type": "string" },
            "outputSchema": { "type": "object" },
            "enableReadonlyTools": { "type": "boolean" },
            "taskKind": { "type": "string" },
            "minCapability": { "type": "string", "enum": ["light", "standard", "deep"] }
        }
    })
}

pub(in crate::daemon) fn dispatch_batch_tool_spec() -> Value {
    let tasks_schema = json!({
        "type": "array",
        "minItems": 1,
        "maxItems": MAX_BATCH_TASKS,
        "items": batch_task_item_schema()
    });
    json!({
        "name": "axon_dispatch_batch",
        "description": "Fan out 1..=32 independent tasks in one call sharing workspaceKey/swarmId/maxCostTier/role defaults. Returns all dispatched jobIds so callers can immediately drive axon_wait(mode='any'), axon_read_diff, axon_retry(allowCompleted=true), and axon_apply_batch.",
        "inputSchema": {
            "type": "object",
            "required": ["tasks"],
            "properties": {
                "workspaceKey": { "type": "string" },
                "swarmId": { "type": "string", "minLength": 1 },
                "parentJobId": { "type": "string", "minLength": 1 },
                "role": { "type": "string", "enum": ["readonly", "writer"], "default": "readonly" },
                "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"], "default": "free_pool" },
                "async": { "type": "boolean", "default": true },
                "taskKind": { "type": "string", "minLength": 1, "maxLength": 48 },
                "minCapability": { "type": "string", "enum": ["light", "standard", "deep"] },
                "enableReadonlyTools": { "type": "boolean", "default": false },
                "keepWorktree": { "type": "boolean", "default": true },
                "keepFailedWorktree": { "type": "boolean" },
                "overlayUncommitted": { "type": "boolean", "default": false },
                "timeoutMs": { "type": "integer", "minimum": 50, "maximum": 600000 },
                "hedgeAfterMs": { "type": "integer", "minimum": 0, "maximum": 300000 },
                "maxTurns": { "type": "integer", "minimum": 1, "maximum": 32 },
                "tasks": tasks_schema
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok", "total", "dispatchedCount", "failedCount", "jobIds", "results"],
            "properties": {
                "ok": { "type": "boolean" },
                "total": { "type": "integer" },
                "dispatchedCount": { "type": "integer" },
                "failedCount": { "type": "integer" },
                "jobIds": { "type": "array", "items": { "type": "string" } },
                "results": { "type": "array", "items": { "type": "object" } }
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

fn merge_task_args(shared: &Map<String, Value>, item: &Map<String, Value>) -> Value {
    let mut merged = item.clone();
    for key in SHARED_DEFAULT_KEYS {
        if !merged.contains_key(*key)
            && let Some(val) = shared.get(*key)
        {
            merged.insert((*key).to_string(), val.clone());
        }
    }
    if !merged.contains_key("async") {
        let default_async = shared.get("async").and_then(Value::as_bool).unwrap_or(true);
        merged.insert("async".to_string(), Value::Bool(default_async));
    }
    let effective_role = merged
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("readonly")
        .to_ascii_lowercase();
    if effective_role == "readonly"
        && !merged.contains_key("enableReadonlyTools")
        && let Some(val) = shared.get("enableReadonlyTools")
    {
        merged.insert("enableReadonlyTools".to_string(), val.clone());
    }
    merged.remove("label");
    Value::Object(merged)
}

pub(in crate::daemon) fn tool_dispatch_batch(
    args: &Value,
    state: &Arc<DaemonState>,
) -> Result<Value, String> {
    let Some(shared) = args.as_object() else {
        return Err("axon_dispatch_batch expects a JSON object".into());
    };
    let Some(tasks) = shared.get("tasks").and_then(Value::as_array) else {
        return Err("axon_dispatch_batch requires non-empty `tasks` array".into());
    };
    if tasks.is_empty() || tasks.len() > MAX_BATCH_TASKS {
        return Err(format!(
            "axon_dispatch_batch `tasks` must contain 1..={MAX_BATCH_TASKS} items"
        ));
    }
    if let Some(sid) = shared
        .get("swarmId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && state.swarms.is_retired(sid)
    {
        return Err(format!("swarm `{sid}` is retired; refusing orphan wakeup"));
    }

    let mut job_ids: Vec<String> = Vec::new();
    let mut results: Vec<Value> = Vec::with_capacity(tasks.len());
    let mut dispatched_count = 0usize;
    let mut failed_count = 0usize;

    for (index, item_val) in tasks.iter().enumerate() {
        let Some(item_obj) = item_val.as_object() else {
            failed_count += 1;
            results.push(json!({
                "index": index,
                "ok": false,
                "error": "task entry must be a JSON object"
            }));
            continue;
        };
        let label = item_obj.get("label").and_then(Value::as_str);
        let merged = merge_task_args(shared, item_obj);
        match tool_dispatch_arc(&merged, state) {
            Ok(resp) => {
                dispatched_count += 1;
                let jid = resp
                    .get("jobId")
                    .or_else(|| resp.pointer("/job/jobId"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(ref id) = jid {
                    job_ids.push(id.clone());
                }
                let mut entry = json!({
                    "index": index,
                    "ok": true,
                    "jobId": jid,
                    "status": resp.get("status").or_else(|| resp.pointer("/job/status")),
                });
                if let Some(l) = label {
                    entry["label"] = json!(l);
                }
                if let Some(pos) = resp.get("queuePosition") {
                    entry["queuePosition"] = pos.clone();
                }
                if let Some(w) = resp.get("warnings") {
                    entry["warnings"] = w.clone();
                }
                results.push(entry);
            }
            Err(err) => {
                failed_count += 1;
                let mut entry = json!({
                    "index": index,
                    "ok": false,
                    "error": err
                });
                if let Some(l) = label {
                    entry["label"] = json!(l);
                }
                results.push(entry);
            }
        }
    }

    Ok(json!({
        "ok": dispatched_count > 0,
        "total": tasks.len(),
        "dispatchedCount": dispatched_count,
        "failedCount": failed_count,
        "jobIds": job_ids,
        "results": results
    }))
}
