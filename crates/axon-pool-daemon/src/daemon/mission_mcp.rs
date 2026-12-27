use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use axon_pool_scheduler::mission::{ApprovalChoice, MissionAction, SteerMode};
use axon_pool_scheduler::mission_exec::{self, MissionRunInput, MissionRuntime};

use super::DaemonState;

const DEFAULT_WATCH_TIMEOUT_MS: u64 = 30_000;
const MAX_WATCH_TIMEOUT_MS: u64 = 120_000;

pub(super) fn mission_tools_list() -> Vec<Value> {
    vec![mission_tool_spec(), mission_watch_tool_spec()]
}

fn mission_watch_output_schema() -> Value {
    json!({
        "type": "object",
        "required": [
            "ok", "missionId", "state", "phase", "progressPct",
            "stageSummary", "summary", "changedFiles", "taskTraces"
        ],
        "properties": {
            "ok": { "type": "boolean" },
            "missionId": { "type": "string" },
            "state": { "type": "string", "enum": ["running", "needs_action", "terminal"] },
            "phase": { "type": "string" },
            "progressPct": { "type": "integer" },
            "stageSummary": { "type": "string" },
            "needsAction": { "type": ["object", "null"] },
            "outcome": { "type": ["string", "null"] },
            "summary": { "type": "string" },
            "verificationLevel": { "type": ["string", "null"] },
            "changedFiles": { "type": "array", "items": { "type": "string" } },
            "landingRef": { "type": ["string", "null"] },
            "undoCommand": { "type": ["string", "null"] },
            "taskTraces": { "type": "array" }
        }
    })
}

fn mission_tool_spec() -> Value {
    json!({
        "name": "axon_mission",
        "description": "Control Axon v4.1 missions (run, steer, pause, resume, rework, undo, cancel). Requires sessionId; use axon_mission_watch to await needs_action or terminal states.",
        "inputSchema": {
            "type": "object",
            "required": ["sessionId"],
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["run", "steer", "pause", "resume", "rework", "undo", "cancel"],
                    "default": "run"
                },
                "sessionId": { "type": "string", "minLength": 1 },
                "workspaceKey": { "type": "string" },
                "prompt": { "type": "string" },
                "focusFiles": {
                    "type": "array",
                    "items": { "type": "string" },
                    "maxItems": 32
                },
                "verifyCommand": { "type": "string" },
                "isHighRisk": { "type": "boolean", "default": false },
                "skipSyncMap": { "type": "boolean", "default": false },
                "maxCostTier": { "type": "string", "enum": ["free_pool", "paid_low", "paid_mid", "paid_high"] },
                "missionId": { "type": "string", "minLength": 1 },
                "steerMode": {
                    "type": "string",
                    "enum": ["amend", "restart"],
                    "default": "amend"
                },
                "approval": { "type": "string", "enum": ["once", "today", "deny"] },
                "clarificationReply": { "type": "string" }
            }
        },
        "outputSchema": {
            "type": "object",
            "required": ["ok"],
            "properties": {
                "ok": { "type": "boolean" },
                "missionId": { "type": "string" },
                "state": { "type": "string" },
                "phase": { "type": "string" }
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

fn mission_watch_tool_spec() -> Value {
    json!({
        "name": "axon_mission_watch",
        "description": "Wait via Condvar wakeup until a mission reaches needs_action, a terminal phase, or timeoutMs elapses.",
        "inputSchema": {
            "type": "object",
            "required": ["missionId"],
            "properties": {
                "missionId": { "type": "string", "minLength": 1 },
                "sessionId": { "type": "string" },
                "timeoutMs": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": MAX_WATCH_TIMEOUT_MS,
                    "default": DEFAULT_WATCH_TIMEOUT_MS
                }
            }
        },
        "outputSchema": mission_watch_output_schema(),
        "annotations": {
            "readOnlyHint": true,
            "destructiveHint": false,
            "idempotentHint": true,
            "openWorldHint": false
        }
    })
}

fn required_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("axon_mission requires non-empty `{key}`"))
}

fn optional_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn parse_focus_files(args: &Value) -> Result<Vec<String>, String> {
    let Some(val) = args.get("focusFiles") else {
        return Ok(Vec::new());
    };
    if val.is_null() {
        return Ok(Vec::new());
    }
    let arr = val
        .as_array()
        .ok_or_else(|| "invalid `focusFiles` (expected array of strings)".to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| "invalid `focusFiles` entry (expected string)".to_string())?;
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_string());
        }
    }
    Ok(out)
}

fn parse_action(args: &Value) -> Result<MissionAction, String> {
    match args.get("action") {
        None | Some(Value::Null) => Ok(MissionAction::Run),
        Some(v) => v.as_str().and_then(MissionAction::parse).ok_or_else(|| {
            "invalid `action` (expected run|steer|pause|resume|rework|undo|cancel)".into()
        }),
    }
}

fn parse_steer_mode(args: &Value) -> Result<SteerMode, String> {
    match args.get("steerMode") {
        None | Some(Value::Null) => Ok(SteerMode::Amend),
        Some(v) => v
            .as_str()
            .and_then(SteerMode::parse)
            .ok_or_else(|| "invalid `steerMode` (expected amend|restart)".into()),
    }
}

fn parse_approval(args: &Value) -> Result<Option<ApprovalChoice>, String> {
    match args.get("approval") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .and_then(ApprovalChoice::parse)
            .map(Some)
            .ok_or_else(|| "invalid `approval` (expected once|today|deny)".into()),
    }
}

fn parse_max_cost_tier(
    args: &Value,
) -> Result<Option<axon_pool_transport::config::CostTier>, String> {
    match args.get("maxCostTier") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .and_then(axon_pool_transport::config::CostTier::parse)
            .map(Some)
            .ok_or_else(|| {
                "invalid `maxCostTier` (expected free_pool|paid_low|paid_mid|paid_high)".into()
            }),
    }
}

pub(super) fn tool_mission(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
    let action = parse_action(args)?;
    let session_id = required_str(args, "sessionId")?;
    let scheduler = state.scheduler();
    let rt = MissionRuntime {
        scheduler: &scheduler,
        missions: &state.missions,
        build_cache: &state.build_cache,
        merge_queues: &state.merge_queues,
        worktree_dir: &state.worktree_dir,
        daemon_epoch: &state.daemon_epoch,
        writer_enabled: state.writer_enabled,
    };

    match action {
        MissionAction::Run => {
            let input = MissionRunInput {
                session_id: session_id.to_string(),
                workspace_key: required_str(args, "workspaceKey")?.to_string(),
                prompt: required_str(args, "prompt")?.to_string(),
                focus_files: parse_focus_files(args)?,
                verify_command: optional_str(args, "verifyCommand").map(str::to_string),
                is_high_risk: args
                    .get("isHighRisk")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                skip_sync_map: args
                    .get("skipSyncMap")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                max_cost_tier: parse_max_cost_tier(args)?,
            };
            mission_exec::start_mission(&rt, input)
        }
        MissionAction::Steer => {
            let mission_id = required_str(args, "missionId")?;
            let prompt = required_str(args, "prompt")?;
            let mode = parse_steer_mode(args)?;
            mission_exec::steer_mission(&rt, mission_id, session_id, prompt, mode)
        }
        MissionAction::Pause => {
            let mission_id = required_str(args, "missionId")?;
            mission_exec::pause_mission(&rt, mission_id, session_id)
        }
        MissionAction::Resume => {
            let mission_id = required_str(args, "missionId")?;
            let approval = parse_approval(args)?;
            let reply = optional_str(args, "clarificationReply");
            mission_exec::resume_mission(&rt, mission_id, session_id, approval, reply)
        }
        MissionAction::Rework => {
            let mission_id = required_str(args, "missionId")?;
            let prompt = optional_str(args, "prompt");
            mission_exec::rework_mission(&rt, mission_id, session_id, prompt)
        }
        MissionAction::Undo => {
            let mission_id = required_str(args, "missionId")?;
            mission_exec::undo_mission(&rt, mission_id, session_id)
        }
        MissionAction::Cancel => {
            let mission_id = required_str(args, "missionId")?;
            mission_exec::cancel_mission(&rt, mission_id, session_id)
        }
    }
}

pub(super) fn tool_mission_watch(args: &Value, state: &Arc<DaemonState>) -> Result<Value, String> {
    let mission_id = args
        .get("missionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "axon_mission_watch requires non-empty `missionId`".to_string())?;
    let _session_id = optional_str(args, "sessionId");
    let timeout_ms = match args.get("timeoutMs") {
        None | Some(Value::Null) => DEFAULT_WATCH_TIMEOUT_MS,
        Some(v) => v
            .as_u64()
            .ok_or_else(|| "invalid `timeoutMs` (expected non-negative integer)".to_string())?
            .clamp(0, MAX_WATCH_TIMEOUT_MS),
    };

    let resp = state
        .missions
        .watch_mission(mission_id, Duration::from_millis(timeout_ms))
        .ok_or_else(|| format!("unknown missionId `{mission_id}`"))?;
    let mut val = serde_json::to_value(&resp).map_err(|e| e.to_string())?;
    if let Some(obj) = val.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
    }
    Ok(val)
}
