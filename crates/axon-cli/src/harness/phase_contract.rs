#![allow(dead_code)]
//! Strict raw-JSON contract negotiation and upstream metadata validation for `axon_phase`.

use super::session_bind::{
    PhaseBindingCheck, SessionBinding, is_lower_hex_commit, validate_project_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, fmt};

const ROOT_OVERRIDE_FIELDS: &[&str] = &[
    "workspaceKey", "repoRoot", "cwd", "worktreePath", "workspace", "root",
];
const FORBIDDEN_FIELDS: &[&str] = &[
    "allowRecursion", "recursion", "autoMerge", "networkAccess", "paidTier",
    "allowPaid", "fallbackToDispatch",
];
const UPSTREAM_META_FIELDS: &[&str] = &[
    "project", "goalId", "runId", "attemptId", "epoch", "expectedHead",
    "idempotencyKey", "expiresAt", "async", "executionSource",
];
const TASKS_ALLOWED_FIELDS: &[&str] = &[
    "tasks", "maxCostTier", "maxRetries", "stopConditions", "maxTotalTokens",
    "phaseId", "requireHardTokenCap", "retryDeadlineMs",
];
const TASK_ITEM_ALLOWED_FIELDS: &[&str] = &[
    "taskId", "prompt", "dependsOn", "role", "ownedFiles", "files", "query",
    "costTier", "maxRetries", "model", "reviewDistinctFrom", "requireDistinctFamily",
    "compactReceipt",
];
const PLAN_ALLOWED_FIELDS: &[&str] = &[
    "mode", "goal", "acceptanceCriteria", "contextFiles", "writableFiles", "maxTasks",
    "maxCostTier", "maxRetries", "plannerModel", "workerModel", "lockWorkerModel",
    "frozenContext", "stopConditions", "maxTotalTokens", "phaseId", "requireHardTokenCap",
    "retryDeadlineMs",
];
const LOOP_ALLOWED_FIELDS: &[&str] = &[
    "mode", "goal", "acceptanceCriteria", "role", "files", "query", "ownedFiles",
    "workerModel", "reviewerModel", "maxLaps", "maxCostTier",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum PhaseVariant {
    Tasks,
    Plan,
    Loop,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PhaseUpstreamMeta {
    pub(super) project: Option<String>,
    pub(super) goal_id: Option<String>,
    pub(super) run_id: Option<String>,
    pub(super) attempt_id: Option<String>,
    pub(super) epoch: Option<u64>,
    pub(super) expected_head: Option<String>,
    pub(super) idempotency_key: Option<String>,
    pub(super) expires_at: Option<u64>,
    #[serde(rename = "async", default)]
    pub(super) async_mode: bool,
    pub(super) execution_source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NegotiatedPhase {
    pub(super) meta: PhaseUpstreamMeta,
    pub(super) variant: PhaseVariant,
    pub(super) requires_writer: bool,
    pub(super) phase_field_map: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ContractRejection {
    pub(super) reason_code: String,
    pub(super) message: String,
    pub(super) rejected_fields: Vec<String>,
    pub(super) unsupported_constraints: Vec<String>,
}

impl ContractRejection {
    pub(super) fn new(reason_code: &str, message: impl Into<String>, rejected_fields: Vec<String>, unsupported_constraints: Vec<String>) -> Self {
        Self { reason_code: reason_code.to_owned(), message: message.into(), rejected_fields, unsupported_constraints }
    }

    pub(super) fn to_report_json(&self) -> Value {
        json!({
            "status": "stopped",
            "terminationReason": "contract_rejected",
            "reasonCode": self.reason_code,
            "error": self.message,
            "rejectedFields": self.rejected_fields,
            "unsupportedConstraints": self.unsupported_constraints,
            "verified": false,
            "costTier": "free_pool",
        })
    }
}

impl fmt::Display for ContractRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.reason_code, self.message)
    }
}

fn reject(code: &str, msg: impl Into<String>, fields: &[&str], unsup: &[&str]) -> ContractRejection {
    ContractRejection::new(
        code,
        msg,
        fields.iter().map(|s| (*s).to_owned()).collect(),
        unsup.iter().map(|s| (*s).to_owned()).collect(),
    )
}

fn is_id_byte(b: &u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

pub(super) fn validate_goal_id(value: &str) -> Result<(), String> {
    let bytes = value.as_bytes();
    if (2..=64).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..].iter().all(is_id_byte)
    {
        Ok(())
    } else {
        Err("goalId must be 2..=64 chars starting with ASCII alphanumeric, then [A-Za-z0-9_-]".into())
    }
}

pub(super) fn validate_run_id(value: &str) -> Result<(), String> {
    let Some(suffix) = value.strip_prefix("run_") else {
        return Err("runId must start with 'run_'".into());
    };
    let bytes = suffix.as_bytes();
    if (4..=60).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..].iter().all(is_id_byte)
    {
        Ok(())
    } else {
        Err("runId suffix must be 4..=60 chars starting with ASCII alphanumeric, then [A-Za-z0-9_-]".into())
    }
}

pub(super) fn validate_attempt_id(value: &str) -> Result<(), String> {
    let bytes = value.as_bytes();
    if (1..=64).contains(&bytes.len()) && bytes.iter().all(is_id_byte) {
        Ok(())
    } else {
        Err("attemptId must be 1..=64 chars of [A-Za-z0-9_-]".into())
    }
}

pub(super) fn validate_epoch(value: u64) -> Result<(), String> {
    if value >= 1 { Ok(()) } else { Err("epoch must be >= 1".into()) }
}

pub(super) fn validate_expected_head(value: &str) -> Result<(), String> {
    if is_lower_hex_commit(value) {
        Ok(())
    } else {
        Err("expectedHead must be 40 or 64 lowercase hex characters".into())
    }
}

pub(super) fn validate_idempotency_key(value: &str) -> Result<(), String> {
    let bytes = value.as_bytes();
    if (1..=128).contains(&bytes.len())
        && bytes.iter().all(|b| is_id_byte(b) || matches!(b, b'.' | b':'))
    {
        Ok(())
    } else {
        Err("idempotencyKey must be 1..=128 chars of [A-Za-z0-9._:-]".into())
    }
}

fn check_forbidden_keys(obj: &Map<String, Value>, prefix: &str) -> Result<(), ContractRejection> {
    let find = |set: &[&str]| -> Vec<String> {
        obj.keys().filter(|k| set.contains(&k.as_str())).map(|k| format!("{prefix}{k}")).collect()
    };
    let overrides = find(ROOT_OVERRIDE_FIELDS);
    if !overrides.is_empty() {
        return Err(ContractRejection::new("root_override_forbidden", "workspace root override fields are forbidden", overrides, vec!["root_override".into()]));
    }
    let forbidden = find(FORBIDDEN_FIELDS);
    if !forbidden.is_empty() {
        return Err(ContractRejection::new("forbidden_field", "recursion, auto-merge, network, paid-tier, and fallback control fields are forbidden", forbidden, vec!["forbidden_control_field".into()]));
    }
    Ok(())
}

fn detect_variant(obj: &Map<String, Value>) -> Result<PhaseVariant, ContractRejection> {
    let (has_tasks, has_goal) = (obj.contains_key("tasks"), obj.contains_key("goal"));
    match obj.get("mode") {
        Some(Value::String(m)) if m == "plan" && !has_tasks => Ok(PhaseVariant::Plan),
        Some(Value::String(m)) if m == "loop" && !has_tasks => Ok(PhaseVariant::Loop),
        Some(Value::String(m)) if matches!(m.as_str(), "plan" | "loop") => Err(reject(
            "ambiguous_variant",
            format!("cannot mix tasks with mode=\"{m}\""),
            &["tasks", "mode"],
            &[],
        )),
        Some(_) => Err(reject("invalid_mode", "mode must be \"plan\" or \"loop\"", &["mode"], &[])),
        None if has_tasks && has_goal => Err(reject(
            "ambiguous_variant",
            "cannot supply both tasks and goal",
            &["tasks", "goal"],
            &[],
        )),
        None if has_tasks => Ok(PhaseVariant::Tasks),
        None => Ok(PhaseVariant::Plan),
    }
}

fn check_allowed_keys(obj: &Map<String, Value>, variant: PhaseVariant) -> Result<(), ContractRejection> {
    let allowed = match variant {
        PhaseVariant::Tasks => TASKS_ALLOWED_FIELDS,
        PhaseVariant::Plan => PLAN_ALLOWED_FIELDS,
        PhaseVariant::Loop => LOOP_ALLOWED_FIELDS,
    };
    let unknown: Vec<String> = obj
        .keys()
        .filter(|k| !UPSTREAM_META_FIELDS.contains(&k.as_str()) && !allowed.contains(&k.as_str()))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(ContractRejection::new(
            "unknown_field",
            "unrecognized fields are rejected strictly without dropping",
            unknown,
            vec![],
        ));
    }
    Ok(())
}

fn get_str(
    obj: &Map<String, Value>,
    key: &str,
    validate: fn(&str) -> Result<(), String>,
) -> Result<Option<String>, ContractRejection> {
    let Some(val) = obj.get(key) else { return Ok(None) };
    let Some(s) = val.as_str() else {
        return Err(reject("invalid_field_type", format!("{key} must be a string"), &[key], &[]));
    };
    validate(s).map_err(|msg| reject("invalid_field_value", msg, &[key], &[]))?;
    Ok(Some(s.to_owned()))
}

fn get_u64(obj: &Map<String, Value>, key: &str) -> Result<Option<u64>, ContractRejection> {
    let Some(val) = obj.get(key) else { return Ok(None) };
    val.as_u64()
        .map(Some)
        .ok_or_else(|| reject("invalid_field_type", format!("{key} must be a non-negative integer"), &[key], &[]))
}

fn parse_upstream_meta(
    obj: &Map<String, Value>,
    variant: PhaseVariant,
    now_sec: u64,
) -> Result<PhaseUpstreamMeta, ContractRejection> {
    let project = get_str(obj, "project", validate_project_name)?;
    let goal_id = get_str(obj, "goalId", validate_goal_id)?;
    let run_id = get_str(obj, "runId", validate_run_id)?;
    let attempt_id = get_str(obj, "attemptId", validate_attempt_id)?;
    let epoch = get_u64(obj, "epoch")?;
    if let Some(ep) = epoch {
        validate_epoch(ep).map_err(|msg| reject("invalid_field_value", msg, &["epoch"], &[]))?;
    }
    let expected_head = get_str(obj, "expectedHead", validate_expected_head)?;
    let idempotency_key = get_str(obj, "idempotencyKey", validate_idempotency_key)?;
    let expires_at = get_u64(obj, "expiresAt")?;
    if expires_at.is_some_and(|exp| now_sec >= exp) {
        return Err(reject("authorization_expired", "phase request expiresAt has elapsed", &["expiresAt"], &[]));
    }
    let async_mode = match obj.get("async") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(reject("invalid_field_type", "async must be a boolean", &["async"], &[])),
    };
    if async_mode && variant == PhaseVariant::Loop {
        return Err(reject(
            "async_loop_unsupported",
            "async execution is not supported for mode=\"loop\"",
            &["async", "mode"],
            &["async:loop"],
        ));
    }
    let execution_source = match obj.get("executionSource") {
        None => None,
        Some(Value::String(s)) if matches!(s.as_str(), "fixture" | "synoe_live") => Some(s.to_owned()),
        Some(_) => return Err(reject(
            "invalid_execution_source",
            "executionSource must be \"fixture\" or \"synoe_live\"",
            &["executionSource"],
            &[],
        )),
    };
    Ok(PhaseUpstreamMeta {
        project, goal_id, run_id, attempt_id, epoch, expected_head,
        idempotency_key, expires_at, async_mode, execution_source,
    })
}

fn check_constraints_and_writer(
    obj: &Map<String, Value>,
    variant: PhaseVariant,
    hard_cap_guaranteed: bool,
) -> Result<bool, ContractRejection> {
    if let Some(tier) = obj.get("maxCostTier")
        && tier.as_str() != Some("free_pool")
    {
        return Err(reject("cost_tier_forbidden", "only maxCostTier=\"free_pool\" is permitted", &["maxCostTier"], &["maxCostTier!=free_pool"]));
    }
    match obj.get("requireHardTokenCap") {
        None | Some(Value::Bool(false)) => {}
        Some(Value::Bool(true)) if !hard_cap_guaranteed => {
            return Err(reject("hard_token_cap_unsupported", "this backend cannot guarantee a hard token cap", &["requireHardTokenCap"], &["requireHardTokenCap"]));
        }
        Some(Value::Bool(true)) => {}
        Some(_) => return Err(reject("invalid_field_type", "requireHardTokenCap must be a boolean", &["requireHardTokenCap"], &[])),
    }
    match variant {
        PhaseVariant::Tasks => check_tasks_array(obj),
        PhaseVariant::Plan => Ok(obj.get("writableFiles").and_then(Value::as_array).is_some_and(|a| !a.is_empty())),
        PhaseVariant::Loop => Ok(
            obj.get("role").and_then(Value::as_str) == Some("writer")
                || obj.get("ownedFiles").and_then(Value::as_array).is_some_and(|a| !a.is_empty()),
        ),
    }
}

fn check_tasks_array(obj: &Map<String, Value>) -> Result<bool, ContractRejection> {
    let Some(tasks) = obj.get("tasks").and_then(Value::as_array) else {
        return Err(reject("invalid_field_type", "tasks must be an array of objects", &["tasks"], &[]));
    };
    let mut requires_writer = false;
    for (idx, item) in tasks.iter().enumerate() {
        let prefix = format!("tasks[{idx}].");
        let Some(task) = item.as_object() else {
            return Err(ContractRejection::new("invalid_field_type", "each task entry must be an object", vec![format!("tasks[{idx}]")], vec![]));
        };
        check_forbidden_keys(task, &prefix)?;
        let unknown: Vec<String> = task
            .keys()
            .filter(|k| !TASK_ITEM_ALLOWED_FIELDS.contains(&k.as_str()))
            .map(|k| format!("{prefix}{k}"))
            .collect();
        if !unknown.is_empty() {
            return Err(ContractRejection::new("unknown_field", "unrecognized task fields are rejected strictly without dropping", unknown, vec![]));
        }
        if let Some(tier) = task.get("costTier")
            && tier.as_str() != Some("free_pool")
        {
            return Err(ContractRejection::new("cost_tier_forbidden", "only costTier=\"free_pool\" is permitted", vec![format!("{prefix}costTier")], vec!["costTier!=free_pool".into()]));
        }
        if task.get("role").and_then(Value::as_str) == Some("writer")
            || task.get("ownedFiles").and_then(Value::as_array).is_some_and(|a| !a.is_empty())
        {
            requires_writer = true;
        }
    }
    Ok(requires_writer)
}

fn build_field_map(meta: &PhaseUpstreamMeta) -> BTreeMap<String, String> {
    let entries = [
        (meta.project.is_some(), "project", "project"), (meta.goal_id.is_some(), "goalId", "phaseId"),
        (meta.run_id.is_some(), "runId", "runId"), (meta.attempt_id.is_some(), "attemptId", "attemptId"),
        (meta.epoch.is_some(), "epoch", "epoch"), (meta.expected_head.is_some(), "expectedHead", "expectedHead"),
        (meta.idempotency_key.is_some(), "idempotencyKey", "idempotencyKey"),
        (meta.expires_at.is_some(), "expiresAt", "expiresAt"),
        (meta.async_mode, "async", "async"), (meta.execution_source.is_some(), "executionSource", "executionSource"),
    ];
    entries.into_iter().filter_map(|(ok, k, v)| ok.then(|| (k.to_owned(), v.to_owned()))).collect()
}

pub(super) fn validate_and_negotiate_phase_raw(
    raw: &Value,
    binding: &SessionBinding,
    writer_enabled: bool,
    hard_cap_guaranteed: bool,
    now_sec: u64,
) -> Result<NegotiatedPhase, ContractRejection> {
    let Some(obj) = raw.as_object() else {
        return Err(reject("invalid_payload", "axon_phase arguments must be a JSON object", &[], &[]));
    };
    check_forbidden_keys(obj, "")?;
    let variant = detect_variant(obj)?;
    check_allowed_keys(obj, variant)?;
    let meta = parse_upstream_meta(obj, variant, now_sec)?;
    let requires_writer = check_constraints_and_writer(obj, variant, hard_cap_guaranteed)?;
    if requires_writer && !(writer_enabled && binding.writer_enabled()) {
        return Err(reject(
            "writer_capability_disabled",
            "writer tasks and non-empty writable/owned file scopes require an enabled writer lane",
            &[],
            &["writer"],
        ));
    }
    binding
        .preflight_check(
            &PhaseBindingCheck {
                project: meta.project.clone(),
                expected_head: meta.expected_head.clone(),
                expires_at: meta.expires_at,
                requires_writer,
                attempted_root_override: false,
            },
            now_sec,
        )
        .map_err(|v| ContractRejection::new(&v.reason_code, v.message, vec![], vec![]))?;
    Ok(NegotiatedPhase {
        phase_field_map: build_field_map(&meta),
        meta,
        variant,
        requires_writer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::session_bind::SessionBindingConfig;
    use tempfile::TempDir;

    fn legacy_binding() -> (TempDir, SessionBinding) {
        let dir = TempDir::new().expect("tempdir");
        let bind = SessionBinding::initialize(dir.path(), SessionBindingConfig::default())
            .expect("legacy binding");
        (dir, bind)
    }

    #[test]
    fn id_validators_enforce_synoe_rules() {
        assert!(validate_goal_id("g1").is_ok() && validate_goal_id("Goal_01-a").is_ok());
        assert!(validate_goal_id("g").is_err() && validate_goal_id("_bad").is_err());
        assert!(validate_goal_id("bad.id").is_err());
        assert!(validate_run_id("run_abcd").is_ok() && validate_run_id("run_1234-ab").is_ok());
        assert!(validate_run_id("abc_1234").is_err() && validate_run_id("run_abc").is_err());
        assert!(validate_run_id("run__abc").is_err());
        assert!(validate_attempt_id("a").is_ok() && validate_attempt_id("att_1-ok").is_ok());
        assert!(validate_attempt_id("").is_err() && validate_attempt_id("a.b").is_err());
        assert!(validate_epoch(1).is_ok() && validate_epoch(0).is_err());
        let h40 = "0123456789abcdef0123456789abcdef01234567";
        let h64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert!(validate_expected_head(h40).is_ok() && validate_expected_head(h64).is_ok());
        assert!(validate_expected_head(&h40.to_ascii_uppercase()).is_err());
        assert!(validate_expected_head("deadbeef").is_err());
        assert!(validate_idempotency_key("k:1.2_3-4").is_ok());
        assert!(validate_idempotency_key("").is_err() && validate_idempotency_key("bad key").is_err());
    }

    #[test]
    fn accepts_valid_plan_with_upstream_meta() {
        let (_dir, bind) = legacy_binding();
        let raw = json!({
            "mode": "plan", "goal": "audit parser", "acceptanceCriteria": ["report findings"],
            "goalId": "goal-1", "runId": "run_abc123", "attemptId": "att-1", "epoch": 2,
            "idempotencyKey": "idem:goal-1:2", "expiresAt": 999, "async": true,
            "executionSource": "fixture", "maxCostTier": "free_pool"
        });
        let neg = validate_and_negotiate_phase_raw(&raw, &bind, false, false, 100)
            .expect("valid plan should negotiate");
        assert_eq!(neg.variant, PhaseVariant::Plan);
        assert!(!neg.requires_writer && neg.meta.async_mode);
        assert_eq!(neg.meta.execution_source.as_deref(), Some("fixture"));
        assert_eq!(neg.phase_field_map.get("goalId").map(String::as_str), Some("phaseId"));
    }

    #[test]
    fn rejects_root_override_forbidden_and_unknown_fields() {
        let (_dir, bind) = legacy_binding();
        for key in ["workspaceKey", "repoRoot", "cwd", "worktreePath", "workspace", "root"] {
            let raw = json!({ "goal": "x", "acceptanceCriteria": ["y"], key: "/tmp" });
            let err = validate_and_negotiate_phase_raw(&raw, &bind, false, false, 100)
                .expect_err("root override must reject");
            assert_eq!(err.reason_code, "root_override_forbidden");
            assert_eq!(err.rejected_fields, vec![key]);
            assert!(!err.message.contains("axon_dispatch"));
        }
        for key in ["allowRecursion", "autoMerge", "networkAccess", "paidTier", "fallbackToDispatch"] {
            let raw = json!({ "goal": "x", "acceptanceCriteria": ["y"], key: true });
            assert_eq!(
                validate_and_negotiate_phase_raw(&raw, &bind, false, false, 100).unwrap_err().reason_code,
                "forbidden_field"
            );
        }
        let raw = json!({ "goal": "x", "acceptanceCriteria": ["y"], "mysteryKey": 1 });
        let err = validate_and_negotiate_phase_raw(&raw, &bind, false, false, 100)
            .expect_err("unknown field must reject");
        assert_eq!(err.reason_code, "unknown_field");
        assert_eq!(err.rejected_fields, vec!["mysteryKey"]);
        let report = err.to_report_json();
        assert_eq!(report["status"], "stopped");
        assert_eq!(report["terminationReason"], "contract_rejected");
        assert_eq!(report["verified"], false);
        assert_eq!(report["costTier"], "free_pool");
    }

    #[test]
    fn rejects_paid_tier_hard_cap_writer_disabled_and_async_loop() {
        let (_dir, bind) = legacy_binding();
        let paid = json!({ "tasks": [{"taskId": "t1", "prompt": "hi"}], "maxCostTier": "paid" });
        assert_eq!(
            validate_and_negotiate_phase_raw(&paid, &bind, false, false, 100).unwrap_err().reason_code,
            "cost_tier_forbidden"
        );
        let cap = json!({ "goal": "x", "acceptanceCriteria": ["y"], "requireHardTokenCap": true });
        assert_eq!(
            validate_and_negotiate_phase_raw(&cap, &bind, false, false, 100).unwrap_err().reason_code,
            "hard_token_cap_unsupported"
        );
        assert!(validate_and_negotiate_phase_raw(&cap, &bind, false, true, 100).is_ok());
        let writer_plan = json!({ "goal": "x", "acceptanceCriteria": ["y"], "writableFiles": ["src/lib.rs"] });
        assert_eq!(
            validate_and_negotiate_phase_raw(&writer_plan, &bind, false, false, 100).unwrap_err().reason_code,
            "writer_capability_disabled"
        );
        let async_loop = json!({ "mode": "loop", "goal": "x", "acceptanceCriteria": ["y"], "async": true });
        assert_eq!(
            validate_and_negotiate_phase_raw(&async_loop, &bind, false, false, 100).unwrap_err().reason_code,
            "async_loop_unsupported"
        );
        let bad_source = json!({ "goal": "x", "acceptanceCriteria": ["y"], "executionSource": "other" });
        assert_eq!(
            validate_and_negotiate_phase_raw(&bad_source, &bind, false, false, 100).unwrap_err().reason_code,
            "invalid_execution_source"
        );
        let expired = json!({ "goal": "x", "acceptanceCriteria": ["y"], "expiresAt": 100 });
        assert_eq!(
            validate_and_negotiate_phase_raw(&expired, &bind, false, false, 100).unwrap_err().reason_code,
            "authorization_expired"
        );
    }

    #[test]
    fn rejects_nested_task_violations() {
        let (_dir, bind) = legacy_binding();
        let nested_bad = json!({ "tasks": [{"taskId": "t1", "prompt": "hi", "costTier": "paid"}] });
        assert_eq!(
            validate_and_negotiate_phase_raw(&nested_bad, &bind, false, false, 100).unwrap_err().reason_code,
            "cost_tier_forbidden"
        );
        let nested_unknown = json!({ "tasks": [{"taskId": "t1", "prompt": "hi", "extra": 1}] });
        let err = validate_and_negotiate_phase_raw(&nested_unknown, &bind, false, false, 100)
            .expect_err("nested unknown");
        assert_eq!(err.reason_code, "unknown_field");
        assert_eq!(err.rejected_fields, vec!["tasks[0].extra"]);
    }
}
