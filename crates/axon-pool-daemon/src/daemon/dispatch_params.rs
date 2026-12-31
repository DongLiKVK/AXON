//! Parameter parsing and validation helpers for `axon_dispatch`.

use std::path::{Path, PathBuf};

use serde_json::Value;
use uuid::Uuid;

use axon_pool_scheduler::scheduler::TaskCapabilityTier;
use axon_pool_transport::config::CostTier;
use axon_pool_transport::context_pack::{MAX_REFERENCE_FILES_PACK, validate_reference_files};
use axon_pool_worktree::worktree::validate_owned_files;

use super::super::DaemonState;
use super::dispatch_queue::{parse_hedge_after_ms, parse_string_array, parse_timeout_ms};
use super::dispatch_race;

pub(super) struct CommonDispatchArgs {
    pub(super) prompt: String,
    pub(super) role: String,
    pub(super) requested_tier: CostTier,
    pub(super) model: Option<String>,
    pub(super) family: Option<String>,
    pub(super) slot_id: Option<String>,
    pub(super) max_tokens: Option<u32>,
    pub(super) min_output_tokens: Option<u32>,
    pub(super) allow_truncated: bool,
    pub(super) timeout_ms: Option<u64>,
    pub(super) hedge_after_ms: Option<u64>,
    pub(super) exclude_slots: Vec<String>,
    pub(super) exclude_models: Vec<String>,
    pub(super) exclude_families: Vec<String>,
    pub(super) workspace_root: Option<PathBuf>,
    pub(super) reference_files: Vec<String>,
    pub(super) context_symbols: Vec<String>,
    pub(super) context_budget_bytes: usize,
    pub(super) task_kind: Option<String>,
    pub(super) min_capability: Option<TaskCapabilityTier>,
    pub(super) enable_readonly_tools: bool,
    pub(super) max_turns: Option<usize>,
    pub(super) output_schema: Option<Value>,
    pub(super) race: usize,
    pub(super) is_async: bool,
    pub(super) job_id: String,
    pub(super) swarm_id: Option<String>,
    pub(super) parent_job_id: Option<String>,
}

pub(super) struct WriterTaskConfig {
    pub(super) repo_root: PathBuf,
    pub(super) owned_files: Vec<String>,
    pub(super) reference_files: Vec<String>,
    pub(super) keep_worktree: bool,
    pub(super) keep_failed_worktree: Option<bool>,
    pub(super) verify_command: Option<String>,
    pub(super) max_turns: Option<usize>,
    pub(super) overlay_uncommitted: bool,
    pub(super) best_of_n: usize,
    pub(super) bon_strategy: axon_pool_scheduler::WriterBonStrategy,
}

pub(super) fn parse_swarm_links(
    args: &Value,
    state: &DaemonState,
) -> Result<(Option<String>, Option<String>), String> {
    let swarm_id = args
        .get("swarmId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let parent_job_id = args
        .get("parentJobId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref sid) = swarm_id
        && state.swarms.is_retired(sid)
    {
        return Err(format!("swarm `{sid}` is retired; refusing orphan wakeup"));
    }
    Ok((swarm_id, parent_job_id))
}

fn parse_optional_trimmed(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_optional_u32_pos(args: &Value, key: &str) -> Option<u32> {
    args.get(key)
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v >= 1)
}

fn parse_task_kind(args: &Value) -> Result<Option<String>, String> {
    let Some(val) = args.get("taskKind") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(raw) = val.as_str() else {
        return Err("invalid taskKind: expected non-empty string".into());
    };
    let norm = raw.trim().to_ascii_lowercase();
    if norm.is_empty()
        || norm.len() > 48
        || !norm
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!(
            "invalid taskKind `{raw}`: expected 1..=48 chars matching [a-z0-9_-]"
        ));
    }
    Ok(Some(norm))
}

fn parse_min_capability(args: &Value) -> Result<Option<TaskCapabilityTier>, String> {
    let Some(val) = args.get("minCapability") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(raw) = val.as_str() else {
        return Err("invalid minCapability: expected light|standard|deep".into());
    };
    TaskCapabilityTier::parse(raw)
        .map(Some)
        .ok_or_else(|| format!("invalid minCapability `{raw}`: expected light|standard|deep"))
}

fn parse_max_turns(args: &Value) -> Result<Option<usize>, String> {
    let Some(val) = args.get("maxTurns") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let n = val
        .as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| "maxTurns must be in 1..=32".to_string())?;
    if !(1..=32).contains(&n) {
        return Err("maxTurns must be in 1..=32".into());
    }
    Ok(Some(n))
}

fn parse_output_schema(args: &Value, role: &str) -> Result<Option<Value>, String> {
    let Some(val) = args.get("outputSchema") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    if role != "readonly" {
        return Err("outputSchema is only supported for role=readonly".into());
    }
    if !val.is_object() {
        return Err("invalid outputSchema: expected JSON object".into());
    }
    Ok(Some(val.clone()))
}

fn parse_validated_reference_files(args: &Value, max_count: usize) -> Result<Vec<String>, String> {
    let raw = parse_string_array(args, "referenceFiles");
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let limit = max_count.min(MAX_REFERENCE_FILES_PACK);
    if raw.len() > limit {
        return Err(format!("referenceFiles supports at most {limit} entries"));
    }
    let specs = validate_reference_files(&raw)?;
    Ok(specs
        .into_iter()
        .map(|spec| match spec.line_range {
            Some((s, e)) => format!("{}:{s}-{e}", spec.path),
            None => spec.path,
        })
        .collect())
}

fn parse_requested_tier(args: &Value, state: &DaemonState) -> Result<CostTier, String> {
    let sched = state.scheduler();
    let policy = &sched.config().policy;
    let requested_tier = match args.get("maxCostTier").and_then(Value::as_str) {
        Some(tier_str) => {
            CostTier::parse(tier_str).ok_or_else(|| format!("invalid maxCostTier `{tier_str}`"))?
        }
        None => policy.effective_default_cost_tier(),
    };
    let ceiling = policy.max_cost_tier;
    if requested_tier > ceiling {
        return Err(format!(
            "requested maxCostTier `{}` exceeds policy ceiling `{}`",
            requested_tier.as_str(),
            ceiling.as_str()
        ));
    }
    Ok(requested_tier)
}

fn parse_race_count(args: &Value) -> Result<usize, String> {
    match args.get("race") {
        None | Some(Value::Null) => Ok(1usize),
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| "invalid race: expected integer in 1..=3".to_string()),
    }
}

pub(super) fn parse_common_dispatch_args(
    args: &Value,
    state: &DaemonState,
) -> Result<CommonDispatchArgs, String> {
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "missing non-empty prompt".to_string())?
        .to_string();
    let role = args
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("readonly")
        .to_ascii_lowercase();
    let requested_tier = parse_requested_tier(args, state)?;
    let mut slot_id = parse_optional_trimmed(args, "slotId");
    if let Some(expected) = args.get("exactModel") {
        let model = expected.as_str().ok_or("invalid exactModel")?;
        if args.get("model").and_then(Value::as_str) != Some(model)
            || requested_tier != CostTier::FreePool
            || parse_race_count(args)? != 1
            || parse_hedge_after_ms(args)?.is_some()
            || args.get("outputSchema").is_some()
            || args.get("enableReadonlyTools").and_then(Value::as_bool) == Some(true)
        {
            return Err("exactModel requires a matching single free_pool dispatch".into());
        }
        let mut req =
            axon_pool_scheduler::scheduler::DispatchRequest::simple(&prompt, requested_tier);
        req.model = Some(model.to_owned());
        req.slot_id = slot_id;
        req.family = parse_optional_trimmed(args, "family");
        req.exclude_slots = parse_string_array(args, "excludeSlots");
        req.exclude_models = parse_string_array(args, "excludeModels");
        req.exclude_families = parse_string_array(args, "excludeFamilies");
        let slot = state
            .scheduler()
            .exact_free_slot(&req, role == "writer")
            .ok_or("no matching free slot for exactModel")?;
        slot_id = Some(slot);
    }
    let workspace_root = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .and_then(|s| Path::new(s).canonicalize().ok());
    let enable_readonly_tools = args
        .get("enableReadonlyTools")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if enable_readonly_tools && role != "readonly" {
        return Err("enableReadonlyTools is only supported for role=readonly".into());
    }
    if enable_readonly_tools && workspace_root.is_none() {
        return Err("enableReadonlyTools=true requires a valid workspaceKey".into());
    }
    let output_schema = parse_output_schema(args, &role)?;
    let active_policy = state.policy_profile.snapshot().profile;
    let reference_files =
        parse_validated_reference_files(args, active_policy.reference_files_max_count as usize)?;
    let mut context_symbols = parse_string_array(args, "contextSymbols");
    context_symbols.truncate(32);
    let context_budget_bytes = active_policy.effective_symbol_pack_budget(
        args.get("contextBudgetBytes")
            .and_then(Value::as_u64)
            .map(|v| v as usize),
    );
    let race = parse_race_count(args)?;
    dispatch_race::validate_race_args(
        race,
        requested_tier,
        state.scheduler().config().policy.allow_paid_race,
        &role,
        slot_id.as_deref(),
    )?;
    let (swarm_id, parent_job_id) = parse_swarm_links(args, state)?;

    Ok(CommonDispatchArgs {
        prompt,
        role,
        requested_tier,
        model: args
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_string),
        family: args
            .get("family")
            .and_then(Value::as_str)
            .map(str::to_string),
        slot_id,
        max_tokens: parse_optional_u32_pos(args, "maxTokens"),
        min_output_tokens: parse_optional_u32_pos(args, "minOutputTokens"),
        allow_truncated: args
            .get("allowTruncated")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        timeout_ms: parse_timeout_ms(args)?,
        hedge_after_ms: parse_hedge_after_ms(args)?,
        exclude_slots: parse_string_array(args, "excludeSlots"),
        exclude_models: parse_string_array(args, "excludeModels"),
        exclude_families: parse_string_array(args, "excludeFamilies"),
        workspace_root,
        reference_files,
        context_symbols,
        context_budget_bytes,
        task_kind: parse_task_kind(args)?,
        min_capability: parse_min_capability(args)?,
        enable_readonly_tools,
        max_turns: parse_max_turns(args)?,
        output_schema,
        race,
        is_async: args.get("async").and_then(Value::as_bool).unwrap_or(true),
        job_id: format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]),
        swarm_id,
        parent_job_id,
    })
}

pub(super) fn parse_writer_task_config(
    args: &Value,
    common: &CommonDispatchArgs,
    state: &DaemonState,
) -> Result<WriterTaskConfig, String> {
    if !state.writer_enabled {
        return Err("writer lane is disabled on this daemon".into());
    }
    let isolation = args
        .get("isolation")
        .and_then(Value::as_str)
        .unwrap_or("worktree");
    if isolation != "worktree" {
        return Err("writer tasks require isolation=worktree".into());
    }
    let workspace_raw = args
        .get("workspaceKey")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| "writer tasks require workspaceKey".to_string())?;
    let repo_root = Path::new(workspace_raw)
        .canonicalize()
        .map_err(|_| "cannot resolve workspaceKey".to_string())?;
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
    let keep_worktree = args
        .get("keepWorktree")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let verify_command = parse_optional_trimmed(args, "verifyCommand");
    if let Some(ref vcmd) = verify_command {
        let decision = axon_security::l0_command::check_shell_command(vcmd);
        if !decision.allowed {
            return Err(format!(
                "verifyCommand blocked by L0 command guard ({:?}): {}",
                decision.rule_id,
                decision.reason.unwrap_or_default()
            ));
        }
    }
    let overlay_uncommitted = args
        .get("overlayUncommitted")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if overlay_uncommitted {
        axon_pool_worktree::file_budget::validate_referee_protection(&owned_files)
            .map_err(|e| e.to_string())?;
    }
    let best_of_n = parse_best_of_n(args, verify_command.as_deref(), common.race)?;
    let bon_strategy = parse_bon_strategy(args)?;
    Ok(WriterTaskConfig {
        repo_root,
        owned_files,
        reference_files: common.reference_files.clone(),
        keep_worktree,
        keep_failed_worktree: args.get("keepFailedWorktree").and_then(Value::as_bool),
        verify_command,
        max_turns: common.max_turns,
        overlay_uncommitted,
        best_of_n,
        bon_strategy,
    })
}

fn parse_bon_strategy(args: &Value) -> Result<axon_pool_scheduler::WriterBonStrategy, String> {
    match args.get("bonStrategy") {
        None | Some(Value::Null) => Ok(axon_pool_scheduler::WriterBonStrategy::FirstPass),
        Some(v) => v
            .as_str()
            .and_then(axon_pool_scheduler::WriterBonStrategy::parse)
            .ok_or_else(|| "invalid bonStrategy: expected first_pass|verify_and_judge".to_string()),
    }
}

fn parse_best_of_n(
    args: &Value,
    verify_command: Option<&str>,
    race: usize,
) -> Result<usize, String> {
    let n = match args.get("bestOfN") {
        None | Some(Value::Null) => 1usize,
        Some(v) => v
            .as_u64()
            .and_then(|x| usize::try_from(x).ok())
            .ok_or_else(|| "invalid bestOfN: expected integer in 1..=3".to_string())?,
    };
    if !(1..=axon_pool_scheduler::HARD_MAX_WRITER_BEST_OF_N).contains(&n) {
        return Err(format!(
            "invalid bestOfN: expected integer in 1..={}",
            axon_pool_scheduler::HARD_MAX_WRITER_BEST_OF_N
        ));
    }
    if n > 1 {
        if verify_command.is_none_or(|s| s.trim().is_empty()) {
            return Err("bestOfN > 1 requires verifyCommand".to_string());
        }
        if race > 1 {
            return Err("bestOfN > 1 cannot be combined with race > 1".to_string());
        }
        if args.get("exactModel").is_some() {
            return Err("bestOfN > 1 cannot be combined with exactModel".to_string());
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_timeout_ms_omitted_or_null_is_none() {
        assert_eq!(parse_timeout_ms(&json!({})).unwrap(), None);
        assert_eq!(parse_timeout_ms(&json!({"timeoutMs": null})).unwrap(), None);
    }

    #[test]
    fn parse_timeout_ms_valid_and_clamped() {
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 50})).unwrap(),
            Some(50)
        );
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 180_000})).unwrap(),
            Some(180_000)
        );
        assert_eq!(
            parse_timeout_ms(&json!({"timeoutMs": 999_999})).unwrap(),
            Some(600_000)
        );
    }

    #[test]
    fn parse_timeout_ms_rejects_invalid_values() {
        for invalid in [
            json!(0),
            json!(49),
            json!(-1),
            json!(-500),
            json!("180000"),
            json!(100.5),
        ] {
            let err = parse_timeout_ms(&json!({"timeoutMs": invalid})).unwrap_err();
            assert_eq!(err, "invalid timeoutMs: expected integer >= 50");
        }
    }

    #[test]
    fn parse_task_kind_and_min_capability_validate_inputs() {
        assert_eq!(parse_task_kind(&json!({})).unwrap(), None);
        assert_eq!(
            parse_task_kind(&json!({"taskKind": " Architect "})).unwrap(),
            Some("architect".into())
        );
        assert!(parse_task_kind(&json!({"taskKind": "bad kind!"})).is_err());
        assert_eq!(
            parse_min_capability(&json!({"minCapability": "deep"})).unwrap(),
            Some(TaskCapabilityTier::Deep)
        );
        assert!(parse_min_capability(&json!({"minCapability": "ultra"})).is_err());
    }

    #[test]
    fn parse_best_of_n_validates_bounds_and_verify_requirement() {
        assert_eq!(parse_best_of_n(&json!({}), None, 1).unwrap(), 1);
        assert_eq!(parse_best_of_n(&json!({"bestOfN": 1}), None, 1).unwrap(), 1);
        assert_eq!(
            parse_best_of_n(&json!({"bestOfN": 3}), Some("cargo test"), 1).unwrap(),
            3
        );
        assert!(parse_best_of_n(&json!({"bestOfN": 0}), Some("cargo test"), 1).is_err());
        assert!(parse_best_of_n(&json!({"bestOfN": 4}), Some("cargo test"), 1).is_err());
        assert!(parse_best_of_n(&json!({"bestOfN": 2}), None, 1).is_err());
        assert!(parse_best_of_n(&json!({"bestOfN": 2}), Some("cargo test"), 2).is_err());
        assert!(
            parse_best_of_n(
                &json!({"bestOfN": 2, "exactModel": "m"}),
                Some("cargo test"),
                1
            )
            .is_err()
        );
        assert_eq!(
            parse_bon_strategy(&json!({})).unwrap(),
            axon_pool_scheduler::WriterBonStrategy::FirstPass
        );
        assert_eq!(
            parse_bon_strategy(&json!({"bonStrategy": "verify_and_judge"})).unwrap(),
            axon_pool_scheduler::WriterBonStrategy::VerifyAndJudge
        );
        assert!(parse_bon_strategy(&json!({"bonStrategy": "bogus"})).is_err());
    }
}
