//! P0-02 cross-slot model compatibility verification and `req.model` rewrite guard.
//!
//! Prevents foreign model IDs (for example `gemini-*`) from leaking onto incompatible slots
//! (such as `deepseek-credits-pool` or `gpt-local-proxy`) during hedging, racing, or failover
//! retries.

use axon_pool_scheduler::scheduler::WriterDispatchRequest;
use axon_pool_transport::config::PoolConfig;

/// Target slot model capabilities derived from `PoolConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TargetModelSpec {
    pub(super) slot_id: String,
    pub(super) family: String,
    pub(super) default_model: String,
    pub(super) allowed_models: Vec<String>,
}

/// Outcome of validating or rewriting `req.model` for a destination slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ModelCompatDecision {
    Keep(Option<String>),
    Rewritten {
        from: String,
        to: Option<String>,
        reason: String,
    },
    Incompatible {
        requested: String,
        target_slot: String,
        reason: String,
    },
}

impl TargetModelSpec {
    /// Resolve model capability metadata for an endpoint or `cli:<account>` slot ID.
    pub(super) fn from_config(cfg: &PoolConfig, slot_id: &str) -> Option<Self> {
        if let Some(account) = slot_id
            .trim()
            .strip_prefix("cli:")
            .or_else(|| slot_id.trim().strip_prefix("CLI:"))
        {
            let acc = cfg
                .cli_accounts
                .iter()
                .find(|a| a.account.eq_ignore_ascii_case(account))?;
            return Some(Self {
                slot_id: format!("cli:{}", acc.account),
                family: acc.family.clone().unwrap_or_else(|| "cli".to_string()),
                default_model: acc.model.clone(),
                allowed_models: Vec::new(),
            });
        }
        let ep = cfg
            .endpoints
            .iter()
            .find(|e| e.id.eq_ignore_ascii_case(slot_id))?;
        Some(Self {
            slot_id: ep.id.clone(),
            family: ep.family.clone(),
            default_model: ep.model.clone(),
            allowed_models: ep.allowed_models.clone(),
        })
    }
}

fn infer_model_family(model: &str) -> Option<&'static str> {
    let m = model.trim().to_ascii_lowercase();
    if m.starts_with("gemini") || m.contains("/gemini") {
        Some("gemini")
    } else if m.starts_with("deepseek") || m.contains("/deepseek") {
        Some("deepseek")
    } else if m.starts_with("gpt-")
        || m.starts_with("o1")
        || m.starts_with("o3")
        || m.starts_with("o4")
        || m.starts_with("chatgpt")
        || m.starts_with("codex")
        || m.contains("/gpt-")
    {
        Some("openai")
    } else if m.starts_with("claude") || m.contains("/claude") {
        Some("anthropic")
    } else if m.starts_with("qwen") || m.contains("/qwen") {
        Some("qwen")
    } else if m.starts_with("glm") || m.contains("/glm") {
        Some("zhipu")
    } else if m.starts_with("minimax") || m.contains("/minimax") {
        Some("minimax")
    } else if m.starts_with("kimi") || m.starts_with("moonshot") || m.contains("/moonshot") {
        Some("moonshot")
    } else if m.starts_with("llama") || m.contains("/llama") {
        Some("meta")
    } else if m.starts_with("grok") || m.contains("/grok") {
        Some("xai")
    } else if m.starts_with("mistral") || m.starts_with("codestral") {
        Some("mistral")
    } else {
        None
    }
}

fn canonical_family(raw: &str) -> String {
    let f = raw.trim().to_ascii_lowercase();
    if f.contains("gemini") || f.contains("google") || f.contains("antigravity") {
        "gemini".to_string()
    } else if f.contains("deepseek") {
        "deepseek".to_string()
    } else if f.contains("openai") || f.contains("gpt") || f.contains("codex") {
        "openai".to_string()
    } else if f.contains("anthropic") || f.contains("claude") {
        "anthropic".to_string()
    } else if f.contains("qwen") || f.contains("dashscope") || f.contains("alibaba") {
        "qwen".to_string()
    } else if f.contains("zhipu") || f.contains("glm") {
        "zhipu".to_string()
    } else if f.contains("minimax") {
        "minimax".to_string()
    } else if f.contains("moonshot") || f.contains("kimi") {
        "moonshot".to_string()
    } else if f.contains("xai") || f.contains("grok") {
        "xai".to_string()
    } else if f.contains("mistral") {
        "mistral".to_string()
    } else {
        f
    }
}

/// Return `true` when `requested_model` is compatible with `target`'s `allowed_models`/family.
pub(super) fn is_model_compatible(requested_model: &str, target: &TargetModelSpec) -> bool {
    let req = requested_model.trim();
    if req.is_empty() {
        return true;
    }
    if !target.default_model.trim().is_empty() && target.default_model.eq_ignore_ascii_case(req) {
        return true;
    }
    if !target.allowed_models.is_empty() {
        return target
            .allowed_models
            .iter()
            .any(|m| m.trim().eq_ignore_ascii_case(req));
    }
    let req_fam = infer_model_family(req);
    let default_fam = infer_model_family(&target.default_model);
    if let Some(rf) = req_fam {
        if let Some(df) = default_fam {
            return rf == df;
        }
        let target_fam = canonical_family(&target.family);
        if !target_fam.is_empty() && target_fam != "cli" {
            return rf == target_fam;
        }
        return false;
    }
    // Unknown model slug with no explicit allowlist: safe only if target has no fixed default model.
    target.default_model.trim().is_empty()
}

/// Evaluate how `requested_model` should be handled when routing to `target`.
pub(super) fn evaluate_target_model_compat(
    requested_model: Option<&str>,
    target: &TargetModelSpec,
    strict_model_rewrite: bool,
    caller_pinned_model: bool,
) -> ModelCompatDecision {
    let Some(raw) = requested_model.map(str::trim).filter(|s| !s.is_empty()) else {
        return ModelCompatDecision::Keep(None);
    };
    if is_model_compatible(raw, target) {
        return ModelCompatDecision::Keep(Some(raw.to_string()));
    }
    let reason = format!(
        "model `{raw}` is incompatible with slot `{}` (default=`{}`, family=`{}`)",
        target.slot_id, target.default_model, target.family
    );
    if caller_pinned_model {
        return ModelCompatDecision::Incompatible {
            requested: raw.to_string(),
            target_slot: target.slot_id.clone(),
            reason,
        };
    }
    if strict_model_rewrite {
        let replacement = (!target.default_model.trim().is_empty())
            .then(|| target.default_model.trim().to_string());
        return ModelCompatDecision::Rewritten {
            from: raw.to_string(),
            to: replacement,
            reason,
        };
    }
    ModelCompatDecision::Keep(Some(raw.to_string()))
}

/// Rewrite (or reject) `req.model` before dispatching a cross-slot hedge/race leg.
pub(super) fn apply_model_compat_to_request(
    req: &mut WriterDispatchRequest,
    cfg: &PoolConfig,
    target_slot_id: &str,
    strict_model_rewrite: bool,
    caller_pinned_model: bool,
) -> Result<Option<String>, String> {
    let Some(spec) = TargetModelSpec::from_config(cfg, target_slot_id) else {
        if strict_model_rewrite && req.model.is_some() && !caller_pinned_model {
            let prev = req.model.take();
            return Ok(prev.map(|from| format!("cleared model `{from}` for `{target_slot_id}`")));
        }
        return Ok(None);
    };
    match evaluate_target_model_compat(
        req.model.as_deref(),
        &spec,
        strict_model_rewrite,
        caller_pinned_model,
    ) {
        ModelCompatDecision::Keep(m) => {
            req.model = m;
            Ok(None)
        }
        ModelCompatDecision::Rewritten { from, to, reason } => {
            req.model = to.clone();
            Ok(Some(format!(
                "{reason}; rewritten `{from}` -> `{}`",
                to.as_deref().unwrap_or("<slot-default>")
            )))
        }
        ModelCompatDecision::Incompatible { reason, .. } => Err(reason),
    }
}

/// Normalize `meta.model` on cross-slot failover retry (`axon_retry`).
///
/// - When retrying onto an explicitly pinned target slot, checks compatibility against that slot.
/// - When rotating away from `previous_slot_id` without a pin and `strict_model_rewrite` is
///   enabled, clears `model` if it belonged to the failed slot (or is unset on target), allowing
///   the scheduler to select the failover slot's own default model.
pub(in crate::daemon) fn normalize_retry_model(
    model: &mut Option<String>,
    pinned_target_slot: Option<&str>,
    previous_slot_id: Option<&str>,
    cfg: &PoolConfig,
    strict_model_rewrite: bool,
) -> Option<String> {
    let raw = model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    if let Some(target_slot) = pinned_target_slot {
        let spec = TargetModelSpec::from_config(cfg, target_slot)?;
        return match evaluate_target_model_compat(Some(&raw), &spec, strict_model_rewrite, false) {
            ModelCompatDecision::Rewritten { from, to, reason } => {
                *model = to.clone();
                Some(format!(
                    "{reason}; rewritten `{from}` -> `{}`",
                    to.as_deref().unwrap_or("<slot-default>")
                ))
            }
            _ => None,
        };
    }
    if !strict_model_rewrite {
        return None;
    }
    let prev_slot = previous_slot_id?;
    let should_clear = TargetModelSpec::from_config(cfg, prev_slot)
        .is_some_and(|prev| is_model_compatible(&raw, &prev));
    if should_clear {
        *model = None;
        return Some(format!(
            "cleared failed slot `{prev_slot}` model `{raw}` before cross-slot failover retry"
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_pool_transport::config::{CliAccountConfig, EndpointConfig};

    fn test_cfg() -> PoolConfig {
        PoolConfig {
            endpoints: vec![
                EndpointConfig {
                    id: "deepseek-credits-pool".into(),
                    family: "deepseek".into(),
                    model: "deepseek-chat".into(),
                    allowed_models: vec!["deepseek-chat".into(), "deepseek-reasoner".into()],
                    ..EndpointConfig::default()
                },
                EndpointConfig {
                    id: "gpt-local-proxy".into(),
                    family: "openai".into(),
                    model: "gpt-5.4".into(),
                    allowed_models: Vec::new(),
                    ..EndpointConfig::default()
                },
            ],
            cli_accounts: vec![CliAccountConfig {
                account: "acc1".into(),
                family: Some("cli".into()),
                model: "gemini-2.5-pro".into(),
                ..CliAccountConfig::default()
            }],
            ..PoolConfig::default()
        }
    }

    #[test]
    fn rewrites_gemini_model_for_deepseek_and_gpt_slots() {
        let cfg = test_cfg();
        let mut req = WriterDispatchRequest {
            request_id: "job_h1".into(),
            prompt: "p".into(),
            owned_files: vec!["a.rs".into()],
            max_cost_tier: axon_pool_transport::config::CostTier::FreePool,
            model: Some("gemini-2.5-pro".into()),
            family: None,
            slot_id: None,
            max_tokens: None,
            min_output_tokens: None,
            exclude_slots: Vec::new(),
            exclude_models: Vec::new(),
            exclude_families: Vec::new(),
            timeout_ms: None,
            verify_command: None,
            verify_timeout_ms: None,
            cargo_target_dir: None,
            reference_files: Vec::new(),
            max_turns: None,
            logical_task_id: None,
            budget: None,
            task_profile_key: None,
            task_kind: None,
            min_capability: None,
            best_of_n: 1,
            bon_strategy: axon_pool_scheduler::WriterBonStrategy::FirstPass,
        };

        let note =
            apply_model_compat_to_request(&mut req, &cfg, "deepseek-credits-pool", true, false)
                .expect("rewrite allowed");
        assert!(note.is_some());
        assert_eq!(req.model.as_deref(), Some("deepseek-chat"));

        req.model = Some("gemini-2.5-pro".into());
        let err = apply_model_compat_to_request(&mut req, &cfg, "gpt-local-proxy", true, true)
            .expect_err("pinned incompatible model must reject");
        assert!(err.contains("incompatible"));

        req.model = Some("gemini-2.5-pro".into());
        let note_gpt =
            apply_model_compat_to_request(&mut req, &cfg, "gpt-local-proxy", true, false)
                .expect("rewrite for gpt");
        assert!(note_gpt.is_some());
        assert_eq!(req.model.as_deref(), Some("gpt-5.4"));
    }

    #[test]
    fn normalize_retry_model_clears_failed_slot_model_on_failover() {
        let cfg = test_cfg();
        let mut model = Some("gemini-2.5-pro".to_string());
        let note = normalize_retry_model(&mut model, None, Some("cli:acc1"), &cfg, true);
        assert!(note.is_some());
        assert!(model.is_none());

        let mut pinned_model = Some("gemini-2.5-pro".to_string());
        let pinned_note = normalize_retry_model(
            &mut pinned_model,
            Some("deepseek-credits-pool"),
            Some("cli:acc1"),
            &cfg,
            true,
        );
        assert!(pinned_note.is_some());
        assert_eq!(pinned_model.as_deref(), Some("deepseek-chat"));
    }
}
