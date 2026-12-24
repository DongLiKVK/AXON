//! Read-only, secret-safe importer from legacy `~/.axon/preferences.json`.
//!
//! Never reads, copies, logs, or prints inline API keys, tokens, cookies, sensitive headers,
//! or environment variable values. Always resets `policy.max_cost_tier` to `free_pool`.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::Value;

use crate::PoolError;
use crate::config::{
    CliAccountConfig, CostTier, EndpointConfig, POOL_CONFIG_SCHEMA_VERSION, PoolConfig, PoolPolicy,
    validate_api_key_env_name, validate_endpoint_url, validate_header,
};

/// Default path to the legacy Node daemon's `preferences.json`.
pub fn default_legacy_preferences_path() -> PathBuf {
    env::var_os("USERPROFILE")
        .or_else(|| env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".axon")
        .join("preferences.json")
}

/// Sanitized audit summary emitted alongside an imported `PoolConfig`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportSummary {
    pub source_path: String,
    pub legacy_max_cost_tier: Option<String>,
    pub imported_max_cost_tier: String,
    pub imported_endpoints: usize,
    pub skipped_endpoints: Vec<String>,
    pub imported_cli_accounts: usize,
    pub dropped_inline_secrets: usize,
    pub dropped_sensitive_headers: usize,
    pub rejected_env_names: usize,
}

/// Read legacy `preferences.json` strictly read-only and build a validated `PoolConfig`.
pub fn import_legacy_preferences(
    src_path: &Path,
) -> Result<(PoolConfig, ImportSummary), PoolError> {
    let raw = fs::read_to_string(src_path)?;
    let doc: Value = serde_json::from_str(&raw)?;
    let policy_val = doc.get("poolPolicy").unwrap_or(&Value::Null);

    let legacy_max_cost_tier = policy_val
        .get("maxCostTier")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let max_global_concurrency = policy_val
        .get("maxGlobalConcurrency")
        .and_then(Value::as_u64)
        .map(|v| (v as usize).max(1))
        .unwrap_or(6);
    let max_cli_concurrency = policy_val
        .get("maxCliConcurrency")
        .and_then(Value::as_u64)
        .map(|v| (v as usize).max(1))
        .unwrap_or(6);
    let allow_external_writer = policy_val
        .get("allowExternalWriter")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let dynamic_cli_model = policy_val
        .get("dynamicCliModel")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let cli_allowed_models = string_array(policy_val.get("cliAllowedModels"));

    let mut endpoints = Vec::new();
    let mut skipped_endpoints = Vec::new();
    let mut dropped_inline_secrets = 0usize;
    let mut dropped_sensitive_headers = 0usize;
    let mut rejected_env_names = 0usize;

    if let Some(items) = policy_val
        .get("openaiCompatEndpoints")
        .and_then(Value::as_array)
    {
        for (idx, item) in items.iter().enumerate() {
            let Some(obj) = item.as_object() else {
                skipped_endpoints.push(format!("ep[{idx}]: not an object"));
                continue;
            };
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("endpoint-{idx}"));

            // Count and drop any inline secret fields without inspecting their values.
            for secret_field in ["apiKey", "token", "secret", "authHeader", "password"] {
                if obj.get(secret_field).is_some_and(|v| !v.is_null()) {
                    dropped_inline_secrets += 1;
                }
            }

            let protocol = obj
                .get("protocol")
                .and_then(Value::as_str)
                .unwrap_or("openai")
                .to_ascii_lowercase();
            if protocol != "openai" && protocol != "openai-compat" && protocol != "openai_compat" {
                skipped_endpoints.push(format!("{id}: unsupported protocol `{protocol}`"));
                continue;
            }

            let Some(base_url) = obj
                .get("baseUrl")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                skipped_endpoints.push(format!("{id}: missing baseUrl"));
                continue;
            };
            let allow_private_network = obj
                .get("allowPrivateNetwork")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if let Err(err) = validate_endpoint_url(base_url, allow_private_network) {
                skipped_endpoints.push(format!("{id}: {err}"));
                continue;
            }

            let api_key_env = match obj
                .get("apiKeyEnv")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(name) => match validate_api_key_env_name(name) {
                    Ok(()) => Some(name.to_owned()),
                    Err(_) => {
                        rejected_env_names += 1;
                        None
                    }
                },
                None => None,
            };

            let mut headers = BTreeMap::new();
            if let Some(hdr_obj) = obj.get("headers").and_then(Value::as_object) {
                for (k, v) in hdr_obj {
                    let Some(val) = v.as_str() else {
                        dropped_sensitive_headers += 1;
                        continue;
                    };
                    if validate_header(k, val).is_ok() {
                        headers.insert(k.trim().to_owned(), val.to_owned());
                    } else {
                        dropped_sensitive_headers += 1;
                    }
                }
            }

            let family = obj
                .get("family")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("openai")
                .to_ascii_lowercase();
            let model = obj
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("auto")
                .to_owned();
            let cost_tier = obj
                .get("costTier")
                .and_then(Value::as_str)
                .and_then(CostTier::parse)
                .unwrap_or(CostTier::PaidHigh);

            endpoints.push(EndpointConfig {
                id: id.clone(),
                display_name: obj
                    .get("displayName")
                    .and_then(Value::as_str)
                    .unwrap_or(&id)
                    .to_owned(),
                enabled: obj.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                family,
                base_url: base_url.to_owned(),
                api_key_env,
                model,
                allowed_models: string_array(obj.get("allowedModels")),
                cost_tier,
                capabilities: string_array(obj.get("capabilities")),
                rank: obj
                    .get("rank")
                    .and_then(Value::as_i64)
                    .map(|v| v.clamp(i32::MIN as i64, i32::MAX as i64) as i32)
                    .unwrap_or(0),
                max_concurrency: obj
                    .get("maxConcurrency")
                    .and_then(Value::as_u64)
                    .map(|v| (v as usize).max(1))
                    .unwrap_or(2),
                timeout_ms: obj
                    .get("timeoutMs")
                    .and_then(Value::as_u64)
                    .map(|v| v.max(50))
                    .unwrap_or(60_000),
                allow_private_network,
                supports_tools: obj
                    .get("supportsTools")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                max_output_tokens: obj
                    .get("maxOutputTokens")
                    .and_then(Value::as_u64)
                    .filter(|&v| v >= 1 && v <= u32::MAX as u64)
                    .map(|v| v as u32),
                headers,
                ..Default::default()
            });
        }
    }

    let mut cli_accounts = Vec::new();
    if let Some(profiles) = policy_val.get("cliSlotProfiles").and_then(Value::as_object) {
        for (name, val) in profiles {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some(obj) = val.as_object() else {
                continue;
            };
            cli_accounts.push(CliAccountConfig {
                account: trimmed.to_owned(),
                display_name: obj
                    .get("displayName")
                    .and_then(Value::as_str)
                    .unwrap_or(trimmed)
                    .to_owned(),
                enabled: obj.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                model: obj
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("gemini-4-neon-low")
                    .to_owned(),
                rank: obj
                    .get("rank")
                    .and_then(Value::as_i64)
                    .map(|v| v.clamp(i32::MIN as i64, i32::MAX as i64) as i32)
                    .unwrap_or(0),
                isolation: obj
                    .get("isolation")
                    .and_then(Value::as_str)
                    .unwrap_or("worktree")
                    .to_owned(),
                max_concurrency: obj
                    .get("maxConcurrency")
                    .and_then(Value::as_u64)
                    .map(|v| (v as usize).max(1))
                    .unwrap_or(2),
                max_output_tokens: obj
                    .get("maxOutputTokens")
                    .and_then(Value::as_u64)
                    .filter(|&v| v >= 1 && v <= u32::MAX as u64)
                    .map(|v| v as u32),
                ..Default::default()
            });
        }
    }

    let cfg = PoolConfig {
        schema_version: POOL_CONFIG_SCHEMA_VERSION,
        policy: PoolPolicy {
            // Always default to free_pool on import; never silently carry over paid ceilings.
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency,
            max_cli_concurrency,
            allow_external_writer,
            dynamic_cli_model,
            cli_allowed_models,
            outbound_secret_policy: axon_security::l0_redact::OutboundSecretPolicy::Block,
            ..PoolPolicy::default()
        },
        endpoints,
        cli_accounts,
        cli_dispatch_script: None,
        ..Default::default()
    };
    cfg.validate()?;

    let summary = ImportSummary {
        source_path: src_path.display().to_string(),
        legacy_max_cost_tier,
        imported_max_cost_tier: CostTier::FreePool.as_str().to_owned(),
        imported_endpoints: cfg.endpoints.len(),
        skipped_endpoints,
        imported_cli_accounts: cfg.cli_accounts.len(),
        dropped_inline_secrets,
        dropped_sensitive_headers,
        rejected_env_names,
    };
    Ok((cfg, summary))
}

fn string_array(val: Option<&Value>) -> Vec<String> {
    val.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}
