//! Read-only, secret-safe importer from legacy `~/.axon/preferences.json`.
//!
//! Never reads, copies, logs, or prints inline API keys, tokens, cookies, sensitive headers,
//! or environment variable values. Always resets `policy.max_cost_tier` to `free_pool`.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::{Map, Value};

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

#[derive(Default)]
struct EndpointImportStats {
    skipped_endpoints: Vec<String>,
    dropped_inline_secrets: usize,
    dropped_sensitive_headers: usize,
    rejected_env_names: usize,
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

    let mut stats = EndpointImportStats::default();
    let endpoints = import_endpoints(policy_val, &mut stats);
    let cli_accounts = import_cli_accounts(policy_val);

    let cfg = PoolConfig {
        schema_version: POOL_CONFIG_SCHEMA_VERSION,
        policy: import_policy(policy_val),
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
        skipped_endpoints: stats.skipped_endpoints,
        imported_cli_accounts: cfg.cli_accounts.len(),
        dropped_inline_secrets: stats.dropped_inline_secrets,
        dropped_sensitive_headers: stats.dropped_sensitive_headers,
        rejected_env_names: stats.rejected_env_names,
    };
    Ok((cfg, summary))
}

fn import_policy(policy_val: &Value) -> PoolPolicy {
    PoolPolicy {
        // Always default to free_pool on import; never silently carry over paid ceilings.
        max_cost_tier: CostTier::FreePool,
        max_global_concurrency: policy_val
            .get("maxGlobalConcurrency")
            .and_then(Value::as_u64)
            .map(|v| (v as usize).max(1))
            .unwrap_or(6),
        max_cli_concurrency: policy_val
            .get("maxCliConcurrency")
            .and_then(Value::as_u64)
            .map(|v| (v as usize).max(1))
            .unwrap_or(6),
        allow_external_writer: policy_val
            .get("allowExternalWriter")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        dynamic_cli_model: policy_val
            .get("dynamicCliModel")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        cli_allowed_models: string_array(policy_val.get("cliAllowedModels")),
        outbound_secret_policy: axon_security::l0_redact::OutboundSecretPolicy::Block,
        ..PoolPolicy::default()
    }
}

fn import_endpoints(policy_val: &Value, stats: &mut EndpointImportStats) -> Vec<EndpointConfig> {
    let Some(items) = policy_val
        .get("openaiCompatEndpoints")
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| parse_legacy_endpoint(idx, item, stats))
        .collect()
}

fn parse_legacy_endpoint(
    idx: usize,
    item: &Value,
    stats: &mut EndpointImportStats,
) -> Option<EndpointConfig> {
    let Some(obj) = item.as_object() else {
        stats
            .skipped_endpoints
            .push(format!("ep[{idx}]: not an object"));
        return None;
    };
    let id = trimmed_non_empty_str(obj.get("id"))
        .map(str::to_owned)
        .unwrap_or_else(|| format!("endpoint-{idx}"));

    // Count and drop any inline secret fields without inspecting their values.
    for secret_field in ["apiKey", "token", "secret", "authHeader", "password"] {
        if obj.get(secret_field).is_some_and(|v| !v.is_null()) {
            stats.dropped_inline_secrets += 1;
        }
    }

    let protocol = obj
        .get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("openai")
        .to_ascii_lowercase();
    if protocol != "openai" && protocol != "openai-compat" && protocol != "openai_compat" {
        stats
            .skipped_endpoints
            .push(format!("{id}: unsupported protocol `{protocol}`"));
        return None;
    }

    let Some(base_url) = trimmed_non_empty_str(obj.get("baseUrl")) else {
        stats
            .skipped_endpoints
            .push(format!("{id}: missing baseUrl"));
        return None;
    };
    let allow_private_network = obj
        .get("allowPrivateNetwork")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if let Err(err) = validate_endpoint_url(base_url, allow_private_network) {
        stats.skipped_endpoints.push(format!("{id}: {err}"));
        return None;
    }

    let api_key_env = parse_api_key_env(obj, &mut stats.rejected_env_names);
    let headers = parse_endpoint_headers(obj, &mut stats.dropped_sensitive_headers);

    Some(EndpointConfig {
        id: id.clone(),
        display_name: obj
            .get("displayName")
            .and_then(Value::as_str)
            .unwrap_or(&id)
            .to_owned(),
        enabled: obj.get("enabled").and_then(Value::as_bool).unwrap_or(true),
        family: trimmed_non_empty_str(obj.get("family"))
            .unwrap_or("openai")
            .to_ascii_lowercase(),
        base_url: base_url.to_owned(),
        api_key_env,
        model: trimmed_non_empty_str(obj.get("model"))
            .unwrap_or("auto")
            .to_owned(),
        allowed_models: string_array(obj.get("allowedModels")),
        cost_tier: obj
            .get("costTier")
            .and_then(Value::as_str)
            .and_then(CostTier::parse)
            .unwrap_or(CostTier::PaidHigh),
        capabilities: string_array(obj.get("capabilities")),
        rank: parse_rank(obj.get("rank")),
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
        max_output_tokens: parse_max_output_tokens(obj.get("maxOutputTokens")),
        headers,
        ..Default::default()
    })
}

fn parse_api_key_env(obj: &Map<String, Value>, rejected_env_names: &mut usize) -> Option<String> {
    let name = trimmed_non_empty_str(obj.get("apiKeyEnv"))?;
    match validate_api_key_env_name(name) {
        Ok(()) => Some(name.to_owned()),
        Err(_) => {
            *rejected_env_names += 1;
            None
        }
    }
}

fn parse_endpoint_headers(
    obj: &Map<String, Value>,
    dropped_sensitive_headers: &mut usize,
) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    if let Some(hdr_obj) = obj.get("headers").and_then(Value::as_object) {
        for (k, v) in hdr_obj {
            let Some(val) = v.as_str() else {
                *dropped_sensitive_headers += 1;
                continue;
            };
            if validate_header(k, val).is_ok() {
                headers.insert(k.trim().to_owned(), val.to_owned());
            } else {
                *dropped_sensitive_headers += 1;
            }
        }
    }
    headers
}

fn import_cli_accounts(policy_val: &Value) -> Vec<CliAccountConfig> {
    let Some(profiles) = policy_val.get("cliSlotProfiles").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut cli_accounts = Vec::new();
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
            model: trimmed_non_empty_str(obj.get("model"))
                .unwrap_or("gemini-4-neon-low")
                .to_owned(),
            rank: parse_rank(obj.get("rank")),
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
            max_output_tokens: parse_max_output_tokens(obj.get("maxOutputTokens")),
            ..Default::default()
        });
    }
    cli_accounts
}

fn trimmed_non_empty_str(val: Option<&Value>) -> Option<&str> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn parse_rank(val: Option<&Value>) -> i32 {
    val.and_then(Value::as_i64)
        .map(|v| v.clamp(i32::MIN as i64, i32::MAX as i64) as i32)
        .unwrap_or(0)
}

fn parse_max_output_tokens(val: Option<&Value>) -> Option<u32> {
    val.and_then(Value::as_u64)
        .filter(|&v| v >= 1 && v <= u32::MAX as u64)
        .map(|v| v as u32)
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
