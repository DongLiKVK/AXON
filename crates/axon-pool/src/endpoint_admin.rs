//! Sanitized HTTP endpoint management and `/v1/models` discovery for the loopback dashboard.
//!
//! Keeps `pool.toml` strictly secret-free while allowing users to add, edit, toggle, or remove
//! third-party OpenAI-compatible relay endpoints and manually fetch upstream model lists.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::PoolScheduler;
use crate::config::{
    CostTier, EndpointConfig, PoolConfig, is_loopback_host, validate_api_key_env_name,
    validate_endpoint_url, validate_header,
};
use crate::http::{fetch_openai_models, parse_endpoint_url};
use crate::secrets::{SecretStore, validate_secret_value};

const DEFAULT_FETCH_MODELS_TIMEOUT_MS: u64 = 15_000;
const MAX_ENDPOINT_ID_LEN: usize = 64;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FetchModelsPayload {
    #[serde(default)]
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    endpoint_id: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    allow_private_network: bool,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpsertEndpointPayload {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    family: Option<String>,
    #[serde(default)]
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    clear_api_key: bool,
    #[serde(default)]
    model: String,
    #[serde(default)]
    allowed_models: Vec<String>,
    #[serde(default)]
    cost_tier: Option<String>,
    #[serde(default)]
    capabilities: Option<Vec<String>>,
    #[serde(default)]
    rank: Option<i32>,
    #[serde(default)]
    max_concurrency: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    allow_private_network: Option<bool>,
    #[serde(default)]
    supports_tools: Option<bool>,
    #[serde(default)]
    max_output_tokens: Option<u32>,
    #[serde(default)]
    headers: Option<BTreeMap<String, String>>,
}

fn default_true() -> bool {
    true
}

/// Normalize user-entered relay Base URL (auto-completing scheme and stripping leaf suffixes).
pub fn normalize_user_base_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        let host_part = trimmed.split('/').next().unwrap_or(trimmed);
        let host_only = if host_part.starts_with('[') {
            host_part
                .find(']')
                .map(|i| &host_part[..=i])
                .unwrap_or(host_part)
        } else {
            host_part.split(':').next().unwrap_or(host_part)
        };
        let is_local = host_only.eq_ignore_ascii_case("localhost")
            || host_only == "127.0.0.1"
            || host_only == "[::1]";
        if is_local {
            format!("http://{trimmed}")
        } else {
            format!("https://{trimmed}")
        }
    };

    let mut clean = with_scheme.trim_end_matches('/').to_string();
    for suffix in ["/chat/completions", "/models"] {
        if let Some(stripped) = clean.strip_suffix(suffix) {
            clean = stripped.trim_end_matches('/').to_string();
            break;
        }
    }
    clean
}

/// Build sanitized endpoint configuration snapshot for the dashboard editor.
pub fn list_endpoints_payload(cfg: &PoolConfig, scheduler: &PoolScheduler) -> Value {
    let store = scheduler.secret_store();
    let items: Vec<Value> = cfg
        .endpoints
        .iter()
        .map(|ep| {
            let key_present = ep
                .api_key_env
                .as_deref()
                .is_none_or(|env_name| scheduler.has_api_key(env_name));
            let key_in_vault = ep
                .api_key_env
                .as_deref()
                .is_some_and(|env_name| store.has_stored_key(env_name));
            json!({
                "id": ep.id,
                "displayName": ep.display_name,
                "enabled": ep.enabled,
                "family": ep.family,
                "baseUrl": ep.base_url,
                "apiKeyEnv": ep.api_key_env,
                "keyPresent": key_present,
                "keyStoredInVault": key_in_vault,
                "model": ep.model,
                "allowedModels": ep.allowed_models,
                "costTier": ep.cost_tier.as_str(),
                "capabilities": ep.capabilities,
                "rank": ep.rank,
                "maxConcurrency": ep.max_concurrency,
                "timeoutMs": ep.timeout_ms,
                "allowPrivateNetwork": ep.allow_private_network,
                "supportsTools": ep.supports_tools,
                "maxOutputTokens": ep.max_output_tokens,
                "hostKind": if is_loopback_host(&ep.base_url) { "loopback" } else { "remote" },
            })
        })
        .collect();

    json!({
        "ok": true,
        "maxCostTier": cfg.policy.max_cost_tier.as_str(),
        "endpoints": items,
    })
}

/// Fetch `/v1/models` from a candidate or saved relay endpoint without exposing stored secrets.
pub fn fetch_models_action(
    body: &[u8],
    cfg: &PoolConfig,
    scheduler: &PoolScheduler,
    cancel: &AtomicBool,
) -> Result<Value, (u16, &'static str, String)> {
    let payload: FetchModelsPayload = serde_json::from_slice(body)
        .map_err(|_| (400, "Bad Request", "无效的 JSON 请求体".to_string()))?;

    let base_url = normalize_user_base_url(&payload.base_url);
    if base_url.is_empty() {
        return Err((400, "Bad Request", "请先填写中转站 Base URL".to_string()));
    }
    validate_endpoint_url(&base_url, payload.allow_private_network)
        .map_err(|msg| (400, "Bad Request", format!("Base URL 校验未通过: {msg}")))?;

    for (k, v) in &payload.headers {
        validate_header(k, v)
            .map_err(|msg| (400, "Bad Request", format!("请求头校验未通过: {msg}")))?;
    }

    let resolved_key: Option<String> = match payload
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(inline_key) => {
            validate_secret_value(inline_key).map_err(|msg| (400, "Bad Request", msg))?;
            Some(inline_key.to_string())
        }
        None => {
            if let Some(ep_id) = payload
                .endpoint_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let saved = cfg
                    .endpoints
                    .iter()
                    .find(|e| e.id.eq_ignore_ascii_case(ep_id))
                    .ok_or_else(|| (404, "Not Found", format!("未找到已保存端点 `{ep_id}`")))?;
                if !same_origin(&base_url, &saved.base_url) {
                    return Err((
                        400,
                        "Bad Request",
                        "修改中转站协议、域名或端口后，请重新输入 API Key 再获取模型（防止原站点密钥外发到新地址）"
                            .into(),
                    ));
                }
                saved
                    .api_key_env
                    .as_deref()
                    .and_then(|env_name| scheduler.resolve_api_key(env_name))
            } else if let Some(env_name) = payload
                .api_key_env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                validate_api_key_env_name(env_name)
                    .map_err(|msg| (400, "Bad Request", format!("环境变量名无效: {msg}")))?;
                let origin_bound = is_loopback_host(&base_url)
                    || cfg.endpoints.iter().any(|e| {
                        e.api_key_env.as_deref() == Some(env_name)
                            && same_origin(&base_url, &e.base_url)
                    });
                if !origin_bound {
                    return Err((
                        400,
                        "Bad Request",
                        "首次为远程中转站绑定已有环境变量时，请先保存端点或直接粘贴 API Key 拉取模型"
                            .into(),
                    ));
                }
                scheduler.resolve_api_key(env_name)
            } else {
                None
            }
        }
    };

    let timeout_ms = payload
        .timeout_ms
        .unwrap_or(DEFAULT_FETCH_MODELS_TIMEOUT_MS)
        .clamp(1_000, 60_000);

    let res = fetch_openai_models(
        &base_url,
        resolved_key.as_deref(),
        &payload.headers,
        payload.allow_private_network,
        timeout_ms,
        cancel,
    )
    .map_err(|e| {
        let (redacted, _, _) = axon_security::l0_redact::redact_text_lossless(&e.to_string());
        (502, "Bad Gateway", format!("获取模型列表失败: {redacted}"))
    })?;

    Ok(json!({
        "ok": true,
        "baseUrl": base_url,
        "fetchedPath": res.fetched_path,
        "latencyMs": res.latency_ms,
        "count": res.models.len(),
        "models": res.models,
    }))
}

/// Apply an endpoint create or update onto a cloned `PoolConfig` and persist any supplied secret.
pub fn upsert_endpoint_action(
    body: &[u8],
    current_cfg: &PoolConfig,
    secrets: &SecretStore,
) -> Result<(PoolConfig, String, bool), (u16, &'static str, String)> {
    let payload: UpsertEndpointPayload = serde_json::from_slice(body)
        .map_err(|_| (400, "Bad Request", "无效的 JSON 请求体".to_string()))?;

    let is_create = payload
        .mode
        .as_deref()
        .map(str::trim)
        .is_none_or(|m| m.eq_ignore_ascii_case("create"));

    let base_url = normalize_user_base_url(&payload.base_url);
    if base_url.is_empty() {
        return Err((400, "Bad Request", "Base URL 不能为空".into()));
    }

    let existing_ids: BTreeSet<String> = current_cfg
        .endpoints
        .iter()
        .map(|e| e.id.to_ascii_lowercase())
        .collect();

    let id = match payload
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw_id) => {
            validate_endpoint_id(raw_id).map_err(|msg| (400, "Bad Request", msg))?;
            raw_id.to_string()
        }
        None if is_create => derive_unique_endpoint_id(
            payload.display_name.as_deref().unwrap_or(""),
            &base_url,
            &existing_ids,
        ),
        None => {
            return Err((400, "Bad Request", "更新端点时必须提供端点 id".into()));
        }
    };

    let existing_idx = current_cfg
        .endpoints
        .iter()
        .position(|e| e.id.eq_ignore_ascii_case(&id));

    if is_create && existing_idx.is_some() {
        return Err((
            409,
            "Conflict",
            format!("端点 ID `{id}` 已存在，请换一个 ID 或点击已有卡片编辑"),
        ));
    }
    if !is_create && existing_idx.is_none() {
        return Err((404, "Not Found", format!("端点 ID `{id}` 不存在")));
    }
    let existing = existing_idx.map(|idx| &current_cfg.endpoints[idx]);
    let actual_id = existing.map_or(id, |e| e.id.clone());

    let model = payload.model.trim().to_string();
    if model.is_empty() {
        return Err((
            400,
            "Bad Request",
            "请填写或从模型列表中选择一个默认主模型".into(),
        ));
    }

    let mut allowed_models: Vec<String> = Vec::new();
    let mut seen_models = BTreeSet::new();
    for m in &payload.allowed_models {
        let trimmed = m.trim();
        if !trimmed.is_empty() && seen_models.insert(trimmed.to_string()) {
            allowed_models.push(trimmed.to_string());
        }
    }
    if !allowed_models.is_empty() && !seen_models.contains(&model) {
        allowed_models.insert(0, model.clone());
    }

    let family = payload
        .family
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| existing.map(|e| e.family.as_str()))
        .unwrap_or("openai")
        .to_string();

    let display_name = payload
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            existing
                .map(|e| e.display_name.clone())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| default_display_name(&base_url, &actual_id));

    let cost_tier = match payload
        .cost_tier
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => CostTier::parse(raw).ok_or_else(|| {
            (
                400,
                "Bad Request",
                format!("无效的费用档位 `{raw}`（可选 free_pool/paid_low/paid_mid/paid_high）"),
            )
        })?,
        None => existing.map_or(CostTier::FreePool, |e| e.cost_tier),
    };

    let allow_private_network = payload
        .allow_private_network
        .unwrap_or_else(|| existing.is_some_and(|e| e.allow_private_network));
    let supports_tools = payload
        .supports_tools
        .unwrap_or_else(|| existing.is_none_or(|e| e.supports_tools));
    let max_concurrency = payload
        .max_concurrency
        .unwrap_or_else(|| existing.map_or(2, |e| e.max_concurrency));
    if !(1..=32).contains(&max_concurrency) {
        return Err((400, "Bad Request", "最大并发数需在 1..=32 之间".into()));
    }
    let timeout_ms = payload
        .timeout_ms
        .unwrap_or_else(|| existing.map_or(120_000, |e| e.timeout_ms));
    let rank = payload
        .rank
        .unwrap_or_else(|| existing.map_or(60, |e| e.rank));
    let max_output_tokens = payload
        .max_output_tokens
        .or_else(|| existing.and_then(|e| e.max_output_tokens));
    let capabilities = payload.capabilities.unwrap_or_else(|| {
        existing
            .map(|e| e.capabilities.clone())
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| vec!["text".into(), "code".into()])
    });
    let headers = payload
        .headers
        .unwrap_or_else(|| existing.map_or_else(BTreeMap::new, |e| e.headers.clone()));

    let inline_key = payload
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let explicit_env = payload
        .api_key_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let api_key_env = if payload.clear_api_key && inline_key.is_none() {
        None
    } else if inline_key.is_some() {
        let env_name = match explicit_env {
            Some(e) => e.to_string(),
            None => existing
                .and_then(|e| e.api_key_env.clone())
                .unwrap_or_else(|| default_env_name_for_id(&actual_id)),
        };
        validate_api_key_env_name(&env_name)
            .map_err(|msg| (400, "Bad Request", format!("环境变量名无效: {msg}")))?;
        Some(env_name)
    } else if let Some(env_name) = explicit_env {
        validate_api_key_env_name(env_name)
            .map_err(|msg| (400, "Bad Request", format!("环境变量名无效: {msg}")))?;
        Some(env_name.to_string())
    } else {
        existing.and_then(|e| e.api_key_env.clone())
    };

    if let Some(key) = inline_key {
        validate_secret_value(key).map_err(|msg| (400, "Bad Request", msg))?;
    }

    let next_ep = EndpointConfig {
        id: actual_id.clone(),
        display_name,
        enabled: payload.enabled,
        family,
        base_url,
        api_key_env: api_key_env.clone(),
        model,
        allowed_models,
        cost_tier,
        capabilities,
        rank,
        max_concurrency,
        timeout_ms,
        allow_private_network,
        supports_tools,
        max_output_tokens,
        headers,
        pool_tier: existing.and_then(|e| e.pool_tier),
        billing: existing.and_then(|e| e.billing),
        effort_tiers: existing.map(|e| e.effort_tiers.clone()).unwrap_or_default(),
        is_relay: existing.is_some_and(|e| e.is_relay), stream: existing.is_some_and(|e| e.stream),
    };

    let mut next_cfg = current_cfg.clone();
    if let Some(idx) = existing_idx {
        next_cfg.endpoints[idx] = next_ep;
    } else {
        next_cfg.endpoints.push(next_ep);
    }
    next_cfg
        .validate()
        .map_err(|e| (400, "Bad Request", e.to_string()))?;

    // Persist secret changes only after PoolConfig validation succeeds.
    if payload.clear_api_key
        && inline_key.is_none()
        && let Some(old_env) = existing.and_then(|e| e.api_key_env.as_deref())
    {
        let still_referenced = next_cfg
            .endpoints
            .iter()
            .any(|e| e.api_key_env.as_deref() == Some(old_env));
        if !still_referenced {
            secrets
                .remove_key(old_env)
                .map_err(|e| (500, "Internal Server Error", format!("清理密钥仓失败: {e}")))?;
        }
    }
    if let (Some(key), Some(env_name)) = (inline_key, api_key_env.as_deref()) {
        secrets.set_key(env_name, key).map_err(|e| {
            (
                500,
                "Internal Server Error",
                format!("保存密钥到本地密钥仓失败: {e}"),
            )
        })?;
    }

    Ok((next_cfg, actual_id, existing_idx.is_none()))
}

/// Remove an endpoint by ID and purge its exclusive vault key if unreferenced by other endpoints.
pub fn delete_endpoint_action(
    endpoint_id: &str,
    current_cfg: &PoolConfig,
    secrets: &SecretStore,
) -> Result<PoolConfig, (u16, &'static str, String)> {
    let trimmed = endpoint_id.trim();
    validate_endpoint_id(trimmed).map_err(|msg| (400, "Bad Request", msg))?;

    let Some(idx) = current_cfg
        .endpoints
        .iter()
        .position(|e| e.id.eq_ignore_ascii_case(trimmed))
    else {
        return Err((404, "Not Found", format!("端点 `{trimmed}` 不存在")));
    };

    let mut next_cfg = current_cfg.clone();
    let removed = next_cfg.endpoints.remove(idx);
    next_cfg
        .validate()
        .map_err(|e| (400, "Bad Request", e.to_string()))?;

    if let Some(ref env_name) = removed.api_key_env {
        let still_referenced = next_cfg
            .endpoints
            .iter()
            .any(|e| e.api_key_env.as_deref() == Some(env_name.as_str()));
        if !still_referenced {
            let _ = secrets.remove_key(env_name);
        }
    }
    Ok(next_cfg)
}

pub fn validate_endpoint_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > MAX_ENDPOINT_ID_LEN {
        return Err(format!("端点 ID 长度需在 1..={MAX_ENDPOINT_ID_LEN} 之间"));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err("端点 ID 仅允许英文字母、数字、连字符 (-)、下划线 (_) 与点号 (.)".into());
    }
    Ok(())
}

fn same_origin(url_a: &str, url_b: &str) -> bool {
    let (Ok(a), Ok(b)) = (parse_endpoint_url(url_a), parse_endpoint_url(url_b)) else {
        return false;
    };
    a.tls == b.tls && a.port == b.port && a.host.eq_ignore_ascii_case(&b.host)
}

fn default_env_name_for_id(id: &str) -> String {
    let mut slug = String::new();
    let mut prev_under = false;
    for ch in id.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_uppercase());
            prev_under = false;
        } else if !prev_under && !slug.is_empty() {
            slug.push('_');
            prev_under = true;
        }
    }
    while slug.ends_with('_') {
        slug.pop();
    }
    if slug.is_empty() {
        slug.push_str("CUSTOM");
    }
    format!("AXON_RELAY_{slug}_API_KEY")
}

fn default_display_name(base_url: &str, fallback_id: &str) -> String {
    if let Ok(parsed) = parse_endpoint_url(base_url) {
        format!("中转站 · {}", parsed.host_header())
    } else {
        fallback_id.to_string()
    }
}

fn derive_unique_endpoint_id(
    display_name: &str,
    base_url: &str,
    existing_lower: &BTreeSet<String>,
) -> String {
    let mut raw_slug = slugify_ascii(display_name);
    if raw_slug.is_empty()
        && let Ok(parsed) = parse_endpoint_url(base_url)
    {
        raw_slug = slugify_ascii(&parsed.host);
    }
    if raw_slug.is_empty() {
        raw_slug = "custom".to_string();
    }
    if raw_slug.len() > 44 {
        raw_slug.truncate(44);
        while raw_slug.ends_with('-') {
            raw_slug.pop();
        }
    }
    let base = if raw_slug.starts_with("relay-") {
        raw_slug
    } else {
        format!("relay-{raw_slug}")
    };
    if !existing_lower.contains(&base.to_ascii_lowercase()) {
        return base;
    }
    for n in 2..1000 {
        let cand = format!("{base}-{n}");
        if !existing_lower.contains(&cand.to_ascii_lowercase()) {
            return cand;
        }
    }
    format!("{base}-x")
}

fn slugify_ascii(input: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_user_base_urls_cleanly() {
        assert_eq!(
            normalize_user_base_url("api.example.com/v1/"),
            "https://api.example.com/v1"
        );
        assert_eq!(
            normalize_user_base_url("https://api.example.com/v1/chat/completions"),
            "https://api.example.com/v1"
        );
        assert_eq!(
            normalize_user_base_url("https://api.example.com/v1/models"),
            "https://api.example.com/v1"
        );
        assert_eq!(
            normalize_user_base_url("127.0.0.1:11434/v1"),
            "http://127.0.0.1:11434/v1"
        );
        assert_eq!(
            normalize_user_base_url("localhost:8080"),
            "http://localhost:8080"
        );
    }

    #[test]
    fn upsert_and_delete_endpoint_preserve_secret_free_toml() {
        let secrets = SecretStore::empty();
        let base_cfg = PoolConfig::default();
        let fake_key = format!("{}-{}", "unit", "alpha_123456");
        let req = json!({
            "mode": "create",
            "displayName": "My Relay",
            "baseUrl": "api.myrelay.test/v1/chat/completions",
            "apiKey": fake_key,
            "model": "gpt-4.1-mini",
            "allowedModels": ["deepseek-v3"],
            "costTier": "free_pool",
            "maxConcurrency": 3,
            "supportsTools": true
        });
        let (cfg1, id, created) =
            upsert_endpoint_action(&serde_json::to_vec(&req).unwrap(), &base_cfg, &secrets)
                .unwrap();
        assert!(created);
        assert_eq!(id, "relay-my-relay");
        assert_eq!(cfg1.endpoints.len(), 1);
        let ep = &cfg1.endpoints[0];
        assert_eq!(ep.base_url, "https://api.myrelay.test/v1");
        assert_eq!(ep.allowed_models, vec!["gpt-4.1-mini", "deepseek-v3"]);
        assert_eq!(
            ep.api_key_env.as_deref(),
            Some("AXON_RELAY_RELAY_MY_RELAY_API_KEY")
        );
        assert_eq!(
            secrets
                .resolve("AXON_RELAY_RELAY_MY_RELAY_API_KEY")
                .as_deref(),
            Some(fake_key.as_str())
        );

        let serialized_toml = toml::to_string_pretty(&cfg1).unwrap();
        assert!(!serialized_toml.contains(&fake_key));

        let cfg2 = delete_endpoint_action(&id, &cfg1, &secrets).unwrap();
        assert!(cfg2.endpoints.is_empty());
        assert!(!secrets.has_stored_key("AXON_RELAY_RELAY_MY_RELAY_API_KEY"));
    }
}
