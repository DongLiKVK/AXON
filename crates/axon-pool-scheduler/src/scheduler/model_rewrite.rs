//! Strict cross-slot model compatibility checks and safe model rewriting (P0-02).
//!
//! When failing over or routing across endpoints with heterogeneous model allowlists,
//! sending an incompatible `req.model` produces deterministic HTTP 400/404 failures.
//! This module resolves the effective model against `EndpointConfig::allowed_models`
//! and `PolicyProfile::strict_model_rewrite` while honoring explicit `slot_id` pins.

use axon_pool_transport::config::EndpointConfig;

/// Return `true` when `model` is compatible with `ep`.
///
/// - When `ep.allowed_models` is non-empty, `model` must match one entry (case-insensitive).
/// - When `ep.allowed_models` is empty, `model` must match `ep.model` (case-insensitive).
pub fn is_model_allowed_on_endpoint(model: &str, ep: &EndpointConfig) -> bool {
    let trimmed = model.trim();
    if trimmed.is_empty() {
        return true;
    }
    if ep.allowed_models.is_empty() {
        return trimmed.eq_ignore_ascii_case(ep.model.trim());
    }
    ep.allowed_models
        .iter()
        .any(|allowed| allowed.trim().eq_ignore_ascii_case(trimmed))
}

/// Resolve the effective model name to send to `ep`.
///
/// - If `requested` is `None` or empty, returns `ep.model`.
/// - If `requested` is compatible with `ep`, returns `requested.trim()`.
/// - If `requested` is incompatible:
///   - When `strict_model_rewrite && !explicitly_pinned_to_endpoint`, rewrites to `ep.model`.
///   - Otherwise preserves `requested.trim()` so explicit pins and disabled-flag callers remain untouched.
pub fn resolve_endpoint_model(
    requested: Option<&str>,
    ep: &EndpointConfig,
    strict_model_rewrite: bool,
    explicitly_pinned_to_endpoint: bool,
) -> String {
    let Some(req_model) = requested.map(str::trim).filter(|s| !s.is_empty()) else {
        return ep.model.clone();
    };
    if is_model_allowed_on_endpoint(req_model, ep) {
        return req_model.to_string();
    }
    if strict_model_rewrite && !explicitly_pinned_to_endpoint {
        return ep.model.clone();
    }
    req_model.to_string()
}

/// Return `true` when `slot_pin` explicitly targets `ep.id`.
pub fn is_pinned_to_endpoint(slot_pin: Option<&str>, ep: &EndpointConfig) -> bool {
    slot_pin
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .is_some_and(|pin| pin.eq_ignore_ascii_case(&ep.id))
}
