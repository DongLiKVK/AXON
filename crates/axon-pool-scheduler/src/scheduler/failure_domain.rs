//! Shared failure-domain circuit breaker and LAN `/health` `online_count` tracking (P0-04).
//!
//! Strictly enforces the v4.1 rule: **NEVER send active health probes to CLI accounts.**
//! Only HTTP/LAN endpoints share failure domains via `EndpointConfig::effective_failure_domain_id()`.

use std::collections::BTreeMap;
use std::sync::Mutex;

use axon_pool_transport::PoolError;
use axon_pool_transport::config::EndpointConfig;

/// Consecutive protocol failures across a shared failure domain before tripping domain cooldown.
pub const FAILURE_DOMAIN_TRIP_THRESHOLD: u32 = 2;
/// Base cooldown window applied when a failure domain trips on consecutive protocol failures.
pub const FAILURE_DOMAIN_COOLDOWN_MS: u64 = 45_000;
/// Maximum exponential cooldown window for a repeatedly failing domain.
pub const FAILURE_DOMAIN_MAX_COOLDOWN_MS: u64 = 300_000;
/// Cooldown applied when an explicit LAN `/health` probe reports `online_count == 0` or non-2xx.
pub const FAILURE_DOMAIN_HEALTH_UNHEALTHY_COOLDOWN_MS: u64 = 60_000;

/// Per-domain health state tracked in memory by [`FailureDomainTracker`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DomainHealthState {
    pub consecutive_protocol_failures: u32,
    pub open_until_ms: u64,
    pub online_count: Option<u64>,
    pub last_reason: Option<String>,
    pub updated_at_ms: u64,
}

/// Parsed outcome of an explicit LAN/HTTP `/health` JSON response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainHealthProbeResult {
    pub healthy: bool,
    pub online_count: Option<u64>,
    pub reason: Option<String>,
}

/// Parse a LAN `/health` HTTP response body.
///
/// Treats `"online_count": 0` or `"onlineCount": 0` (at top level or inside `"data"`) as
/// **unhealthy even when HTTP status is 200**.
pub fn parse_lan_health_body(http_status: u16, body: &str) -> DomainHealthProbeResult {
    if !(200..300).contains(&http_status) {
        return DomainHealthProbeResult {
            healthy: false,
            online_count: None,
            reason: Some(format!("http_{http_status}")),
        };
    }
    let Ok(val) = serde_json::from_str::<serde_json::Value>(body) else {
        return DomainHealthProbeResult {
            healthy: true,
            online_count: None,
            reason: None,
        };
    };
    let count = extract_online_count(&val);
    if count == Some(0) {
        return DomainHealthProbeResult {
            healthy: false,
            online_count: Some(0),
            reason: Some("online_count_zero".to_string()),
        };
    }
    DomainHealthProbeResult {
        healthy: true,
        online_count: count,
        reason: None,
    }
}

fn extract_online_count(val: &serde_json::Value) -> Option<u64> {
    let direct = val
        .get("online_count")
        .or_else(|| val.get("onlineCount"))
        .and_then(serde_json::Value::as_u64);
    if direct.is_some() {
        return direct;
    }
    val.get("data").and_then(|d| {
        d.get("online_count")
            .or_else(|| d.get("onlineCount"))
            .and_then(serde_json::Value::as_u64)
    })
}

/// Return `true` when `err` represents a shared-domain protocol/upstream outage (5xx, timeout,
/// TLS, connection failure). Rate limits (429), auth errors, cancellation, and capability failures
/// never trip a shared failure domain.
pub fn is_domain_protocol_failure_error(err: &PoolError) -> bool {
    match err {
        PoolError::Timeout | PoolError::Tls(_) => true,
        PoolError::Http { status: None, .. } => true,
        PoolError::Http {
            status: Some(code), ..
        } => (500..=599).contains(code),
        _ => false,
    }
}

/// Return `true` when a domain identifier refers to a CLI account slot (prohibited from active probes).
fn is_cli_domain(domain_id: &str) -> bool {
    domain_id.trim().to_ascii_lowercase().starts_with("cli:")
}

/// Thread-safe tracker isolating shared HTTP/LAN failure domains across concurrent requests.
#[derive(Debug, Default)]
pub struct FailureDomainTracker {
    domains: Mutex<BTreeMap<String, DomainHealthState>>,
}

impl FailureDomainTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a successful HTTP call against `domain_id`, clearing any failure streak and cooldown.
    pub fn record_success(&self, domain_id: &str, now_ms: u64) {
        let key = domain_id.trim().to_ascii_lowercase();
        if key.is_empty() || is_cli_domain(&key) {
            return;
        }
        let mut map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(key).or_default();
        entry.consecutive_protocol_failures = 0;
        entry.open_until_ms = 0;
        entry.last_reason = None;
        entry.updated_at_ms = now_ms;
    }

    /// Record a protocol failure against `domain_id`, opening the domain circuit once
    /// [`FAILURE_DOMAIN_TRIP_THRESHOLD`] consecutive failures are reached.
    pub fn record_protocol_failure(
        &self,
        domain_id: &str,
        reason: &str,
        now_ms: u64,
        base_cooldown_ms: u64,
        max_cooldown_ms: u64,
    ) -> DomainHealthState {
        let key = domain_id.trim().to_ascii_lowercase();
        if key.is_empty() || is_cli_domain(&key) {
            return DomainHealthState::default();
        }
        let mut map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(key).or_default();
        entry.consecutive_protocol_failures = entry.consecutive_protocol_failures.saturating_add(1);
        entry.last_reason = Some(reason.to_string());
        entry.updated_at_ms = now_ms;
        if entry.consecutive_protocol_failures >= FAILURE_DOMAIN_TRIP_THRESHOLD {
            let exp = (entry.consecutive_protocol_failures - FAILURE_DOMAIN_TRIP_THRESHOLD).min(4);
            let floor = base_cooldown_ms.max(FAILURE_DOMAIN_COOLDOWN_MS);
            let ceil = max_cooldown_ms.max(floor);
            let cooldown = floor.saturating_mul(1u64 << exp).min(ceil);
            entry.open_until_ms = entry.open_until_ms.max(now_ms.saturating_add(cooldown));
        }
        entry.clone()
    }

    /// Ingest the response of an explicit HTTP/LAN `/health` probe.
    ///
    /// Refuses any `cli:` identifier (hard v4.1 invariant: never probe CLI accounts).
    pub fn record_health_probe_response(
        &self,
        domain_id: &str,
        http_status: u16,
        body: &str,
        now_ms: u64,
        cooldown_ms: u64,
    ) -> DomainHealthProbeResult {
        let key = domain_id.trim().to_ascii_lowercase();
        if key.is_empty() || is_cli_domain(&key) {
            return DomainHealthProbeResult {
                healthy: true,
                online_count: None,
                reason: Some("cli_probe_forbidden".to_string()),
            };
        }
        let res = parse_lan_health_body(http_status, body);
        let mut map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        let entry = map.entry(key).or_default();
        entry.online_count = res.online_count;
        entry.updated_at_ms = now_ms;
        if res.healthy {
            entry.consecutive_protocol_failures = 0;
            entry.open_until_ms = 0;
            entry.last_reason = None;
        } else {
            entry.last_reason = res.reason.clone();
            let cd = cooldown_ms.max(1);
            entry.open_until_ms = entry.open_until_ms.max(now_ms.saturating_add(cd));
        }
        res
    }

    /// Return `Some(skip_reason)` when `domain_id` is currently in failure-domain cooldown.
    pub fn is_domain_unhealthy(&self, domain_id: &str, now_ms: u64) -> Option<String> {
        let key = domain_id.trim().to_ascii_lowercase();
        if key.is_empty() || is_cli_domain(&key) {
            return None;
        }
        let map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        let state = map.get(&key)?;
        if state.open_until_ms > now_ms {
            let reason = state.last_reason.as_deref().unwrap_or("protocol_failure");
            return Some(format!("failure_domain_open:{reason}"));
        }
        None
    }

    /// Return a cloned snapshot for one domain, if recorded.
    pub fn snapshot(&self, domain_id: &str) -> Option<DomainHealthState> {
        let key = domain_id.trim().to_ascii_lowercase();
        let map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&key).cloned()
    }

    /// Return a cloned snapshot of all tracked failure domains.
    pub fn all_snapshots(&self) -> BTreeMap<String, DomainHealthState> {
        let map = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        map.clone()
    }

    pub(crate) fn copy_from(&self, other: &Self) {
        let src = other.domains.lock().unwrap_or_else(|e| e.into_inner());
        let mut dst = self.domains.lock().unwrap_or_else(|e| e.into_inner());
        *dst = src.clone();
    }

    /// Check whether `ep`'s effective failure domain is currently blocked under `isolation_enabled`.
    pub fn endpoint_skip_reason(
        &self,
        ep: &EndpointConfig,
        isolation_enabled: bool,
        now_ms: u64,
    ) -> Option<String> {
        if !isolation_enabled {
            return None;
        }
        self.is_domain_unhealthy(&ep.effective_failure_domain_id(), now_ms)
    }
}
