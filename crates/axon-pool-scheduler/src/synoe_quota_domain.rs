//! Shared quota-domain 429 cooldowns, per-endpoint 502 circuit breaker, concurrency
//! caps, foreground priority queue, and RAII local slot reclamation (V1.1.2 §6.4–6.6, U07).

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

use axon_pool_transport::retry_after::parse_retry_after_ms;
use serde::{Deserialize, Serialize};

pub const DEFAULT_PER_DOMAIN_CONCURRENCY: usize = 1;
pub const DEFAULT_GLOBAL_BACKGROUND_CONCURRENCY: usize = 2;
pub const DEFAULT_MAX_PENDING_QUEUE: usize = 32;
pub const DEFAULT_429_BASE_BACKOFF_MS: u64 = 5_000;
pub const DEFAULT_429_MAX_BACKOFF_MS: u64 = 120_000;
pub const DEFAULT_429_JITTER_MAX_MS: u64 = 500;
pub const DEFAULT_502_WINDOW_MS: u64 = 30_000;
pub const DEFAULT_502_THRESHOLD: usize = 3;
pub const DEFAULT_502_OPEN_MS: u64 = 60_000;

/// Request scheduling priority within a quota domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestPriority {
    Foreground,
    Background,
}

/// Configuration for [`QuotaDomainController`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct QuotaDomainConfig {
    pub per_domain_concurrency: usize,
    pub global_background_concurrency: usize,
    pub max_pending_queue: usize,
    pub default_429_base_backoff_ms: u64,
    pub default_429_max_backoff_ms: u64,
    pub deterministic_jitter_max_ms: u64,
    pub endpoint_502_window_ms: u64,
    pub endpoint_502_threshold: usize,
    pub endpoint_502_open_ms: u64,
}

impl Default for QuotaDomainConfig {
    fn default() -> Self {
        Self {
            per_domain_concurrency: DEFAULT_PER_DOMAIN_CONCURRENCY,
            global_background_concurrency: DEFAULT_GLOBAL_BACKGROUND_CONCURRENCY,
            max_pending_queue: DEFAULT_MAX_PENDING_QUEUE,
            default_429_base_backoff_ms: DEFAULT_429_BASE_BACKOFF_MS,
            default_429_max_backoff_ms: DEFAULT_429_MAX_BACKOFF_MS,
            deterministic_jitter_max_ms: DEFAULT_429_JITTER_MAX_MS,
            endpoint_502_window_ms: DEFAULT_502_WINDOW_MS,
            endpoint_502_threshold: DEFAULT_502_THRESHOLD,
            endpoint_502_open_ms: DEFAULT_502_OPEN_MS,
        }
    }
}

/// Current state of a per-endpoint 502 circuit breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointCircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct DomainCooldownSnapshot {
    pub quota_domain_id: String,
    pub active_slots: usize,
    pub consecutive_429s: u32,
    pub cooldown_until_ms: u64,
    pub last_retry_after_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct EndpointCircuitSnapshot {
    pub endpoint_id: String,
    pub state: EndpointCircuitState,
    pub recent_502_count: usize,
    pub open_until_ms: u64,
    pub probe_in_flight: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct PendingRequest {
    pub request_id: String,
    pub quota_domain_id: String,
    pub endpoint_id: String,
    pub priority: RequestPriority,
    pub enqueued_at_ms: u64,
}

/// Rejection returned when a quota domain or endpoint cannot admit a request immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainRejection {
    DomainCoolingDown {
        quota_domain_id: String,
        earliest_retry_at_ms: u64,
        retry_after_ms: Option<u64>,
        reason: String,
    },
    EndpointCircuitOpen {
        endpoint_id: String,
        earliest_retry_at_ms: u64,
        reason: String,
    },
    HalfOpenProbeInFlight {
        endpoint_id: String,
    },
    HalfOpenReplayForbidden {
        endpoint_id: String,
    },
    DomainBusy {
        quota_domain_id: String,
        active: usize,
        limit: usize,
    },
    BackgroundCapReached {
        active: usize,
        limit: usize,
    },
    QueueFull {
        pending: usize,
        limit: usize,
    },
}

impl fmt::Display for DomainRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DomainCoolingDown {
                quota_domain_id,
                earliest_retry_at_ms,
                reason,
                ..
            } => write!(
                f,
                "quota domain `{quota_domain_id}` cooling down until {earliest_retry_at_ms}ms: {reason}"
            ),
            Self::EndpointCircuitOpen {
                endpoint_id,
                earliest_retry_at_ms,
                reason,
            } => write!(
                f,
                "endpoint `{endpoint_id}` circuit open until {earliest_retry_at_ms}ms: {reason}"
            ),
            Self::HalfOpenProbeInFlight { endpoint_id } => write!(
                f,
                "endpoint `{endpoint_id}` half-open probe already in flight"
            ),
            Self::HalfOpenReplayForbidden { endpoint_id } => write!(
                f,
                "endpoint `{endpoint_id}` half-open rejects replay of unknown request"
            ),
            Self::DomainBusy {
                quota_domain_id,
                active,
                limit,
            } => write!(
                f,
                "quota domain `{quota_domain_id}` busy ({active}/{limit})"
            ),
            Self::BackgroundCapReached { active, limit } => write!(
                f,
                "global background concurrency cap reached ({active}/{limit})"
            ),
            Self::QueueFull { pending, limit } => {
                write!(f, "pending queue full ({pending}/{limit})")
            }
        }
    }
}

impl std::error::Error for DomainRejection {}

impl DomainRejection {
    #[must_use]
    pub const fn earliest_retry_at_ms(&self) -> Option<u64> {
        match self {
            Self::DomainCoolingDown {
                earliest_retry_at_ms,
                ..
            }
            | Self::EndpointCircuitOpen {
                earliest_retry_at_ms,
                ..
            } => Some(*earliest_retry_at_ms),
            _ => None,
        }
    }
}

#[derive(Debug, Default)]
struct DomainEntry {
    active_slots: usize,
    consecutive_429s: u32,
    cooldown_until_ms: u64,
    last_retry_after_ms: Option<u64>,
}

#[derive(Debug)]
struct EndpointEntry {
    state: EndpointCircuitState,
    recent_502_ms: VecDeque<u64>,
    open_until_ms: u64,
    probe_in_flight: bool,
}

impl Default for EndpointEntry {
    fn default() -> Self {
        Self {
            state: EndpointCircuitState::Closed,
            recent_502_ms: VecDeque::new(),
            open_until_ms: 0,
            probe_in_flight: false,
        }
    }
}

#[derive(Debug)]
struct QuotaDomainInner {
    config: QuotaDomainConfig,
    domains: BTreeMap<String, DomainEntry>,
    endpoints: BTreeMap<String, EndpointEntry>,
    global_background_active: usize,
    pending_fg: VecDeque<PendingRequest>,
    pending_bg: VecDeque<PendingRequest>,
}

/// Thread-safe quota domain and per-endpoint 502 circuit controller.
#[derive(Debug, Clone)]
pub struct QuotaDomainController {
    inner: Arc<Mutex<QuotaDomainInner>>,
}

impl QuotaDomainController {
    #[must_use]
    pub fn new(config: QuotaDomainConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaDomainInner {
                config,
                domains: BTreeMap::new(),
                endpoints: BTreeMap::new(),
                global_background_active: 0,
                pending_fg: VecDeque::new(),
                pending_bg: VecDeque::new(),
            })),
        }
    }

    #[must_use]
    pub fn config(&self) -> QuotaDomainConfig {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .config
            .clone()
    }

    /// Try to acquire a local concurrency slot while enforcing shared 429 cooldowns,
    /// per-endpoint 502 circuit breakers, half-open single-probe limits, and background caps.
    pub fn try_acquire(
        &self,
        quota_domain_id: &str,
        endpoint_id: &str,
        priority: RequestPriority,
        is_replay_of_unknown: bool,
        now_ms: u64,
    ) -> Result<AcquiredSlot, DomainRejection> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cfg = inner.config.clone();
        if let Some(dom) = inner.domains.get(quota_domain_id)
            && dom.cooldown_until_ms > now_ms
        {
            return Err(DomainRejection::DomainCoolingDown {
                quota_domain_id: quota_domain_id.into(),
                earliest_retry_at_ms: dom.cooldown_until_ms,
                retry_after_ms: dom.last_retry_after_ms,
                reason: "rate_limit_429_cooldown".into(),
            });
        }
        let mut is_half_open_probe = false;
        let ep = inner.endpoints.entry(endpoint_id.to_string()).or_default();
        match ep.state {
            EndpointCircuitState::Closed => {}
            EndpointCircuitState::Open => {
                if ep.open_until_ms > now_ms {
                    return Err(DomainRejection::EndpointCircuitOpen {
                        endpoint_id: endpoint_id.into(),
                        earliest_retry_at_ms: ep.open_until_ms,
                        reason: "endpoint_502_circuit_open".into(),
                    });
                }
                if is_replay_of_unknown {
                    return Err(DomainRejection::HalfOpenReplayForbidden {
                        endpoint_id: endpoint_id.into(),
                    });
                }
                ep.state = EndpointCircuitState::HalfOpen;
                ep.probe_in_flight = true;
                is_half_open_probe = true;
            }
            EndpointCircuitState::HalfOpen => {
                if ep.probe_in_flight {
                    return Err(DomainRejection::HalfOpenProbeInFlight {
                        endpoint_id: endpoint_id.into(),
                    });
                }
                if is_replay_of_unknown {
                    return Err(DomainRejection::HalfOpenReplayForbidden {
                        endpoint_id: endpoint_id.into(),
                    });
                }
                ep.probe_in_flight = true;
                is_half_open_probe = true;
            }
        }
        let dom_active = inner
            .domains
            .get(quota_domain_id)
            .map_or(0, |d| d.active_slots);
        if dom_active >= cfg.per_domain_concurrency {
            release_probe_flag(&mut inner, endpoint_id, is_half_open_probe);
            return Err(DomainRejection::DomainBusy {
                quota_domain_id: quota_domain_id.into(),
                active: dom_active,
                limit: cfg.per_domain_concurrency,
            });
        }
        if priority == RequestPriority::Background
            && inner.global_background_active >= cfg.global_background_concurrency
        {
            release_probe_flag(&mut inner, endpoint_id, is_half_open_probe);
            return Err(DomainRejection::BackgroundCapReached {
                active: inner.global_background_active,
                limit: cfg.global_background_concurrency,
            });
        }
        inner
            .domains
            .entry(quota_domain_id.to_string())
            .or_default()
            .active_slots += 1;
        if priority == RequestPriority::Background {
            inner.global_background_active += 1;
        }
        Ok(AcquiredSlot {
            quota_domain_id: quota_domain_id.into(),
            endpoint_id: endpoint_id.into(),
            priority,
            is_half_open_probe,
            inner: Arc::clone(&self.inner),
            released: false,
        })
    }

    /// Record HTTP 429 on `quota_domain_id`, freezing the entire shared domain and
    /// honoring valid `Retry-After` without truncating server guidance.
    pub fn record_429(
        &self,
        quota_domain_id: &str,
        retry_after_header: Option<&str>,
        now_ms: u64,
    ) -> DomainCooldownSnapshot {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cfg = inner.config.clone();
        let entry = inner
            .domains
            .entry(quota_domain_id.to_string())
            .or_default();
        entry.consecutive_429s = entry.consecutive_429s.saturating_add(1);
        let delay_ms = match retry_after_header.and_then(|raw| parse_retry_after_ms(raw, now_ms)) {
            Some(ms) => {
                entry.last_retry_after_ms = Some(ms);
                ms
            }
            None => {
                entry.last_retry_after_ms = None;
                compute_429_backoff_ms(quota_domain_id, entry.consecutive_429s, &cfg)
            }
        };
        entry.cooldown_until_ms = entry.cooldown_until_ms.max(now_ms.saturating_add(delay_ms));
        DomainCooldownSnapshot {
            quota_domain_id: quota_domain_id.into(),
            active_slots: entry.active_slots,
            consecutive_429s: entry.consecutive_429s,
            cooldown_until_ms: entry.cooldown_until_ms,
            last_retry_after_ms: entry.last_retry_after_ms,
        }
    }

    /// Record HTTP 502 on `endpoint_id`. Three 502s within 30s open the endpoint for 60s.
    pub fn record_502(
        &self,
        endpoint_id: &str,
        now_ms: u64,
        was_half_open_probe: bool,
    ) -> EndpointCircuitSnapshot {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cfg = inner.config.clone();
        let ep = inner.endpoints.entry(endpoint_id.to_string()).or_default();
        if was_half_open_probe || ep.state == EndpointCircuitState::HalfOpen {
            ep.state = EndpointCircuitState::Open;
            ep.probe_in_flight = false;
            ep.recent_502_ms.clear();
            ep.open_until_ms = now_ms.saturating_add(cfg.endpoint_502_open_ms);
        } else {
            let cutoff = now_ms.saturating_sub(cfg.endpoint_502_window_ms);
            while ep.recent_502_ms.front().is_some_and(|&ts| ts < cutoff) {
                ep.recent_502_ms.pop_front();
            }
            ep.recent_502_ms.push_back(now_ms);
            if ep.recent_502_ms.len() >= cfg.endpoint_502_threshold {
                ep.state = EndpointCircuitState::Open;
                ep.recent_502_ms.clear();
                ep.open_until_ms = now_ms.saturating_add(cfg.endpoint_502_open_ms);
            }
        }
        snapshot_endpoint(endpoint_id, ep)
    }

    /// Record a healthy 2xx completion, resetting the 429 streak and closing the circuit.
    pub fn record_success(
        &self,
        quota_domain_id: &str,
        endpoint_id: &str,
        was_half_open_probe: bool,
        now_ms: u64,
    ) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(dom) = inner.domains.get_mut(quota_domain_id) {
            dom.consecutive_429s = 0;
            dom.last_retry_after_ms = None;
            if dom.cooldown_until_ms <= now_ms {
                dom.cooldown_until_ms = 0;
            }
        }
        let ep = inner.endpoints.entry(endpoint_id.to_string()).or_default();
        if was_half_open_probe || ep.state == EndpointCircuitState::HalfOpen {
            ep.probe_in_flight = false;
        }
        ep.state = EndpointCircuitState::Closed;
        ep.recent_502_ms.clear();
        ep.open_until_ms = 0;
    }

    pub fn enqueue_pending(&self, req: PendingRequest) -> Result<(), DomainRejection> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let pending = inner.pending_fg.len() + inner.pending_bg.len();
        if pending >= inner.config.max_pending_queue {
            return Err(DomainRejection::QueueFull {
                pending,
                limit: inner.config.max_pending_queue,
            });
        }
        match req.priority {
            RequestPriority::Foreground => inner.pending_fg.push_back(req),
            RequestPriority::Background => inner.pending_bg.push_back(req),
        }
        Ok(())
    }

    #[must_use]
    pub fn pop_next_pending(&self) -> Option<PendingRequest> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .pending_fg
            .pop_front()
            .or_else(|| inner.pending_bg.pop_front())
    }

    pub fn remove_pending(&self, request_id: &str) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = inner
            .pending_fg
            .iter()
            .position(|r| r.request_id == request_id)
        {
            inner.pending_fg.remove(pos);
            return true;
        }
        if let Some(pos) = inner
            .pending_bg
            .iter()
            .position(|r| r.request_id == request_id)
        {
            inner.pending_bg.remove(pos);
            return true;
        }
        false
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        let i = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        i.pending_fg.len() + i.pending_bg.len()
    }
    #[must_use]
    pub fn active_slots_for_domain(&self, id: &str) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .domains
            .get(id)
            .map_or(0, |d| d.active_slots)
    }
    #[must_use]
    pub fn active_background_slots(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .global_background_active
    }

    #[must_use]
    pub fn domain_snapshot(&self, id: &str) -> Option<DomainCooldownSnapshot> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let d = inner.domains.get(id)?;
        Some(DomainCooldownSnapshot {
            quota_domain_id: id.into(),
            active_slots: d.active_slots,
            consecutive_429s: d.consecutive_429s,
            cooldown_until_ms: d.cooldown_until_ms,
            last_retry_after_ms: d.last_retry_after_ms,
        })
    }

    #[must_use]
    pub fn endpoint_snapshot(&self, id: &str) -> Option<EndpointCircuitSnapshot> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.endpoints.get(id).map(|ep| snapshot_endpoint(id, ep))
    }

    #[must_use]
    pub fn earliest_retry_at_ms(
        &self,
        domain_id: &str,
        endpoint_id: &str,
        now_ms: u64,
    ) -> Option<u64> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let dom_until = inner
            .domains
            .get(domain_id)
            .map_or(0, |d| d.cooldown_until_ms);
        let ep_until = inner
            .endpoints
            .get(endpoint_id)
            .filter(|e| e.state == EndpointCircuitState::Open)
            .map_or(0, |e| e.open_until_ms);
        let until = dom_until.max(ep_until);
        (until > now_ms).then_some(until)
    }
}

/// RAII local concurrency slot permit. Dropping releases the local slot immediately
/// without clearing any shared cooldown or 502 circuit-breaker state.
#[derive(Debug)]
pub struct AcquiredSlot {
    pub quota_domain_id: String,
    pub endpoint_id: String,
    pub priority: RequestPriority,
    pub is_half_open_probe: bool,
    inner: Arc<Mutex<QuotaDomainInner>>,
    released: bool,
}

impl AcquiredSlot {
    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(dom) = inner.domains.get_mut(&self.quota_domain_id) {
            dom.active_slots = dom.active_slots.saturating_sub(1);
        }
        if self.priority == RequestPriority::Background {
            inner.global_background_active = inner.global_background_active.saturating_sub(1);
        }
        release_probe_flag(&mut inner, &self.endpoint_id, self.is_half_open_probe);
    }
}

impl Drop for AcquiredSlot {
    fn drop(&mut self) {
        self.release_inner();
    }
}

fn release_probe_flag(inner: &mut QuotaDomainInner, endpoint_id: &str, was_probe: bool) {
    if was_probe && let Some(ep) = inner.endpoints.get_mut(endpoint_id) {
        ep.probe_in_flight = false;
    }
}

fn snapshot_endpoint(endpoint_id: &str, ep: &EndpointEntry) -> EndpointCircuitSnapshot {
    EndpointCircuitSnapshot {
        endpoint_id: endpoint_id.into(),
        state: ep.state,
        recent_502_count: ep.recent_502_ms.len(),
        open_until_ms: ep.open_until_ms,
        probe_in_flight: ep.probe_in_flight,
    }
}

fn compute_429_backoff_ms(domain_id: &str, streak: u32, cfg: &QuotaDomainConfig) -> u64 {
    let shift = streak.saturating_sub(1).min(8);
    let base = cfg
        .default_429_base_backoff_ms
        .saturating_mul(1u64 << shift)
        .min(cfg.default_429_max_backoff_ms);
    if cfg.deterministic_jitter_max_ms == 0 {
        return base;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in domain_id.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash ^= u64::from(streak);
    hash = hash.wrapping_mul(0x0100_0000_01b3);
    base.saturating_add(hash % (cfg.deterministic_jitter_max_ms + 1))
        .min(cfg.default_429_max_backoff_ms)
}
