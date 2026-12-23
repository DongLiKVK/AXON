//! Cost-capped, circuit-breaking scheduler for the pure-Rust AXON compute pool.

use std::collections::BTreeMap;
use std::env;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

use axon_provider::{BackpressureLimiter, ChatMessage, CircuitBreaker, CircuitState, UsageReport};
use serde::Serialize;
use uuid::Uuid;

use crate::PoolError;
use crate::config::{CostTier, EndpointConfig, PoolConfig, is_loopback_host};
use crate::http::post_openai_chat;
use crate::ledger::{DispatchFinish, DispatchStart, LedgerSummary, PoolLedger};

const DEFAULT_FAILURE_THRESHOLD: u32 = 2;
const DEFAULT_OPEN_DURATION_MS: u64 = 15_000;
const BASE_COOLDOWN_MS: u64 = 15_000;
const MAX_COOLDOWN_MS: u64 = 300_000;
const AUTH_COOLDOWN_MS: u64 = 300_000;

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Request submitted to [`PoolScheduler::dispatch_openai`].
#[derive(Debug, Clone)]
pub struct DispatchRequest {
    pub request_id: String,
    pub messages: Vec<ChatMessage>,
    pub model: Option<String>,
    pub family: Option<String>,
    pub required_capabilities: Vec<String>,
    pub max_cost_tier: CostTier,
    pub max_tokens: Option<u32>,
    pub timeout_ms: Option<u64>,
}

impl DispatchRequest {
    pub fn simple(prompt: impl Into<String>, max_cost_tier: CostTier) -> Self {
        Self {
            request_id: format!("req_{}", Uuid::new_v4().simple()),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: prompt.into(),
            }],
            model: None,
            family: None,
            required_capabilities: Vec::new(),
            max_cost_tier,
            max_tokens: None,
            timeout_ms: None,
        }
    }
}

/// Verified receipt returned after one successful dispatch.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchReceipt {
    pub request_id: String,
    pub slot_id: String,
    pub family: String,
    pub model: String,
    pub cost_tier: CostTier,
    pub text: String,
    pub finish_reason: String,
    pub usage: UsageReport,
    pub latency_ms: u64,
}

/// Sanitized readiness snapshot for one OpenAI-compatible endpoint slot.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EndpointSlotStatus {
    pub id: String,
    pub display_name: String,
    pub enabled: bool,
    pub family: String,
    pub model: String,
    pub cost_tier: CostTier,
    pub host_kind: &'static str,
    pub key_env: Option<String>,
    pub key_present: bool,
    pub in_flight: usize,
    pub max_concurrency: usize,
    pub circuit_state: &'static str,
    pub consecutive_failures: u32,
    pub cooldown_until_ms: u64,
    pub eligible_under_policy: bool,
    pub skip_reason: Option<String>,
}

/// Sanitized snapshot for a configured CLI account (Phase 2 wires `dispatch.mjs`).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CliSlotStatus {
    pub account: String,
    pub display_name: String,
    pub enabled: bool,
    pub model: String,
    pub isolation: String,
    pub driver_state: &'static str,
}

/// Read-only status report emitted by `axon pool status --json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolStatusReport {
    pub mode: &'static str,
    pub schema_version: u32,
    pub max_cost_tier: CostTier,
    pub max_global_concurrency: usize,
    pub global_in_flight: usize,
    pub ready_for_dispatch: bool,
    pub eligible_openai_slots: usize,
    pub endpoints: Vec<EndpointSlotStatus>,
    pub cli_accounts: Vec<CliSlotStatus>,
    pub ledger: LedgerSummary,
}

#[derive(Debug)]
struct SlotGuards {
    limiter: BackpressureLimiter,
    breaker: CircuitBreaker,
}

/// Cost-capped scheduler managing OpenAI-compatible endpoints and SQLite WAL ledger state.
#[derive(Debug)]
pub struct PoolScheduler {
    config: PoolConfig,
    ledger: Mutex<PoolLedger>,
    global_limiter: BackpressureLimiter,
    guards: BTreeMap<String, SlotGuards>,
}

impl PoolScheduler {
    pub fn new(config: PoolConfig, ledger: PoolLedger) -> Result<Self, PoolError> {
        config.validate()?;
        let global_limiter = BackpressureLimiter::new(config.policy.max_global_concurrency);
        let mut guards = BTreeMap::new();
        for ep in &config.endpoints {
            guards.insert(
                ep.id.clone(),
                SlotGuards {
                    limiter: BackpressureLimiter::new(ep.max_concurrency),
                    breaker: CircuitBreaker::new(
                        DEFAULT_FAILURE_THRESHOLD,
                        DEFAULT_OPEN_DURATION_MS,
                    ),
                },
            );
        }
        Ok(Self {
            config,
            ledger: Mutex::new(ledger),
            global_limiter,
            guards,
        })
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    /// Return eligible enabled endpoints under the strict cost ceiling, ordered by `(cost_tier, rank, id)`.
    pub fn select_candidates(&self, req: &DispatchRequest, now_ms: u64) -> Vec<&EndpointConfig> {
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let health = self
            .ledger
            .lock()
            .ok()
            .and_then(|l| l.load_slot_health().ok())
            .unwrap_or_default();
        let mut out: Vec<&EndpointConfig> = self
            .config
            .endpoints
            .iter()
            .filter(|ep| {
                self.skip_reason_for(ep, ceiling, req, &health, now_ms)
                    .is_none()
            })
            .collect();
        out.sort_by(|a, b| {
            a.cost_tier
                .cmp(&b.cost_tier)
                .then_with(|| a.rank.cmp(&b.rank))
                .then_with(|| a.id.cmp(&b.id))
        });
        out
    }

    /// Dispatch a single OpenAI-compatible request with hard cost gating and circuit failover.
    pub fn dispatch_openai(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let now_ms = wall_now_ms();
        let candidates = self.select_candidates(req, now_ms);
        if candidates.is_empty() {
            let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let mut last_err: Option<PoolError> = None;
        for ep in candidates {
            let guards = &self.guards[&ep.id];
            let Ok(slot_permit) = guards.limiter.try_acquire() else {
                continue;
            };
            let Ok(is_probe) = guards.breaker.before_call() else {
                drop(slot_permit);
                continue;
            };
            let api_key = match &ep.api_key_env {
                Some(env_name) => match env::var(env_name) {
                    Ok(v) if !v.is_empty() => Some(v),
                    _ => {
                        guards.breaker.record_failure(is_probe, false);
                        last_err = Some(PoolError::MissingEnvVar(env_name.clone()));
                        continue;
                    }
                },
                None => None,
            };

            let model = req.model.as_deref().unwrap_or(&ep.model);
            let timeout_ms = req.timeout_ms.unwrap_or(ep.timeout_ms).max(50);
            let attempt_id = if last_err.is_none() {
                req.request_id.clone()
            } else {
                format!("{}-{}", req.request_id, ep.id)
            };
            {
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                ledger.record_start(&DispatchStart {
                    request_id: &attempt_id,
                    backend_kind: "openai_compat",
                    slot_id: &ep.id,
                    family: &ep.family,
                    model,
                    cost_tier: ep.cost_tier.as_str(),
                    created_at_ms: wall_now_ms(),
                })?;
            }

            let call = post_openai_chat(
                &ep.base_url,
                api_key.as_deref(),
                &ep.headers,
                model,
                &req.messages,
                req.max_tokens,
                timeout_ms,
                cancel,
            );
            drop(api_key);
            let finish_ms = wall_now_ms();

            match call {
                Ok(res) => {
                    guards.breaker.record_success();
                    let (cost_known, cost_unit, cost_amount) = match &res.usage.cost {
                        axon_provider::CostVisibility::Known { unit, amount } => {
                            (true, Some(unit.as_str()), Some(*amount))
                        }
                        axon_provider::CostVisibility::Unknown { .. } => (false, None, None),
                    };
                    let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: "completed",
                        prompt_tokens: res.usage.prompt_tokens,
                        completion_tokens: res.usage.completion_tokens,
                        total_tokens: res.usage.total_tokens,
                        cost_known,
                        cost_unit,
                        cost_amount,
                        latency_ms: res.latency_ms,
                        error_code: None,
                        finished_at_ms: finish_ms,
                    })?;
                    ledger.record_slot_ok(&ep.id, finish_ms)?;
                    drop(slot_permit);
                    drop(global_permit);
                    return Ok(DispatchReceipt {
                        request_id: attempt_id,
                        slot_id: ep.id.clone(),
                        family: ep.family.clone(),
                        model: res.model,
                        cost_tier: ep.cost_tier,
                        text: res.text,
                        finish_reason: res.finish_reason,
                        usage: res.usage,
                        latency_ms: res.latency_ms,
                    });
                }
                Err(err) => {
                    let (status_label, err_code, is_auth) = classify_error(&err);
                    guards
                        .breaker
                        .record_failure(is_probe, status_label != "cancelled");
                    {
                        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = ledger.record_finish(&DispatchFinish {
                            request_id: &attempt_id,
                            status: status_label,
                            prompt_tokens: None,
                            completion_tokens: None,
                            total_tokens: None,
                            cost_known: false,
                            cost_unit: None,
                            cost_amount: None,
                            latency_ms: finish_ms.saturating_sub(now_ms),
                            error_code: Some(&err_code),
                            finished_at_ms: finish_ms,
                        });
                        if status_label != "cancelled" {
                            let prev_failures = ledger
                                .load_slot_health()
                                .ok()
                                .and_then(|m| m.get(&ep.id).map(|h| h.consecutive_failures))
                                .unwrap_or(0);
                            let cooldown_ms = if is_auth {
                                AUTH_COOLDOWN_MS
                            } else {
                                BASE_COOLDOWN_MS
                                    .saturating_mul(1u64 << prev_failures.min(5))
                                    .min(MAX_COOLDOWN_MS)
                            };
                            let _ = ledger.record_slot_failure(
                                &ep.id,
                                &err_code,
                                finish_ms.saturating_add(cooldown_ms),
                                finish_ms,
                            );
                        }
                    }
                    let stop = matches!(err, PoolError::Cancelled);
                    last_err = Some(err);
                    drop(slot_permit);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(global_permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints are currently busy".into())
        }))
    }

    /// Build a sanitized status report with zero secret values.
    pub fn status(&self, now_ms: u64) -> Result<PoolStatusReport, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let health = ledger.load_slot_health()?;
        let summary = ledger.summary_counts()?;
        drop(ledger);

        let dummy = DispatchRequest::simple("", self.config.policy.max_cost_tier);
        let mut eligible_openai_slots = 0usize;
        let mut endpoints = Vec::with_capacity(self.config.endpoints.len());
        for ep in &self.config.endpoints {
            let guards = &self.guards[&ep.id];
            let slot_health = health.get(&ep.id);
            let skip_reason = self.skip_reason_for(
                ep,
                self.config.policy.max_cost_tier,
                &dummy,
                &health,
                now_ms,
            );
            let eligible = skip_reason.is_none();
            if eligible {
                eligible_openai_slots += 1;
            }
            let key_present = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| env::var_os(name).is_some_and(|v| !v.is_empty()));
            endpoints.push(EndpointSlotStatus {
                id: ep.id.clone(),
                display_name: ep.display_name.clone(),
                enabled: ep.enabled,
                family: ep.family.clone(),
                model: ep.model.clone(),
                cost_tier: ep.cost_tier,
                host_kind: if is_loopback_host(&ep.base_url) {
                    "loopback"
                } else {
                    "remote"
                },
                key_env: ep.api_key_env.clone(),
                key_present,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: ep.max_concurrency,
                circuit_state: circuit_state_str(guards.breaker.state()),
                consecutive_failures: slot_health.map_or(0, |h| h.consecutive_failures),
                cooldown_until_ms: slot_health.map_or(0, |h| h.cooldown_until_ms),
                eligible_under_policy: eligible,
                skip_reason,
            });
        }

        let cli_accounts = self
            .config
            .cli_accounts
            .iter()
            .map(|c| CliSlotStatus {
                account: c.account.clone(),
                display_name: c.display_name.clone(),
                enabled: c.enabled,
                model: c.model.clone(),
                isolation: c.isolation.clone(),
                driver_state: "phase2_pending_driver",
            })
            .collect();

        Ok(PoolStatusReport {
            mode: "rust_pool",
            schema_version: self.config.schema_version,
            max_cost_tier: self.config.policy.max_cost_tier,
            max_global_concurrency: self.config.policy.max_global_concurrency,
            global_in_flight: self.global_limiter.in_flight(),
            ready_for_dispatch: eligible_openai_slots > 0,
            eligible_openai_slots,
            endpoints,
            cli_accounts,
            ledger: summary,
        })
    }

    fn skip_reason_for(
        &self,
        ep: &EndpointConfig,
        ceiling: CostTier,
        req: &DispatchRequest,
        health: &BTreeMap<String, crate::ledger::SlotHealth>,
        now_ms: u64,
    ) -> Option<String> {
        if !ep.enabled {
            return Some("disabled".into());
        }
        if ep.cost_tier > ceiling {
            return Some(format!(
                "cost_tier {} exceeds ceiling {}",
                ep.cost_tier.as_str(),
                ceiling.as_str()
            ));
        }
        if let Some(fam) = req.family.as_deref()
            && !ep.family.eq_ignore_ascii_case(fam)
        {
            return Some("family_mismatch".into());
        }
        for cap in &req.required_capabilities {
            if !ep.capabilities.iter().any(|c| c.eq_ignore_ascii_case(cap)) {
                return Some(format!("missing_capability:{cap}"));
            }
        }
        if let Some(env_name) = ep.api_key_env.as_deref()
            && !env::var_os(env_name).is_some_and(|v| !v.is_empty())
        {
            return Some(format!("missing_env:{env_name}"));
        }
        if let Some(h) = health.get(&ep.id)
            && h.cooldown_until_ms > now_ms
        {
            return Some("cooldown".into());
        }
        if let Some(g) = self.guards.get(&ep.id)
            && g.breaker.state() == CircuitState::Open
        {
            return Some("circuit_open".into());
        }
        None
    }
}

fn classify_error(err: &PoolError) -> (&'static str, String, bool) {
    match err {
        PoolError::Cancelled => ("cancelled", "cancelled".into(), false),
        PoolError::Timeout => ("timeout", "timeout".into(), false),
        PoolError::Http {
            status: Some(401), ..
        } => ("failed", "http_401".into(), true),
        PoolError::Http {
            status: Some(403), ..
        } => ("failed", "http_403".into(), true),
        PoolError::Http {
            status: Some(code), ..
        } => ("failed", format!("http_{code}"), false),
        PoolError::Http { status: None, .. } => ("failed", "network_error".into(), false),
        PoolError::Tls(_) => ("failed", "tls_error".into(), false),
        PoolError::MissingEnvVar(_) => ("failed", "missing_env".into(), true),
        _ => ("failed", "provider_error".into(), false),
    }
}

fn circuit_state_str(s: CircuitState) -> &'static str {
    match s {
        CircuitState::Closed => "closed",
        CircuitState::Open => "open",
        CircuitState::HalfOpen => "half_open",
    }
}
