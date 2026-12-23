//! Cost-capped, circuit-breaking scheduler for the pure-Rust AXON compute pool.

use std::collections::BTreeMap;
use std::env;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::{SystemTime, UNIX_EPOCH};

use axon_provider::{BackpressureLimiter, ChatMessage, CircuitBreaker, CircuitState, UsageReport};
use serde::Serialize;
use uuid::Uuid;

use crate::PoolError;
use crate::cli_driver::{
    CliAccountProbe, CliBudgetState, CliDriver, is_blocked_human_error, pick_effective_cli_model,
};
use crate::config::{CliAccountConfig, CostTier, EndpointConfig, PoolConfig, is_loopback_host};
use crate::http::post_openai_chat;
use crate::ledger::{DispatchFinish, DispatchStart, LedgerSummary, PoolLedger, SlotHealth};

const DEFAULT_FAILURE_THRESHOLD: u32 = 2;
const DEFAULT_OPEN_DURATION_MS: u64 = 15_000;
const BASE_COOLDOWN_MS: u64 = 15_000;
const MAX_COOLDOWN_MS: u64 = 300_000;
const AUTH_COOLDOWN_MS: u64 = 300_000;
const CLI_PROBE_TTL_MS: u64 = 60_000;

/// Current wall-clock time in Unix milliseconds.
pub fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Request submitted to [`PoolScheduler::dispatch_openai`] or [`PoolScheduler::dispatch_readonly`].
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

    fn prompt_text(&self) -> String {
        if self.messages.len() == 1 {
            return self.messages[0].content.clone();
        }
        self.messages
            .iter()
            .map(|m| format!("{}: {}", m.role, m.content))
            .collect::<Vec<_>>()
            .join("\n\n")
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

/// Sanitized readiness snapshot for a configured CLI account (`dispatch.mjs`).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CliSlotStatus {
    pub account: String,
    pub display_name: String,
    pub enabled: bool,
    pub model: String,
    pub isolation: String,
    pub driver_state: &'static str,
    pub writer_capable: bool,
    pub in_flight: usize,
    pub budget_state: Option<String>,
    pub min_remaining: Option<f64>,
    pub models_count: usize,
    pub last_error: Option<String>,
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
    pub eligible_cli_readonly_slots: usize,
    pub eligible_cli_writer_slots: usize,
    pub cli_dispatch_script_found: bool,
    pub endpoints: Vec<EndpointSlotStatus>,
    pub cli_accounts: Vec<CliSlotStatus>,
    pub ledger: LedgerSummary,
}

#[derive(Debug)]
struct SlotGuards {
    limiter: BackpressureLimiter,
    breaker: CircuitBreaker,
}

#[derive(Debug, Default)]
struct CliProbeCache {
    probes: BTreeMap<String, CliAccountProbe>,
    probed_at_ms: u64,
}

#[derive(Debug)]
enum ReadonlyCandidate<'a> {
    OpenAi(&'a EndpointConfig),
    Cli(&'a CliAccountConfig),
}

/// Cost-capped scheduler managing OpenAI-compatible endpoints, multi-account CLI pool, and SQLite ledger.
#[derive(Debug)]
pub struct PoolScheduler {
    config: PoolConfig,
    ledger: Mutex<PoolLedger>,
    global_limiter: BackpressureLimiter,
    cli_global_limiter: BackpressureLimiter,
    guards: BTreeMap<String, SlotGuards>,
    cli_guards: BTreeMap<String, SlotGuards>,
    cli_driver: CliDriver,
    cli_probes: Mutex<CliProbeCache>,
}

impl PoolScheduler {
    pub fn new(config: PoolConfig, ledger: PoolLedger) -> Result<Self, PoolError> {
        let driver = CliDriver::discover(config.cli_dispatch_script.as_deref());
        Self::with_cli_driver(config, ledger, driver)
    }

    pub fn with_cli_driver(
        config: PoolConfig,
        ledger: PoolLedger,
        cli_driver: CliDriver,
    ) -> Result<Self, PoolError> {
        config.validate()?;
        let global_limiter = BackpressureLimiter::new(config.policy.max_global_concurrency);
        let cli_global_limiter = BackpressureLimiter::new(config.policy.max_cli_concurrency);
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
        let mut cli_guards = BTreeMap::new();
        for acc in &config.cli_accounts {
            cli_guards.insert(
                acc.account.clone(),
                SlotGuards {
                    limiter: BackpressureLimiter::new(1),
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
            cli_global_limiter,
            guards,
            cli_guards,
            cli_driver,
            cli_probes: Mutex::new(CliProbeCache::default()),
        })
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn cli_driver(&self) -> &CliDriver {
        &self.cli_driver
    }

    /// Refresh CLI account quota/health cache via `dispatch.mjs report` when missing or stale.
    pub fn probe_cli_if_needed(&self, force: bool, cancel: &AtomicBool) -> Result<(), PoolError> {
        if !self.cli_driver.is_available() || self.config.cli_accounts.is_empty() {
            return Ok(());
        }
        let now = wall_now_ms();
        {
            let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
            if !force
                && cache.probed_at_ms > 0
                && now.saturating_sub(cache.probed_at_ms) < CLI_PROBE_TTL_MS
            {
                return Ok(());
            }
        }
        let probes = self.cli_driver.probe_all(cancel)?;
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        cache.probes = probes;
        cache.probed_at_ms = wall_now_ms();
        Ok(())
    }

    /// Return eligible enabled OpenAI endpoints under the strict cost ceiling, ordered by `(cost_tier, rank, id)`.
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

    /// Return `(free_readonly_idle, free_writer_idle)` for `axon_status` under `free_pool`.
    pub fn free_lane_counts(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<(u64, u64), PoolError> {
        let global_free = self
            .config
            .policy
            .max_global_concurrency
            .saturating_sub(self.global_limiter.in_flight());
        if global_free == 0 {
            return Ok((0, 0));
        }

        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut openai_free = 0usize;
        for ep in &self.config.endpoints {
            if self
                .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                .is_some()
            {
                continue;
            }
            let g = &self.guards[&ep.id];
            openai_free = openai_free
                .saturating_add(ep.max_concurrency.saturating_sub(g.limiter.in_flight()));
        }

        let cli_global_free = self
            .config
            .policy
            .max_cli_concurrency
            .saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_read_free = 0usize;
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if !self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                if g.limiter.in_flight() == 0 {
                    cli_read_free += 1;
                    if allow_writer && !acc.isolation.eq_ignore_ascii_case("readonly") {
                        cli_write_free += 1;
                    }
                }
            }
        }
        let cli_read_capped = cli_read_free.min(cli_global_free);
        let cli_write_capped = cli_write_free.min(cli_global_free);

        let total_read = openai_free.saturating_add(cli_read_capped).min(global_free);
        let total_write = cli_write_capped.min(global_free);
        Ok((total_read as u64, total_write as u64))
    }

    /// Dispatch a read-only request across free OpenAI endpoints and CLI accounts (and paid tiers only if authorized).
    pub fn dispatch_readonly(
        &self,
        req: &DispatchRequest,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        if req.family.is_some() || !req.required_capabilities.is_empty() {
            return self.dispatch_openai(req, cancel);
        }
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        // Opportunistically refresh CLI probe cache once per TTL; never block OpenAI fallback on probe error.
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut free_candidates: Vec<(i32, u8, u8, String, ReadonlyCandidate<'_>)> = Vec::new();
        let mut paid_candidates: Vec<(CostTier, i32, String, &EndpointConfig)> = Vec::new();
        for ep in &self.config.endpoints {
            if self
                .skip_reason_for(ep, ceiling, req, &health, now_ms)
                .is_some()
            {
                continue;
            }
            if ep.cost_tier == CostTier::FreePool {
                free_candidates.push((ep.rank, 0, 0, ep.id.clone(), ReadonlyCandidate::OpenAi(ep)));
            } else {
                paid_candidates.push((ep.cost_tier, ep.rank, ep.id.clone(), ep));
            }
        }
        if self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if !self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms) {
                    continue;
                }
                let conserve_rank = probes_snapshot
                    .get(&acc.account)
                    .is_some_and(|p| p.budget_state == CliBudgetState::Conserve)
                    as u8;
                free_candidates.push((
                    acc.rank,
                    conserve_rank,
                    1,
                    acc.account.clone(),
                    ReadonlyCandidate::Cli(acc),
                ));
            }
        }
        free_candidates.sort_by(|a, b| (a.0, a.1, a.2, &a.3).cmp(&(b.0, b.1, b.2, &b.3)));
        paid_candidates.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));

        if free_candidates.is_empty() && paid_candidates.is_empty() {
            return Err(PoolError::NoEligibleEndpoint(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }

        let prompt = req.prompt_text();
        let mut last_err: Option<PoolError> = None;
        let mut attempt_idx = 0usize;

        let ordered: Vec<ReadonlyCandidate<'_>> = free_candidates
            .into_iter()
            .map(|x| x.4)
            .chain(
                paid_candidates
                    .into_iter()
                    .map(|x| ReadonlyCandidate::OpenAi(x.3)),
            )
            .collect();

        for candidate in ordered {
            match candidate {
                ReadonlyCandidate::OpenAi(ep) => {
                    let res = self.try_openai_slot(ep, req, attempt_idx, now_ms, cancel);
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => {
                            drop(global_permit);
                            return Ok(receipt);
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            let stop = matches!(err, PoolError::Cancelled);
                            last_err = Some(err);
                            if stop {
                                break;
                            }
                        }
                    }
                }
                ReadonlyCandidate::Cli(acc) => {
                    let res = self.try_cli_readonly_slot(
                        acc,
                        &req.request_id,
                        &prompt,
                        req.model.as_deref(),
                        req.timeout_ms,
                        &probes_snapshot,
                        attempt_idx,
                        cancel,
                    );
                    attempt_idx += 1;
                    match res {
                        Ok(Some(receipt)) => {
                            drop(global_permit);
                            return Ok(receipt);
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            // Never silently forward secret-rejected prompts to another backend.
                            let stop = matches!(err, PoolError::Cancelled)
                                || matches!(&err, PoolError::InvalidRequest(m) if m.contains("secret"));
                            last_err = Some(err);
                            if stop {
                                break;
                            }
                        }
                    }
                }
            }
        }
        drop(global_permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all eligible endpoints and CLI accounts are busy".into())
        }))
    }

    /// Execute an isolated workspace writer turn on the best eligible CLI account.
    pub fn dispatch_cli_writer(
        &self,
        request_id: &str,
        prompt: &str,
        worktree_path: &Path,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        cancel: &AtomicBool,
    ) -> Result<DispatchReceipt, PoolError> {
        if !self.cli_driver.is_available() {
            return Err(PoolError::NoEligibleEndpoint(
                "dispatch.mjs not found".into(),
            ));
        }
        let global_permit = self.global_limiter.try_acquire().map_err(|_| {
            PoolError::NoEligibleEndpoint("global concurrency limit reached".into())
        })?;
        let cli_global_permit = self
            .cli_global_limiter
            .try_acquire()
            .map_err(|_| PoolError::NoEligibleEndpoint("CLI concurrency limit reached".into()))?;
        let _ = self.probe_cli_if_needed(false, cancel);

        let now_ms = wall_now_ms();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let probes_snapshot = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut candidates: Vec<(u8, i32, i64, &CliAccountConfig)> = Vec::new();
        for acc in &self.config.cli_accounts {
            if acc.isolation.eq_ignore_ascii_case("readonly") {
                continue;
            }
            if !self.cli_account_eligible(acc, &health, &probes_snapshot, now_ms) {
                continue;
            }
            let probe = probes_snapshot.get(&acc.account);
            let conserve_rank =
                probe.is_some_and(|p| p.budget_state == CliBudgetState::Conserve) as u8;
            let rem_score = probe
                .and_then(|p| p.min_remaining)
                .map(|v| -(v * 1000.0) as i64)
                .unwrap_or(0);
            candidates.push((conserve_rank, acc.rank, rem_score, acc));
        }
        candidates
            .sort_by(|a, b| (a.0, a.1, a.2, &a.3.account).cmp(&(b.0, b.1, b.2, &b.3.account)));
        if candidates.is_empty() {
            return Err(PoolError::NoEligibleEndpoint(
                "no healthy writer-capable CLI account available".into(),
            ));
        }

        let mut last_err: Option<PoolError> = None;
        for (idx, (_, _, _, acc)) in candidates.into_iter().enumerate() {
            let guards = &self.cli_guards[&acc.account];
            let Ok(slot_permit) = guards.limiter.try_acquire() else {
                continue;
            };
            let Ok(is_probe) = guards.breaker.before_call() else {
                drop(slot_permit);
                continue;
            };
            let probe = probes_snapshot.get(&acc.account);
            let budget_state = probe
                .map(|p| p.budget_state)
                .unwrap_or(CliBudgetState::Unknown);
            let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
            let preferred = model_override.unwrap_or(&acc.model);
            let model = pick_effective_cli_model(preferred, live_models, budget_state, true);
            let attempt_id = if idx == 0 {
                request_id.to_string()
            } else {
                format!("{request_id}-cli-{}", acc.account)
            };
            let slot_id = format!("cli:{}", acc.account);
            let start_ms = wall_now_ms();
            {
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                ledger.record_start(&DispatchStart {
                    request_id: &attempt_id,
                    backend_kind: "cli_account",
                    slot_id: &slot_id,
                    family: "gemini",
                    model: &model,
                    cost_tier: CostTier::FreePool.as_str(),
                    created_at_ms: start_ms,
                })?;
            }

            let call = self.cli_driver.run_writer(
                &acc.account,
                &model,
                worktree_path,
                prompt,
                timeout_ms.unwrap_or(270_000),
                cancel,
            );
            let finish_ms = wall_now_ms();
            match call {
                Ok(res) if res.ok => {
                    guards.breaker.record_success();
                    self.update_cli_probe_after_run(&acc.account, &res);
                    let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: "completed",
                        prompt_tokens: None,
                        completion_tokens: None,
                        total_tokens: None,
                        cost_known: false,
                        cost_unit: None,
                        cost_amount: None,
                        latency_ms: res.elapsed_ms,
                        error_code: None,
                        finished_at_ms: finish_ms,
                    })?;
                    ledger.record_slot_ok(&slot_id, finish_ms)?;
                    drop(slot_permit);
                    drop(cli_global_permit);
                    drop(global_permit);
                    return Ok(DispatchReceipt {
                        request_id: attempt_id,
                        slot_id,
                        family: "gemini".into(),
                        model: res.model,
                        cost_tier: CostTier::FreePool,
                        text: res.text,
                        finish_reason: "stop".into(),
                        usage: UsageReport::unknown(
                            "CLI subscription quota; token billing unknown",
                        ),
                        latency_ms: res.elapsed_ms,
                    });
                }
                Ok(res) => {
                    let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
                    let is_human = is_blocked_human_error(&err_code);
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        "failed",
                        &err_code,
                        is_human || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                        res.elapsed_ms,
                        finish_ms,
                    );
                    if is_human {
                        self.mark_probe_blocked_human(&acc.account, &err_code);
                    }
                    let submitted = res.submitted;
                    last_err = Some(PoolError::CliDriver(format!("{}: {err_code}", acc.account)));
                    drop(slot_permit);
                    // Never resubmit a writer turn on a second account if the turn was already submitted.
                    if submitted {
                        break;
                    }
                }
                Err(err) => {
                    if matches!(err, PoolError::InvalidRequest(_)) {
                        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = ledger.record_finish(&DispatchFinish {
                            request_id: &attempt_id,
                            status: "failed",
                            prompt_tokens: None,
                            completion_tokens: None,
                            total_tokens: None,
                            cost_known: false,
                            cost_unit: None,
                            cost_amount: None,
                            latency_ms: finish_ms.saturating_sub(start_ms),
                            error_code: Some("invalid_request"),
                            finished_at_ms: finish_ms,
                        });
                        drop(slot_permit);
                        return Err(err);
                    }
                    let (status_label, err_code, _) = classify_error(&err);
                    self.record_cli_failure(
                        &slot_id,
                        &acc.account,
                        &attempt_id,
                        guards,
                        is_probe,
                        status_label,
                        &err_code,
                        false,
                        finish_ms.saturating_sub(start_ms),
                        finish_ms,
                    );
                    let stop = matches!(err, PoolError::Cancelled | PoolError::Timeout);
                    last_err = Some(err);
                    drop(slot_permit);
                    if stop {
                        break;
                    }
                }
            }
        }
        drop(cli_global_permit);
        drop(global_permit);
        Err(last_err.unwrap_or_else(|| {
            PoolError::NoEligibleEndpoint("all writer-capable CLI accounts are busy".into())
        }))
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
        for (idx, ep) in candidates.into_iter().enumerate() {
            match self.try_openai_slot(ep, req, idx, now_ms, cancel) {
                Ok(Some(receipt)) => {
                    drop(global_permit);
                    return Ok(receipt);
                }
                Ok(None) => continue,
                Err(err) => {
                    let stop = matches!(err, PoolError::Cancelled);
                    last_err = Some(err);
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

    /// Build a sanitized status report with zero secret values (uses cached CLI probes).
    pub fn status(&self, now_ms: u64) -> Result<PoolStatusReport, PoolError> {
        self.status_with_probe(now_ms, false)
    }

    /// Build a sanitized status report, optionally live-probing CLI accounts via `dispatch.mjs`.
    pub fn status_with_probe(
        &self,
        now_ms: u64,
        probe_cli: bool,
    ) -> Result<PoolStatusReport, PoolError> {
        if probe_cli {
            let _ = self.probe_cli_if_needed(true, &AtomicBool::new(false));
        }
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

        let script_found = self.cli_driver.is_available();
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let mut eligible_cli_readonly_slots = 0usize;
        let mut eligible_cli_writer_slots = 0usize;
        let mut cli_accounts = Vec::with_capacity(self.config.cli_accounts.len());
        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let guards = &self.cli_guards[&acc.account];
            let slot_health = health.get(&slot_id);
            let probe = cache.probes.get(&acc.account);
            let writer_capable = acc.enabled && !acc.isolation.eq_ignore_ascii_case("readonly");
            let driver_state = if !acc.enabled {
                "disabled"
            } else if !script_found {
                "script_missing"
            } else if slot_health.is_some_and(|h| h.cooldown_until_ms > now_ms) {
                "cooldown"
            } else if let Some(p) = probe {
                match p.budget_state {
                    CliBudgetState::BlockedHuman => "blocked_human",
                    CliBudgetState::Hold => "hold",
                    CliBudgetState::Conserve => "conserve",
                    CliBudgetState::Normal => "ready",
                    CliBudgetState::Unavailable => "unavailable",
                    CliBudgetState::Unknown => "unprobed",
                }
            } else {
                "unprobed"
            };
            if self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                eligible_cli_readonly_slots += 1;
                if writer_capable {
                    eligible_cli_writer_slots += 1;
                }
            }
            cli_accounts.push(CliSlotStatus {
                account: acc.account.clone(),
                display_name: acc.display_name.clone(),
                enabled: acc.enabled,
                model: acc.model.clone(),
                isolation: acc.isolation.clone(),
                driver_state,
                writer_capable,
                in_flight: guards.limiter.in_flight(),
                budget_state: probe.map(|p| p.budget_state.as_str().to_string()),
                min_remaining: probe.and_then(|p| p.min_remaining),
                models_count: probe.map_or(0, |p| p.models.len()),
                last_error: probe
                    .and_then(|p| p.error.clone())
                    .or_else(|| slot_health.and_then(|h| h.last_error_code.clone())),
            });
        }

        Ok(PoolStatusReport {
            mode: "rust_pool",
            schema_version: self.config.schema_version,
            max_cost_tier: self.config.policy.max_cost_tier,
            max_global_concurrency: self.config.policy.max_global_concurrency,
            global_in_flight: self.global_limiter.in_flight(),
            ready_for_dispatch: eligible_openai_slots > 0 || eligible_cli_readonly_slots > 0,
            eligible_openai_slots,
            eligible_cli_readonly_slots,
            eligible_cli_writer_slots,
            cli_dispatch_script_found: script_found,
            endpoints,
            cli_accounts,
            ledger: summary,
        })
    }

    fn try_openai_slot(
        &self,
        ep: &EndpointConfig,
        req: &DispatchRequest,
        attempt_idx: usize,
        now_ms: u64,
        cancel: &AtomicBool,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let guards = &self.guards[&ep.id];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            return Ok(None);
        };
        let api_key = match &ep.api_key_env {
            Some(env_name) => match env::var(env_name) {
                Ok(v) if !v.is_empty() => Some(v),
                _ => {
                    guards.breaker.record_failure(is_probe, false);
                    return Err(PoolError::MissingEnvVar(env_name.clone()));
                }
            },
            None => None,
        };

        let model = req.model.as_deref().unwrap_or(&ep.model);
        let timeout_ms = req.timeout_ms.unwrap_or(ep.timeout_ms).max(50);
        let attempt_id = if attempt_idx == 0 {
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
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id: ep.id.clone(),
                    family: ep.family.clone(),
                    model: res.model,
                    cost_tier: ep.cost_tier,
                    text: res.text,
                    finish_reason: res.finish_reason,
                    usage: res.usage,
                    latency_ms: res.latency_ms,
                }))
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
                drop(slot_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn try_cli_readonly_slot(
        &self,
        acc: &CliAccountConfig,
        request_id: &str,
        prompt: &str,
        model_override: Option<&str>,
        timeout_ms: Option<u64>,
        probes_snapshot: &BTreeMap<String, CliAccountProbe>,
        attempt_idx: usize,
        cancel: &AtomicBool,
    ) -> Result<Option<DispatchReceipt>, PoolError> {
        let Ok(cli_permit) = self.cli_global_limiter.try_acquire() else {
            return Ok(None);
        };
        let guards = &self.cli_guards[&acc.account];
        let Ok(slot_permit) = guards.limiter.try_acquire() else {
            drop(cli_permit);
            return Ok(None);
        };
        let Ok(is_probe) = guards.breaker.before_call() else {
            drop(slot_permit);
            drop(cli_permit);
            return Ok(None);
        };
        let probe = probes_snapshot.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = model_override.unwrap_or(&acc.model);
        let model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        let attempt_id = if attempt_idx == 0 {
            request_id.to_string()
        } else {
            format!("{request_id}-cli-{}", acc.account)
        };
        let slot_id = format!("cli:{}", acc.account);
        let start_ms = wall_now_ms();
        {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.record_start(&DispatchStart {
                request_id: &attempt_id,
                backend_kind: "cli_account",
                slot_id: &slot_id,
                family: "gemini",
                model: &model,
                cost_tier: CostTier::FreePool.as_str(),
                created_at_ms: start_ms,
            })?;
        }
        let call = self.cli_driver.run_readonly(
            &acc.account,
            &model,
            prompt,
            timeout_ms.unwrap_or(90_000),
            cancel,
        );
        let finish_ms = wall_now_ms();
        match call {
            Ok(res) if res.ok => {
                guards.breaker.record_success();
                self.update_cli_probe_after_run(&acc.account, &res);
                let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                ledger.record_finish(&DispatchFinish {
                    request_id: &attempt_id,
                    status: "completed",
                    prompt_tokens: None,
                    completion_tokens: None,
                    total_tokens: None,
                    cost_known: false,
                    cost_unit: None,
                    cost_amount: None,
                    latency_ms: res.elapsed_ms,
                    error_code: None,
                    finished_at_ms: finish_ms,
                })?;
                ledger.record_slot_ok(&slot_id, finish_ms)?;
                drop(slot_permit);
                drop(cli_permit);
                Ok(Some(DispatchReceipt {
                    request_id: attempt_id,
                    slot_id,
                    family: "gemini".into(),
                    model: res.model,
                    cost_tier: CostTier::FreePool,
                    text: res.text,
                    finish_reason: "stop".into(),
                    usage: UsageReport::unknown("CLI subscription quota; token billing unknown"),
                    latency_ms: res.elapsed_ms,
                }))
            }
            Ok(res) => {
                let err_code = res.error.clone().unwrap_or_else(|| "CLI_ERROR".into());
                let is_human = is_blocked_human_error(&err_code);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    "failed",
                    &err_code,
                    is_human || matches!(err_code.as_str(), "QUOTA_RESERVE" | "QUOTA_EMPTY"),
                    res.elapsed_ms,
                    finish_ms,
                );
                if is_human {
                    self.mark_probe_blocked_human(&acc.account, &err_code);
                }
                drop(slot_permit);
                drop(cli_permit);
                Err(PoolError::CliDriver(format!("{}: {err_code}", acc.account)))
            }
            Err(err) => {
                if matches!(err, PoolError::InvalidRequest(_)) {
                    let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = ledger.record_finish(&DispatchFinish {
                        request_id: &attempt_id,
                        status: "failed",
                        prompt_tokens: None,
                        completion_tokens: None,
                        total_tokens: None,
                        cost_known: false,
                        cost_unit: None,
                        cost_amount: None,
                        latency_ms: finish_ms.saturating_sub(start_ms),
                        error_code: Some("invalid_request"),
                        finished_at_ms: finish_ms,
                    });
                    drop(slot_permit);
                    drop(cli_permit);
                    return Err(err);
                }
                let (status_label, err_code, _) = classify_error(&err);
                self.record_cli_failure(
                    &slot_id,
                    &acc.account,
                    &attempt_id,
                    guards,
                    is_probe,
                    status_label,
                    &err_code,
                    false,
                    finish_ms.saturating_sub(start_ms),
                    finish_ms,
                );
                drop(slot_permit);
                drop(cli_permit);
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_cli_failure(
        &self,
        slot_id: &str,
        _account: &str,
        attempt_id: &str,
        guards: &SlotGuards,
        is_probe: bool,
        status_label: &str,
        err_code: &str,
        long_cooldown: bool,
        latency_ms: u64,
        finish_ms: u64,
    ) {
        guards
            .breaker
            .record_failure(is_probe, status_label != "cancelled");
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let _ = ledger.record_finish(&DispatchFinish {
            request_id: attempt_id,
            status: status_label,
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: None,
            cost_known: false,
            cost_unit: None,
            cost_amount: None,
            latency_ms,
            error_code: Some(err_code),
            finished_at_ms: finish_ms,
        });
        if status_label != "cancelled" {
            let prev_failures = ledger
                .load_slot_health()
                .ok()
                .and_then(|m| m.get(slot_id).map(|h| h.consecutive_failures))
                .unwrap_or(0);
            let cooldown_ms = if long_cooldown {
                AUTH_COOLDOWN_MS
            } else {
                BASE_COOLDOWN_MS
                    .saturating_mul(1u64 << prev_failures.min(5))
                    .min(MAX_COOLDOWN_MS)
            };
            let _ = ledger.record_slot_failure(
                slot_id,
                err_code,
                finish_ms.saturating_add(cooldown_ms),
                finish_ms,
            );
        }
    }

    fn update_cli_probe_after_run(
        &self,
        account: &str,
        res: &crate::cli_driver::CliDriverRunResult,
    ) {
        if res.remaining.is_empty() {
            return;
        }
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.remaining = res.remaining.clone();
            p.budget_state = res.budget_state;
            p.min_remaining = res.min_remaining;
            p.error = None;
        }
    }

    fn mark_probe_blocked_human(&self, account: &str, err_code: &str) {
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.ok = false;
            p.budget_state = CliBudgetState::BlockedHuman;
            p.error = Some(err_code.to_string());
        }
    }

    fn cli_account_eligible(
        &self,
        acc: &CliAccountConfig,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if let Some(h) = health.get(&slot_id)
            && h.cooldown_until_ms > now_ms
        {
            return false;
        }
        if let Some(g) = self.cli_guards.get(&acc.account)
            && g.breaker.state() == CircuitState::Open
        {
            return false;
        }
        if let Some(p) = probes.get(&acc.account)
            && matches!(
                p.budget_state,
                CliBudgetState::Hold | CliBudgetState::BlockedHuman | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        true
    }

    fn skip_reason_for(
        &self,
        ep: &EndpointConfig,
        ceiling: CostTier,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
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
