//! Cost-capped, circuit-breaking scheduler for the pure-Rust AXON compute pool.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use axon_core::{BudgetUnitSpec, Command, ExecutionStatus};
use axon_provider::{BackpressureLimiter, CircuitBreaker, CircuitState, UsageReport};
use axon_router::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingDecision, OnlineRoutingPolicy,
    OnlineSlotCandidate, SlotHealthSnapshot, SlotObservationSample, SlotProfile,
    TASK_PROFILE_READONLY, TASK_PROFILE_WRITER_OTHER, build_slot_profile,
    build_slot_profile_from_split, normalize_task_profile_key, rank_online_slots,
};

use axon_pool_transport::PoolError;
use axon_pool_transport::cli_driver::{
    CliAccountProbe, CliBudgetState, CliDriver, CliProgressCallback, CliProgressEvent,
    is_blocked_human_error, pick_effective_cli_model,
};
use axon_pool_transport::config::{
    CliAccountConfig, CostTier, EndpointConfig, HARD_MAX_BEST_OF_N, PoolConfig, is_loopback_host,
};
use axon_pool_transport::host_guard::{
    CpuTickSample, HostGuard, HostGuardStatus, HostPressureState, HostResourceSnapshot,
    probe_host_resources,
};
use axon_pool_transport::ledger::{
    DispatchFailureClass, DispatchFinish, DispatchStart, LogicalTaskDeliveryCost, PoolLedger,
    SlotHealth, StageTimings, StoredDispatchVerification, VerificationOutcome,
};

mod dispatch_exec;
mod dispatch_explorer;
pub mod failure_domain;
mod kernel_bridge;
pub mod model_rewrite;
mod routing;
mod slot_exec;
mod types;

pub use failure_domain::{
    DomainHealthProbeResult, DomainHealthState, FAILURE_DOMAIN_COOLDOWN_MS,
    FAILURE_DOMAIN_HEALTH_UNHEALTHY_COOLDOWN_MS, FAILURE_DOMAIN_MAX_COOLDOWN_MS,
    FAILURE_DOMAIN_TRIP_THRESHOLD, FailureDomainTracker, is_domain_protocol_failure_error,
    parse_lan_health_body,
};
pub use model_rewrite::{
    is_model_allowed_on_endpoint, is_pinned_to_endpoint, resolve_endpoint_model,
};
pub use routing::TaskCapabilityTier;
pub use types::*;

use kernel_bridge::{circuit_state_str, from_online_tier};
pub(crate) use kernel_bridge::{
    classify_cli_failure_reason, classify_error, finalize_kernel_attempt, map_observations,
    release_kernel_attempt, reserve_kernel_attempt, to_health_snapshot, to_online_tier,
};

/// Cost-capped scheduler managing OpenAI-compatible endpoints, multi-account CLI pool, and SQLite ledger.
#[derive(Debug)]
pub struct PoolScheduler {
    pub(crate) config: PoolConfig,
    #[doc(hidden)]
    pub ledger: Mutex<PoolLedger>,
    pub(crate) global_limiter: BackpressureLimiter,
    pub(crate) writer_limiter: BackpressureLimiter,
    pub(crate) batch_limiter: BackpressureLimiter,
    pub(crate) fast_lane_reserved: usize,
    pub(crate) cli_global_limiter: BackpressureLimiter,
    pub(crate) guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_guards: BTreeMap<String, SlotGuards>,
    pub(crate) cli_driver: CliDriver,
    pub(crate) cli_probes: Mutex<CliProbeCache>,
    pub(crate) failure_domains: Arc<FailureDomainTracker>,
    pub(crate) secret_store: Arc<axon_pool_transport::secrets::SecretStore>,
    pub(crate) scheduling_mode: PoolSchedulingMode,
    pub(crate) online_policy: OnlineRoutingPolicy,
    pub(crate) policy_profile: Arc<axon_pool_transport::policy_profile::PolicyProfileStore>,
    pub(crate) host_guard: Mutex<HostGuard>,
    pub(super) admission_lock: Mutex<()>,
    pub(crate) adaptive_admission:
        axon_pool_transport::adaptive_admission::AdaptiveAdmissionController,
    pub(super) slot_notify_epoch: Mutex<u64>,
    pub(super) slot_notify_cv: Condvar,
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
        let max_g = config.policy.max_global_concurrency.max(1);
        let default_reserved = if max_g >= 4 {
            2
        } else if max_g >= 2 {
            1
        } else {
            0
        };
        let fast_lane_reserved = config
            .mission
            .fast_lane_reserved_slots
            .unwrap_or(default_reserved)
            .min(max_g.saturating_sub(1));
        let batch_cap = max_g.saturating_sub(fast_lane_reserved).max(1);
        let batch_limiter = BackpressureLimiter::new(batch_cap);
        let writer_cap = config
            .policy
            .max_writer_concurrency
            .unwrap_or(config.policy.max_global_concurrency)
            .max(1);
        let writer_limiter = BackpressureLimiter::new(writer_cap);
        let cli_global_limiter = BackpressureLimiter::new(config.policy.max_cli_concurrency);
        let host_guard = Mutex::new(HostGuard::new(
            config.policy.host_guard_policy(),
            config.policy.max_global_concurrency,
            writer_cap,
            config.policy.max_cli_concurrency,
            HostResourceSnapshot::static_only(wall_now_ms()),
        ));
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
                    limiter: BackpressureLimiter::new(acc.max_concurrency),
                    breaker: CircuitBreaker::new(
                        DEFAULT_FAILURE_THRESHOLD,
                        DEFAULT_OPEN_DURATION_MS,
                    ),
                },
            );
        }
        let speed_first =
            config.policy.routing_objective == axon_router::RoutingObjective::SpeedFirst;
        Ok(Self {
            config,
            ledger: Mutex::new(ledger),
            global_limiter,
            writer_limiter,
            batch_limiter,
            fast_lane_reserved,
            cli_global_limiter,
            guards,
            cli_guards,
            cli_driver,
            cli_probes: Mutex::new(CliProbeCache::default()),
            failure_domains: Arc::new(FailureDomainTracker::new()),
            secret_store: Arc::new(axon_pool_transport::secrets::SecretStore::empty()),
            scheduling_mode: PoolSchedulingMode::OnlineFeedback,
            online_policy: OnlineRoutingPolicy {
                speed_first,
                ..OnlineRoutingPolicy::default()
            },
            policy_profile: Arc::new(
                axon_pool_transport::policy_profile::PolicyProfileStore::new(),
            ),
            host_guard,
            admission_lock: Mutex::new(()),
            adaptive_admission:
                axon_pool_transport::adaptive_admission::AdaptiveAdmissionController::new(),
            slot_notify_epoch: Mutex::new(0),
            slot_notify_cv: Condvar::new(),
        })
    }

    /// Override scheduling mode (e.g., `LegacyStatic` for controlled A/B comparison tests).
    pub fn with_scheduling_mode(mut self, mode: PoolSchedulingMode) -> Self {
        self.scheduling_mode = mode;
        self
    }

    /// Override online feedback routing policy (window size, demotion thresholds, paid escalation).
    pub fn with_online_policy(mut self, policy: OnlineRoutingPolicy) -> Self {
        self.online_policy = policy;
        self
    }

    /// Attach a shared runtime `PolicyProfileStore` so hot-reloads take immediate effect.
    pub fn with_policy_profile(
        mut self,
        store: Arc<axon_pool_transport::policy_profile::PolicyProfileStore>,
    ) -> Self {
        self.policy_profile = store;
        self
    }

    /// Return the shared runtime `PolicyProfileStore`.
    pub fn policy_profile_store(
        &self,
    ) -> &Arc<axon_pool_transport::policy_profile::PolicyProfileStore> {
        &self.policy_profile
    }

    /// Return the shared HTTP/LAN [`FailureDomainTracker`].
    pub fn failure_domain_tracker(&self) -> &FailureDomainTracker {
        &self.failure_domains
    }

    /// Record an explicit HTTP/LAN `/health` probe response for `domain_id`.
    ///
    /// Never probes CLI accounts (`cli:` prefixes are ignored).
    pub fn record_lan_health_probe(
        &self,
        domain_id: &str,
        http_status: u16,
        body: &str,
        now_ms: u64,
    ) -> DomainHealthProbeResult {
        self.failure_domains.record_health_probe_response(
            domain_id,
            http_status,
            body,
            now_ms,
            FAILURE_DOMAIN_HEALTH_UNHEALTHY_COOLDOWN_MS,
        )
    }

    pub(crate) fn failure_domain_skip_reason(
        &self,
        ep: &EndpointConfig,
        now_ms: u64,
    ) -> Option<String> {
        let enabled = self
            .active_policy_profile()
            .failure_domain_isolation_enabled;
        self.failure_domains
            .endpoint_skip_reason(ep, enabled, now_ms)
    }

    pub(crate) fn record_endpoint_domain_success(&self, ep: &EndpointConfig, now_ms: u64) {
        self.failure_domains
            .record_success(&ep.effective_failure_domain_id(), now_ms);
    }

    pub(crate) fn record_endpoint_domain_error(
        &self,
        ep: &EndpointConfig,
        err: &PoolError,
        err_code: &str,
        now_ms: u64,
    ) {
        if !is_domain_protocol_failure_error(err) {
            return;
        }
        let profile = self.active_policy_profile();
        self.failure_domains.record_protocol_failure(
            &ep.effective_failure_domain_id(),
            err_code,
            now_ms,
            profile.cooldown_base_ms,
            profile.cooldown_max_ms,
        );
    }

    pub(crate) fn resolve_endpoint_model_for(
        &self,
        req_model: Option<&str>,
        slot_pin: Option<&str>,
        ep: &EndpointConfig,
    ) -> String {
        let strict = self.active_policy_profile().strict_model_rewrite;
        let pinned = is_pinned_to_endpoint(slot_pin, ep);
        resolve_endpoint_model(req_model, ep, strict, pinned)
    }

    /// Return a cloned snapshot of the currently active runtime `PolicyProfile`.
    pub fn active_policy_profile(&self) -> axon_pool_transport::policy_profile::PolicyProfile {
        self.policy_profile.snapshot().profile
    }

    /// Return the effective `OnlineRoutingPolicy` overlaid with the active runtime `PolicyProfile`.
    pub fn effective_online_policy(&self) -> OnlineRoutingPolicy {
        let profile = self.policy_profile.snapshot().profile;
        profile.apply_to_online_policy(&self.online_policy)
    }

    /// Sweep abandoned writer worktrees under `worktree_dir` via the unified store ledger.
    pub fn reap_abandoned_worktrees(
        &self,
        worktree_dir: &Path,
        now_ms: u64,
    ) -> Result<Vec<axon_pool_worktree::worktree::ReaperOutcome>, PoolError> {
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        axon_pool_worktree::worktree::sweep_abandoned_writer_worktrees(
            ledger.store_mut(),
            worktree_dir,
            std::process::id(),
            now_ms,
        )
    }

    pub fn online_policy(&self) -> &OnlineRoutingPolicy {
        &self.online_policy
    }

    pub fn scheduling_mode(&self) -> PoolSchedulingMode {
        self.scheduling_mode
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    pub fn effective_fast_lane_reserved(&self) -> usize {
        self.fast_lane_reserved
    }

    pub fn effective_batch_in_flight(&self) -> usize {
        self.batch_limiter.in_flight()
    }

    pub fn effective_batch_cap(&self) -> usize {
        self.config
            .policy
            .max_global_concurrency
            .max(1)
            .saturating_sub(self.fast_lane_reserved)
            .max(1)
    }

    pub fn effective_cli_concurrency(
        &self,
        account: &str,
        health: &BTreeMap<String, SlotHealth>,
    ) -> usize {
        let base = self
            .config
            .cli_accounts
            .iter()
            .find(|a| a.account == account)
            .map(|a| a.max_concurrency.max(1))
            .unwrap_or(1);
        let slot_id = format!("cli:{account}");
        if let Some(cap) = health.get(&slot_id).and_then(|h| h.aimd_concurrency_cap) {
            base.min(cap.max(1))
        } else {
            base
        }
    }

    /// Attach a shared [`axon_pool_transport::secrets::SecretStore`] used for endpoint key resolution.
    pub fn with_secret_store(
        mut self,
        store: Arc<axon_pool_transport::secrets::SecretStore>,
    ) -> Self {
        self.secret_store = store;
        self
    }

    pub fn secret_store(&self) -> &Arc<axon_pool_transport::secrets::SecretStore> {
        &self.secret_store
    }

    pub fn resolve_api_key(&self, env_name: &str) -> Option<String> {
        self.secret_store.resolve(env_name)
    }

    /// Return true when an endpoint API key is available in vault or process env.
    pub fn has_api_key(&self, env_name: &str) -> bool {
        self.secret_store.has_key(env_name)
    }

    /// Carry cached CLI probe results across scheduler hot-reloads.
    #[doc(hidden)]
    pub fn inherit_runtime_state_from(&self, prev: &PoolScheduler) {
        let prev_probes = prev.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let mut cur_probes = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        cur_probes.probes = prev_probes.probes.clone();
        cur_probes.probed_at_ms = prev_probes.probed_at_ms;
        drop(cur_probes);
        drop(prev_probes);
        self.failure_domains.copy_from(&prev.failure_domains);
        let prev_profile = prev.resource_profile();
        let _ = self
            .host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_resource_profile(prev_profile);
    }

    pub fn cli_driver(&self) -> &CliDriver {
        &self.cli_driver
    }

    pub fn notify_all_waiters(&self) {
        let mut epoch = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *epoch = epoch.wrapping_add(1);
        self.slot_notify_cv.notify_all();
    }

    pub fn slot_release_epoch(&self) -> u64 {
        *self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn wait_for_slot_release(&self, observed_epoch: u64, timeout: Duration) -> u64 {
        let guard = self
            .slot_notify_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .slot_notify_cv
            .wait_timeout_while(guard, timeout, |e| *e == observed_epoch)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }

    pub fn host_guard_status(&self) -> HostGuardStatus {
        self.host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .status()
    }

    pub fn resource_profile(&self) -> axon_pool_transport::host_guard::ResourceProfile {
        self.host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .resource_profile()
    }

    pub fn set_resource_profile(
        &self,
        profile: axon_pool_transport::host_guard::ResourceProfile,
    ) -> HostGuardStatus {
        let (status, should_wake) = self
            .host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_resource_profile(profile);
        if should_wake {
            self.notify_all_waiters();
        }
        status
    }

    pub fn update_host_snapshot(&self, snapshot: HostResourceSnapshot) -> HostGuardStatus {
        let (status, improved) = self
            .host_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update(snapshot);
        if improved {
            self.notify_all_waiters();
        }
        status
    }

    pub fn start_host_monitor(
        self: &std::sync::Arc<Self>,
        shutdown: std::sync::Arc<AtomicBool>,
    ) -> Option<std::thread::JoinHandle<()>> {
        if !self.config.policy.host_guard_enabled {
            return None;
        }
        let scheduler = std::sync::Arc::clone(self);
        let interval_ms = self.config.policy.host_probe_interval_ms.max(100);
        std::thread::Builder::new()
            .name("axon-host-guard".into())
            .spawn(move || {
                let mut prev = CpuTickSample {
                    idle_ticks: 0,
                    total_ticks: 0,
                };
                while !shutdown.load(Ordering::Relaxed) {
                    let snapshot = probe_host_resources(Some(&mut prev), wall_now_ms());
                    let _ = scheduler.update_host_snapshot(snapshot);
                    let mut slept_ms = 0u64;
                    while slept_ms < interval_ms && !shutdown.load(Ordering::Relaxed) {
                        let step = (interval_ms - slept_ms).min(100);
                        std::thread::sleep(Duration::from_millis(step));
                        slept_ms = slept_ms.saturating_add(step);
                    }
                }
            })
            .ok()
    }

    pub(crate) fn cli_load_key(&self, acc: &CliAccountConfig) -> (bool, usize) {
        let cap = acc.max_concurrency.max(1);
        let in_flight = self
            .cli_guards
            .get(&acc.account)
            .map_or(0, |g| g.limiter.in_flight());
        (in_flight >= cap, in_flight.saturating_mul(1000) / cap)
    }

    pub(crate) fn openai_load_key(&self, ep: &EndpointConfig) -> (bool, usize) {
        let cap = ep.max_concurrency.max(1);
        let in_flight = self.guards.get(&ep.id).map_or(0, |g| g.limiter.in_flight());
        (in_flight >= cap, in_flight.saturating_mul(1000) / cap)
    }

    pub fn has_free_openai_readonly(&self, req: &DispatchRequest, now_ms: u64) -> bool {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused
            || self.global_limiter.in_flight() >= hg.effective_global_concurrency
        {
            return false;
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        self.config.endpoints.iter().any(|ep| {
            self.skip_reason_for(ep, ceiling, req, &health, now_ms)
                .is_none()
                && ep.max_concurrency > self.guards[&ep.id].limiter.in_flight()
        })
    }

    pub fn has_free_http_writer(&self, req: &WriterDispatchRequest, now_ms: u64) -> bool {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused
            || !hg.allow_heavy_writer_admission
            || hg.effective_global_concurrency == 0
            || hg.effective_writer_concurrency == 0
            || self.global_limiter.in_flight() >= hg.effective_global_concurrency
            || self.writer_limiter.in_flight() >= hg.effective_writer_concurrency
        {
            return false;
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let filter_req = req.to_filter_request();
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        self.config.endpoints.iter().any(|ep| {
            ep.writer_capable()
                && self
                    .skip_reason_for(ep, ceiling, &filter_req, &health, now_ms)
                    .is_none()
                && ep.max_concurrency > self.guards[&ep.id].limiter.in_flight()
        })
    }

    fn check_pinned_cooldown_overflow(
        &self,
        ep_id: &str,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        now_ms: u64,
    ) -> Option<AdmissionCheck> {
        if req.slot_id.as_deref().is_some_and(|s| !s.trim().is_empty())
            && let Some(h) = health.get(ep_id)
        {
            let rem_ms = h.cooldown_until_ms.saturating_sub(now_ms);
            if rem_ms > self.config.policy.queue_wait_ms {
                return Some(AdmissionCheck::PermanentUnavailable(format!(
                    "pinned slot `{ep_id}` is in cooldown for {}s (exceeds queue_wait_ms={}s)",
                    rem_ms.div_ceil(1000),
                    self.config.policy.queue_wait_ms.div_ceil(1000)
                )));
            }
        }
        None
    }

    fn readonly_guard_open(hg: &HostGuardStatus) -> bool {
        hg.state != HostPressureState::Paused
            && hg.allow_readonly_admission
            && hg.effective_global_concurrency > 0
    }

    pub fn try_reserve_readonly_permit(
        &self,
        req: &DispatchRequest,
        now_ms: u64,
    ) -> Result<ReadonlyPermit<'_>, AdmissionCheck> {
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        if !Self::readonly_guard_open(&hg) {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let global_in_flight = self.global_limiter.in_flight();
        let cli_global_in_flight = self.cli_global_limiter.in_flight();
        let sum_cli_in_flight: usize = self
            .config
            .cli_accounts
            .iter()
            .map(|acc| self.cli_guards[&acc.account].limiter.in_flight())
            .sum();
        let sum_ep_in_flight: usize = self
            .config
            .endpoints
            .iter()
            .map(|ep| self.guards[&ep.id].limiter.in_flight())
            .sum();
        let pending_cli = cli_global_in_flight.saturating_sub(sum_cli_in_flight);
        let pending_non_cli =
            global_in_flight.saturating_sub(cli_global_in_flight.saturating_add(sum_ep_in_flight));

        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let mut possible_openai = 0usize;
        let mut free_openai = 0usize;
        for ep in &self.config.endpoints {
            let skip = self.skip_reason_for(ep, ceiling, req, &health, now_ms);
            match skip.as_deref() {
                None => {
                    possible_openai += 1;
                    let g = &self.guards[&ep.id];
                    let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
                    free_openai = free_openai.saturating_add(avail);
                }
                Some("cooldown") | Some("circuit_open") => {
                    if skip.as_deref() == Some("cooldown")
                        && let Some(err) =
                            self.check_pinned_cooldown_overflow(&ep.id, req, &health, now_ms)
                    {
                        return Err(err);
                    }
                    possible_openai += 1;
                }
                Some(_) => {}
            }
        }

        let mut possible_cli = 0usize;
        let mut free_cli = 0usize;
        if req.family.is_none()
            && req.required_capabilities.is_empty()
            && self.cli_driver.is_available()
        {
            for acc in &self.config.cli_accounts {
                if self.cli_account_statically_possible(acc, req, &probes) {
                    possible_cli += 1;
                }
                if self
                    .cli_skip_reason_for(acc, req, &health, &probes, now_ms)
                    .is_none()
                {
                    let g = &self.cli_guards[&acc.account];
                    let cap = self.effective_cli_concurrency(&acc.account, &health);
                    free_cli = free_cli.saturating_add(cap.saturating_sub(g.limiter.in_flight()));
                }
            }
        }

        let effective_free_openai = free_openai.saturating_sub(pending_non_cli);
        let overflow_non_cli = Self::readonly_overflow_non_cli(req, pending_non_cli, free_openai);
        let effective_free_cli = free_cli
            .saturating_sub(pending_cli.saturating_add(overflow_non_cli))
            .min(
                hg.effective_cli_concurrency
                    .saturating_sub(cli_global_in_flight),
            );

        if possible_openai == 0 && possible_cli == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(format!(
                "no healthy endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        if (effective_free_openai == 0 && effective_free_cli == 0)
            || global_in_flight >= hg.effective_global_concurrency
        {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        Ok(ReadonlyPermit {
            _global_permit: global_permit,
            _notify: SlotNotifyGuard(self),
        })
    }

    pub fn try_reserve_writer_permit(
        &self,
        req: &WriterDispatchRequest,
        now_ms: u64,
    ) -> Result<WriterPermits<'_>, AdmissionCheck> {
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let cap = self.evaluate_writer_admission_capacity(
            req,
            now_ms,
            &health,
            &probes,
            hg.effective_cli_concurrency,
        );
        if cap.possible_total == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(format!(
                "no healthy writer-capable endpoint or CLI account within max_cost_tier={}",
                ceiling.as_str()
            )));
        }
        let global_in_flight = self.global_limiter.in_flight();
        let writer_in_flight = self.writer_limiter.in_flight();
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        if hg.state == HostPressureState::Paused
            || !hg.allow_heavy_writer_admission
            || eff_global == 0
            || eff_writer == 0
            || global_in_flight >= eff_global
            || writer_in_flight >= eff_writer
            || (cap.possible_healthy > 0 && cap.effective_free_healthy == 0)
            || (cap.possible_healthy == 0 && cap.effective_free_total == 0)
        {
            return Err(AdmissionCheck::BusyWaitable);
        }

        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let writer_permit = match self.writer_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        let batch_permit = match self.batch_limiter.try_acquire() {
            Ok(p) => p,
            Err(_) => {
                drop(writer_permit);
                drop(global_permit);
                return Err(AdmissionCheck::BusyWaitable);
            }
        };
        Ok(WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            _batch_permit: Some(batch_permit),
            cli_global_permit: None,
            _notify: SlotNotifyGuard(self),
        })
    }

    pub fn try_reserve_writer_permits(
        &self,
        now_ms: u64,
    ) -> Result<WriterPermits<'_>, AdmissionCheck> {
        if !self.cli_driver.is_available() {
            return Err(AdmissionCheck::PermanentUnavailable(
                "dispatch.mjs not found".into(),
            ));
        }
        let _admission = self
            .admission_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let hg = self.host_guard_status();
        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()
            .unwrap_or_default();
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let sum_cli_in_flight: usize = self
            .config
            .cli_accounts
            .iter()
            .map(|acc| self.cli_guards[&acc.account].limiter.in_flight())
            .sum();
        let cli_global_in_flight = self.cli_global_limiter.in_flight();
        let pending_cli = cli_global_in_flight.saturating_sub(sum_cli_in_flight);

        let mut possible = 0usize;
        let mut free_writer = 0usize;
        for acc in &self.config.cli_accounts {
            if acc.isolation.eq_ignore_ascii_case("readonly") {
                continue;
            }
            let probe_blocked = probes.get(&acc.account).is_some_and(|p| {
                matches!(
                    p.budget_state,
                    CliBudgetState::BlockedHuman
                        | CliBudgetState::Hold
                        | CliBudgetState::Unavailable
                )
            });
            if acc.enabled && !probe_blocked {
                possible += 1;
            }
            if self.cli_account_eligible(acc, &health, &probes, now_ms) {
                let g = &self.cli_guards[&acc.account];
                let cap = self.effective_cli_concurrency(&acc.account, &health);
                free_writer = free_writer.saturating_add(cap.saturating_sub(g.limiter.in_flight()));
            }
        }
        let effective_free = free_writer.saturating_sub(pending_cli);
        if possible == 0 {
            return Err(AdmissionCheck::PermanentUnavailable(
                "no healthy writer-capable CLI account available".into(),
            ));
        }
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;
        if effective_free == 0
            || hg.state == HostPressureState::Paused
            || !hg.allow_heavy_writer_admission
            || eff_global == 0
            || eff_writer == 0
            || eff_cli == 0
            || self.global_limiter.in_flight() >= eff_global
            || self.writer_limiter.in_flight() >= eff_writer
            || cli_global_in_flight >= eff_cli
        {
            return Err(AdmissionCheck::BusyWaitable);
        }
        let global_permit = self
            .global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let writer_permit = self
            .writer_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let batch_permit = self
            .batch_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        let cli_global_permit = self
            .cli_global_limiter
            .try_acquire()
            .map_err(|_| AdmissionCheck::BusyWaitable)?;
        Ok(WriterPermits {
            _global_permit: global_permit,
            _writer_permit: writer_permit,
            _batch_permit: Some(batch_permit),
            cli_global_permit: Some(cli_global_permit),
            _notify: SlotNotifyGuard(self),
        })
    }

    /// Register a pending verification phase (exempt from dispatch permits).
    pub fn enter_pending_verify(
        &self,
    ) -> axon_pool_transport::adaptive_admission::PendingVerifyGuard<'_> {
        self.adaptive_admission.enter_pending_verify()
    }

    /// Register a coordinator wait (exempt from dispatch permits; never touches backpressure).
    pub fn enter_coordinator_wait(
        &self,
    ) -> axon_pool_transport::adaptive_admission::CoordinatorWaitGuard<'_> {
        self.adaptive_admission.enter_coordinator_wait()
    }

    pub fn pending_verify_count(&self) -> usize {
        self.adaptive_admission.pending_verify_count()
    }

    pub fn coordinator_waiting_count(&self) -> usize {
        self.adaptive_admission.coordinator_waiting_count()
    }

    /// Effective dispatch width for `mode`, using the configured global cap and live in-flight count.
    pub fn adaptive_dispatch_width(
        &self,
        mode: axon_pool_transport::adaptive_admission::PoolConcurrencyMode,
        queued_depth: usize,
    ) -> usize {
        let hg = self.host_guard_status();
        self.adaptive_admission.effective_dispatch_width(
            mode,
            hg.effective_global_concurrency,
            queued_depth,
            self.global_limiter.in_flight(),
        )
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

    pub fn summarize_slot_usage_windows(
        &self,
        since_today_ms: u64,
        since_7d_ms: u64,
    ) -> Result<BTreeMap<String, axon_pool_transport::ledger::SlotUsageWindows>, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.summarize_slot_usage_windows(since_today_ms, since_7d_ms)
    }

    pub fn query_slot_ledger(
        &self,
        slot_id: &str,
        since_ms: Option<u64>,
        limit: usize,
    ) -> Result<axon_pool_transport::ledger::SlotLedgerPage, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.query_slot_ledger(slot_id, since_ms, limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scheduler_with_pinned_cooldown(
        queue_wait_ms: u64,
        cooldown_until_ms: u64,
        now_ms: u64,
    ) -> PoolScheduler {
        let mut config = PoolConfig::default();
        config.policy.queue_wait_ms = queue_wait_ms;
        config.policy.host_guard_enabled = false;
        config.endpoints.push(EndpointConfig {
            id: "ep_pinned".into(),
            family: "openai".into(),
            base_url: "http://127.0.0.1:8080/v1".into(),
            model: "gpt-test".into(),
            cost_tier: CostTier::FreePool,
            ..EndpointConfig::default()
        });
        let ledger = PoolLedger::open_in_memory().expect("in-memory ledger");
        ledger
            .record_slot_failure("ep_pinned", "http_429", cooldown_until_ms, now_ms)
            .expect("record cooldown");
        PoolScheduler::new(config, ledger).expect("scheduler")
    }

    #[test]
    fn pinned_slot_cooldown_exceeding_queue_wait_returns_permanent_unavailable() {
        let now_ms = 1_000_000;
        let scheduler = scheduler_with_pinned_cooldown(10_000, now_ms + 30_000, now_ms);
        let mut req = DispatchRequest::simple("hello", CostTier::FreePool);
        req.slot_id = Some("ep_pinned".into());

        let err = scheduler
            .try_reserve_readonly_permit(&req, now_ms)
            .expect_err("expected PermanentUnavailable");
        match err {
            AdmissionCheck::PermanentUnavailable(msg) => {
                assert!(
                    msg.contains(
                        "pinned slot `ep_pinned` is in cooldown for 30s (exceeds queue_wait_ms=10s)"
                    ),
                    "unexpected message: {msg}"
                );
            }
            other => panic!("expected PermanentUnavailable, got {other:?}"),
        }
    }

    #[test]
    fn pinned_slot_cooldown_within_queue_wait_returns_busy_waitable() {
        let now_ms = 1_000_000;
        let scheduler = scheduler_with_pinned_cooldown(10_000, now_ms + 5_000, now_ms);
        let mut req = DispatchRequest::simple("hello", CostTier::FreePool);
        req.slot_id = Some("ep_pinned".into());

        let err = scheduler
            .try_reserve_readonly_permit(&req, now_ms)
            .expect_err("expected BusyWaitable");
        assert_eq!(err, AdmissionCheck::BusyWaitable);
    }
}
