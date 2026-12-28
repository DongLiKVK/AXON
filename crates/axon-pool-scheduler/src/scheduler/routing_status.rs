use super::super::*;

struct EndpointStatusCollection {
    endpoints: Vec<EndpointSlotStatus>,
    online_cands: Vec<OnlineSlotCandidate>,
    eligible_openai_slots: usize,
    eligible_http_writer_slots: usize,
}

struct CliStatusCollection {
    script_found: bool,
    cli_accounts: Vec<CliSlotStatus>,
    eligible_cli_readonly_slots: usize,
    eligible_cli_writer_slots: usize,
}

impl PoolScheduler {
    /// Return `(free_readonly_idle, free_writer_idle)` for `axon_status` under `free_pool`.
    pub fn free_lane_counts(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<(u64, u64), PoolError> {
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused {
            return Ok((0, 0));
        }
        let eff_global = hg.effective_global_concurrency;
        let eff_writer = hg.effective_writer_concurrency;
        let eff_cli = hg.effective_cli_concurrency;

        let global_free = eff_global.saturating_sub(self.global_limiter.in_flight());
        if global_free == 0 {
            return Ok((0, 0));
        }
        let writer_free = eff_writer.saturating_sub(self.writer_limiter.in_flight());

        let health = self
            .ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .load_slot_health()?;
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut openai_free = 0usize;
        let mut http_write_free = 0usize;
        for ep in &self.config.endpoints {
            if self
                .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                .is_some()
            {
                continue;
            }
            let g = &self.guards[&ep.id];
            let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
            openai_free = openai_free.saturating_add(avail);
            if allow_writer && ep.supports_tools {
                http_write_free = http_write_free.saturating_add(avail);
            }
        }

        let cli_global_free = eff_cli.saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_read_free = 0usize;
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if !self.cli_account_eligible(acc, &health, &cache.probes, now_ms) {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                let avail = acc.max_concurrency.saturating_sub(g.limiter.in_flight());
                if avail > 0 {
                    cli_read_free = cli_read_free.saturating_add(avail);
                    if allow_writer && !acc.isolation.eq_ignore_ascii_case("readonly") {
                        cli_write_free = cli_write_free.saturating_add(avail);
                    }
                }
            }
        }
        let cli_read_capped = cli_read_free.min(cli_global_free);
        let cli_write_capped = cli_write_free.min(cli_global_free);

        let total_read = openai_free.saturating_add(cli_read_capped).min(global_free);
        let total_write = http_write_free
            .saturating_add(cli_write_capped)
            .min(writer_free)
            .min(global_free);
        Ok((total_read as u64, total_write as u64))
    }

    /// Return idle `free_pool` writer slots excluding `half_open`, `protocol_unhealthy`,
    /// unhealthy failure-domain, cooldown/open-breaker, and `capability_demoted` slots.
    pub fn healthy_free_writer_idle(
        &self,
        now_ms: u64,
        allow_writer: bool,
    ) -> Result<u64, PoolError> {
        if !allow_writer {
            return Ok(0);
        }
        let hg = self.host_guard_status();
        if hg.state == HostPressureState::Paused {
            return Ok(0);
        }
        let global_free = hg
            .effective_global_concurrency
            .saturating_sub(self.global_limiter.in_flight());
        let writer_free = hg
            .effective_writer_concurrency
            .saturating_sub(self.writer_limiter.in_flight());
        if global_free == 0 || writer_free == 0 {
            return Ok(0);
        }

        let online_policy = self.effective_online_policy();
        let (health, observations) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health()?;
            let obs = ledger
                .load_slot_observations(online_policy.window_size, None)
                .unwrap_or_default();
            (health, obs)
        };
        let cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        let dummy = DispatchRequest::simple("", CostTier::FreePool);
        let ceiling = CostTier::FreePool.min(self.config.policy.max_cost_tier);

        let mut http_write_free = 0usize;
        for ep in &self.config.endpoints {
            if !ep.supports_tools
                || self
                    .skip_reason_for(ep, ceiling, &dummy, &health, now_ms)
                    .is_some()
                || self.failure_domain_skip_reason(ep, now_ms).is_some()
            {
                continue;
            }
            let g = &self.guards[&ep.id];
            if g.breaker.state() != CircuitState::Closed {
                continue;
            }
            let samples = map_observations(observations.get(&ep.id));
            let hs = to_health_snapshot(health.get(&ep.id));
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &samples,
                &hs,
                now_ms,
                &online_policy,
            );
            if profile.capability_demoted || !profile.is_protocol_healthy() {
                continue;
            }
            let avail = ep.max_concurrency.saturating_sub(g.limiter.in_flight());
            http_write_free = http_write_free.saturating_add(avail);
        }

        let cli_global_free = hg
            .effective_cli_concurrency
            .saturating_sub(self.cli_global_limiter.in_flight());
        let mut cli_write_free = 0usize;
        if cli_global_free > 0 && self.cli_driver.is_available() {
            for acc in &self.config.cli_accounts {
                if acc.isolation.eq_ignore_ascii_case("readonly")
                    || !self.cli_account_eligible(acc, &health, &cache.probes, now_ms)
                {
                    continue;
                }
                let g = &self.cli_guards[&acc.account];
                if g.breaker.state() != CircuitState::Closed {
                    continue;
                }
                let slot_id = format!("cli:{}", acc.account);
                let samples = map_observations(observations.get(&slot_id));
                let hs = to_health_snapshot(health.get(&slot_id));
                let profile = build_slot_profile(
                    &slot_id,
                    OnlineCostTier::FreePool,
                    acc.rank,
                    &samples,
                    &hs,
                    now_ms,
                    &online_policy,
                );
                if profile.capability_demoted || !profile.is_protocol_healthy() {
                    continue;
                }
                let avail = acc.max_concurrency.saturating_sub(g.limiter.in_flight());
                cli_write_free = cli_write_free.saturating_add(avail);
            }
        }
        let total_write = http_write_free
            .saturating_add(cli_write_free.min(cli_global_free))
            .min(writer_free)
            .min(global_free);
        Ok(total_write as u64)
    }

    /// Return the most recent persisted dispatch log entries from the ledger.
    pub fn recent_dispatches(
        &self,
        limit: usize,
    ) -> Result<Vec<axon_pool_transport::ledger::DispatchLogEntry>, PoolError> {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.recent_dispatches(limit)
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
        let online_policy = self.effective_online_policy();
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let health = ledger.load_slot_health()?;
        let observations = ledger
            .load_slot_observations(online_policy.window_size, None)
            .unwrap_or_default();
        let summary = ledger.summary_counts()?;
        drop(ledger);

        let hg = self.host_guard_status();
        let ep_status = self.collect_endpoint_statuses(&health, &observations, now_ms);
        let online_routing =
            (self.scheduling_mode == PoolSchedulingMode::OnlineFeedback).then(|| {
                rank_online_slots(
                    &ep_status.online_cands,
                    to_online_tier(self.config.policy.max_cost_tier),
                    to_online_tier(self.config.policy.max_cost_tier),
                    None,
                    summary.total_dispatches,
                    &online_policy,
                )
            });

        let cli_status = self.collect_cli_account_statuses(&health, &observations, now_ms);
        let eligible_cli_readonly_slots = cli_status
            .eligible_cli_readonly_slots
            .min(self.config.policy.max_cli_concurrency);
        let eligible_cli_writer_slots = cli_status
            .eligible_cli_writer_slots
            .min(self.config.policy.max_cli_concurrency);
        let writer_cap = if hg.enabled {
            hg.effective_writer_concurrency
        } else {
            self.config
                .policy
                .max_writer_concurrency
                .unwrap_or(self.config.policy.max_global_concurrency)
                .max(1)
        };
        let eligible_http_writer_slots = ep_status.eligible_http_writer_slots.min(writer_cap);

        Ok(PoolStatusReport {
            mode: "rust_pool",
            schema_version: self.config.schema_version,
            max_cost_tier: self.config.policy.max_cost_tier,
            max_global_concurrency: self.config.policy.max_global_concurrency,
            global_in_flight: self.global_limiter.in_flight(),
            max_cli_concurrency: self.config.policy.max_cli_concurrency,
            cli_in_flight: self.cli_global_limiter.in_flight(),
            ready_for_dispatch: ep_status.eligible_openai_slots > 0
                || eligible_cli_readonly_slots > 0,
            eligible_openai_slots: ep_status.eligible_openai_slots,
            eligible_http_writer_slots,
            eligible_cli_readonly_slots,
            eligible_cli_writer_slots,
            cli_dispatch_script_found: cli_status.script_found,
            endpoints: ep_status.endpoints,
            cli_accounts: cli_status.cli_accounts,
            ledger: summary,
            scheduling_mode: self.scheduling_mode,
            online_routing,
            host_guard: Some(hg),
        })
    }

    fn collect_endpoint_statuses(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<axon_pool_transport::ledger::SlotObservation>>,
        now_ms: u64,
    ) -> EndpointStatusCollection {
        let dummy = DispatchRequest::simple("", self.config.policy.max_cost_tier);
        let mut eligible_openai_slots = 0usize;
        let mut eligible_http_writer_slots = 0usize;
        let mut endpoints = Vec::with_capacity(self.config.endpoints.len());
        let mut online_cands = Vec::with_capacity(self.config.endpoints.len());

        for ep in &self.config.endpoints {
            let guards = &self.guards[&ep.id];
            let slot_health = health.get(&ep.id);
            let skip_reason =
                self.skip_reason_for(ep, self.config.policy.max_cost_tier, &dummy, health, now_ms);
            let eligible = skip_reason.is_none();
            if eligible {
                eligible_openai_slots += 1;
                if ep.writer_capable() {
                    eligible_http_writer_slots =
                        eligible_http_writer_slots.saturating_add(ep.max_concurrency);
                }
            }
            let key_present = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| self.has_api_key(name));
            let samples = map_observations(observations.get(&ep.id));
            let hs = to_health_snapshot(slot_health);
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &samples,
                &hs,
                now_ms,
                &self.effective_online_policy(),
            )
            .with_max_output_tokens(ep.max_output_tokens);
            online_cands.push(OnlineSlotCandidate {
                profile: profile.clone(),
                eligible_now: eligible,
                skip_reason: skip_reason.clone(),
            });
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
                writer_capable: ep.writer_capable(),
                power_controllable: ep.is_local_gpu_power_controllable(),
                max_output_tokens: ep.max_output_tokens,
                profile: Some(profile),
            });
        }

        EndpointStatusCollection {
            endpoints,
            online_cands,
            eligible_openai_slots,
            eligible_http_writer_slots,
        }
    }

    fn collect_cli_account_statuses(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<axon_pool_transport::ledger::SlotObservation>>,
        now_ms: u64,
    ) -> CliStatusCollection {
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
            let driver_state =
                cli_driver_state(acc.enabled, script_found, slot_health, probe, now_ms);
            if self.cli_account_eligible(acc, health, &cache.probes, now_ms) {
                eligible_cli_readonly_slots =
                    eligible_cli_readonly_slots.saturating_add(acc.max_concurrency);
                if writer_capable {
                    eligible_cli_writer_slots =
                        eligible_cli_writer_slots.saturating_add(acc.max_concurrency);
                }
            }
            let cli_profile = build_slot_profile(
                &slot_id,
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(observations.get(&slot_id)),
                &to_health_snapshot(slot_health),
                now_ms,
                &self.effective_online_policy(),
            )
            .with_max_output_tokens(acc.max_output_tokens);
            cli_accounts.push(CliSlotStatus {
                account: acc.account.clone(),
                display_name: acc.display_name.clone(),
                enabled: acc.enabled,
                model: acc.model.clone(),
                isolation: acc.isolation.clone(),
                driver_state,
                writer_capable,
                in_flight: guards.limiter.in_flight(),
                max_concurrency: acc.max_concurrency,
                budget_state: probe.map(|p| p.budget_state.as_str().to_string()),
                min_remaining: probe.and_then(|p| p.min_remaining),
                remaining: probe.map(|p| p.remaining.clone()).unwrap_or_default(),
                reset_at: probe.map(|p| p.reset_at.clone()).unwrap_or_default(),
                models_count: probe.map_or(0, |p| p.models.len()),
                last_error: probe
                    .and_then(|p| p.error.clone())
                    .or_else(|| slot_health.and_then(|h| h.last_error_code.clone())),
                max_output_tokens: acc.max_output_tokens,
                profile: Some(cli_profile),
            });
        }

        CliStatusCollection {
            script_found,
            cli_accounts,
            eligible_cli_readonly_slots,
            eligible_cli_writer_slots,
        }
    }
}

fn cli_driver_state(
    enabled: bool,
    script_found: bool,
    slot_health: Option<&SlotHealth>,
    probe: Option<&CliAccountProbe>,
    now_ms: u64,
) -> &'static str {
    if !enabled {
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
    }
}
