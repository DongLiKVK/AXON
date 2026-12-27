use super::super::*;

impl PoolScheduler {
    fn collect_v41_endpoint_candidates(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<crate::ledger::SlotObservation>>,
        now_ms: u64,
        out: &mut Vec<axon_router::V41SlotCandidate>,
    ) {
        for ep in &self.config.endpoints {
            let key_ok = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| self.has_api_key(name));
            let eligible_now = ep.enabled
                && key_ok
                && self
                    .guards
                    .get(&ep.id)
                    .is_none_or(|g| g.breaker.state() != CircuitState::Open);
            let h = health.get(&ep.id);
            let in_cooldown = h.is_some_and(|s| s.cooldown_until_ms > now_ms);
            let cooldown_reason = h
                .and_then(|s| s.cooldown_reason.as_deref())
                .and_then(axon_router::CooldownReason::parse)
                .unwrap_or(axon_router::CooldownReason::None);
            let active_in_flight = self
                .guards
                .get(&ep.id)
                .map(|g| g.limiter.in_flight())
                .unwrap_or(0);
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &map_observations(observations.get(&ep.id)),
                &to_health_snapshot(h),
                now_ms,
                &self.effective_online_policy(),
            );
            for (effort, model) in ep.effort_tier_entries() {
                out.push(axon_router::V41SlotCandidate {
                    slot_id: ep.id.clone(),
                    family: ep.effective_family().to_string(),
                    model,
                    effort,
                    pool_tier: ep.effective_pool_tier(),
                    billing: ep.effective_billing(),
                    base_rank: ep.rank,
                    active_in_flight,
                    is_relay: ep.is_relay,
                    eligible_now,
                    in_cooldown,
                    cooldown_reason,
                    capabilities: ep.capabilities.clone(),
                    tail_samples: profile.sample_count,
                    latency_p95_ms: profile.latency_p95_ms,
                    timeout_rate_bps: profile.timeout_rate_bps,
                });
            }
        }
    }

    fn collect_v41_cli_candidates(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<crate::ledger::SlotObservation>>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
        out: &mut Vec<axon_router::V41SlotCandidate>,
    ) {
        for acc in &self.config.cli_accounts {
            let slot_id = format!("cli:{}", acc.account);
            let probe_blocked = probes.get(&acc.account).is_some_and(|p| {
                matches!(
                    p.budget_state,
                    CliBudgetState::Hold
                        | CliBudgetState::BlockedHuman
                        | CliBudgetState::Unavailable
                )
            });
            let eligible_now = acc.enabled
                && !probe_blocked
                && self
                    .cli_guards
                    .get(&acc.account)
                    .is_none_or(|g| g.breaker.state() != CircuitState::Open);
            let h = health.get(&slot_id);
            let in_cooldown = h.is_some_and(|s| s.cooldown_until_ms > now_ms);
            let cooldown_reason = h
                .and_then(|s| s.cooldown_reason.as_deref())
                .and_then(axon_router::CooldownReason::parse)
                .unwrap_or(axon_router::CooldownReason::None);
            let active_in_flight = self
                .cli_guards
                .get(&acc.account)
                .map(|g| g.limiter.in_flight())
                .unwrap_or(0);
            let profile = build_slot_profile(
                &slot_id,
                OnlineCostTier::FreePool,
                acc.rank,
                &map_observations(observations.get(&slot_id)),
                &to_health_snapshot(h),
                now_ms,
                &self.effective_online_policy(),
            );
            for (effort, model) in acc.effort_tier_entries() {
                out.push(axon_router::V41SlotCandidate {
                    slot_id: slot_id.clone(),
                    family: acc.effective_family().to_string(),
                    model,
                    effort,
                    pool_tier: acc.effective_pool_tier(),
                    billing: acc.effective_billing(),
                    base_rank: acc.rank,
                    active_in_flight,
                    is_relay: false,
                    eligible_now,
                    in_cooldown,
                    cooldown_reason,
                    capabilities: acc.capabilities.clone(),
                    tail_samples: profile.sample_count,
                    latency_p95_ms: profile.latency_p95_ms,
                    timeout_rate_bps: profile.timeout_rate_bps,
                });
            }
        }
    }

    pub(super) fn evaluate_v41_routing_impl(
        &self,
        req: &axon_router::V41RoutingRequest,
        now_ms: u64,
    ) -> axon_router::V41RoutingDecision {
        let (health, observations, total_dispatches) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let health = ledger.load_slot_health().unwrap_or_default();
            let obs = ledger
                .load_slot_observations(self.effective_online_policy().window_size, None)
                .unwrap_or_default();
            let total = ledger
                .summary_counts()
                .map(|s| s.total_dispatches)
                .unwrap_or(0);
            (health, obs, total)
        };
        let probes = self
            .cli_probes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .probes
            .clone();

        let mut candidates = Vec::new();
        self.collect_v41_endpoint_candidates(&health, &observations, now_ms, &mut candidates);
        self.collect_v41_cli_candidates(&health, &observations, &probes, now_ms, &mut candidates);

        let mut effective_req = req.clone();
        if effective_req.total_dispatches == 0 {
            effective_req.total_dispatches = total_dispatches;
        }
        axon_router::select_v41_slots(&candidates, &effective_req)
    }
}
