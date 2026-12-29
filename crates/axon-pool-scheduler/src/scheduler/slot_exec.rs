use super::*;

mod cli_readonly_exec;
mod openai_exec;

impl PoolScheduler {
    // Checked MCP pins a single free slot. This prevents cross-slot rewrites and
    // hidden failover attempts between the phase's budget checks.
    pub fn exact_free_slot(&self, req: &DispatchRequest, writer: bool) -> Option<String> {
        let model = req.model.as_deref()?;
        if model.is_empty()
            || model.eq_ignore_ascii_case("auto")
            || model.trim() != model
            || req.max_cost_tier != CostTier::FreePool
        {
            return None;
        }
        let health = self.ledger.lock().ok()?.load_slot_health().ok()?;
        let now = wall_now_ms();
        for ep in &self.config.endpoints {
            if (!writer || ep.writer_capable())
                && Self::exact_http_model(ep, model)
                && self
                    .skip_reason_for(ep, CostTier::FreePool, req, &health, now)
                    .is_none()
                && self.guards[&ep.id].limiter.in_flight() < ep.max_concurrency
            {
                return Some(ep.id.clone());
            }
        }
        let allowed = &self.config.policy.cli_allowed_models;
        if !self.cli_driver.is_available()
            || (!allowed.is_empty() && !allowed.iter().any(|m| m == model))
        {
            return None;
        }
        let probes = self.cli_probes.lock().ok()?.probes.clone();
        for acc in &self.config.cli_accounts {
            if Self::exact_cli_model(acc, &probes, model, writer)
                && self
                    .cli_skip_reason_for(acc, req, &health, &probes, now)
                    .is_none()
                && self.cli_guards[&acc.account].limiter.in_flight()
                    < self.effective_cli_concurrency(&acc.account, &health)
            {
                return Some(format!("cli:{}", acc.account));
            }
        }
        None
    }

    pub(crate) fn exact_http_model(ep: &EndpointConfig, model: &str) -> bool {
        if ep.allowed_models.is_empty() {
            ep.model == model
        } else {
            ep.allowed_models.iter().any(|m| m == model)
        }
    }

    pub(crate) fn exact_cli_model(
        acc: &CliAccountConfig,
        probes: &BTreeMap<String, CliAccountProbe>,
        model: &str,
        writer: bool,
    ) -> bool {
        let Some(probe) = probes.get(&acc.account) else {
            return false;
        };
        probe.ok
            && probe.signed_in
            && matches!(
                probe.budget_state,
                CliBudgetState::Normal | CliBudgetState::Conserve
            )
            && probe.models.iter().any(|m| m == model)
            && !model.eq_ignore_ascii_case("auto")
            && axon_pool_transport::cli_driver::validate_cli_model(model).is_ok()
            && pick_effective_cli_model(model, &probe.models, probe.budget_state, writer) == model
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_cli_failure(
        &self,
        slot_id: &str,
        account: &str,
        attempt_id: &str,
        guards: &SlotGuards,
        is_probe: bool,
        status_label: &str,
        err_code: &str,
        long_cooldown: bool,
        latency_ms: u64,
        finish_ms: u64,
        empty_output: bool,
        failure_class: Option<DispatchFailureClass>,
        failure_reason: Option<&str>,
        timings: StageTimings,
    ) {
        guards
            .breaker
            .record_failure(is_probe, status_label != "cancelled");
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        let mut fin = DispatchFinish::minimal(attempt_id, status_label, latency_ms, finish_ms);
        fin.error_code = Some(err_code);
        fin.empty_output = empty_output;
        fin.failure_class = failure_class.map(DispatchFailureClass::as_str);
        fin.failure_reason = failure_reason;
        fin.timings = timings;
        let _ = ledger.record_finish(&fin);
        if status_label != "cancelled" {
            self.record_cli_failure_cooldown(
                &ledger,
                slot_id,
                account,
                status_label,
                err_code,
                long_cooldown,
                finish_ms,
                empty_output,
                failure_class,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_cli_failure_cooldown(
        &self,
        ledger: &PoolLedger,
        slot_id: &str,
        account: &str,
        status_label: &str,
        err_code: &str,
        long_cooldown: bool,
        finish_ms: u64,
        empty_output: bool,
        failure_class: Option<DispatchFailureClass>,
    ) {
        let upper = err_code.to_ascii_uppercase();
        let is_risk_24h = upper.contains("24H")
            || upper.contains("RISK")
            || err_code.eq_ignore_ascii_case("BLOCKED_HUMAN")
            || is_blocked_human_error(err_code);
        let is_quota_exhausted = err_code.eq_ignore_ascii_case("QUOTA_EMPTY")
            || err_code.eq_ignore_ascii_case("QUOTA_RESERVE");
        let is_rate_limit =
            err_code.eq_ignore_ascii_case("QUOTA_OR_RATE") || err_code.contains("429");
        let is_hard_failure =
            empty_output || matches!(failure_class, Some(DispatchFailureClass::Capability));

        if is_risk_24h {
            let _ = ledger.record_slot_long_cooldown(
                slot_id,
                "risk_control_24h",
                err_code,
                finish_ms.saturating_add(axon_router::RISK_CONTROL_24H_COOLDOWN_MS),
                finish_ms,
            );
            let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
        } else if is_quota_exhausted {
            let _ = ledger.record_slot_long_cooldown(
                slot_id,
                "quota_exhausted",
                err_code,
                finish_ms.saturating_add(axon_router::QUOTA_EXHAUSTED_COOLDOWN_MS),
                finish_ms,
            );
            let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
        } else if is_hard_failure {
            let _ = ledger.record_slot_hard_failure(slot_id, err_code, finish_ms);
            if is_rate_limit {
                let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
            }
        } else {
            let prev_failures = ledger
                .load_slot_health()
                .ok()
                .and_then(|m| m.get(slot_id).map(|h| h.consecutive_failures))
                .unwrap_or(0);
            let acc_max_conc = self
                .config
                .cli_accounts
                .iter()
                .find(|a| a.account == account)
                .map(|a| a.max_concurrency)
                .unwrap_or(1);
            let is_timeout = err_code.eq_ignore_ascii_case("TIMEOUT") || status_label == "timeout";
            let reason = if is_timeout {
                "timeout"
            } else if is_rate_limit {
                "rate_limited_429"
            } else {
                "transient_error"
            };
            let active_profile = self.active_policy_profile();
            let cooldown_ms =
                crate::scheduler_writer_policy::compute_fast_timeout_cooldown_ms_with_bounds(
                    long_cooldown,
                    reason,
                    prev_failures,
                    !long_cooldown && !is_rate_limit && acc_max_conc > 1,
                    active_profile.cooldown_base_ms,
                    active_profile.cooldown_max_ms,
                );
            let until_ms = if cooldown_ms == 0 {
                0
            } else {
                finish_ms.saturating_add(cooldown_ms)
            };
            let _ = ledger.record_slot_failure(slot_id, err_code, until_ms, finish_ms);
            if is_rate_limit {
                let _ = ledger.record_slot_aimd_state(slot_id, 1, None, None, finish_ms);
            }
        }
    }

    pub(crate) fn update_cli_probe_after_run(
        &self,
        account: &str,
        res: &axon_pool_transport::cli_driver::CliDriverRunResult,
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

    pub(crate) fn mark_probe_blocked_human(&self, account: &str, err_code: &str) {
        let mut cache = self.cli_probes.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = cache.probes.get_mut(account) {
            p.ok = false;
            p.budget_state = CliBudgetState::BlockedHuman;
            p.error = Some(err_code.to_string());
        }
    }

    pub(crate) fn cli_account_eligible(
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

    pub(super) fn cli_account_statically_possible(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        probes: &BTreeMap<String, CliAccountProbe>,
    ) -> bool {
        if !acc.enabled {
            return false;
        }
        let probe = probes.get(&acc.account);
        if let Some(p) = probe
            && matches!(
                p.budget_state,
                CliBudgetState::BlockedHuman | CliBudgetState::Hold | CliBudgetState::Unavailable
            )
        {
            return false;
        }
        let slot_id = format!("cli:{}", acc.account);
        if self
            .slot_filter_skip_reason(req, &slot_id, Some(&acc.account))
            .is_some()
        {
            return false;
        }
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return false;
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return false;
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return false;
        }
        true
    }

    pub(crate) fn cli_skip_reason_for(
        &self,
        acc: &CliAccountConfig,
        req: &DispatchRequest,
        health: &BTreeMap<String, SlotHealth>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
    ) -> Option<String> {
        if !self.cli_account_eligible(acc, health, probes, now_ms) {
            return Some("ineligible".into());
        }
        let slot_id = format!("cli:{}", acc.account);
        if let Some(reason) = self.slot_filter_skip_reason(req, &slot_id, Some(&acc.account)) {
            return Some(reason);
        }
        let probe = probes.get(&acc.account);
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let effective_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model) || m.eq_ignore_ascii_case(&acc.model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case("gemini"))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), acc.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
        }
        None
    }

    pub(crate) fn skip_reason_for(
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
        if let Some(reason) = self.slot_filter_skip_reason(req, &ep.id, None) {
            return Some(reason);
        }
        let effective_model =
            self.resolve_endpoint_model_for(req.model.as_deref(), req.slot_id.as_deref(), ep);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&effective_model))
        {
            return Some("excluded_model".into());
        }
        if req
            .exclude_families
            .iter()
            .any(|f| f.eq_ignore_ascii_case(&ep.family))
        {
            return Some("excluded_family".into());
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), ep.max_output_tokens)
            && slot_max < req_out
        {
            return Some("output_limit_exceeded".into());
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
            && !self.has_api_key(env_name)
        {
            return Some(format!("missing_env:{env_name}"));
        }
        if let Some(reason) = self.failure_domain_skip_reason(ep, now_ms) {
            return Some(reason);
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

#[cfg(test)]
mod exact_model_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn cli_requires_positive_inventory_and_never_downgrades_under_conserve() {
        let acc: CliAccountConfig = serde_json::from_value(json!({
            "account":"isolated", "model":"gemini-test-high"
        }))
        .unwrap();
        let mut probes = BTreeMap::new();
        let high = "gemini-test-high";
        assert!(!PoolScheduler::exact_cli_model(&acc, &probes, high, false));
        let probe = CliAccountProbe {
            account: acc.account.clone(),
            ok: true,
            signed_in: true,
            budget_state: CliBudgetState::Normal,
            min_remaining: None,
            remaining: BTreeMap::new(),
            reset_at: BTreeMap::new(),
            models: vec![high.into(), "gemini-test-low".into()],
            error: None,
            stage: None,
        };
        probes.insert(acc.account.clone(), probe);
        for writer in [false, true] {
            assert!(PoolScheduler::exact_cli_model(&acc, &probes, high, writer));
            assert!(!PoolScheduler::exact_cli_model(
                &acc,
                &probes,
                "gemini-missing",
                writer
            ));
        }
        probes.get_mut(&acc.account).unwrap().budget_state = CliBudgetState::Conserve;
        for writer in [false, true] {
            assert!(!PoolScheduler::exact_cli_model(&acc, &probes, high, writer));
            assert!(PoolScheduler::exact_cli_model(
                &acc,
                &probes,
                "gemini-test-low",
                writer
            ));
        }
    }
}
