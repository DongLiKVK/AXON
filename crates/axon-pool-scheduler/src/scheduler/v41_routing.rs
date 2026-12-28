use serde::{Deserialize, Serialize};

use super::super::*;

/// Semantic capability tier for routing tasks away from undersized local models.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskCapabilityTier {
    Light,
    #[default]
    Standard,
    Deep,
}

impl TaskCapabilityTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Standard => "standard",
            Self::Deep => "deep",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "light" | "fast" | "tiny" | "small" | "bulk" => Some(Self::Light),
            "standard" | "default" | "medium" | "normal" => Some(Self::Standard),
            "deep" | "heavy" | "high" | "reasoning" | "apex" | "complex" => Some(Self::Deep),
            _ => None,
        }
    }

    pub fn from_task_risk(risk: axon_router::TaskRisk) -> Self {
        match risk {
            axon_router::TaskRisk::Standard => Self::Standard,
            axon_router::TaskRisk::HighRisk | axon_router::TaskRisk::Planner => Self::Deep,
        }
    }

    pub fn from_task_profile(profile: Option<&str>) -> Self {
        let Some(raw) = profile.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::Standard;
        };
        let lower = raw.to_ascii_lowercase();
        let tokens: Vec<&str> = lower
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|t| !t.is_empty())
            .collect();
        if tokens
            .iter()
            .any(|t| matches!(*t, "deep" | "heavy" | "apex" | "planner" | "highrisk"))
            || tokens.windows(2).any(|w| w == ["high", "risk"])
        {
            return Self::Deep;
        }
        if tokens
            .iter()
            .any(|t| matches!(*t, "light" | "tiny" | "small" | "bulk"))
        {
            return Self::Light;
        }
        Self::Standard
    }

    pub fn from_task_kind(kind: Option<&str>) -> Option<Self> {
        let trimmed = kind.map(str::trim).filter(|s| !s.is_empty())?;
        let lower = trimmed.to_ascii_lowercase();
        match lower.as_str() {
            "deep" | "heavy" | "apex" | "plan" | "planner" | "architect" | "architecture"
            | "audit" | "security_audit" | "debug" | "root_cause" | "high_risk" | "high-risk"
            | "reasoning" | "deep_reasoning" | "review_deep" => Some(Self::Deep),
            "light" | "fast" | "bulk" | "tiny" | "small" | "summarize" | "classify" | "extract"
            | "format" | "lint" | "scout_fast" => Some(Self::Light),
            _ => Some(Self::Standard),
        }
    }

    pub fn from_dispatch_request(req: &DispatchRequest) -> Self {
        if let Some(min_cap) = req.min_capability {
            return min_cap;
        }
        if let Some(from_kind) = Self::from_task_kind(req.task_kind.as_deref()) {
            return from_kind;
        }
        Self::from_task_profile(req.task_profile_key.as_deref())
    }
}

struct AnnotatedV41Candidate {
    candidate: axon_router::V41SlotCandidate,
    max_prompt_bytes: Option<usize>,
    cap_tier: TaskCapabilityTier,
}

/// Parse an optional `max_prompt_bytes:<N>` / `max_prompt_bytes=<N>` capability tag.
pub(crate) fn parse_max_prompt_bytes_cap(capabilities: &[String]) -> Option<usize> {
    const PREFIXES: &[&str] = &[
        "max_prompt_bytes:",
        "max_prompt_bytes=",
        "max-prompt-bytes:",
        "max-prompt-bytes=",
    ];
    for cap in capabilities {
        let trimmed = cap.trim();
        let lower = trimmed.to_ascii_lowercase();
        for prefix in PREFIXES {
            if let Some(rest) = lower.strip_prefix(prefix)
                && let Ok(val) = rest.trim().parse::<usize>()
                && val > 0
            {
                return Some(val);
            }
        }
    }
    None
}

pub(crate) fn effective_cli_max_prompt_bytes(acc: &CliAccountConfig) -> usize {
    parse_max_prompt_bytes_cap(&acc.capabilities).map_or(
        axon_pool_transport::cli_driver::CLI_READONLY_MAX_PROMPT_BYTES,
        |n| n.min(axon_pool_transport::cli_driver::CLI_READONLY_MAX_PROMPT_BYTES),
    )
}

pub(crate) fn effective_endpoint_max_prompt_bytes(ep: &EndpointConfig) -> Option<usize> {
    parse_max_prompt_bytes_cap(&ep.capabilities)
}

/// Exact UTF-8 byte length matching `DispatchRequest::prompt_text()` without allocating.
pub(crate) fn dispatch_prompt_bytes(req: &DispatchRequest) -> usize {
    match req.messages.len() {
        0 => 0,
        1 => req.messages[0].content.len(),
        n => {
            let body: usize = req
                .messages
                .iter()
                .map(|m| m.role.len() + 2 + m.content.len())
                .sum();
            body + 2 * (n - 1)
        }
    }
}

pub(crate) fn prompt_cap_skip_reason(
    prompt_bytes: usize,
    max_prompt_bytes: Option<usize>,
) -> Option<String> {
    let limit = max_prompt_bytes?;
    (prompt_bytes > limit).then(|| format!("prompt_bytes_exceeded:{prompt_bytes}>{limit}"))
}

fn is_tiny_param_token(token: &str) -> bool {
    let core = token.strip_prefix('e').unwrap_or(token);
    let Some(num) = core.strip_suffix('b') else {
        return false;
    };
    if num.is_empty() {
        return false;
    }
    let mut dot_count = 0usize;
    let mut digit_count = 0usize;
    for ch in num.bytes() {
        if ch.is_ascii_digit() {
            digit_count += 1;
        } else if ch == b'.' && dot_count == 0 {
            dot_count += 1;
        } else {
            return false;
        }
    }
    if digit_count == 0 {
        return false;
    }
    num.parse::<f64>().is_ok_and(|val| val > 0.0 && val <= 8.0)
}

fn is_tiny_model_hint(slot_id: &str, model: &str, is_local_or_lan: bool) -> bool {
    for source in [slot_id, model] {
        let lower = source.to_ascii_lowercase();
        for tok in lower
            .split(['-', '_', '/', ':', '@', ' ', '\t'])
            .filter(|t| !t.is_empty())
        {
            if is_tiny_param_token(tok)
                || matches!(tok, "tiny" | "nano" | "micro")
                || (is_local_or_lan && matches!(tok, "mini" | "lite" | "small"))
            {
                return true;
            }
        }
    }
    false
}

pub(crate) fn infer_slot_capability_tier(
    slot_id: &str,
    model: &str,
    pool_tier: axon_router::PoolTier,
    capabilities: &[String],
    is_local_or_lan: bool,
) -> TaskCapabilityTier {
    for cap in capabilities {
        match cap.trim().to_ascii_lowercase().as_str() {
            "tier:deep" | "capability:deep" | "deep" | "apex" => return TaskCapabilityTier::Deep,
            "tier:standard" | "capability:standard" => return TaskCapabilityTier::Standard,
            "tier:light" | "capability:light" | "light" | "tiny-local" | "fast-bulk" => {
                return TaskCapabilityTier::Light;
            }
            _ => {}
        }
    }
    if is_tiny_model_hint(slot_id, model, is_local_or_lan) {
        return TaskCapabilityTier::Light;
    }
    match pool_tier {
        axon_router::PoolTier::Reasoning | axon_router::PoolTier::Apex => TaskCapabilityTier::Deep,
        axon_router::PoolTier::Workhorse => TaskCapabilityTier::Standard,
    }
}

pub(crate) fn infer_endpoint_capability_tier(ep: &EndpointConfig) -> TaskCapabilityTier {
    let lower_id = ep.id.to_ascii_lowercase();
    let is_local_or_lan = is_loopback_host(&ep.base_url)
        || ep.allow_private_network
        || lower_id.starts_with("lan-")
        || lower_id.starts_with("local-");
    infer_slot_capability_tier(
        &ep.id,
        &ep.model,
        ep.effective_pool_tier(),
        &ep.capabilities,
        is_local_or_lan,
    )
}

pub(crate) fn infer_cli_capability_tier(acc: &CliAccountConfig) -> TaskCapabilityTier {
    let slot_id = format!("cli:{}", acc.account);
    infer_slot_capability_tier(
        &slot_id,
        &acc.model,
        acc.effective_pool_tier(),
        &acc.capabilities,
        false,
    )
}

fn cap_tier_sort_rank(tier: TaskCapabilityTier) -> u8 {
    match tier {
        TaskCapabilityTier::Deep => 0,
        TaskCapabilityTier::Standard => 1,
        TaskCapabilityTier::Light => 2,
    }
}

fn deep_skip_entry(c: &axon_router::V41SlotCandidate) -> axon_router::V41SkippedSlot {
    axon_router::V41SkippedSlot {
        slot_id: c.slot_id.clone(),
        model: c.model.clone(),
        effort: c.effort,
        reason: "capability_tier_too_low:slot=light,required=deep".to_string(),
    }
}

impl PoolScheduler {
    fn collect_v41_endpoint_candidates(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<axon_pool_transport::ledger::SlotObservation>>,
        now_ms: u64,
        out: &mut Vec<AnnotatedV41Candidate>,
    ) {
        for ep in &self.config.endpoints {
            let key_ok = ep
                .api_key_env
                .as_deref()
                .is_none_or(|name| self.has_api_key(name));
            let domain_blocked = self.failure_domain_skip_reason(ep, now_ms).is_some();
            let h = health.get(&ep.id);
            let profile = build_slot_profile(
                &ep.id,
                to_online_tier(ep.cost_tier),
                ep.rank,
                &map_observations(observations.get(&ep.id)),
                &to_health_snapshot(h),
                now_ms,
                &self.effective_online_policy(),
            );
            let eligible_now = ep.enabled
                && key_ok
                && !domain_blocked
                && profile.is_protocol_healthy()
                && self
                    .guards
                    .get(&ep.id)
                    .is_none_or(|g| g.breaker.state() != CircuitState::Open);
            let in_cooldown = domain_blocked || h.is_some_and(|s| s.cooldown_until_ms > now_ms);
            let cooldown_reason = h
                .and_then(|s| s.cooldown_reason.as_deref())
                .and_then(axon_router::CooldownReason::parse)
                .unwrap_or(axon_router::CooldownReason::None);
            let active_in_flight = self
                .guards
                .get(&ep.id)
                .map(|g| g.limiter.in_flight())
                .unwrap_or(0);
            let max_prompt_bytes = effective_endpoint_max_prompt_bytes(ep);
            let cap_tier = infer_endpoint_capability_tier(ep);
            for (effort, model) in ep.effort_tier_entries() {
                out.push(AnnotatedV41Candidate {
                    candidate: axon_router::V41SlotCandidate {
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
                    },
                    max_prompt_bytes,
                    cap_tier,
                });
            }
        }
    }

    fn collect_v41_cli_candidates(
        &self,
        health: &BTreeMap<String, SlotHealth>,
        observations: &BTreeMap<String, Vec<axon_pool_transport::ledger::SlotObservation>>,
        probes: &BTreeMap<String, CliAccountProbe>,
        now_ms: u64,
        out: &mut Vec<AnnotatedV41Candidate>,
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
            let max_prompt_bytes = Some(effective_cli_max_prompt_bytes(acc));
            let cap_tier = infer_cli_capability_tier(acc);
            for (effort, model) in acc.effort_tier_entries() {
                out.push(AnnotatedV41Candidate {
                    candidate: axon_router::V41SlotCandidate {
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
                    },
                    max_prompt_bytes,
                    cap_tier,
                });
            }
        }
    }

    pub(super) fn evaluate_v41_routing_impl(
        &self,
        req: &axon_router::V41RoutingRequest,
        now_ms: u64,
    ) -> axon_router::V41RoutingDecision {
        self.evaluate_v41_routing_with_prompt_and_tier_impl(req, 0, None, false, now_ms)
    }

    pub(super) fn evaluate_v41_routing_with_prompt_and_tier_impl(
        &self,
        req: &axon_router::V41RoutingRequest,
        prompt_bytes: usize,
        capability_tier: Option<&str>,
        allow_light_degrade: bool,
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

        let mut annotated = Vec::new();
        self.collect_v41_endpoint_candidates(&health, &observations, now_ms, &mut annotated);
        self.collect_v41_cli_candidates(&health, &observations, &probes, now_ms, &mut annotated);

        let mut effective_req = req.clone();
        if effective_req.total_dispatches == 0 {
            effective_req.total_dispatches = total_dispatches;
        }
        let required_tier = capability_tier
            .and_then(TaskCapabilityTier::parse)
            .unwrap_or_else(|| TaskCapabilityTier::from_task_risk(effective_req.task_risk));

        let mut prompt_skipped = Vec::new();
        let mut remaining = Vec::with_capacity(annotated.len());
        for item in annotated {
            if prompt_bytes > 0
                && let Some(reason) = prompt_cap_skip_reason(prompt_bytes, item.max_prompt_bytes)
            {
                prompt_skipped.push(axon_router::V41SkippedSlot {
                    slot_id: item.candidate.slot_id,
                    model: item.candidate.model,
                    effort: item.candidate.effort,
                    reason,
                });
            } else {
                remaining.push(item);
            }
        }

        if required_tier != TaskCapabilityTier::Deep {
            let cands: Vec<axon_router::V41SlotCandidate> =
                remaining.into_iter().map(|a| a.candidate).collect();
            let mut dec = axon_router::select_v41_slots(&cands, &effective_req);
            dec.skipped.extend(prompt_skipped);
            return dec;
        }

        Self::select_deep_tier_decision(
            remaining,
            prompt_skipped,
            &effective_req,
            allow_light_degrade,
        )
    }

    fn select_deep_tier_decision(
        remaining: Vec<AnnotatedV41Candidate>,
        prompt_skipped: Vec<axon_router::V41SkippedSlot>,
        effective_req: &axon_router::V41RoutingRequest,
        allow_light_degrade: bool,
    ) -> axon_router::V41RoutingDecision {
        let mut tier_by_key: BTreeMap<
            (String, String, axon_router::EffortLevel),
            TaskCapabilityTier,
        > = BTreeMap::new();
        let mut non_light = Vec::new();
        let mut light = Vec::new();
        for item in remaining {
            tier_by_key.insert(
                (
                    item.candidate.slot_id.clone(),
                    item.candidate.model.clone(),
                    item.candidate.effort,
                ),
                item.cap_tier,
            );
            if item.cap_tier == TaskCapabilityTier::Light {
                light.push(item.candidate);
            } else {
                non_light.push(item.candidate);
            }
        }

        let mut primary = axon_router::select_v41_slots(&non_light, effective_req);
        if !primary.ranked.is_empty() {
            primary.ranked.sort_by_key(|s| {
                let t = tier_by_key
                    .get(&(s.slot_id.clone(), s.model.clone(), s.effort))
                    .copied()
                    .unwrap_or(TaskCapabilityTier::Standard);
                (s.priority_group, cap_tier_sort_rank(t))
            });
            primary.skipped.extend(light.iter().map(deep_skip_entry));
            primary.skipped.extend(prompt_skipped);
            return primary;
        }

        if allow_light_degrade && !light.is_empty() {
            let mut fallback = axon_router::select_v41_slots(&light, effective_req);
            fallback.skipped.extend(primary.skipped);
            fallback.skipped.extend(prompt_skipped);
            if !fallback.ranked.is_empty() {
                for slot in &mut fallback.ranked {
                    slot.reason
                        .push_str(",capability_degraded=light,degrade_reason=no_higher_tier_slot");
                }
                if fallback.approval_reason.is_none() {
                    fallback.approval_reason =
                        Some("capability_degraded_to_light:no_higher_tier_slot".to_string());
                }
            }
            return fallback;
        }

        primary.skipped.extend(light.iter().map(deep_skip_entry));
        primary.skipped.extend(prompt_skipped);
        if primary.approval_reason.is_none() && !light.is_empty() {
            primary.approval_reason =
                Some("no_higher_tier_slot_for_deep_task:only_light_slots_available".to_string());
        }
        primary
    }

    pub(super) fn slot_max_prompt_bytes_impl(&self, slot_id: &str) -> Option<usize> {
        let trimmed = slot_id.trim();
        if let Some(ep) = self
            .config
            .endpoints
            .iter()
            .find(|e| e.id.eq_ignore_ascii_case(trimmed))
        {
            return effective_endpoint_max_prompt_bytes(ep);
        }
        let acc_name = trimmed.strip_prefix("cli:").unwrap_or(trimmed);
        self.config
            .cli_accounts
            .iter()
            .find(|a| a.account.eq_ignore_ascii_case(acc_name))
            .map(effective_cli_max_prompt_bytes)
    }

    pub(super) fn infer_slot_capability_tier_str_impl(
        &self,
        slot_id: &str,
    ) -> Option<&'static str> {
        let trimmed = slot_id.trim();
        if let Some(ep) = self
            .config
            .endpoints
            .iter()
            .find(|e| e.id.eq_ignore_ascii_case(trimmed))
        {
            return Some(infer_endpoint_capability_tier(ep).as_str());
        }
        let acc_name = trimmed.strip_prefix("cli:").unwrap_or(trimmed);
        self.config
            .cli_accounts
            .iter()
            .find(|a| a.account.eq_ignore_ascii_case(acc_name))
            .map(|a| infer_cli_capability_tier(a).as_str())
    }

    pub(super) fn capability_tier_skip_reason(
        &self,
        req: &DispatchRequest,
        slot_id: &str,
        account: Option<&str>,
    ) -> Option<String> {
        let required = TaskCapabilityTier::from_dispatch_request(req);
        let enforce_non_light = required == TaskCapabilityTier::Deep
            || req.min_capability == Some(TaskCapabilityTier::Standard);
        if !enforce_non_light {
            return None;
        }
        let slot_tier = if let Some(acc_name) = account {
            self.config
                .cli_accounts
                .iter()
                .find(|a| a.account.eq_ignore_ascii_case(acc_name))
                .map(infer_cli_capability_tier)
        } else {
            self.config
                .endpoints
                .iter()
                .find(|e| e.id.eq_ignore_ascii_case(slot_id))
                .map(infer_endpoint_capability_tier)
        };
        let actual = slot_tier?;
        let now_ms = wall_now_ms();
        if req.min_capability == Some(TaskCapabilityTier::Deep)
            && actual < TaskCapabilityTier::Deep
            && self.has_eligible_slot_at_min_tier(
                req,
                slot_id,
                TaskCapabilityTier::Deep,
                None,
                now_ms,
            )
        {
            return Some(format!(
                "capability_tier_too_low:slot={},required=deep",
                actual.as_str()
            ));
        }
        if actual == TaskCapabilityTier::Light
            && self.has_eligible_non_light_slot_for_request(req, slot_id, None, now_ms)
        {
            return Some(format!(
                "capability_tier_too_low:slot=light,required={}",
                required.as_str()
            ));
        }
        None
    }

    pub(super) fn has_eligible_non_light_slot_for_request(
        &self,
        req: &DispatchRequest,
        current_slot_id: &str,
        health_opt: Option<&BTreeMap<String, SlotHealth>>,
        now_ms: u64,
    ) -> bool {
        self.has_eligible_slot_at_min_tier(
            req,
            current_slot_id,
            TaskCapabilityTier::Standard,
            health_opt,
            now_ms,
        )
    }

    pub(super) fn has_eligible_slot_at_min_tier(
        &self,
        req: &DispatchRequest,
        current_slot_id: &str,
        min_tier: TaskCapabilityTier,
        health_opt: Option<&BTreeMap<String, SlotHealth>>,
        now_ms: u64,
    ) -> bool {
        let owned_health = if health_opt.is_none() {
            self.ledger
                .try_lock()
                .ok()
                .and_then(|l| l.load_slot_health().ok())
        } else {
            None
        };
        let health = health_opt.or(owned_health.as_ref());
        let probes = self.cli_probes.try_lock().ok().map(|c| c.probes.clone());
        let ceiling = req.max_cost_tier.min(self.config.policy.max_cost_tier);
        let prompt_bytes = dispatch_prompt_bytes(req);

        for ep in &self.config.endpoints {
            if infer_endpoint_capability_tier(ep) >= min_tier
                && self.endpoint_qualifies_non_light(
                    ep,
                    current_slot_id,
                    ceiling,
                    req,
                    prompt_bytes,
                    health,
                    now_ms,
                )
            {
                return true;
            }
        }
        if self.cli_driver.is_available()
            && req.family.is_none()
            && req.required_capabilities.is_empty()
        {
            for acc in &self.config.cli_accounts {
                if infer_cli_capability_tier(acc) >= min_tier
                    && self.cli_qualifies_non_light(
                        acc,
                        current_slot_id,
                        req,
                        prompt_bytes,
                        health,
                        probes.as_ref(),
                        now_ms,
                    )
                {
                    return true;
                }
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn endpoint_qualifies_non_light(
        &self,
        ep: &EndpointConfig,
        current_slot_id: &str,
        ceiling: CostTier,
        req: &DispatchRequest,
        prompt_bytes: usize,
        health: Option<&BTreeMap<String, SlotHealth>>,
        now_ms: u64,
    ) -> bool {
        if !ep.enabled
            || ep.id.eq_ignore_ascii_case(current_slot_id)
            || ep.cost_tier > ceiling
            || infer_endpoint_capability_tier(ep) == TaskCapabilityTier::Light
        {
            return false;
        }
        if prompt_bytes > 0
            && prompt_cap_skip_reason(prompt_bytes, effective_endpoint_max_prompt_bytes(ep))
                .is_some()
        {
            return false;
        }
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&ep.id))
        {
            return false;
        }
        let eff_model =
            self.resolve_endpoint_model_for(req.model.as_deref(), req.slot_id.as_deref(), ep);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&eff_model))
            || req
                .exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case(&ep.family))
        {
            return false;
        }
        if let Some(fam) = req.family.as_deref()
            && !ep.family.eq_ignore_ascii_case(fam)
        {
            return false;
        }
        if !req
            .required_capabilities
            .iter()
            .all(|cap| ep.capabilities.iter().any(|c| c.eq_ignore_ascii_case(cap)))
        {
            return false;
        }
        if let (Some(req_out), Some(slot_max)) =
            (req.required_output_tokens(), ep.max_output_tokens)
            && slot_max < req_out
        {
            return false;
        }
        if let Some(env_name) = ep.api_key_env.as_deref()
            && !self.has_api_key(env_name)
        {
            return false;
        }
        if self.failure_domain_skip_reason(ep, now_ms).is_some() {
            return false;
        }
        if health
            .and_then(|m| m.get(&ep.id))
            .is_some_and(|h| h.cooldown_until_ms > now_ms)
        {
            return false;
        }
        self.guards
            .get(&ep.id)
            .is_none_or(|g| g.breaker.state() != CircuitState::Open)
    }

    #[allow(clippy::too_many_arguments)]
    fn cli_qualifies_non_light(
        &self,
        acc: &CliAccountConfig,
        current_slot_id: &str,
        req: &DispatchRequest,
        prompt_bytes: usize,
        health: Option<&BTreeMap<String, SlotHealth>>,
        probes: Option<&BTreeMap<String, CliAccountProbe>>,
        now_ms: u64,
    ) -> bool {
        let cli_id = format!("cli:{}", acc.account);
        if !acc.enabled
            || cli_id.eq_ignore_ascii_case(current_slot_id)
            || infer_cli_capability_tier(acc) == TaskCapabilityTier::Light
        {
            return false;
        }
        if prompt_bytes > 0
            && prompt_cap_skip_reason(prompt_bytes, Some(effective_cli_max_prompt_bytes(acc)))
                .is_some()
        {
            return false;
        }
        if req
            .exclude_slots
            .iter()
            .any(|s| s.eq_ignore_ascii_case(&cli_id) || s.eq_ignore_ascii_case(&acc.account))
        {
            return false;
        }
        let probe = probes.and_then(|p| p.get(&acc.account));
        if probe.is_some_and(|p| {
            matches!(
                p.budget_state,
                CliBudgetState::Hold | CliBudgetState::BlockedHuman | CliBudgetState::Unavailable
            )
        }) {
            return false;
        }
        let budget_state = probe
            .map(|p| p.budget_state)
            .unwrap_or(CliBudgetState::Unknown);
        let live_models = probe.map(|p| p.models.as_slice()).unwrap_or(&[]);
        let preferred = req.model.as_deref().unwrap_or(&acc.model);
        let eff_model = pick_effective_cli_model(preferred, live_models, budget_state, false);
        if req
            .exclude_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&eff_model) || m.eq_ignore_ascii_case(&acc.model))
            || req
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
        if health
            .and_then(|m| m.get(&cli_id))
            .is_some_and(|h| h.cooldown_until_ms > now_ms)
        {
            return false;
        }
        self.cli_guards
            .get(&acc.account)
            .is_none_or(|g| g.breaker.state() != CircuitState::Open)
    }
}
