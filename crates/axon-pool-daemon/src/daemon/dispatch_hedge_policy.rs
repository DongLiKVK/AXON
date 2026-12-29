//! P0-01 tail-latency hedging and race target eligibility policy helpers.
//!
//! Enforces `PolicyProfile::hedge_enabled_for_cli` and `PolicyProfile::hedge_allow_half_open`,
//! keeping adaptive `_h1` hedging enabled for healthy HTTP slots while blocking blind CLI hedges
//! and unhealthy / `half_open` / `protocol_unhealthy` / `capability_demoted` targets.

use axon_pool_scheduler::scheduler::{CliSlotStatus, EndpointSlotStatus, PoolStatusReport};
use axon_pool_transport::config::{CostTier, PoolConfig};
use axon_pool_transport::policy_profile::PolicyProfile;

use super::dispatch_model_compat::{TargetModelSpec, is_model_compatible};

/// Selected backup slot for racing or adaptive hedging.
#[derive(Debug, Clone)]
pub(super) struct SelectedBackupSlot {
    pub(super) slot_id: String,
    pub(super) family: String,
    pub(super) exclude_slots: Vec<String>,
}

/// Filter inputs for picking an adaptive `_h1` hedge backup slot.
pub(super) struct HedgeTargetQuery<'a> {
    pub(super) max_cost_tier: CostTier,
    pub(super) primary_slot: Option<&'a str>,
    pub(super) primary_family: Option<&'a str>,
    pub(super) family_filter: Option<&'a str>,
    pub(super) exclude_slots: &'a [String],
    pub(super) exclude_families: &'a [String],
    pub(super) requested_model: Option<&'a str>,
}

/// Select the best healthy backup slot for an adaptive `_h1` hedge under `PolicyProfile`.
pub(super) fn pick_hedge_target(
    pool: &PoolStatusReport,
    cfg: &PoolConfig,
    profile: &PolicyProfile,
    now_ms: u64,
    query: &HedgeTargetQuery<'_>,
) -> Option<SelectedBackupSlot> {
    if !hedge_allowed_for_primary(profile, query.primary_slot, query.primary_family) {
        return None;
    }
    let speed_first = cfg.policy.routing_objective == axon_router::RoutingObjective::SpeedFirst;
    let mut all_writer_ids = Vec::new();
    let mut candidates = Vec::new();
    let allowed = |slot: &str, family: &str| {
        query.primary_slot != Some(slot)
            && !query.exclude_slots.iter().any(|s| s == slot)
            && !query
                .exclude_families
                .iter()
                .any(|f| f.eq_ignore_ascii_case(family))
            && query
                .family_filter
                .is_none_or(|f| f.eq_ignore_ascii_case(family))
    };
    let same_family = |family: &str| {
        query
            .primary_family
            .is_some_and(|f| f.eq_ignore_ascii_case(family))
    };
    let model_mismatch = |slot: &str| {
        let Some(m) = query
            .requested_model
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return false;
        };
        TargetModelSpec::from_config(cfg, slot).is_some_and(|spec| !is_model_compatible(m, &spec))
    };
    for ep in pool.endpoints.iter().filter(|ep| ep.writer_capable) {
        all_writer_ids.push(ep.id.clone());
        if ep.cost_tier <= query.max_cost_tier
            && endpoint_eligible_for_hedge_or_race(ep, now_ms, profile)
            && allowed(&ep.id, &ep.family)
        {
            let p95 = ep.profile.as_ref().and_then(|p| p.latency_p95_ms);
            candidates.push((
                model_mismatch(&ep.id),
                same_family(&ep.family),
                ep.cost_tier,
                p95.unwrap_or(60_000),
                false,
                ep.id.clone(),
                ep.family.clone(),
            ));
        }
    }
    for acc in pool.cli_accounts.iter().filter(|acc| acc.writer_capable) {
        let slot = format!("cli:{}", acc.account);
        all_writer_ids.push(slot.clone());
        if cli_eligible_for_hedge_or_race(acc, profile, true) && allowed(&slot, "cli") {
            let p95 = acc.profile.as_ref().and_then(|p| p.latency_p95_ms);
            candidates.push((
                model_mismatch(&slot),
                same_family("cli"),
                CostTier::FreePool,
                p95.unwrap_or(180_000),
                true,
                slot,
                "cli".to_string(),
            ));
        }
    }
    if speed_first {
        candidates.sort_by_key(|c| (c.0, c.1, c.4, c.3, c.2));
    } else {
        candidates.sort_by_key(|c| (c.0, c.1, c.2, c.3, c.4));
    }
    let (_, _, _, _, _, slot_id, family) = candidates.into_iter().next()?;
    let mut exclude_slots = query.exclude_slots.to_vec();
    for id in all_writer_ids {
        if id != slot_id && !exclude_slots.contains(&id) {
            exclude_slots.push(id);
        }
    }
    Some(SelectedBackupSlot {
        slot_id,
        family,
        exclude_slots,
    })
}

/// Return `true` when `slot_id` identifies a CLI account slot (`cli:<account>`).
pub(super) fn is_cli_slot_id(slot_id: Option<&str>) -> bool {
    match slot_id {
        None => false,
        Some(s) => {
            let trimmed = s.trim();
            if trimmed.len() <= 4 {
                return false;
            }
            if !trimmed.is_char_boundary(4) {
                return false;
            }
            let prefix = &trimmed[..4];
            let remainder = &trimmed[4..];
            if remainder.is_empty() {
                return false;
            }
            prefix.eq_ignore_ascii_case("cli:")
        }
    }
}

/// Return `true` when the primary execution leg belongs to the CLI lane.
pub(super) fn is_cli_lane(slot_id: Option<&str>, family: Option<&str>) -> bool {
    is_cli_slot_id(slot_id)
        || family
            .map(str::trim)
            .is_some_and(|f| f.eq_ignore_ascii_case("cli"))
}

/// Return `true` if adaptive `_h1` hedging is permitted for a primary leg on `(slot_id, family)`.
pub(super) fn hedge_allowed_for_primary(
    profile: &PolicyProfile,
    primary_slot: Option<&str>,
    primary_family: Option<&str>,
) -> bool {
    if is_cli_lane(primary_slot, primary_family) && !profile.hedge_enabled_for_cli {
        return false;
    }
    true
}

/// Return `true` if a circuit breaker state blocks hedge/race targeting under policy.
pub(super) fn is_circuit_blocked_for_hedge(circuit_state: &str, allow_half_open: bool) -> bool {
    let state = circuit_state.trim().to_ascii_lowercase();
    match state.as_str() {
        "open" => true,
        "half_open" | "half-open" => !allow_half_open,
        _ => false,
    }
}

/// Return `true` when an HTTP endpoint slot is healthy enough to receive hedge/race traffic.
pub(super) fn endpoint_eligible_for_hedge_or_race(
    ep: &EndpointSlotStatus,
    now_ms: u64,
    profile: &PolicyProfile,
) -> bool {
    let demoted_or_unhealthy = ep
        .profile
        .as_ref()
        .is_some_and(|p| p.capability_demoted || p.protocol_unhealthy);
    ep.eligible_under_policy
        && ep.cooldown_until_ms <= now_ms
        && !is_circuit_blocked_for_hedge(ep.circuit_state, profile.hedge_allow_half_open)
        && !demoted_or_unhealthy
        && ep.in_flight < ep.max_concurrency
}

/// Return `true` when a CLI account slot is eligible to receive hedge/race traffic.
///
/// For adaptive `_h1` hedging (`is_hedge == true`), CLI backup targets are also gated by
/// `profile.hedge_enabled_for_cli`.
pub(super) fn cli_eligible_for_hedge_or_race(
    acc: &CliSlotStatus,
    profile: &PolicyProfile,
    is_hedge: bool,
) -> bool {
    if is_hedge && !profile.hedge_enabled_for_cli {
        return false;
    }
    let demoted_or_unhealthy = acc
        .profile
        .as_ref()
        .is_some_and(|p| p.capability_demoted || p.protocol_unhealthy);
    acc.enabled
        && matches!(acc.driver_state, "ready" | "conserve" | "unprobed")
        && !demoted_or_unhealthy
        && acc.in_flight < acc.max_concurrency
}

#[test]
fn non_cli_unicode_slot_preserves_hedge_policy() {
    let slot = Some("本地模型");
    assert!(!is_cli_lane(slot, Some("http")));
    let profile = PolicyProfile {
        hedge_enabled_for_cli: false,
        ..PolicyProfile::default()
    };
    assert!(hedge_allowed_for_primary(&profile, slot, Some("http")));
    assert!(!hedge_allowed_for_primary(&profile, slot, Some("cli")));
    assert!(!hedge_allowed_for_primary(&profile, Some("CLI:本地"), None));
}

#[cfg(test)]
mod tests {
    use super::*;
    use axon_router::{OnlineCostTier, SlotProfile};

    fn make_endpoint(id: &str, family: &str, circuit_state: &str) -> EndpointSlotStatus {
        EndpointSlotStatus {
            id: id.to_string(),
            display_name: id.to_string(),
            enabled: true,
            family: family.to_string(),
            model: "test-model".to_string(),
            cost_tier: CostTier::FreePool,
            host_kind: "public",
            key_env: None,
            key_present: true,
            in_flight: 0,
            max_concurrency: 2,
            circuit_state: match circuit_state {
                "open" => "open",
                "half_open" => "half_open",
                _ => "closed",
            },
            consecutive_failures: 0,
            cooldown_until_ms: 0,
            eligible_under_policy: true,
            skip_reason: None,
            writer_capable: true,
            power_controllable: false,
            max_output_tokens: None,
            profile: None,
        }
    }

    fn make_cli(account: &str, state: &'static str) -> CliSlotStatus {
        CliSlotStatus {
            account: account.to_string(),
            display_name: account.to_string(),
            enabled: true,
            model: "gemini-2.5-pro".to_string(),
            isolation: "worktree".to_string(),
            driver_state: state,
            writer_capable: true,
            in_flight: 0,
            max_concurrency: 1,
            budget_state: None,
            min_remaining: None,
            remaining: Default::default(),
            reset_at: Default::default(),
            models_count: 1,
            last_error: None,
            max_output_tokens: None,
            profile: None,
        }
    }

    fn make_pool(
        endpoints: Vec<EndpointSlotStatus>,
        cli_accounts: Vec<CliSlotStatus>,
    ) -> PoolStatusReport {
        PoolStatusReport {
            mode: "rust_daemon",
            schema_version: 1,
            max_cost_tier: CostTier::FreePool,
            max_global_concurrency: 4,
            global_in_flight: 0,
            max_cli_concurrency: 2,
            cli_in_flight: 0,
            ready_for_dispatch: true,
            eligible_openai_slots: endpoints.len(),
            eligible_http_writer_slots: endpoints.len(),
            eligible_cli_readonly_slots: cli_accounts.len(),
            eligible_cli_writer_slots: cli_accounts.len(),
            cli_dispatch_script_found: true,
            endpoints,
            cli_accounts,
            ledger: Default::default(),
            scheduling_mode: axon_pool_scheduler::scheduler::PoolSchedulingMode::OnlineFeedback,
            online_routing: None,
            host_guard: None,
        }
    }

    fn make_profile(protocol_unhealthy: bool, capability_demoted: bool) -> SlotProfile {
        SlotProfile {
            slot_id: "s".to_string(),
            cost_tier: OnlineCostTier::FreePool,
            base_rank: 0,
            sample_count: 10,
            capability_sample_count: 10,
            effective_completed_count: 5,
            empty_receipt_count: 0,
            capability_failure_count: 0,
            transient_failure_count: 0,
            effective_completion_rate_bps: 5_000,
            empty_receipt_rate_bps: 0,
            capability_failure_rate_bps: 0,
            known_cost_coverage_bps: 0,
            cost_visibility: "unknown".to_string(),
            latency_p50_ms: Some(1_000),
            latency_p95_ms: Some(2_000),
            in_cooldown: false,
            consecutive_failures: 0,
            exploration_protected: false,
            capability_demoted,
            generation_ok_rate_bps: 5_000,
            verified_sample_count: 0,
            verified_ok_count: 0,
            verify_failed_count: 0,
            reward_tamper_count: 0,
            verified_pass_rate_bps: None,
            verification_grounded: false,
            profile_scope: "global".to_string(),
            task_profile_key: None,
            max_output_tokens: None,
            timeout_count: 0,
            timeout_rate_bps: 0,
            tail_demoted: false,
            protocol_sample_count: if protocol_unhealthy { 3 } else { 0 },
            protocol_failure_count: if protocol_unhealthy { 3 } else { 0 },
            protocol_availability_bps: if protocol_unhealthy { 0 } else { 10_000 },
            consecutive_protocol_failures: if protocol_unhealthy { 3 } else { 0 },
            protocol_unhealthy,
        }
    }

    #[test]
    fn cli_primary_hedge_disabled_by_default_while_http_stays_enabled() {
        let cfg = PoolConfig::default();
        let default_policy = PolicyProfile::default();
        assert!(!default_policy.hedge_enabled_for_cli);
        assert!(!default_policy.hedge_allow_half_open);

        let pool = make_pool(
            vec![
                make_endpoint("http-a", "deepseek", "closed"),
                make_endpoint("http-b", "qwen", "closed"),
            ],
            vec![make_cli("acc1", "ready")],
        );
        let cli_query = HedgeTargetQuery {
            max_cost_tier: CostTier::FreePool,
            primary_slot: Some("cli:acc1"),
            primary_family: Some("cli"),
            family_filter: None,
            exclude_slots: &[],
            exclude_families: &[],
            requested_model: None,
        };
        assert!(pick_hedge_target(&pool, &cfg, &default_policy, 1_000, &cli_query).is_none());

        let http_query = HedgeTargetQuery {
            primary_slot: Some("http-a"),
            primary_family: Some("deepseek"),
            ..cli_query
        };
        let picked = pick_hedge_target(&pool, &cfg, &default_policy, 1_000, &http_query)
            .expect("healthy HTTP backup should hedge");
        assert_eq!(picked.slot_id, "http-b");

        let cli_enabled = PolicyProfile {
            hedge_enabled_for_cli: true,
            ..default_policy
        };
        assert!(pick_hedge_target(&pool, &cfg, &cli_enabled, 1_000, &cli_query).is_some());
    }

    #[test]
    fn hedge_rejects_half_open_cooldown_demoted_and_protocol_unhealthy() {
        let default_policy = PolicyProfile::default();
        let half_open = make_endpoint("gpt-local-proxy", "openai", "half_open");
        assert!(!endpoint_eligible_for_hedge_or_race(
            &half_open,
            1_000,
            &default_policy
        ));

        let allow_half_open = PolicyProfile {
            hedge_allow_half_open: true,
            ..default_policy.clone()
        };
        assert!(endpoint_eligible_for_hedge_or_race(
            &half_open,
            1_000,
            &allow_half_open
        ));

        let open_ep = make_endpoint("open-ep", "openai", "open");
        assert!(!endpoint_eligible_for_hedge_or_race(
            &open_ep,
            1_000,
            &allow_half_open
        ));

        let mut cooling = make_endpoint("cooling", "openai", "closed");
        cooling.cooldown_until_ms = 2_000;
        assert!(!endpoint_eligible_for_hedge_or_race(
            &cooling,
            1_000,
            &allow_half_open
        ));

        let mut proto_bad = make_endpoint("proto-bad", "openai", "closed");
        proto_bad.profile = Some(make_profile(true, false));
        assert!(!endpoint_eligible_for_hedge_or_race(
            &proto_bad,
            1_000,
            &allow_half_open
        ));

        let mut demoted = make_endpoint("demoted", "openai", "closed");
        demoted.profile = Some(make_profile(false, true));
        assert!(!endpoint_eligible_for_hedge_or_race(
            &demoted,
            1_000,
            &allow_half_open
        ));

        let mut cli_bad = make_cli("acc-bad", "ready");
        cli_bad.profile = Some(make_profile(true, false));
        assert!(!cli_eligible_for_hedge_or_race(
            &cli_bad,
            &default_policy,
            false
        ));
    }
}
