//! Regression tests for decoupled protocol/connectivity health tracking (P0-04).

use axon_router::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingPolicy, OnlineSlotCandidate,
    PROTOCOL_UNHEALTHY_STREAK_THRESHOLD, SlotHealthSnapshot, SlotObservationSample,
    SlotRoutingAction, VerificationOutcome, build_slot_profile, evaluate_protocol_health,
    is_protocol_failure_reason, rank_online_slots,
};

fn ok_sample(latency_ms: u64, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: true,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        latency_ms,
        cost_known: true,
        created_at_ms: ts,
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn transient_sample(reason: &str, latency_ms: u64, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: false,
        empty_output: false,
        failure_class: Some(FailureClass::Transient),
        failure_reason: Some(reason.to_string()),
        latency_ms,
        cost_known: false,
        created_at_ms: ts,
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

#[test]
fn protocol_failure_reason_separates_transport_outages_from_business_and_rate_limits() {
    for outage in [
        "network_error",
        "tls_error",
        "timeout",
        "connect_timeout",
        "connection_refused",
        "connection_reset",
        "http_500",
        "http_502",
        "http_503",
        "http_504",
        "http_5xx",
        "upstream_http_error",
        "bad_gateway",
        "service_unavailable",
        "gateway_timeout",
    ] {
        assert!(
            is_protocol_failure_reason(outage),
            "expected `{outage}` to classify as protocol failure"
        );
    }

    for non_outage in [
        "",
        "rate_limited_429",
        "auth_error",
        "l0_rejected",
        "invalid_request",
        "cancelled",
        "killed",
        "verify_failed",
        "empty_receipt",
        "reward_tamper",
        "rollback_failed",
    ] {
        assert!(
            !is_protocol_failure_reason(non_outage),
            "expected `{non_outage}` NOT to classify as protocol failure"
        );
    }
}

#[test]
fn sixteen_consecutive_network_errors_demote_slot_without_polluting_capability_score() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    // Simulate gpt-local-proxy: 16 older OK completions, then 16 consecutive network/502 errors.
    let mut samples = Vec::new();
    for i in 0..16 {
        samples.push(ok_sample(1_200, 1 + i));
    }
    for i in 0..16 {
        let reason = if i % 2 == 0 {
            "network_error"
        } else {
            "http_502"
        };
        samples.push(transient_sample(reason, 4_000, 100 + i));
    }

    let dead_proxy = build_slot_profile(
        "gpt-local-proxy",
        OnlineCostTier::FreePool,
        0,
        &samples,
        &health,
        1_000,
        &policy,
    );

    // v4.1 decoupling: capability rate stays 100% and capability_demoted stays false.
    assert_eq!(dead_proxy.capability_sample_count, 16);
    assert_eq!(dead_proxy.effective_completion_rate_bps, 10_000);
    assert!(!dead_proxy.capability_demoted);
    assert_eq!(dead_proxy.transient_failure_count, 16);

    // Independent protocol health flags the outage cleanly.
    assert_eq!(dead_proxy.protocol_sample_count, 32);
    assert_eq!(dead_proxy.protocol_failure_count, 16);
    assert_eq!(dead_proxy.protocol_availability_bps, 5_000);
    assert_eq!(dead_proxy.consecutive_protocol_failures, 16);
    assert!(dead_proxy.protocol_unhealthy);
    assert!(!dead_proxy.is_protocol_healthy());

    // Healthy peer with fewer successes and worse static rank wins decisively.
    let healthy_peer = build_slot_profile(
        "healthy-free",
        OnlineCostTier::FreePool,
        50,
        &(0..4).map(|i| ok_sample(2_000, 1 + i)).collect::<Vec<_>>(),
        &health,
        1_000,
        &policy,
    );
    assert!(healthy_peer.is_protocol_healthy());

    let decision = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: dead_proxy,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: healthy_peer,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        20, // Even on recovery-probe turn, protocol_unhealthy must stay demoted.
        &policy,
    );
    assert_eq!(decision.ranked[0].slot_id, "healthy-free");
    assert_eq!(decision.ranked[0].action, SlotRoutingAction::Prefer);
    assert_eq!(decision.ranked[1].slot_id, "gpt-local-proxy");
    assert_eq!(decision.ranked[1].action, SlotRoutingAction::Demoted);
    assert!(decision.ranked[1].reason.contains("protocol_unhealthy"));
    assert!(decision.ranked[1].reason.contains("proto_avail=5000bps"));
    assert!(decision.ranked[1].reason.contains("proto_streak=16"));
    assert!(decision.ranked[0].score > decision.ranked[1].score);
}

#[test]
fn newest_first_and_oldest_first_windows_produce_identical_protocol_health() {
    let ascending = vec![
        ok_sample(500, 10),
        transient_sample("http_503", 100, 20),
        transient_sample("http_503", 100, 30),
        transient_sample("network_error", 100, 40),
    ];
    let mut descending = ascending.clone();
    descending.reverse();

    let s_asc = evaluate_protocol_health(&ascending);
    let s_desc = evaluate_protocol_health(&descending);
    assert_eq!(s_asc, s_desc);
    assert_eq!(
        s_asc.consecutive_protocol_failures,
        PROTOCOL_UNHEALTHY_STREAK_THRESHOLD
    );
    assert_eq!(s_asc.protocol_availability_bps, 2_500);
    assert!(s_asc.protocol_unhealthy);
}

#[test]
fn all_free_slots_protocol_unhealthy_allows_budget_gated_paid_escalation() {
    let policy = OnlineRoutingPolicy {
        allow_paid_escalation: true,
        min_budget_for_escalation: 1,
        ..OnlineRoutingPolicy::default()
    };
    let health = SlotHealthSnapshot::default();
    let dead_free = build_slot_profile(
        "free-dead",
        OnlineCostTier::FreePool,
        0,
        &[
            transient_sample("http_502", 50, 1),
            transient_sample("http_502", 50, 2),
            transient_sample("http_502", 50, 3),
        ],
        &health,
        1_000,
        &policy,
    );
    assert!(dead_free.protocol_unhealthy);
    assert!(!dead_free.capability_demoted);

    let healthy_paid = build_slot_profile(
        "paid-backup",
        OnlineCostTier::PaidLow,
        0,
        &[ok_sample(800, 1)],
        &health,
        1_000,
        &policy,
    );
    let budget = OnlineBudgetContext {
        available_budget: 10,
        unknown_pending_count: 0,
        estimated_reserve: 1,
    };
    let decision = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: dead_free,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: healthy_paid,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::PaidLow,
        OnlineCostTier::PaidLow,
        Some(&budget),
        1,
        &policy,
    );
    assert!(decision.escalation_allowed);
    assert_eq!(decision.ranked[0].slot_id, "paid-backup");
    assert_eq!(decision.ranked[0].action, SlotRoutingAction::Escalated);
}

#[test]
fn pure_timeout_streak_threshold_and_rate_limit_isolation() {
    let health = SlotHealthSnapshot::default();
    let policy = OnlineRoutingPolicy::default();

    // 7 OK + 3 pure timeouts: availability is 70%, tail-demotion handles it without protocol outage.
    let mut three_timeouts = Vec::new();
    for i in 0..7 {
        three_timeouts.push(ok_sample(50_000, 1 + i));
    }
    for i in 0..3 {
        three_timeouts.push(transient_sample("timeout", 60_000, 20 + i));
    }
    let p3 = build_slot_profile(
        "slot-to3",
        OnlineCostTier::FreePool,
        0,
        &three_timeouts,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(p3.protocol_availability_bps, 7_000);
    assert_eq!(p3.consecutive_protocol_failures, 3);
    assert!(!p3.protocol_unhealthy);
    assert!(p3.tail_demoted);

    // 7 OK + 4 consecutive timeouts: protocol_unhealthy flips true.
    let mut four_timeouts = three_timeouts;
    four_timeouts.push(transient_sample("timeout", 60_000, 23));
    let p4 = build_slot_profile(
        "slot-to4",
        OnlineCostTier::FreePool,
        0,
        &four_timeouts,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(p4.consecutive_protocol_failures, 4);
    assert!(p4.protocol_unhealthy);

    // Pure 429 rate limits never trip protocol_unhealthy.
    let rate_limited: Vec<_> = (0..10)
        .map(|i| transient_sample("rate_limited_429", 50, 1 + i))
        .collect();
    let p_rl = build_slot_profile(
        "slot-429",
        OnlineCostTier::FreePool,
        0,
        &rate_limited,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(p_rl.protocol_sample_count, 0);
    assert_eq!(p_rl.protocol_availability_bps, 10_000);
    assert!(!p_rl.protocol_unhealthy);
}
