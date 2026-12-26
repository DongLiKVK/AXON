//! Unit tests for P95 tail-latency & timeout-rate demotion, minimum sample gating,
//! non-inverted v4.1 ordering, and bounded periodic recovery probing.

use axon_router::{
    BillingKind, CooldownReason, EffortLevel, OnlineCostTier, OnlineRoutingPolicy,
    OnlineSlotCandidate, PoolTier, RunMode, SlotHealthSnapshot, SlotObservationSample,
    SlotRoutingAction, TaskRisk, V41RoutingRequest, V41SlotCandidate, build_slot_profile,
    compute_v41_tail_penalty, rank_online_slots, select_v41_slots,
};

fn ok_sample(latency_ms: u64, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: true,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        latency_ms,
        cost_known: false,
        created_at_ms: ts,
        verification_outcome: axon_router::VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn timeout_sample(latency_ms: u64, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: false,
        empty_output: false,
        failure_class: Some(axon_router::FailureClass::Transient),
        failure_reason: Some("timeout".into()),
        latency_ms,
        cost_known: false,
        created_at_ms: ts,
        verification_outcome: axon_router::VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn v41_slot(
    slot_id: &str,
    pool_tier: PoolTier,
    billing: BillingKind,
    tail_samples: usize,
    latency_p95_ms: Option<u64>,
    timeout_rate_bps: u32,
) -> V41SlotCandidate {
    V41SlotCandidate {
        slot_id: slot_id.to_string(),
        family: "gemini".to_string(),
        model: "gemini-test".to_string(),
        effort: EffortLevel::Low,
        pool_tier,
        billing,
        base_rank: 10,
        active_in_flight: 0,
        is_relay: false,
        eligible_now: true,
        in_cooldown: false,
        cooldown_reason: CooldownReason::None,
        capabilities: vec!["readonly".to_string()],
        tail_samples,
        latency_p95_ms,
        timeout_rate_bps,
    }
}

#[test]
fn online_slow_high_timeout_slot_yields_to_fast_same_tier_peer_without_capability_demotion() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    // cli:slot-c: 10 samples, 3 timeouts (30% timeout_rate), high P95 = 90_000ms.
    let mut md_samples = Vec::new();
    for i in 0..7 {
        md_samples.push(ok_sample(85_000 + i * 1_000, 1 + i));
    }
    for i in 0..3 {
        md_samples.push(timeout_sample(90_000, 20 + i));
    }
    let md_prof = build_slot_profile(
        "cli:slot-c",
        OnlineCostTier::FreePool,
        0, // even with a better static base_rank
        &md_samples,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(md_prof.sample_count, 10);
    assert_eq!(md_prof.timeout_count, 3);
    assert_eq!(md_prof.timeout_rate_bps, 3_000);
    assert!(md_prof.tail_demoted);
    // Transient timeouts must never corrupt capability rate or mark capability_demoted.
    assert_eq!(md_prof.effective_completion_rate_bps, 10_000);
    assert!(!md_prof.capability_demoted);

    // cli:slot-a: 6 fast samples, 0 timeouts, P95 = 8_000ms.
    let lido_samples: Vec<_> = (0..6).map(|i| ok_sample(5_000 + i * 600, 1 + i)).collect();
    let lido_prof = build_slot_profile(
        "cli:slot-a",
        OnlineCostTier::FreePool,
        10,
        &lido_samples,
        &health,
        1_000,
        &policy,
    );
    assert!(!lido_prof.tail_demoted);
    assert_eq!(lido_prof.timeout_rate_bps, 0);

    let cands = vec![
        OnlineSlotCandidate {
            profile: md_prof,
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: lido_prof,
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: build_slot_profile(
                "paid-fast",
                OnlineCostTier::PaidLow,
                0,
                &[ok_sample(1_000, 1)],
                &health,
                1_000,
                &policy,
            ),
            eligible_now: true,
            skip_reason: None,
        },
    ];

    let dec = rank_online_slots(
        &cands,
        OnlineCostTier::PaidLow,
        OnlineCostTier::PaidLow,
        None,
        5, // not a recovery probe turn
        &policy,
    );
    assert!(!dec.escalation_allowed);
    assert_eq!(dec.ranked[0].slot_id, "cli:slot-a");
    assert_eq!(dec.ranked[1].slot_id, "cli:slot-c");
    assert!(dec.ranked[1].reason.contains("tail_penalized"));
    assert!(dec.ranked[0].score > dec.ranked[1].score);
    assert!(
        dec.ranked
            .iter()
            .all(|r| r.cost_tier == OnlineCostTier::FreePool)
    );
}

#[test]
fn online_cold_start_sample_gate_and_recovery_probe_prevent_starvation() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    // Only 4 slow samples (< min_samples_for_tail_penalty = 5): must NOT tail-demote.
    let cold_samples: Vec<_> = (0..4).map(|i| ok_sample(90_000, 1 + i)).collect();
    let cold_prof = build_slot_profile(
        "cli:slot-b",
        OnlineCostTier::FreePool,
        0,
        &cold_samples,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(cold_prof.sample_count, 4);
    assert!(!cold_prof.tail_demoted);

    // 6 slow samples (>= 5): tail-demoted normally, but gets a recovery probe on dispatch #20.
    let slow_samples: Vec<_> = (0..6).map(|i| ok_sample(90_000, 1 + i)).collect();
    let slow_prof = build_slot_profile(
        "cli:slot-c",
        OnlineCostTier::FreePool,
        5,
        &slow_samples,
        &health,
        1_000,
        &policy,
    );
    assert!(slow_prof.tail_demoted);

    let fast_samples: Vec<_> = (0..6).map(|i| ok_sample(6_000, 1 + i)).collect();
    let fast_prof = build_slot_profile(
        "cli:slot-a",
        OnlineCostTier::FreePool,
        5,
        &fast_samples,
        &health,
        1_000,
        &policy,
    );

    let cands = vec![
        OnlineSlotCandidate {
            profile: slow_prof,
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: fast_prof,
            eligible_now: true,
            skip_reason: None,
        },
    ];

    let normal_turn = rank_online_slots(
        &cands,
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        19,
        &policy,
    );
    assert_eq!(normal_turn.ranked[0].slot_id, "cli:slot-a");

    let probe_turn = rank_online_slots(
        &cands,
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        20,
        &policy,
    );
    assert_eq!(probe_turn.ranked[0].slot_id, "cli:slot-c");
    assert_eq!(probe_turn.ranked[0].action, SlotRoutingAction::Explore);
    assert!(probe_turn.ranked[0].reason.contains("tail_recovery_probe"));
}

#[test]
fn v41_tail_penalty_preserves_orthogonal_pool_order_sample_gate_and_recovery_probe() {
    let slow_free = v41_slot(
        "cli:slot-c",
        PoolTier::Workhorse,
        BillingKind::FreeCredits,
        8,
        Some(90_000),
        3_000,
    );
    let fast_free = v41_slot(
        "cli:slot-a",
        PoolTier::Workhorse,
        BillingKind::FreeCredits,
        8,
        Some(8_000),
        0,
    );
    let pkg_fast = v41_slot(
        "pkg-fast",
        PoolTier::Workhorse,
        BillingKind::PackageCredits,
        8,
        Some(5_000),
        0,
    );
    let reasoning_free = v41_slot(
        "reason-fast",
        PoolTier::Reasoning,
        BillingKind::FreeCredits,
        8,
        Some(5_000),
        0,
    );

    let candidates = vec![
        reasoning_free,
        pkg_fast,
        slow_free.clone(),
        fast_free.clone(),
    ];

    // Normal turn (17): fast free beats slow free, and BOTH free workhorse slots still beat pkg/reasoning.
    let req_normal = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 17,
        ..Default::default()
    };
    let dec = select_v41_slots(&candidates, &req_normal);
    let ids: Vec<&str> = dec.ranked.iter().map(|s| s.slot_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["cli:slot-a", "cli:slot-c", "pkg-fast", "reason-fast"]
    );
    assert!(dec.ranked[1].reason.contains("tail_demoted=true"));

    // Cold-start (< 5 samples) must not be penalized.
    let cold = v41_slot(
        "cli:slot-b",
        PoolTier::Workhorse,
        BillingKind::FreeCredits,
        4,
        Some(120_000),
        5_000,
    );
    assert_eq!(compute_v41_tail_penalty(&cold, 17), (false, 0, false));

    // Periodic recovery probe (dispatch #20) grants slow slot a probe turn without starving it.
    let req_probe = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 20,
        ..Default::default()
    };
    let dec_probe = select_v41_slots(&[slow_free, fast_free], &req_probe);
    assert_eq!(dec_probe.ranked[0].slot_id, "cli:slot-c");
    assert!(
        dec_probe.ranked[0]
            .reason
            .contains("tail_recovery_probe=true")
    );
}
