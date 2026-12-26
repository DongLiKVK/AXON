//! Deterministic boundary regression tests for tail-latency demotion in `axon-router`.
//!
//! Covers:
//! 1. Minimum sample threshold boundary (`4 -> 5`) for both P95 latency and timeout rate
//!    across the online and v4.1 routing engines.
//! 2. All-slots-degraded fallback ensuring routing still selects the least-degraded candidate
//!    without returning `None`, panicking, or starving.
//! 3. Periodic recovery probe interval boundary (`1..=19` demoted, `20` probe, `21..=39` demoted,
//!    `40` probe, plus `0` non-probe guard).

use axon_router::{
    BillingKind, CooldownReason, EffortLevel, FailureClass, OnlineCostTier, OnlineRoutingPolicy,
    OnlineSlotCandidate, PoolTier, RunMode, SlotHealthSnapshot, SlotObservationSample,
    SlotRoutingAction, TaskRisk, V41_TAIL_MIN_SAMPLES, V41_TAIL_P95_THRESHOLD_MS,
    V41_TAIL_RECOVERY_PROBE_EVERY_N, V41_TAIL_TIMEOUT_RATE_BPS, V41RoutingRequest,
    V41SlotCandidate, VerificationOutcome, build_slot_profile, compute_v41_tail_penalty,
    rank_online_slots, select_v41_slots,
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
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn timeout_sample(latency_ms: u64, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: false,
        empty_output: false,
        failure_class: Some(FailureClass::Transient),
        failure_reason: Some("timeout".into()),
        latency_ms,
        cost_known: false,
        created_at_ms: ts,
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn v41_slot(
    slot_id: &str,
    base_rank: i32,
    tail_samples: usize,
    latency_p95_ms: Option<u64>,
    timeout_rate_bps: u32,
) -> V41SlotCandidate {
    V41SlotCandidate {
        slot_id: slot_id.to_string(),
        family: "gemini".to_string(),
        model: "gemini-test".to_string(),
        effort: EffortLevel::Low,
        pool_tier: PoolTier::Workhorse,
        billing: BillingKind::FreeCredits,
        base_rank,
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
fn sample_count_4_to_5_boundary_triggers_tail_demotion_for_latency_and_timeouts() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();
    assert_eq!(policy.min_samples_for_tail_penalty, 5);
    assert_eq!(V41_TAIL_MIN_SAMPLES, 5);

    // 4 slow samples: below threshold, must NOT tail-demote.
    let slow_4: Vec<_> = (0..4)
        .map(|i| ok_sample(policy.tail_latency_p95_threshold_ms + 10_000, 1 + i))
        .collect();
    let prof_slow_4 = build_slot_profile(
        "slow-slot",
        OnlineCostTier::FreePool,
        0,
        &slow_4,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(prof_slow_4.sample_count, 4);
    assert!(!prof_slow_4.tail_demoted);

    // 5th slow sample: reaches threshold, MUST tail-demote.
    let mut slow_5 = slow_4;
    slow_5.push(ok_sample(policy.tail_latency_p95_threshold_ms + 10_000, 5));
    let prof_slow_5 = build_slot_profile(
        "slow-slot",
        OnlineCostTier::FreePool,
        0,
        &slow_5,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(prof_slow_5.sample_count, 5);
    assert!(prof_slow_5.tail_demoted);

    // Timeout-rate trigger at 4 -> 5 boundary with fast latency:
    // 4 samples with 1 timeout (25% >= 20%) still must NOT demote.
    let timeout_4 = vec![
        ok_sample(2_000, 1),
        ok_sample(2_000, 2),
        ok_sample(2_000, 3),
        timeout_sample(2_000, 4),
    ];
    let prof_to_4 = build_slot_profile(
        "timeout-slot",
        OnlineCostTier::FreePool,
        0,
        &timeout_4,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(prof_to_4.sample_count, 4);
    assert_eq!(prof_to_4.timeout_rate_bps, 2_500);
    assert!(!prof_to_4.tail_demoted);

    // 5th sample keeps timeout rate at exact 2_000 bps (20% == threshold) and MUST demote.
    let mut timeout_5 = timeout_4;
    timeout_5.push(ok_sample(2_000, 5));
    let prof_to_5 = build_slot_profile(
        "timeout-slot",
        OnlineCostTier::FreePool,
        0,
        &timeout_5,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(prof_to_5.sample_count, 5);
    assert_eq!(prof_to_5.timeout_rate_bps, policy.tail_timeout_rate_bps);
    assert!(prof_to_5.tail_demoted);

    // Verify online routing flips once the 5th sample arrives.
    let fast_peer = build_slot_profile(
        "fast-peer",
        OnlineCostTier::FreePool,
        5,
        &(0..5).map(|i| ok_sample(3_000, 1 + i)).collect::<Vec<_>>(),
        &health,
        1_000,
        &policy,
    );
    let dec_at_4 = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: prof_to_4,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: fast_peer.clone(),
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        7,
        &policy,
    );
    assert!(
        !dec_at_4
            .ranked
            .iter()
            .any(|r| r.reason.contains("tail_penalized"))
    );

    let dec_at_5 = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: prof_to_5,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: fast_peer,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        7,
        &policy,
    );
    assert_eq!(dec_at_5.ranked[0].slot_id, "fast-peer");
    assert_eq!(dec_at_5.ranked[1].slot_id, "timeout-slot");
    assert!(dec_at_5.ranked[1].reason.contains("tail_penalized"));

    // v4.1 4 -> 5 sample boundary check.
    let v41_at_4 = v41_slot(
        "v41-slow",
        10,
        4,
        Some(V41_TAIL_P95_THRESHOLD_MS + 15_000),
        V41_TAIL_TIMEOUT_RATE_BPS,
    );
    let v41_at_5 = v41_slot(
        "v41-slow",
        10,
        5,
        Some(V41_TAIL_P95_THRESHOLD_MS + 15_000),
        V41_TAIL_TIMEOUT_RATE_BPS,
    );
    assert_eq!(compute_v41_tail_penalty(&v41_at_4, 7), (false, 0, false));
    let (demoted_5, penalty_5, probe_5) = compute_v41_tail_penalty(&v41_at_5, 7);
    assert!(demoted_5);
    assert!(penalty_5 > 0);
    assert!(!probe_5);
}

#[test]
fn all_slots_tail_degraded_still_selects_best_available_candidate() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    // All three eligible free-pool slots are tail-demoted with differing severity.
    let least_bad_samples: Vec<_> = (0..5).map(|i| ok_sample(35_000, 1 + i)).collect();
    let mid_bad_samples = vec![
        ok_sample(60_000, 1),
        ok_sample(60_000, 2),
        ok_sample(60_000, 3),
        ok_sample(60_000, 4),
        timeout_sample(60_000, 5),
    ];
    let worst_samples = vec![
        ok_sample(95_000, 1),
        ok_sample(95_000, 2),
        ok_sample(95_000, 3),
        timeout_sample(95_000, 4),
        timeout_sample(95_000, 5),
    ];

    let prof_least = build_slot_profile(
        "slot-least-bad",
        OnlineCostTier::FreePool,
        5,
        &least_bad_samples,
        &health,
        1_000,
        &policy,
    );
    let prof_mid = build_slot_profile(
        "slot-mid-bad",
        OnlineCostTier::FreePool,
        5,
        &mid_bad_samples,
        &health,
        1_000,
        &policy,
    );
    let prof_worst = build_slot_profile(
        "slot-worst",
        OnlineCostTier::FreePool,
        5,
        &worst_samples,
        &health,
        1_000,
        &policy,
    );
    assert!(prof_least.tail_demoted);
    assert!(prof_mid.tail_demoted);
    assert!(prof_worst.tail_demoted);

    let online_dec = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: prof_worst,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: prof_mid,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: prof_least,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        7,
        &policy,
    );
    let selected = online_dec
        .selected()
        .expect("all-degraded pool must still select a candidate");
    assert_eq!(selected.slot_id, "slot-least-bad");
    assert_eq!(online_dec.ranked.len(), 3);
    assert!(online_dec.skipped.is_empty());
    assert_eq!(online_dec.ranked[1].slot_id, "slot-mid-bad");
    assert_eq!(online_dec.ranked[2].slot_id, "slot-worst");
    assert!(online_dec.ranked[0].score > online_dec.ranked[1].score);
    assert!(online_dec.ranked[1].score > online_dec.ranked[2].score);
    assert!(
        online_dec
            .ranked
            .iter()
            .all(|r| r.reason.contains("tail_penalized"))
    );

    // v4.1 all-slots-degraded fallback: selects lowest tail_penalty candidate.
    let v41_candidates = vec![
        v41_slot("v41-worst", 10, 8, Some(95_000), 4_000),
        v41_slot("v41-mid", 10, 8, Some(60_000), 2_000),
        v41_slot("v41-least-bad", 10, 8, Some(35_000), 0),
    ];
    let v41_req = V41RoutingRequest {
        task_risk: TaskRisk::Standard,
        run_mode: RunMode::Auto,
        total_dispatches: 7,
        ..Default::default()
    };
    let v41_dec = select_v41_slots(&v41_candidates, &v41_req);
    let v41_selected = v41_dec
        .selected()
        .expect("v4.1 all-degraded pool must still select a candidate");
    assert_eq!(v41_selected.slot_id, "v41-least-bad");
    assert_eq!(v41_dec.ranked.len(), 3);
    assert!(v41_dec.skipped.is_empty());
    let v41_ids: Vec<&str> = v41_dec.ranked.iter().map(|s| s.slot_id.as_str()).collect();
    assert_eq!(v41_ids, vec!["v41-least-bad", "v41-mid", "v41-worst"]);
    assert!(
        v41_dec
            .ranked
            .iter()
            .all(|s| s.reason.contains("tail_demoted=true"))
    );
}

#[test]
fn twentieth_request_recovery_probe_interval_boundary() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();
    assert_eq!(policy.tail_recovery_probe_every_n_dispatches, 20);
    assert_eq!(V41_TAIL_RECOVERY_PROBE_EVERY_N, 20);

    let slow_prof = build_slot_profile(
        "slow-slot",
        OnlineCostTier::FreePool,
        5,
        &(0..6).map(|i| ok_sample(85_000, 1 + i)).collect::<Vec<_>>(),
        &health,
        1_000,
        &policy,
    );
    let fast_prof = build_slot_profile(
        "fast-slot",
        OnlineCostTier::FreePool,
        5,
        &(0..6).map(|i| ok_sample(5_000, 1 + i)).collect::<Vec<_>>(),
        &health,
        1_000,
        &policy,
    );
    assert!(slow_prof.tail_demoted);
    assert!(!slow_prof.exploration_protected);
    assert!(!fast_prof.tail_demoted);

    let online_cands = vec![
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

    let v41_slow = v41_slot("v41-slow", 10, 6, Some(85_000), 2_500);
    let v41_fast = v41_slot("v41-fast", 10, 6, Some(5_000), 0);
    let v41_cands = vec![v41_slow.clone(), v41_fast];

    // Dispatch 0 must NOT trigger a recovery probe; dispatches 1..=19 and 21..=39 remain demoted;
    // dispatches 20 and 40 trigger recovery probe evaluation.
    for dispatch in 0..=40u64 {
        let expect_probe = dispatch > 0 && dispatch.is_multiple_of(20);

        let online_dec = rank_online_slots(
            &online_cands,
            OnlineCostTier::FreePool,
            OnlineCostTier::FreePool,
            None,
            dispatch,
            &policy,
        );
        let v41_req = V41RoutingRequest {
            task_risk: TaskRisk::Standard,
            run_mode: RunMode::Auto,
            total_dispatches: dispatch,
            ..Default::default()
        };
        let v41_dec = select_v41_slots(&v41_cands, &v41_req);
        let (v41_demoted, v41_pen, v41_probe) = compute_v41_tail_penalty(&v41_slow, dispatch);

        if expect_probe {
            assert_eq!(
                online_dec.ranked[0].slot_id, "slow-slot",
                "dispatch {dispatch} should probe slow-slot"
            );
            assert_eq!(online_dec.ranked[0].action, SlotRoutingAction::Explore);
            assert!(online_dec.ranked[0].reason.contains("tail_recovery_probe"));

            assert!(!v41_demoted);
            assert_eq!(v41_pen, 0);
            assert!(v41_probe);
            assert_eq!(
                v41_dec.ranked[0].slot_id, "v41-slow",
                "dispatch {dispatch} should probe v41-slow"
            );
            assert!(
                v41_dec.ranked[0]
                    .reason
                    .contains("tail_recovery_probe=true")
            );
        } else {
            assert_eq!(
                online_dec.ranked[0].slot_id, "fast-slot",
                "dispatch {dispatch} must keep slow-slot demoted"
            );
            assert_eq!(online_dec.ranked[1].slot_id, "slow-slot");
            assert!(online_dec.ranked[1].reason.contains("tail_penalized"));
            assert!(!online_dec.ranked[1].reason.contains("tail_recovery_probe"));

            assert!(v41_demoted);
            assert!(v41_pen > 0);
            assert!(!v41_probe);
            assert_eq!(
                v41_dec.ranked[0].slot_id, "v41-fast",
                "dispatch {dispatch} must keep v41-slow demoted"
            );
            assert_eq!(v41_dec.ranked[1].slot_id, "v41-slow");
            assert!(v41_dec.ranked[1].reason.contains("tail_demoted=true"));
        }
    }
}
