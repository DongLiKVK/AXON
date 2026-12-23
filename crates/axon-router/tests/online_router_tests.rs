//! Round 3 unit tests for pure deterministic `axon-router::online` slot profiling and ranking.

use axon_router::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingPolicy, OnlineSlotCandidate,
    SlotHealthSnapshot, SlotObservationSample, SlotRoutingAction, build_slot_profile,
    rank_online_slots,
};

fn ok_sample(latency_ms: u64, cost_known: bool, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: true,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        latency_ms,
        cost_known,
        created_at_ms: ts,
    }
}

fn cap_fail(empty: bool, reason: &str, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: false,
        empty_output: empty,
        failure_class: Some(FailureClass::Capability),
        failure_reason: Some(reason.into()),
        latency_ms: 10,
        cost_known: false,
        created_at_ms: ts,
    }
}

fn transient_fail(reason: &str, ts: u64) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: false,
        empty_output: false,
        failure_class: Some(FailureClass::Transient),
        failure_reason: Some(reason.into()),
        latency_ms: 5,
        cost_known: false,
        created_at_ms: ts,
    }
}

#[test]
fn transient_failures_never_demote_capability_while_empty_receipts_do() {
    let policy = OnlineRoutingPolicy::default();
    let health_ok = SlotHealthSnapshot::default();

    // 2 valid + 10 transient 429/timeout failures -> 100% capability completion rate!
    let mut tr_samples = vec![ok_sample(10, false, 1), ok_sample(12, false, 2)];
    for i in 0..10 {
        tr_samples.push(transient_fail(
            if i % 2 == 0 {
                "rate_limited_429"
            } else {
                "timeout"
            },
            10 + i,
        ));
    }
    let tr_prof = build_slot_profile(
        "slot-transient",
        OnlineCostTier::FreePool,
        0,
        &tr_samples,
        &health_ok,
        1_000,
        &policy,
    );
    assert_eq!(tr_prof.capability_sample_count, 2);
    assert_eq!(tr_prof.effective_completion_rate_bps, 10_000);
    assert_eq!(tr_prof.transient_failure_count, 10);
    assert_eq!(tr_prof.cost_visibility, "unknown");
    assert!(!tr_prof.capability_demoted);
    assert!(tr_prof.exploration_protected);

    // 1 valid + 3 empty receipts -> demoted once min_samples_for_demotion (3) is reached!
    let empty_samples = vec![
        ok_sample(8, true, 1),
        cap_fail(true, "empty_receipt", 2),
        cap_fail(true, "empty_receipt", 3),
        cap_fail(true, "empty_receipt", 4),
    ];
    let empty_prof = build_slot_profile(
        "slot-empty",
        OnlineCostTier::FreePool,
        0,
        &empty_samples,
        &health_ok,
        1_000,
        &policy,
    );
    assert_eq!(empty_prof.capability_sample_count, 4);
    assert_eq!(empty_prof.empty_receipt_rate_bps, 7_500);
    assert_eq!(empty_prof.cost_visibility, "partial");
    assert!(empty_prof.capability_demoted);
}

#[test]
fn hard_free_pool_ceiling_and_budget_gated_escalation_and_determinism() {
    let policy_esc = OnlineRoutingPolicy {
        allow_paid_escalation: true,
        min_budget_for_escalation: 5,
        ..OnlineRoutingPolicy::default()
    };
    let degraded = build_slot_profile(
        "free-bad",
        OnlineCostTier::FreePool,
        0,
        &[
            cap_fail(true, "empty_receipt", 1),
            cap_fail(true, "empty_receipt", 2),
            cap_fail(true, "empty_receipt", 3),
        ],
        &SlotHealthSnapshot::default(),
        100,
        &policy_esc,
    );
    let paid = build_slot_profile(
        "paid-low",
        OnlineCostTier::PaidLow,
        0,
        &[ok_sample(10, true, 1)],
        &SlotHealthSnapshot::default(),
        100,
        &policy_esc,
    );
    let cands = vec![
        OnlineSlotCandidate {
            profile: degraded,
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: paid,
            eligible_now: true,
            skip_reason: None,
        },
    ];

    // Hard ceiling FreePool excludes paid slot unconditionally.
    let d_free = rank_online_slots(
        &cands,
        OnlineCostTier::FreePool,
        OnlineCostTier::PaidLow,
        Some(&OnlineBudgetContext {
            available_budget: 100,
            unknown_pending_count: 0,
            estimated_reserve: 5,
        }),
        1,
        &policy_esc,
    );
    assert!(!d_free.escalation_allowed);
    assert_eq!(d_free.excluded_by_cost_tier, vec!["paid-low".to_string()]);
    assert!(
        d_free
            .ranked
            .iter()
            .all(|r| r.cost_tier == OnlineCostTier::FreePool)
    );

    // Unknown pending blocks escalation even when PaidLow allowed and budget high.
    let d_unk = rank_online_slots(
        &cands,
        OnlineCostTier::PaidLow,
        OnlineCostTier::PaidLow,
        Some(&OnlineBudgetContext {
            available_budget: 100,
            unknown_pending_count: 1,
            estimated_reserve: 5,
        }),
        1,
        &policy_esc,
    );
    assert!(!d_unk.escalation_allowed);

    // Clean budget + degraded free pool authorizes escalation deterministically.
    let d_ok_1 = rank_online_slots(
        &cands,
        OnlineCostTier::PaidLow,
        OnlineCostTier::PaidLow,
        Some(&OnlineBudgetContext {
            available_budget: 50,
            unknown_pending_count: 0,
            estimated_reserve: 10,
        }),
        1,
        &policy_esc,
    );
    let d_ok_2 = rank_online_slots(
        &cands,
        OnlineCostTier::PaidLow,
        OnlineCostTier::PaidLow,
        Some(&OnlineBudgetContext {
            available_budget: 50,
            unknown_pending_count: 0,
            estimated_reserve: 10,
        }),
        1,
        &policy_esc,
    );
    assert!(d_ok_1.escalation_allowed);
    assert_eq!(d_ok_1.ranked[0].slot_id, "paid-low");
    assert_eq!(d_ok_1.ranked[0].action, SlotRoutingAction::Escalated);
    assert_eq!(d_ok_1.snapshot_sha256, d_ok_2.snapshot_sha256);
    assert_eq!(d_ok_1.compact_event_tag, d_ok_2.compact_event_tag);
    assert_eq!(d_ok_1.snapshot_sha256.len(), 64);
}

#[test]
fn output_limit_gate_skips_short_slots_and_records_skip_reason() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();
    let cands = vec![
        OnlineSlotCandidate {
            profile: build_slot_profile(
                "short-8k",
                OnlineCostTier::FreePool,
                0,
                &[ok_sample(5, false, 1)],
                &health,
                100,
                &policy,
            )
            .with_max_output_tokens(Some(8_000)),
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: build_slot_profile(
                "long-32k",
                OnlineCostTier::FreePool,
                10,
                &[ok_sample(5, false, 1)],
                &health,
                100,
                &policy,
            )
            .with_max_output_tokens(Some(32_000)),
            eligible_now: true,
            skip_reason: None,
        },
        OnlineSlotCandidate {
            profile: build_slot_profile(
                "unset-cap",
                OnlineCostTier::FreePool,
                20,
                &[ok_sample(5, false, 1)],
                &health,
                100,
                &policy,
            ),
            eligible_now: true,
            skip_reason: None,
        },
    ];

    let dec = axon_router::rank_online_slots_with_output_limit(
        &cands,
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        1,
        &policy,
        Some(16_000),
    );
    assert!(dec.ranked.iter().all(|r| r.slot_id != "short-8k"));
    assert_eq!(dec.ranked[0].slot_id, "long-32k");
    assert_eq!(dec.ranked[1].slot_id, "unset-cap");
    assert_eq!(dec.skipped.len(), 1);
    assert_eq!(dec.skipped[0].slot_id, "short-8k");
    assert_eq!(dec.skipped[0].skip_reason, "output_limit_exceeded");
}
