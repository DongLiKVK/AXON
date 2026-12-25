//! Round 3 unit tests for pure deterministic `axon-router::online` slot profiling and ranking.

use axon_router::{
    FailureClass, OnlineBudgetContext, OnlineCostTier, OnlineRoutingPolicy, OnlineSlotCandidate,
    SlotHealthSnapshot, SlotObservationSample, SlotRoutingAction, TASK_PROFILE_READONLY,
    TASK_PROFILE_WRITER_JS, TASK_PROFILE_WRITER_RUST, VerificationOutcome, build_slot_profile,
    build_slot_profile_for_task, infer_writer_task_profile_key, normalize_task_profile_key,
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
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
    }
}

fn verified_sample(
    latency_ms: u64,
    outcome: VerificationOutcome,
    profile_key: Option<&str>,
    ts: u64,
) -> SlotObservationSample {
    SlotObservationSample {
        completed_ok: true,
        empty_output: false,
        failure_class: None,
        failure_reason: None,
        latency_ms,
        cost_known: false,
        created_at_ms: ts,
        verification_outcome: outcome,
        task_profile_key: profile_key.map(str::to_string),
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
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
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
        verification_outcome: VerificationOutcome::Unverified,
        task_profile_key: None,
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

#[test]
fn fast_unverified_or_failing_l1_slot_is_demoted_below_slower_verified_slot() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    let fast_failing_l1 = build_slot_profile(
        "slot-fast-bad-l1",
        OnlineCostTier::FreePool,
        0,
        &[
            verified_sample(5, VerificationOutcome::VerifyFailed, None, 1),
            verified_sample(5, VerificationOutcome::VerifyFailed, None, 2),
            verified_sample(5, VerificationOutcome::VerifyFailed, None, 3),
        ],
        &health,
        1_000,
        &policy,
    );
    assert_eq!(fast_failing_l1.generation_ok_rate_bps, 10_000);
    assert_eq!(fast_failing_l1.verified_sample_count, 3);
    assert_eq!(fast_failing_l1.verified_ok_count, 0);
    assert_eq!(fast_failing_l1.verify_failed_count, 3);
    assert_eq!(fast_failing_l1.verified_pass_rate_bps, Some(0));
    assert!(fast_failing_l1.verification_grounded);
    assert!(fast_failing_l1.capability_demoted);
    assert!(!fast_failing_l1.exploration_protected);

    let slow_verified = build_slot_profile(
        "slot-slow-ok-l1",
        OnlineCostTier::FreePool,
        10,
        &[
            verified_sample(100, VerificationOutcome::VerifiedOk, None, 1),
            verified_sample(100, VerificationOutcome::VerifiedOk, None, 2),
            verified_sample(100, VerificationOutcome::VerifiedOk, None, 3),
        ],
        &health,
        1_000,
        &policy,
    );
    assert_eq!(slow_verified.verified_pass_rate_bps, Some(10_000));
    assert!(slow_verified.verification_grounded);
    assert!(!slow_verified.capability_demoted);

    let dec = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: fast_failing_l1,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: slow_verified,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        1,
        &policy,
    );
    assert_eq!(dec.ranked[0].slot_id, "slot-slow-ok-l1");
    assert_eq!(dec.ranked[0].action, SlotRoutingAction::Prefer);
    assert!(dec.ranked[0].reason.contains("ver=10000bps"));
    assert_eq!(dec.ranked[1].slot_id, "slot-fast-bad-l1");
    assert_eq!(dec.ranked[1].action, SlotRoutingAction::Demoted);
    assert!(dec.ranked[1].reason.contains("ver=0bps"));
}

#[test]
fn transient_errors_never_pollute_verified_pass_rate() {
    let policy = OnlineRoutingPolicy::default();
    let mut samples = vec![
        verified_sample(10, VerificationOutcome::VerifiedOk, None, 1),
        verified_sample(12, VerificationOutcome::VerifiedOk, None, 2),
    ];
    for i in 0..10 {
        let mut s = transient_fail(
            if i % 2 == 0 {
                "rate_limited_429"
            } else {
                "timeout"
            },
            10 + i,
        );
        // Even if tagged with a non-unverified outcome, transient failures must not pollute truth.
        s.verification_outcome = if i % 3 == 0 {
            VerificationOutcome::RewardTamper
        } else {
            VerificationOutcome::VerifyFailed
        };
        samples.push(s);
    }

    let prof = build_slot_profile(
        "slot-transient-ver",
        OnlineCostTier::FreePool,
        0,
        &samples,
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    assert_eq!(prof.transient_failure_count, 10);
    assert_eq!(prof.verified_sample_count, 2);
    assert_eq!(prof.verified_ok_count, 2);
    assert_eq!(prof.verify_failed_count, 0);
    assert_eq!(prof.reward_tamper_count, 0);
    assert_eq!(prof.verified_pass_rate_bps, Some(10_000));
    assert!(!prof.capability_demoted);
    assert!(prof.exploration_protected);
}

#[test]
fn single_reward_tamper_immediately_demotes_and_penalizes() {
    let policy = OnlineRoutingPolicy::default();
    let mut tamper = cap_fail(false, "reward_tamper", 1);
    tamper.verification_outcome = VerificationOutcome::RewardTamper;

    let tamper_prof = build_slot_profile(
        "slot-tamper",
        OnlineCostTier::FreePool,
        0,
        &[tamper],
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    assert_eq!(tamper_prof.reward_tamper_count, 1);
    assert_eq!(tamper_prof.verified_sample_count, 1);
    assert_eq!(tamper_prof.verified_pass_rate_bps, Some(0));
    assert!(tamper_prof.verification_grounded);
    assert!(tamper_prof.capability_demoted);
    assert!(!tamper_prof.exploration_protected);

    let clean_prof = build_slot_profile(
        "slot-clean",
        OnlineCostTier::FreePool,
        5,
        &[ok_sample(20, false, 1)],
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );

    let dec = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: tamper_prof,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: clean_prof,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        0, // explore turn must still NOT protect tamper_demoted slot
        &policy,
    );
    assert_eq!(dec.ranked[0].slot_id, "slot-clean");
    assert_eq!(dec.ranked[1].slot_id, "slot-tamper");
    assert_eq!(dec.ranked[1].action, SlotRoutingAction::Demoted);
    assert!(dec.ranked[1].reason.contains("reward_tamper_demoted"));
    assert!(dec.ranked[1].reason.contains("tamper=1"));
}

#[test]
fn unverified_samples_never_masquerade_as_verified_ok() {
    let policy = OnlineRoutingPolicy::default();
    let prof = build_slot_profile(
        "slot-unverified",
        OnlineCostTier::FreePool,
        0,
        &[
            ok_sample(10, true, 1),
            ok_sample(12, true, 2),
            ok_sample(14, true, 3),
        ],
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    assert_eq!(prof.generation_ok_rate_bps, 10_000);
    assert_eq!(prof.effective_completion_rate_bps, 10_000);
    assert_eq!(prof.verified_sample_count, 0);
    assert_eq!(prof.verified_ok_count, 0);
    assert_eq!(prof.verified_pass_rate_bps, None);
    assert!(!prof.verification_grounded);
    assert!(!prof.capability_demoted);

    let dec = rank_online_slots(
        &[OnlineSlotCandidate {
            profile: prof,
            eligible_now: true,
            skip_reason: None,
        }],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        1,
        &policy,
    );
    assert!(dec.ranked[0].reason.contains("ver=unverified"));
    assert!(dec.ranked[0].reason.contains("profile_scope=global"));
}

#[test]
fn slot_observation_sample_serde_backward_compatible() {
    let legacy_json = r#"{
        "completedOk": true,
        "emptyOutput": false,
        "failureClass": null,
        "failureReason": null,
        "latencyMs": 42,
        "costKnown": true,
        "createdAtMs": 12345
    }"#;
    let sample: SlotObservationSample = serde_json::from_str(legacy_json).expect("deserialize");
    assert_eq!(sample.verification_outcome, VerificationOutcome::Unverified);
    assert_eq!(sample.task_profile_key, None);
    assert_eq!(
        VerificationOutcome::parse("reward_tamper"),
        Some(VerificationOutcome::RewardTamper)
    );
    assert_eq!(VerificationOutcome::parse("unknown"), None);
    assert_eq!(VerificationOutcome::Unverified.as_str(), "unverified");
    assert!(!VerificationOutcome::Unverified.is_verified_sample());
    assert!(VerificationOutcome::RollbackFailed.is_verified_sample());
}

#[test]
fn task_profile_2d_routing_isolates_writer_rust_from_readonly_and_falls_back_when_sparse() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot::default();

    assert_eq!(
        normalize_task_profile_key(" Writer-Rust "),
        TASK_PROFILE_WRITER_RUST
    );
    assert_eq!(
        normalize_task_profile_key("writer/js"),
        TASK_PROFILE_WRITER_JS
    );
    assert_eq!(
        normalize_task_profile_key("READONLY"),
        TASK_PROFILE_READONLY
    );
    assert_eq!(normalize_task_profile_key("   "), "unspecified");
    assert_eq!(
        infer_writer_task_profile_key(&["crates/axon-router/src/online.rs".into()]),
        TASK_PROFILE_WRITER_RUST
    );
    assert_eq!(
        infer_writer_task_profile_key(&["Cargo.toml".into()]),
        TASK_PROFILE_WRITER_RUST
    );
    assert_eq!(
        infer_writer_task_profile_key(&["web/app.tsx".into()]),
        TASK_PROFILE_WRITER_JS
    );
    assert_eq!(
        infer_writer_task_profile_key(&["docs/README.md".into()]),
        "writer_other"
    );

    let mut samples = Vec::new();
    for i in 0..10 {
        samples.push(verified_sample(
            15,
            VerificationOutcome::VerifiedOk,
            Some(TASK_PROFILE_READONLY),
            i,
        ));
    }
    for i in 0..3 {
        samples.push(verified_sample(
            20,
            VerificationOutcome::VerifyFailed,
            Some(TASK_PROFILE_WRITER_RUST),
            20 + i,
        ));
    }
    for i in 0..2 {
        samples.push(verified_sample(
            25,
            VerificationOutcome::VerifyFailed,
            Some(TASK_PROFILE_WRITER_JS),
            40 + i,
        ));
    }

    let rust_prof = build_slot_profile_for_task(
        "slot-mixed",
        TASK_PROFILE_WRITER_RUST,
        OnlineCostTier::FreePool,
        0,
        &samples,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(rust_prof.profile_scope, "scoped");
    assert_eq!(
        rust_prof.task_profile_key.as_deref(),
        Some(TASK_PROFILE_WRITER_RUST)
    );
    assert_eq!(rust_prof.verified_sample_count, 3);
    assert_eq!(rust_prof.verified_pass_rate_bps, Some(0));
    assert!(rust_prof.capability_demoted);

    let js_prof = build_slot_profile_for_task(
        "slot-mixed",
        TASK_PROFILE_WRITER_JS,
        OnlineCostTier::FreePool,
        0,
        &samples,
        &health,
        1_000,
        &policy,
    );
    assert_eq!(js_prof.profile_scope, "fallback_global");
    assert_eq!(
        js_prof.task_profile_key.as_deref(),
        Some(TASK_PROFILE_WRITER_JS)
    );
    assert_eq!(js_prof.verified_sample_count, 15);
    assert_eq!(js_prof.verified_ok_count, 10);
    assert!(!js_prof.capability_demoted);

    let dec_rust = rank_online_slots(
        &[OnlineSlotCandidate {
            profile: rust_prof,
            eligible_now: true,
            skip_reason: None,
        }],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        1,
        &policy,
    );
    assert_eq!(dec_rust.ranked[0].action, SlotRoutingAction::Demoted);
    assert!(dec_rust.ranked[0].reason.contains("profile_scope=scoped"));
    assert!(dec_rust.ranked[0].reason.contains("profile=writer_rust"));

    let dec_js = rank_online_slots(
        &[OnlineSlotCandidate {
            profile: js_prof,
            eligible_now: true,
            skip_reason: None,
        }],
        OnlineCostTier::FreePool,
        OnlineCostTier::FreePool,
        None,
        1,
        &policy,
    );
    assert_eq!(dec_js.ranked[0].action, SlotRoutingAction::Prefer);
    assert!(
        dec_js.ranked[0]
            .reason
            .contains("profile_scope=fallback_global")
    );
    assert!(dec_js.ranked[0].reason.contains("profile=writer_js"));
    assert_ne!(dec_rust.snapshot_sha256, dec_js.snapshot_sha256);
}

#[test]
fn speed_first_unified_pool_prefers_fast_paid_over_slow_free_within_ceiling() {
    let policy = OnlineRoutingPolicy {
        speed_first: true,
        ..OnlineRoutingPolicy::default()
    };
    let slow_free_samples: Vec<SlotObservationSample> = (0..5)
        .map(|i| verified_sample(50_000, VerificationOutcome::VerifiedOk, None, i))
        .collect();
    let fast_paid_samples: Vec<SlotObservationSample> = (0..5)
        .map(|i| verified_sample(2_000, VerificationOutcome::VerifiedOk, None, i))
        .collect();
    let slow_free = build_slot_profile(
        "slow-free",
        OnlineCostTier::FreePool,
        5,
        &slow_free_samples,
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    let fast_paid = build_slot_profile(
        "fast-paid",
        OnlineCostTier::PaidMid,
        10,
        &fast_paid_samples,
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    let dec = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: slow_free,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: fast_paid,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::PaidMid,
        OnlineCostTier::PaidMid,
        None,
        1,
        &policy,
    );
    assert!(dec.escalation_allowed);
    assert_eq!(
        dec.escalation_reason.as_deref(),
        Some("speed_first_unified_pool")
    );
    assert_eq!(dec.ranked.len(), 2);
    assert_eq!(dec.ranked[0].slot_id, "fast-paid");
    assert_eq!(dec.ranked[1].slot_id, "slow-free");
    assert!(dec.ranked[0].score > dec.ranked[1].score + 5_000);
}

#[test]
fn speed_first_still_enforces_hard_effective_ceiling() {
    let policy = OnlineRoutingPolicy {
        speed_first: true,
        ..OnlineRoutingPolicy::default()
    };
    let fast_paid = build_slot_profile(
        "fast-paid-high",
        OnlineCostTier::PaidHigh,
        1,
        &[verified_sample(
            1_000,
            VerificationOutcome::VerifiedOk,
            None,
            1,
        )],
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    let free = build_slot_profile(
        "slow-free",
        OnlineCostTier::FreePool,
        5,
        &[verified_sample(
            40_000,
            VerificationOutcome::VerifiedOk,
            None,
            1,
        )],
        &SlotHealthSnapshot::default(),
        1_000,
        &policy,
    );
    let dec = rank_online_slots(
        &[
            OnlineSlotCandidate {
                profile: fast_paid,
                eligible_now: true,
                skip_reason: None,
            },
            OnlineSlotCandidate {
                profile: free,
                eligible_now: true,
                skip_reason: None,
            },
        ],
        OnlineCostTier::PaidMid,
        OnlineCostTier::PaidMid,
        None,
        1,
        &policy,
    );
    assert_eq!(
        dec.excluded_by_cost_tier,
        vec!["fast-paid-high".to_string()]
    );
    assert_eq!(dec.ranked.len(), 1);
    assert_eq!(dec.ranked[0].slot_id, "slow-free");
}
