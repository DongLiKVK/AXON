//! Minimal deterministic regression tests targeting S1 mutation-kill survivors in `axon-router`.

use axon_router::{
    OnlineCostTier, OnlineRoutingPolicy, SlotHealthSnapshot, SlotObservationSample,
    TASK_PROFILE_WRITER_JS, TASK_PROFILE_WRITER_OTHER, VerificationOutcome, build_slot_profile,
    infer_writer_task_profile_key,
};

/// Kills `crates/axon-router/src/online.rs:141` (`if has_js` -> `if !has_js`).
#[test]
fn infer_writer_task_profile_key_distinguishes_js_from_other() {
    assert_eq!(
        infer_writer_task_profile_key(&["src/app.ts".to_string()]),
        TASK_PROFILE_WRITER_JS
    );
    assert_eq!(
        infer_writer_task_profile_key(&["docs/readme.md".to_string()]),
        TASK_PROFILE_WRITER_OTHER
    );
}

/// Kills `crates/axon-router/src/online.rs:515` (`cooldown_until_ms > now_ms` -> `>=`).
#[test]
fn cooldown_boundary_at_exact_expiry_is_not_in_cooldown() {
    let policy = OnlineRoutingPolicy::default();
    let health = SlotHealthSnapshot {
        cooldown_until_ms: 1_000,
        ..SlotHealthSnapshot::default()
    };

    let at_expiry = build_slot_profile(
        "slot-a",
        OnlineCostTier::FreePool,
        0,
        &[],
        &health,
        1_000,
        &policy,
    );
    assert!(!at_expiry.in_cooldown);

    let before_expiry = build_slot_profile(
        "slot-a",
        OnlineCostTier::FreePool,
        0,
        &[],
        &health,
        999,
        &policy,
    );
    assert!(before_expiry.in_cooldown);
}

/// Kills `crates/axon-router/src/online.rs:520` (`.saturating_sub(c.verified_ok)` -> `.saturating_sub(0)`).
#[test]
fn verified_ok_samples_do_not_trigger_verified_demotion() {
    let policy = OnlineRoutingPolicy::default();
    let count = policy.min_samples_for_demotion.max(1);
    let samples: Vec<SlotObservationSample> = (0..count)
        .map(|i| SlotObservationSample {
            completed_ok: true,
            empty_output: false,
            failure_class: None,
            failure_reason: None,
            latency_ms: 100,
            cost_known: true,
            created_at_ms: 1_000 + i as u64,
            verification_outcome: VerificationOutcome::VerifiedOk,
            task_profile_key: None,
        })
        .collect();

    let profile = build_slot_profile(
        "slot-verified",
        OnlineCostTier::FreePool,
        0,
        &samples,
        &SlotHealthSnapshot::default(),
        2_000,
        &policy,
    );
    assert_eq!(profile.verified_ok_count, count);
    assert_eq!(profile.verified_pass_rate_bps, Some(10_000));
    assert!(!profile.capability_demoted);
}
