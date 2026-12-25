//! Wave 1 integration tests: Adaptive concurrency admission and 4-round spin breaker.

use axon_swarm::dispatch_policy::{
    AdaptiveAdmissionInput, AdaptiveConcurrencyConfig, ConcurrencyMode, DispatchCapAction,
    MAX_WORKER_CAP, decide_adaptive_dispatch_admission,
};
use axon_swarm::spin_breaker::{
    DEFAULT_ZERO_PROGRESS_ROUNDS, ProgressObservation, SpinBreakerDecision, SpinCircuitBreaker,
    strip_scheduling_metadata,
};
use serde_json::json;

#[test]
fn adaptive_admission_caps_pending_verify_at_t_plus_one() {
    let cfg = AdaptiveConcurrencyConfig {
        min_cap: 1,
        max_cap: 8,
        target_parallelism: 3,
    };
    let check = |pending_verify| {
        decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
            mode: ConcurrencyMode::Adaptive(cfg),
            fixed_cap: 8,
            next_idx: 0,
            total_workers: 10,
            in_flight: 0,
            pending_verify,
            queued_depth: 0,
            coordinator_waiting: true,
            aborted: false,
        })
    };
    // T=3 -> limit 4
    assert_eq!(check(0), DispatchCapAction::AdmitRange(0..3));
    assert_eq!(check(3), DispatchCapAction::AdmitRange(0..1));
    assert_eq!(check(4), DispatchCapAction::DrainOnly);
    assert_eq!(check(5), DispatchCapAction::DrainOnly);
}

#[test]
fn adaptive_admission_coordinator_waiting_never_consumes_permit() {
    let cfg = AdaptiveConcurrencyConfig {
        min_cap: 1,
        max_cap: 6,
        target_parallelism: 4,
    };
    let waiting = decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
        mode: ConcurrencyMode::Adaptive(cfg),
        fixed_cap: 1,
        next_idx: 1,
        total_workers: 10,
        in_flight: 1,
        pending_verify: 0,
        queued_depth: 0,
        coordinator_waiting: true,
        aborted: false,
    });
    let not_waiting = decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
        mode: ConcurrencyMode::Adaptive(cfg),
        fixed_cap: 1,
        next_idx: 1,
        total_workers: 10,
        in_flight: 1,
        pending_verify: 0,
        queued_depth: 0,
        coordinator_waiting: false,
        aborted: false,
    });
    assert_eq!(waiting, DispatchCapAction::AdmitRange(1..4));
    assert_eq!(waiting, not_waiting);
}

#[test]
fn adaptive_admission_queue_penalty_and_invalid_cfg() {
    let cfg = AdaptiveConcurrencyConfig {
        min_cap: 2,
        max_cap: 8,
        target_parallelism: 6,
    };
    let eval = |queued_depth| {
        decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
            mode: ConcurrencyMode::Adaptive(cfg),
            fixed_cap: 8,
            next_idx: 0,
            total_workers: 10,
            in_flight: 0,
            pending_verify: 0,
            queued_depth,
            coordinator_waiting: true,
            aborted: false,
        })
    };
    assert_eq!(eval(0), DispatchCapAction::AdmitRange(0..6));
    assert_eq!(eval(6), DispatchCapAction::AdmitRange(0..5));
    assert_eq!(eval(100), DispatchCapAction::AdmitRange(0..2));

    assert_eq!(
        decide_adaptive_dispatch_admission(AdaptiveAdmissionInput {
            mode: ConcurrencyMode::Adaptive(AdaptiveConcurrencyConfig {
                min_cap: 1,
                max_cap: MAX_WORKER_CAP + 1,
                target_parallelism: 2,
            }),
            fixed_cap: 2,
            next_idx: 0,
            total_workers: 2,
            in_flight: 0,
            pending_verify: 0,
            queued_depth: 0,
            coordinator_waiting: true,
            aborted: false,
        }),
        DispatchCapAction::InvalidCap(2)
    );
}

#[test]
fn spin_breaker_trips_on_fourth_zero_progress_round_ignoring_metadata() {
    assert_eq!(DEFAULT_ZERO_PROGRESS_ROUNDS, 4);
    let mut breaker = SpinCircuitBreaker::new(DEFAULT_ZERO_PROGRESS_ROUNDS);
    let make_obs = |ts: u64, req: &str, digest: &str, summary: &str| ProgressObservation {
        source_digest: digest.into(),
        result_payload: json!({
            "timestampMs": ts,
            "elapsedMs": ts * 2,
            "heartbeatCount": ts,
            "requestId": req,
            "summary": summary,
        }),
    };

    assert_eq!(
        strip_scheduling_metadata(&make_obs(10, "r1", "d1", "same").result_payload),
        json!({"summary": "same"})
    );
    assert_eq!(
        breaker.observe(&make_obs(1, "r1", "d1", "same")),
        SpinBreakerDecision::Baseline
    );
    assert_eq!(
        breaker.observe(&make_obs(2, "r2", "d1", "same")),
        SpinBreakerDecision::Stale {
            consecutive_rounds: 1
        }
    );
    assert_eq!(
        breaker.observe(&make_obs(3, "r3", "d1", "same")),
        SpinBreakerDecision::Stale {
            consecutive_rounds: 2
        }
    );
    assert_eq!(
        breaker.observe(&make_obs(4, "r4", "d1", "same")),
        SpinBreakerDecision::Stale {
            consecutive_rounds: 3
        }
    );
    assert!(matches!(
        breaker.observe(&make_obs(5, "r5", "d1", "same")),
        SpinBreakerDecision::TripToIndependentVerify {
            consecutive_rounds: 4,
            ..
        }
    ));
    assert!(breaker.is_tripped());
}
