//! Wave 1 integration tests: Pool adaptive admission & coordinator-wait permit exemption.

use axon_pool::adaptive_admission::{AdaptiveAdmissionController, PoolConcurrencyMode};

#[test]
fn pool_adaptive_admission_enforces_t_plus_one_and_exempts_coordinator_wait() {
    let ctrl = AdaptiveAdmissionController::new();
    let mode = PoolConcurrencyMode::Adaptive {
        min_cap: 1,
        max_cap: 8,
        target_parallelism: 3,
    };

    let _cw1 = ctrl.enter_coordinator_wait();
    let _cw2 = ctrl.enter_coordinator_wait();
    assert_eq!(ctrl.coordinator_waiting_count(), 2);
    // Coordinator waiting never reduces dispatch width or acquires permits.
    assert_eq!(ctrl.effective_dispatch_width(mode, 8, 0, 0), 3);

    let _v1 = ctrl.enter_pending_verify();
    let _v2 = ctrl.enter_pending_verify();
    let _v3 = ctrl.enter_pending_verify();
    assert_eq!(ctrl.pending_verify_count(), 3);
    assert_eq!(ctrl.effective_dispatch_width(mode, 8, 0, 0), 1);

    let v4 = ctrl.enter_pending_verify();
    assert_eq!(ctrl.pending_verify_count(), 4);
    assert_eq!(ctrl.effective_dispatch_width(mode, 8, 0, 0), 0);

    drop(v4);
    assert_eq!(ctrl.pending_verify_count(), 3);
    assert_eq!(ctrl.effective_dispatch_width(mode, 8, 0, 0), 1);
}
