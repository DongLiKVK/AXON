//! Adaptive concurrency admission control for the AXON compute pool.
//!
//! The controller tracks two orthogonal signals that are intentionally *not* coupled to the
//! dispatch [`BackpressureLimiter`](axon_provider::BackpressureLimiter):
//!
//! * `pending_verify` — work currently sitting in a verification/referee phase. Verification does
//!   not consume dispatch permits, but it does consume host bandwidth, so the adaptive width keeps
//!   one extra slot of headroom above the verification backlog.
//! * `coordinator_waiting` — work blocked on a coordinator/landing decision. Coordinator waits are
//!   pure bookkeeping and must never consume backpressure permits, so entering a coordinator wait
//!   only bumps an atomic counter.

use std::sync::atomic::{AtomicUsize, Ordering};

/// Concurrency admission mode used to compute the effective dispatch width.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PoolConcurrencyMode {
    /// Use a fixed dispatch cap, reduced only by what is already in flight.
    #[default]
    Fixed,
    /// Adapt the dispatch cap to queued depth and verification backlog.
    Adaptive {
        /// Lower bound on the adaptive cap (queue penalty clamps here).
        min_cap: usize,
        /// Upper bound on the adaptive cap.
        max_cap: usize,
        /// Desired parallelism used for the queue penalty divisor and verification headroom.
        target_parallelism: usize,
    },
}

/// Tracks verification backlog and coordinator waits for adaptive dispatch admission.
///
/// Both counters are lock-free atomics so admission checks never contend on a mutex.
#[derive(Debug, Default)]
pub struct AdaptiveAdmissionController {
    pending_verify: AtomicUsize,
    coordinator_waiting: AtomicUsize,
}

impl AdaptiveAdmissionController {
    /// Create a controller with empty verification and coordinator-wait counters.
    pub fn new() -> Self {
        Self {
            pending_verify: AtomicUsize::new(0),
            coordinator_waiting: AtomicUsize::new(0),
        }
    }

    /// Register one pending verification; decrements when the returned guard is dropped.
    pub fn enter_pending_verify(&self) -> PendingVerifyGuard<'_> {
        self.pending_verify.fetch_add(1, Ordering::AcqRel);
        PendingVerifyGuard { controller: self }
    }

    /// Register one coordinator wait; decrements when the returned guard is dropped.
    ///
    /// This never touches the dispatch backpressure limiter: coordinator waits are bookkeeping
    /// only and must not consume dispatch permits.
    pub fn enter_coordinator_wait(&self) -> CoordinatorWaitGuard<'_> {
        self.coordinator_waiting.fetch_add(1, Ordering::AcqRel);
        CoordinatorWaitGuard { controller: self }
    }

    /// Number of verification phases currently pending.
    pub fn pending_verify_count(&self) -> usize {
        self.pending_verify.load(Ordering::Acquire)
    }

    /// Number of tasks currently waiting on a coordinator decision.
    pub fn coordinator_waiting_count(&self) -> usize {
        self.coordinator_waiting.load(Ordering::Acquire)
    }

    /// Effective number of additional dispatches the pool may admit right now.
    ///
    /// * `Fixed`: the fixed cap minus what is already in flight.
    /// * `Adaptive`: the target parallelism clamped into `[min_cap, max_cap]`, penalized by queued
    ///   depth, then limited by verification headroom (`target_parallelism + 1 - pending_verify`).
    pub fn effective_dispatch_width(
        &self,
        mode: PoolConcurrencyMode,
        fixed_cap: usize,
        queued_depth: usize,
        in_flight: usize,
    ) -> usize {
        match mode {
            PoolConcurrencyMode::Fixed => fixed_cap.saturating_sub(in_flight),
            PoolConcurrencyMode::Adaptive {
                min_cap,
                max_cap,
                target_parallelism,
            } => {
                if target_parallelism == 0 || min_cap == 0 || min_cap > max_cap {
                    return 0;
                }
                let verify_headroom = target_parallelism
                    .saturating_add(1)
                    .saturating_sub(self.pending_verify_count());
                if verify_headroom == 0 {
                    return 0;
                }
                let base = target_parallelism.clamp(min_cap, max_cap);
                let effective_cap = base
                    .saturating_sub(queued_depth / target_parallelism)
                    .max(min_cap);
                effective_cap.saturating_sub(in_flight).min(verify_headroom)
            }
        }
    }
}

/// RAII guard for one pending verification phase.
#[derive(Debug)]
pub struct PendingVerifyGuard<'a> {
    controller: &'a AdaptiveAdmissionController,
}

impl Drop for PendingVerifyGuard<'_> {
    fn drop(&mut self) {
        self.controller
            .pending_verify
            .fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII guard for one coordinator wait. Never touches the backpressure limiter.
#[derive(Debug)]
pub struct CoordinatorWaitGuard<'a> {
    controller: &'a AdaptiveAdmissionController,
}

impl Drop for CoordinatorWaitGuard<'_> {
    fn drop(&mut self) {
        self.controller
            .coordinator_waiting
            .fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn adaptive(min_cap: usize, max_cap: usize, target: usize) -> PoolConcurrencyMode {
        PoolConcurrencyMode::Adaptive {
            min_cap,
            max_cap,
            target_parallelism: target,
        }
    }

    #[test]
    fn fixed_mode_subtracts_in_flight() {
        let ctl = AdaptiveAdmissionController::new();
        assert_eq!(
            ctl.effective_dispatch_width(PoolConcurrencyMode::Fixed, 6, 100, 2),
            4
        );
        assert_eq!(
            ctl.effective_dispatch_width(PoolConcurrencyMode::Fixed, 2, 0, 5),
            0
        );
    }

    #[test]
    fn pending_verify_at_target_plus_one_yields_zero() {
        let ctl = AdaptiveAdmissionController::new();
        let target = 4usize;
        let guards: Vec<_> = (0..target + 1)
            .map(|_| ctl.enter_pending_verify())
            .collect();
        assert_eq!(ctl.pending_verify_count(), target + 1);
        assert_eq!(
            ctl.effective_dispatch_width(adaptive(2, 8, target), 8, 0, 0),
            0
        );
        drop(guards);
        assert_eq!(ctl.pending_verify_count(), 0);
        assert!(ctl.effective_dispatch_width(adaptive(2, 8, target), 8, 0, 0) > 0);
    }

    #[test]
    fn pending_verify_at_target_caps_width_at_one() {
        let ctl = AdaptiveAdmissionController::new();
        let target = 4usize;
        let _guards: Vec<_> = (0..target).map(|_| ctl.enter_pending_verify()).collect();
        assert_eq!(ctl.pending_verify_count(), target);
        let width = ctl.effective_dispatch_width(adaptive(2, 8, target), 8, 0, 0);
        assert!(width <= 1, "expected <= 1 headroom, got {width}");
        assert_eq!(width, 1);
    }

    #[test]
    fn queue_penalty_clamps_at_min_cap() {
        let ctl = AdaptiveAdmissionController::new();
        let mode = adaptive(3, 12, 6);
        // base = 6, penalty = queued / target = 100 / 6 = 16 -> 6 - 16 saturating -> min_cap 3.
        assert_eq!(ctl.effective_dispatch_width(mode, 12, 100, 0), 3);
        // in-flight consumes from the clamped cap.
        assert_eq!(ctl.effective_dispatch_width(mode, 12, 100, 3), 0);
        // small queue depth reduces the cap by exactly one.
        assert_eq!(ctl.effective_dispatch_width(mode, 12, 6, 0), 5);
    }

    #[test]
    fn invalid_adaptive_mode_yields_zero() {
        let ctl = AdaptiveAdmissionController::new();
        assert_eq!(ctl.effective_dispatch_width(adaptive(2, 8, 0), 8, 0, 0), 0);
        assert_eq!(ctl.effective_dispatch_width(adaptive(0, 8, 4), 8, 0, 0), 0);
        assert_eq!(ctl.effective_dispatch_width(adaptive(9, 8, 4), 8, 0, 0), 0);
    }

    #[test]
    fn raii_guards_decrement_counters_on_drop() {
        let ctl = AdaptiveAdmissionController::new();
        assert_eq!(ctl.pending_verify_count(), 0);
        assert_eq!(ctl.coordinator_waiting_count(), 0);
        {
            let _verify = ctl.enter_pending_verify();
            let _coord = ctl.enter_coordinator_wait();
            let _coord2 = ctl.enter_coordinator_wait();
            assert_eq!(ctl.pending_verify_count(), 1);
            assert_eq!(ctl.coordinator_waiting_count(), 2);
        }
        assert_eq!(ctl.pending_verify_count(), 0);
        assert_eq!(ctl.coordinator_waiting_count(), 0);
    }
}
