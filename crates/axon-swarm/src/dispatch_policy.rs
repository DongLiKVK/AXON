//! Pure, zero-I/O dispatch capacity, wave budget admission, reservation rollback,
//! settlement ordering, and aborted-wave reconciliation policies for `axon-swarm`.

use std::ops::Range;

use axon_core::budget::decide_settlement;
use axon_core::{ExecutionStatus, VerificationStatus};

/// Minimum allowed concurrent worker cap for a wave.
pub const MIN_WORKER_CAP: usize = 1;
/// Maximum allowed concurrent worker cap for a wave.
pub const MAX_WORKER_CAP: usize = 64;

/// Pure budget parameters for a single worker inside a wave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerBudgetSpec<'a> {
    pub task_id: &'a str,
    pub reserve_amount: u64,
    pub actual_cost: u64,
}

/// Up-front wave admission decision before any budget reservation is issued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaveAdmission {
    Admitted {
        total_reserve: u64,
    },
    Rejected {
        required: Option<u64>,
        available: u64,
    },
}

/// Admit a wave only when the checked sum of all worker reserves fits in `available`.
pub fn decide_wave_admission(reserves: &[u64], available: u64) -> WaveAdmission {
    match reserves.iter().try_fold(0u64, |acc, &r| acc.checked_add(r)) {
        Some(total_reserve) if total_reserve <= available => {
            WaveAdmission::Admitted { total_reserve }
        }
        required => WaveAdmission::Rejected {
            required,
            available,
        },
    }
}

/// Return already-reserved IDs in forward release order when wave reservation aborts mid-way.
pub fn plan_partial_reservation_rollback(reserved_ids: &[String]) -> Vec<String> {
    reserved_ids.to_vec()
}

/// Dispatch-loop admission decision for the current concurrency cap and in-flight count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchCapAction {
    AdmitRange(Range<usize>),
    DrainOnly,
    InvalidCap(usize),
}

/// Configuration for adaptive concurrency admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveConcurrencyConfig {
    pub min_cap: usize,
    pub max_cap: usize,
    pub target_parallelism: usize,
}

/// Concurrency control mode for wave dispatch admission.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyMode {
    #[default]
    Fixed,
    Adaptive(AdaptiveConcurrencyConfig),
}

/// Inputs to adaptive dispatch admission evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveAdmissionInput {
    pub mode: ConcurrencyMode,
    pub fixed_cap: usize,
    pub next_idx: usize,
    pub total_workers: usize,
    pub in_flight: usize,
    pub pending_verify: usize,
    pub queued_depth: usize,
    pub coordinator_waiting: bool,
    pub aborted: bool,
}

/// Decide which worker indices may be dispatched next under the active concurrency cap.
pub fn decide_dispatch_admission(
    cap: usize,
    next_idx: usize,
    total_workers: usize,
    in_flight: usize,
    aborted: bool,
) -> DispatchCapAction {
    if aborted {
        return DispatchCapAction::DrainOnly;
    }
    if !(MIN_WORKER_CAP..=MAX_WORKER_CAP).contains(&cap) {
        return DispatchCapAction::InvalidCap(cap);
    }
    if next_idx < total_workers && in_flight < cap {
        let end = total_workers.min(next_idx.saturating_add(cap - in_flight));
        DispatchCapAction::AdmitRange(next_idx..end)
    } else {
        DispatchCapAction::DrainOnly
    }
}

/// Decide which worker indices may be dispatched next under either fixed or adaptive concurrency.
pub fn decide_adaptive_dispatch_admission(input: AdaptiveAdmissionInput) -> DispatchCapAction {
    if input.aborted {
        return DispatchCapAction::DrainOnly;
    }
    match input.mode {
        ConcurrencyMode::Fixed => decide_dispatch_admission(
            input.fixed_cap,
            input.next_idx,
            input.total_workers,
            input.in_flight,
            false,
        ),
        ConcurrencyMode::Adaptive(cfg) => {
            if cfg.min_cap < MIN_WORKER_CAP
                || cfg.max_cap > MAX_WORKER_CAP
                || cfg.min_cap > cfg.max_cap
                || cfg.target_parallelism < 1
            {
                return DispatchCapAction::InvalidCap(cfg.target_parallelism);
            }
            // A waiting coordinator never consumes an `in_flight` worker permit.
            let _ = input.coordinator_waiting;

            let verify_limit = cfg.target_parallelism.saturating_add(1);
            let verify_headroom = verify_limit.saturating_sub(input.pending_verify);
            if verify_headroom == 0 {
                return DispatchCapAction::DrainOnly;
            }

            let base = cfg.target_parallelism.clamp(cfg.min_cap, cfg.max_cap);
            let queue_penalty = input.queued_depth / cfg.target_parallelism.max(1);
            let effective_cap = base.saturating_sub(queue_penalty).max(cfg.min_cap);

            if input.next_idx >= input.total_workers || input.in_flight >= effective_cap {
                return DispatchCapAction::DrainOnly;
            }
            let slot_headroom = effective_cap - input.in_flight;
            let admit = slot_headroom.min(verify_headroom);
            let end = input
                .total_workers
                .min(input.next_idx.saturating_add(admit));
            DispatchCapAction::AdmitRange(input.next_idx..end)
        }
    }
}

/// Plan reservation releases for the undispatched suffix `task_ids[failed_idx..]`.
/// Never touches already-dispatched prefix `0..failed_idx`.
pub fn plan_undispatched_suffix_releases(task_ids: &[&str], failed_idx: usize) -> Vec<String> {
    if failed_idx >= task_ids.len() {
        return Vec::new();
    }
    task_ids[failed_idx..]
        .iter()
        .map(|tid| format!("res-{tid}"))
        .collect()
}

/// Checked aggregate cost vs. aggregate wave capacity (available + wave reservations).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaveCostDecision {
    pub actual: Option<u64>,
    pub capacity: Option<u64>,
}

impl WaveCostDecision {
    /// Overflow of either aggregate fails closed and blocks every merge in the wave.
    pub fn is_overrun(&self) -> bool {
        !matches!((self.actual, self.capacity), (Some(a), Some(c)) if a <= c)
    }
}

/// Evaluate aggregate wave actual cost against `available + sum(reserve_amount)`.
pub fn evaluate_wave_cost(workers: &[WorkerBudgetSpec<'_>], available: u64) -> WaveCostDecision {
    let reserved = workers
        .iter()
        .try_fold(0u64, |acc, w| acc.checked_add(w.reserve_amount));
    WaveCostDecision {
        actual: workers
            .iter()
            .try_fold(0u64, |acc, w| acc.checked_add(w.actual_cost)),
        capacity: reserved.and_then(|sum| available.checked_add(sum)),
    }
}

/// Stably order item indices so refunding/within-reserve (`actual <= reserve`) precede
/// overrun (`actual > reserve`) items.
pub fn order_settlement_indices<T>(
    items: &[T],
    mut actual_and_reserve: impl FnMut(&T) -> (u64, u64),
) -> Vec<usize> {
    let mut keyed: Vec<(usize, u8)> = items
        .iter()
        .enumerate()
        .map(|(idx, item)| {
            let (actual, reserve) = actual_and_reserve(item);
            (idx, u8::from(actual > reserve))
        })
        .collect();
    keyed.sort_by_key(|&(_, is_overrun)| is_overrun);
    keyed.into_iter().map(|(idx, _)| idx).collect()
}

/// Pure preflight decision for settling a single reservation or holding it as unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SingleSettlementAction {
    Settle { actual: u64 },
    MarkUnknown { reason: String },
}

/// Decide whether a single reservation can settle `actual` or must be held as `UnknownPending`.
pub fn decide_single_settlement(
    res_id: &str,
    reserved: u64,
    available: u64,
    actual: u64,
) -> SingleSettlementAction {
    match decide_settlement(reserved, available, Ok(actual)) {
        Ok(settled) => SingleSettlementAction::Settle { actual: settled },
        Err(_) => SingleSettlementAction::MarkUnknown {
            reason: format!(
                "budget overrun for {res_id}: reserved={reserved}, actual={actual}, available={available}; holding reservation pending reconciliation"
            ),
        },
    }
}

/// Pure per-worker status snapshot when a wave aborts mid-flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerAbortInput<'a> {
    NotDispatched,
    DispatchedErrored(&'a str),
    DispatchedMissingOutcome,
    DispatchedCompleted {
        has_changes: bool,
        candidate_err: Option<&'a str>,
        verify_passed: bool,
        reserve_amount: u64,
        actual_cost: u64,
    },
}

/// Action to mark a dispatched reservation as `UnknownPending`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownHoldAction {
    pub worker_idx: usize,
    pub reservation_id: String,
    pub reason: String,
}

/// Action to record execution/verification (and optional patch preservation) for a completed worker
/// during an aborted wave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedAbortAction {
    pub worker_idx: usize,
    pub preserve_patch: bool,
    pub execution_status: ExecutionStatus,
    pub record_verification: bool,
    pub verification_status: Option<VerificationStatus>,
}

/// Complete, pure reconciliation plan for an aborted wave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortedWavePlan {
    pub release_reservations: Vec<(usize, String)>,
    pub mark_unknown: Vec<UnknownHoldAction>,
    pub record_completed: Vec<CompletedAbortAction>,
    pub settle_completed_order: Vec<usize>,
}

/// Compute the 4-part reconciliation plan for an aborted wave without performing any I/O.
pub fn plan_aborted_wave_reconciliation(
    task_ids: &[&str],
    inputs: &[WorkerAbortInput<'_>],
) -> AbortedWavePlan {
    assert_eq!(
        task_ids.len(),
        inputs.len(),
        "task_ids and inputs must have equal length"
    );

    let mut release_reservations = Vec::new();
    let mut mark_unknown = Vec::new();
    let mut record_completed = Vec::new();
    let mut completed_costs: Vec<(usize, u64, u64)> = Vec::new();

    for (idx, (&tid, &input)) in task_ids.iter().zip(inputs.iter()).enumerate() {
        let reservation_id = format!("res-{tid}");
        match input {
            WorkerAbortInput::NotDispatched => {
                release_reservations.push((idx, reservation_id));
            }
            WorkerAbortInput::DispatchedErrored(msg) => {
                mark_unknown.push(UnknownHoldAction {
                    worker_idx: idx,
                    reservation_id,
                    reason: format!("wave aborted after dispatch: {msg}"),
                });
            }
            WorkerAbortInput::DispatchedMissingOutcome => {
                mark_unknown.push(UnknownHoldAction {
                    worker_idx: idx,
                    reservation_id,
                    reason: "wave aborted with unknown worker outcome".into(),
                });
            }
            WorkerAbortInput::DispatchedCompleted {
                has_changes,
                candidate_err,
                verify_passed,
                reserve_amount,
                actual_cost,
            } => {
                let execution_status = if candidate_err.is_some() {
                    ExecutionStatus::Failed
                } else {
                    ExecutionStatus::Succeeded
                };
                let record_verification = candidate_err.is_none();
                let verification_status = if record_verification {
                    Some(if verify_passed {
                        VerificationStatus::Passed
                    } else {
                        VerificationStatus::Failed
                    })
                } else {
                    None
                };
                record_completed.push(CompletedAbortAction {
                    worker_idx: idx,
                    preserve_patch: has_changes,
                    execution_status,
                    record_verification,
                    verification_status,
                });
                completed_costs.push((idx, actual_cost, reserve_amount));
            }
        }
    }

    let order =
        order_settlement_indices(&completed_costs, |&(_, actual, reserve)| (actual, reserve));
    let settle_completed_order = order
        .into_iter()
        .map(|pos| completed_costs[pos].0)
        .collect();

    AbortedWavePlan {
        release_reservations,
        mark_unknown,
        record_completed,
        settle_completed_order,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave_admission_handles_exact_fit_shortfall_and_overflow() {
        assert_eq!(
            decide_wave_admission(&[10, 20, 30], 60),
            WaveAdmission::Admitted { total_reserve: 60 }
        );
        assert_eq!(
            decide_wave_admission(&[10, 20, 30], 59),
            WaveAdmission::Rejected {
                required: Some(60),
                available: 59,
            }
        );
        assert_eq!(
            decide_wave_admission(&[u64::MAX, 1], u64::MAX),
            WaveAdmission::Rejected {
                required: None,
                available: u64::MAX,
            }
        );
        assert_eq!(
            decide_wave_admission(&[], 0),
            WaveAdmission::Admitted { total_reserve: 0 }
        );
    }

    #[test]
    fn wave_cost_handles_exact_capacity_overrun_and_u64_max_overflow() {
        let specs = [
            WorkerBudgetSpec {
                task_id: "a",
                reserve_amount: 15,
                actual_cost: 12,
            },
            WorkerBudgetSpec {
                task_id: "b",
                reserve_amount: 5,
                actual_cost: 15,
            },
        ];
        let exact = evaluate_wave_cost(&specs, 7);
        assert_eq!(exact.actual, Some(27));
        assert_eq!(exact.capacity, Some(27));
        assert!(!exact.is_overrun());

        let over = evaluate_wave_cost(&specs, 6);
        assert_eq!(over.actual, Some(27));
        assert_eq!(over.capacity, Some(26));
        assert!(over.is_overrun());

        // Capacity overflow (available + reserved overflows u64) fails closed.
        let cap_overflow = evaluate_wave_cost(&specs, u64::MAX);
        assert_eq!(cap_overflow.actual, Some(27));
        assert_eq!(cap_overflow.capacity, None);
        assert!(cap_overflow.is_overrun());

        // Actual cost overflow fails closed.
        let actual_overflow_specs = [
            WorkerBudgetSpec {
                task_id: "a",
                reserve_amount: 10,
                actual_cost: 1,
            },
            WorkerBudgetSpec {
                task_id: "big",
                reserve_amount: 10,
                actual_cost: u64::MAX,
            },
        ];
        let actual_overflow = evaluate_wave_cost(&actual_overflow_specs, 100);
        assert_eq!(actual_overflow.actual, None);
        assert_eq!(actual_overflow.capacity, Some(120));
        assert!(actual_overflow.is_overrun());

        // Reserve sum overflow fails closed.
        let reserve_overflow_specs = [
            WorkerBudgetSpec {
                task_id: "r1",
                reserve_amount: u64::MAX,
                actual_cost: 1,
            },
            WorkerBudgetSpec {
                task_id: "r2",
                reserve_amount: 1,
                actual_cost: 1,
            },
        ];
        let reserve_overflow = evaluate_wave_cost(&reserve_overflow_specs, 0);
        assert_eq!(reserve_overflow.capacity, None);
        assert!(reserve_overflow.is_overrun());
    }

    #[test]
    fn dispatch_admission_enforces_cap_bounds_and_abort_drain() {
        assert_eq!(
            decide_dispatch_admission(0, 0, 4, 0, false),
            DispatchCapAction::InvalidCap(0)
        );
        assert_eq!(
            decide_dispatch_admission(65, 0, 4, 0, false),
            DispatchCapAction::InvalidCap(65)
        );
        assert_eq!(
            decide_dispatch_admission(MIN_WORKER_CAP, 0, 4, 0, false),
            DispatchCapAction::AdmitRange(0..1)
        );
        assert_eq!(
            decide_dispatch_admission(MAX_WORKER_CAP, 2, 10, 5, false),
            DispatchCapAction::AdmitRange(2..10)
        );
        assert_eq!(
            decide_dispatch_admission(2, 1, 5, 2, false),
            DispatchCapAction::DrainOnly
        );
        assert_eq!(
            decide_dispatch_admission(4, 5, 5, 1, false),
            DispatchCapAction::DrainOnly
        );
        // Aborted always drains even with invalid cap or free slots.
        assert_eq!(
            decide_dispatch_admission(0, 0, 4, 0, true),
            DispatchCapAction::DrainOnly
        );
        assert_eq!(
            decide_dispatch_admission(4, 0, 4, 0, true),
            DispatchCapAction::DrainOnly
        );
    }

    #[test]
    fn partial_reservation_rollback_preserves_forward_order() {
        let ids = vec!["res-a".into(), "res-b".into(), "res-c".into()];
        assert_eq!(plan_partial_reservation_rollback(&ids), ids);
        assert!(plan_partial_reservation_rollback(&[]).is_empty());
    }

    #[test]
    fn undispatched_suffix_releases_start_middle_and_past_end() {
        let tids = ["a", "b", "c"];
        assert_eq!(
            plan_undispatched_suffix_releases(&tids, 0),
            vec!["res-a", "res-b", "res-c"]
        );
        assert_eq!(
            plan_undispatched_suffix_releases(&tids, 1),
            vec!["res-b", "res-c"]
        );
        assert_eq!(plan_undispatched_suffix_releases(&tids, 2), vec!["res-c"]);
        assert!(plan_undispatched_suffix_releases(&tids, 3).is_empty());
        assert!(plan_undispatched_suffix_releases(&tids, 99).is_empty());
    }

    #[test]
    fn settlement_ordering_is_stable_and_places_refunds_before_overruns() {
        // (actual, reserve):
        // 0: overrun (25 > 20)
        // 1: refund  (10 <= 20)
        // 2: overrun (30 > 15)
        // 3: exact   (20 <= 20)
        // 4: refund  (0 <= 10)
        let items = [(25, 20), (10, 20), (30, 15), (20, 20), (0, 10)];
        let order = order_settlement_indices(&items, |&pair| pair);
        assert_eq!(order, vec![1, 3, 4, 0, 2]);
    }

    #[test]
    fn single_settlement_handles_refund_exact_cap_and_overrun_reason() {
        assert_eq!(
            decide_single_settlement("res-a", 20, 5, 12),
            SingleSettlementAction::Settle { actual: 12 }
        );
        assert_eq!(
            decide_single_settlement("res-a", 20, 5, 25),
            SingleSettlementAction::Settle { actual: 25 }
        );
        assert_eq!(
            decide_single_settlement("res-b", 20, 5, 26),
            SingleSettlementAction::MarkUnknown {
                reason: "budget overrun for res-b: reserved=20, actual=26, available=5; holding reservation pending reconciliation".into(),
            }
        );
    }

    #[test]
    fn aborted_wave_reconciliation_plans_mixed_worker_outcomes() {
        let tids = ["w0", "w1", "w2", "w3", "w4", "w5"];
        let inputs = [
            // 0: completed with overrun, passed verification, has changes
            WorkerAbortInput::DispatchedCompleted {
                has_changes: true,
                candidate_err: None,
                verify_passed: true,
                reserve_amount: 10,
                actual_cost: 15,
            },
            // 1: dispatched but errored
            WorkerAbortInput::DispatchedErrored("timeout"),
            // 2: completed with candidate error and refund, no changes
            WorkerAbortInput::DispatchedCompleted {
                has_changes: false,
                candidate_err: Some("empty diff"),
                verify_passed: false,
                reserve_amount: 20,
                actual_cost: 5,
            },
            // 3: dispatched with missing outcome
            WorkerAbortInput::DispatchedMissingOutcome,
            // 4: completed with failed verification and exact reserve, has changes
            WorkerAbortInput::DispatchedCompleted {
                has_changes: true,
                candidate_err: None,
                verify_passed: false,
                reserve_amount: 10,
                actual_cost: 10,
            },
            // 5: never dispatched
            WorkerAbortInput::NotDispatched,
        ];

        let plan = plan_aborted_wave_reconciliation(&tids, &inputs);
        assert_eq!(plan.release_reservations, vec![(5, "res-w5".into())]);
        assert_eq!(
            plan.mark_unknown,
            vec![
                UnknownHoldAction {
                    worker_idx: 1,
                    reservation_id: "res-w1".into(),
                    reason: "wave aborted after dispatch: timeout".into(),
                },
                UnknownHoldAction {
                    worker_idx: 3,
                    reservation_id: "res-w3".into(),
                    reason: "wave aborted with unknown worker outcome".into(),
                },
            ]
        );
        assert_eq!(
            plan.record_completed,
            vec![
                CompletedAbortAction {
                    worker_idx: 0,
                    preserve_patch: true,
                    execution_status: ExecutionStatus::Succeeded,
                    record_verification: true,
                    verification_status: Some(VerificationStatus::Passed),
                },
                CompletedAbortAction {
                    worker_idx: 2,
                    preserve_patch: false,
                    execution_status: ExecutionStatus::Failed,
                    record_verification: false,
                    verification_status: None,
                },
                CompletedAbortAction {
                    worker_idx: 4,
                    preserve_patch: true,
                    execution_status: ExecutionStatus::Succeeded,
                    record_verification: true,
                    verification_status: Some(VerificationStatus::Failed),
                },
            ]
        );
        // Refund/exact completed workers (2, 4) precede overrun completed worker (0).
        assert_eq!(plan.settle_completed_order, vec![2, 4, 0]);
    }
}
