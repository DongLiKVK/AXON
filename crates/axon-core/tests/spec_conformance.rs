//! Conformance tests validating `axon_core::KernelState` budget accounting against every
//! precondition and conservation invariant in `verification/BudgetModel.lean` (`Stretch 3`).

use axon_core::{BudgetUnitSpec, Command, CoreError, ExecutionStatus, KernelState};

// Compile the exact proof bodies against the public API on non-Kani hosts.
#[cfg(not(kani))]
#[path = "../src/kani_proofs.rs"]
mod kani_proofs;

const UNIT: &str = "spec_units";
const RUN: &str = "run_spec";

fn init_state(initial: u64) -> KernelState {
    let s = KernelState::new_empty();
    let s = s
        .transition(
            Command::InitializeRun {
                budgets: vec![BudgetUnitSpec {
                    unit: UNIT.into(),
                    is_real_currency: false,
                    initial,
                }],
            },
            RUN,
            "ev",
            None,
            1,
        )
        .unwrap()
        .state;
    s.transition(
        Command::CreateTask {
            task_id: "t1".into(),
            title: "Spec task".into(),
        },
        RUN,
        "ev",
        None,
        2,
    )
    .unwrap()
    .state
}

fn assert_model_valid(s: &KernelState, expected_initial: u64) {
    let b = &s.budgets[UNIT];
    assert_eq!(b.initial, expected_initial);
    assert_eq!(
        b.available
            .checked_add(b.reserved)
            .and_then(|v| v.checked_add(b.settled)),
        Some(b.initial),
        "conservation violated: {b:?}"
    );
    assert!(b.unknown_held <= b.reserved, "hold bound violated: {b:?}");
    s.verify_invariants().unwrap();
}

#[test]
fn stretch3_reserve_release_and_dispatch_boundaries_match_lean_model() {
    let s0 = init_state(100);
    assert_model_valid(&s0, 100);

    // reserve 0 -> rejected
    let e_zero = s0
        .transition(
            Command::ReserveBudget {
                reservation_id: "r0".into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: 0,
            },
            RUN,
            "ev",
            None,
            3,
        )
        .unwrap_err();
    assert!(matches!(e_zero, CoreError::InvalidAmount { .. }));

    // reserve > available -> rejected
    let e_over = s0
        .transition(
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: 101,
            },
            RUN,
            "ev",
            None,
            3,
        )
        .unwrap_err();
    assert!(matches!(e_over, CoreError::InsufficientBudget { .. }));

    // reserve 40 -> valid; release BEFORE dispatch -> valid and restores exact balance.
    let s1 = s0
        .transition(
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: 40,
            },
            RUN,
            "ev",
            None,
            4,
        )
        .unwrap()
        .state;
    assert_model_valid(&s1, 100);
    assert_eq!(
        (s1.budgets[UNIT].available, s1.budgets[UNIT].reserved),
        (60, 40)
    );

    let s_rel = s1
        .transition(
            Command::ReleaseBudget {
                reservation_id: "r1".into(),
                reason: "cancelled pre-dispatch".into(),
            },
            RUN,
            "ev",
            None,
            5,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_rel, 100);
    assert_eq!(
        (s_rel.budgets[UNIT].available, s_rel.budgets[UNIT].reserved),
        (100, 0)
    );

    // Release AFTER dispatch -> forbidden.
    let s_disp = s1
        .transition(
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: "base".into(),
            },
            RUN,
            "ev",
            None,
            6,
        )
        .unwrap()
        .state;
    let e_rel_after = s_disp
        .transition(
            Command::ReleaseBudget {
                reservation_id: "r1".into(),
                reason: "illegal after dispatch".into(),
            },
            RUN,
            "ev",
            None,
            7,
        )
        .unwrap_err();
    assert!(matches!(e_rel_after, CoreError::InvalidTransition { .. }));
}

#[test]
fn stretch3_settle_overrun_unknown_and_reconcile_match_lean_model() {
    let s0 = init_state(100);

    // 1. Settle <= held (refunds difference).
    let s1 = s0
        .transition(
            Command::ReserveBudget {
                reservation_id: "r1".into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: 40,
            },
            RUN,
            "ev",
            None,
            10,
        )
        .unwrap()
        .state;
    let s1 = s1
        .transition(
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                reservation_id: "r1".into(),
                baseline_commit: "base".into(),
            },
            RUN,
            "ev",
            None,
            11,
        )
        .unwrap()
        .state;
    let s1 = s1
        .transition(
            Command::FinishExecution {
                task_id: "t1".into(),
                attempt_id: "a1".into(),
                status: ExecutionStatus::Failed,
                summary: "done".into(),
            },
            RUN,
            "ev",
            None,
            12,
        )
        .unwrap()
        .state;
    let s_settled_low = s1
        .transition(
            Command::SettleBudget {
                reservation_id: "r1".into(),
                actual_amount: 15,
                note: None,
            },
            RUN,
            "ev",
            None,
            13,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_settled_low, 100);
    assert_eq!(
        (
            s_settled_low.budgets[UNIT].available,
            s_settled_low.budgets[UNIT].reserved,
            s_settled_low.budgets[UNIT].settled
        ),
        (85, 0, 15)
    );

    // 2. Settle > held with sufficient available -> draws extra cleanly.
    let s_settled_high = s1
        .transition(
            Command::SettleBudget {
                reservation_id: "r1".into(),
                actual_amount: 70,
                note: None,
            },
            RUN,
            "ev",
            None,
            13,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_settled_high, 100);
    assert_eq!(
        (
            s_settled_high.budgets[UNIT].available,
            s_settled_high.budgets[UNIT].reserved,
            s_settled_high.budgets[UNIT].settled
        ),
        (30, 0, 70)
    );

    // 3. Settle > held + available -> BudgetOverrun.
    let e_over = s1
        .transition(
            Command::SettleBudget {
                reservation_id: "r1".into(),
                actual_amount: 101,
                note: None,
            },
            RUN,
            "ev",
            None,
            13,
        )
        .unwrap_err();
    assert!(matches!(e_over, CoreError::BudgetOverrun { .. }));

    // 4. MarkUnknown holds funds inside `unknown_held`; Reconcile <= held, > held, and overrun.
    let s_unk = s1
        .transition(
            Command::MarkBudgetUnknown {
                reservation_id: "r1".into(),
                reason: "network drop".into(),
            },
            RUN,
            "ev",
            None,
            14,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_unk, 100);
    assert_eq!(s_unk.budgets[UNIT].unknown_held, 40);
    assert_eq!(s_unk.budgets[UNIT].reserved, 40);

    let s_rec_low = s_unk
        .transition(
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 22,
                note: None,
            },
            RUN,
            "ev",
            None,
            15,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_rec_low, 100);
    assert_eq!(s_rec_low.budgets[UNIT].unknown_held, 0);
    assert_eq!(s_rec_low.budgets[UNIT].available, 78);
    assert_eq!(s_rec_low.budgets[UNIT].settled, 22);

    let s_rec_high = s_unk
        .transition(
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 95,
                note: None,
            },
            RUN,
            "ev",
            None,
            15,
        )
        .unwrap()
        .state;
    assert_model_valid(&s_rec_high, 100);
    assert_eq!(s_rec_high.budgets[UNIT].unknown_held, 0);
    assert_eq!(s_rec_high.budgets[UNIT].available, 5);
    assert_eq!(s_rec_high.budgets[UNIT].settled, 95);

    let e_rec_over = s_unk
        .transition(
            Command::ReconcileBudgetUnknown {
                reservation_id: "r1".into(),
                actual_amount: 101,
                note: None,
            },
            RUN,
            "ev",
            None,
            15,
        )
        .unwrap_err();
    assert!(matches!(e_rec_over, CoreError::BudgetOverrun { .. }));
}

/// Only the active part of `reserved` may be consumed by an ordinary settlement.
#[test]
fn settlement_does_not_spend_unknown_holds_on_error() {
    let mut account = init_state(100).budgets[UNIT].clone();
    account.apply_reserve(80).unwrap();
    account.apply_mark_unknown(50).unwrap();
    let before = account.clone();
    let mut raw = account.balances();
    let raw_before = raw;

    // A refund, an exact charge and an overrun must all leave the hold intact.
    for actual in [0, 31, 32] {
        assert!(matches!(
            account.apply_settle(31, actual),
            Err(CoreError::ConservationViolated { .. })
        ));
        assert_eq!(account, before);
        assert!(matches!(
            raw.apply_settle(31, actual),
            Err(axon_core::budget::BudgetOpError::ConservationViolated { .. })
        ));
        assert_eq!(raw, raw_before);
    }
    account.apply_settle(30, 31).unwrap();
    assert_eq!((account.reserved, account.unknown_held), (50, 50));
    account.apply_reconcile_unknown(50, 49).unwrap();
    assert_eq!(
        (account.available, account.reserved, account.settled),
        (20, 0, 80)
    );
    account.verify_conservation().unwrap();
    raw.apply_settle(30, 31).unwrap();
    assert_eq!((raw.reserved, raw.unknown_held), (50, 50));
    raw.apply_reconcile_unknown(50, 49).unwrap();
    assert_eq!(raw, account.balances());
    raw.verify_conservation().unwrap();
}

#[test]
fn raw_balances_boundary_rejections_preserve_state() {
    use axon_core::budget::{BudgetBalances, BudgetOpError};

    let mut raw = BudgetBalances::new(100);
    raw.apply_reserve(80).unwrap();
    raw.apply_mark_unknown(50).unwrap();
    let before = raw;

    // Releasing beyond the active reserve (30) must fail without mutating raw balances.
    assert!(matches!(
        raw.apply_release(31),
        Err(BudgetOpError::ConservationViolated { .. })
    ));
    assert_eq!(raw, before);

    // Settling 1 unit past held + available (30 + 20) must reject with BudgetOverrun unchanged.
    assert_eq!(
        raw.apply_settle(30, 51),
        Err(BudgetOpError::BudgetOverrun {
            reserved: 30,
            actual: 51,
            available: 20,
        })
    );
    assert_eq!(raw, before);

    // Reconciling 1 unit past unknown_held + available (50 + 20) must roll back unknown_held/count.
    assert_eq!(
        raw.apply_reconcile_unknown(50, 71),
        Err(BudgetOpError::BudgetOverrun {
            reserved: 50,
            actual: 71,
            available: 20,
        })
    );
    assert_eq!(raw, before);

    // Exact capacity settlement on the active reserve, followed by exact reconciliation.
    raw.apply_settle(30, 50).unwrap();
    assert_eq!(
        (
            raw.available,
            raw.reserved,
            raw.settled,
            raw.unknown_pending_count,
            raw.unknown_held,
        ),
        (0, 50, 50, 1, 50)
    );
    raw.verify_conservation().unwrap();

    raw.apply_reconcile_unknown(50, 50).unwrap();
    assert_eq!(
        (
            raw.available,
            raw.reserved,
            raw.settled,
            raw.unknown_pending_count,
            raw.unknown_held,
        ),
        (0, 0, 100, 0, 0)
    );
    raw.verify_conservation().unwrap();
}

#[test]
fn stretch3_u64_max_boundary_preserves_conservation_without_overflow() {
    let s0 = init_state(u64::MAX);
    assert_model_valid(&s0, u64::MAX);
    let s1 = s0
        .transition(
            Command::ReserveBudget {
                reservation_id: "rmax".into(),
                task_id: "t1".into(),
                unit: UNIT.into(),
                amount: u64::MAX,
            },
            RUN,
            "ev",
            None,
            20,
        )
        .unwrap()
        .state;
    assert_model_valid(&s1, u64::MAX);
    assert_eq!(s1.budgets[UNIT].available, 0);
    assert_eq!(s1.budgets[UNIT].reserved, u64::MAX);

    let s2 = s1
        .transition(
            Command::ReleaseBudget {
                reservation_id: "rmax".into(),
                reason: "ok".into(),
            },
            RUN,
            "ev",
            None,
            21,
        )
        .unwrap()
        .state;
    assert_model_valid(&s2, u64::MAX);
    assert_eq!(s2.budgets[UNIT].available, u64::MAX);
}

mod delivery {
    use super::{RUN, UNIT, assert_model_valid, init_state};
    use axon_core::{
        Command, CoreError, DeliveryStatus as D, Effect, ExecutionStatus as E, FourState,
        KernelState, MergeStatus as M, TaskPhase, VerificationStatus as V,
        budget::decide_settlement,
    };

    fn apply(s: &KernelState, cmd: Command) -> KernelState {
        let next = s
            .transition(cmd, RUN, "ev", None, s.last_seq + 1)
            .unwrap()
            .state;
        assert_model_valid(&next, s.budgets[UNIT].initial);
        next
    }

    fn reject(s: &KernelState, cmd: Command) {
        assert!(matches!(
            s.transition(cmd, RUN, "ev", None, 0),
            Err(CoreError::InvalidTransition { .. })
        ));
    }

    fn reserve(id: &str, amount: u64) -> Command {
        Command::ReserveBudget {
            task_id: "t1".into(),
            reservation_id: id.into(),
            unit: UNIT.into(),
            amount,
        }
    }

    fn dispatch(s: &KernelState, id: &str) -> KernelState {
        let reserved = apply(s, reserve(id, 5));
        apply(
            &reserved,
            Command::DispatchAttempt {
                task_id: "t1".into(),
                attempt_id: id.into(),
                reservation_id: id.into(),
                baseline_commit: "base".into(),
            },
        )
    }

    fn finish(id: &str, status: E) -> Command {
        Command::FinishExecution {
            task_id: "t1".into(),
            attempt_id: id.into(),
            status,
            summary: String::new(),
        }
    }

    fn verify(id: &str, status: V, post: bool) -> Command {
        let failed = u32::from(status == V::Failed);
        let exit_code = Some(failed as i32);
        if post {
            Command::RecordPostMergeVerification {
                task_id: "t1".into(),
                attempt_id: id.into(),
                status,
                exit_code,
                tests_run: 1,
                tests_failed: failed,
                summary: String::new(),
            }
        } else {
            Command::RecordVerification {
                task_id: "t1".into(),
                attempt_id: id.into(),
                status,
                exit_code,
                tests_run: 1,
                tests_failed: failed,
                summary: String::new(),
            }
        }
    }

    fn baseline(id: &str, clean: bool) -> Command {
        Command::RecordBaselineCheck {
            task_id: "t1".into(),
            attempt_id: id.into(),
            observed_commit: if clean { "base" } else { "drift" }.into(),
            clean,
            reason: None,
        }
    }

    fn merge(id: &str, status: M) -> Command {
        Command::RecordMerge {
            task_id: "t1".into(),
            attempt_id: id.into(),
            status,
            merged_commit: (status == M::Applied).then(|| "head".into()),
            patch_path: None,
            diagnostic: None,
        }
    }

    fn settle(id: &str, actual_amount: u64) -> Command {
        Command::SettleBudget {
            reservation_id: id.into(),
            actual_amount,
            note: None,
        }
    }

    fn unknown() -> Command {
        Command::MarkBudgetUnknown {
            reservation_id: "a".into(),
            reason: "missing usage".into(),
        }
    }

    fn reconcile() -> Command {
        Command::ReconcileBudgetUnknown {
            reservation_id: "a".into(),
            actual_amount: 4,
            note: None,
        }
    }

    fn deliver(id: &str) -> Command {
        Command::RecordDelivery {
            task_id: "t1".into(),
            attempt_id: id.into(),
        }
    }

    fn verified(s: &KernelState, id: &str) -> KernelState {
        let running = dispatch(s, id);
        reject(&running, verify(id, V::Passed, false));
        let executed = apply(&running, finish(id, E::Succeeded));
        reject(&executed, baseline(id, true));
        let verified = apply(&executed, verify(id, V::Passed, false));
        reject(&verified, merge(id, M::Applied));
        verified
    }

    fn merged(s: &KernelState, id: &str) -> KernelState {
        let v = verified(s, id);
        assert_eq!(
            decide_settlement(5, v.budgets[UNIT].available, Ok(4)),
            Ok(4)
        );
        let clean = apply(&v, baseline(id, true));
        reject(&clean, verify(id, V::Passed, true));
        let merged = apply(&clean, merge(id, M::Applied));
        reject(&merged, deliver(id));
        merged
    }

    #[test]
    fn failures_drift_and_cas_conflict_block_delivery() {
        let init = init_state(10);
        let running = dispatch(&init, "a");
        let failed = apply(&running, finish("a", E::Failed));
        let executed = apply(&running, finish("a", E::Succeeded));
        let unverified = apply(&executed, verify("a", V::Failed, false));
        let v = apply(&executed, verify("a", V::Passed, false));
        let drift = apply(&v, baseline("a", false));
        reject(&drift, merge("a", M::Applied));
        let clean = apply(&v, baseline("a", true));
        let conflict = apply(&clean, merge("a", M::Conflict));
        for (s, m, d) in [
            (failed, M::NotApplicable, D::Failed),
            (unverified, M::NotApplicable, D::Pending),
            (drift, M::Drifted, D::Blocked),
            (conflict, M::Conflict, D::Blocked),
        ] {
            let f = &s.tasks["t1"].four_state;
            assert_eq!((f.merge_status, f.delivery_status), (m, d));
            reject(&s, deliver("a"));
        }
    }

    #[test]
    fn unknown_or_overrun_before_baseline_must_be_reconciled() {
        let v = verified(&init_state(10), "a");
        for cost in [Err("missing"), Ok(11)] {
            assert!(decide_settlement(5, 5, cost).is_err());
            let held = apply(&v, unknown());
            assert_eq!(held.budgets[UNIT].unknown_pending_count, 1);
            assert_eq!(held.tasks["t1"].four_state.merge_status, M::Pending);
            reject(&held, baseline("a", true));
            reject(&held, merge("a", M::Applied));
            reject(&held, deliver("a"));
            reject(&held, reserve("b", 1));
            let rejected = apply(&held, reconcile());
            reject(&rejected, deliver("a"));
            assert_eq!(dispatch(&rejected, "b").tasks["t1"].attempt_count, 2);
        }
    }

    #[test]
    fn rollback_then_retry_requires_fresh_evidence_and_settlement() {
        let s = merged(&init_state(10), "a");
        let failure = s
            .transition(verify("a", V::Failed, true), RUN, "ev", None, 9)
            .unwrap();
        assert!(
            matches!(&failure.effects[..],[Effect::RollbackMerge {merged_commit:Some(c),..}] if c=="head")
        );
        // A denied Git rollback emits no RolledBack event. Keep the unresolved merge visible.
        assert_eq!(
            failure.state.tasks["t1"].four_state.merge_status,
            M::Applied
        );
        reject(&failure.state, deliver("a"));
        let rolled = apply(&failure.state, merge("a", M::RolledBack));
        assert_eq!(rolled.tasks["t1"].four_state.delivery_status, D::RolledBack);
        reject(&rolled, deliver("a"));
        let paid = apply(&rolled, settle("a", 4));
        let retry = merged(&paid, "b");
        reject(&retry, deliver("a"));
        let passed = apply(&retry, verify("b", V::Passed, true));
        let settled = apply(&passed, settle("b", 6));
        let done = apply(&settled, deliver("b"));
        assert_eq!(
            done.tasks["t1"].four_state,
            FourState {
                execution_status: E::Succeeded,
                verification_status: V::Passed,
                merge_status: M::Applied,
                delivery_status: D::Delivered
            }
        );
        assert_eq!(done.tasks["t1"].post_merge_verified, Some(true));
        assert_eq!(done.budgets[UNIT].unknown_pending_count, 0);
        assert_eq!(done.budgets[UNIT].settled, 10);
        reject(&done, reserve("c", 1));
    }

    #[test]
    fn failed_settlement_rolls_back_then_reconciles() {
        let s = apply(&merged(&init_state(10), "a"), verify("a", V::Passed, true));
        assert!(matches!(
            s.transition(settle("a", 11), RUN, "ev", None, 10),
            Err(CoreError::BudgetOverrun { .. })
        ));
        let held = apply(&s, unknown());
        let rolled = apply(&held, merge("a", M::RolledBack));
        reject(&rolled, deliver("a"));
        reject(&rolled, reserve("b", 1));
        let closed = apply(&rolled, reconcile());
        assert_eq!(closed.tasks["t1"].four_state.delivery_status, D::RolledBack);
        reject(&closed, deliver("a"));
    }

    #[test]
    fn raw_kernel_counterexamples_without_the_protocol_gate() {
        // Permanent negative regression suite: the kernel state machine itself
        // enforces the unknown-budget preconditions without relying on caller gates.
        let v = verified(&init_state(10), "a");
        let clean = apply(&v, baseline("a", true));

        // 1. clean baseline -> MarkBudgetUnknown -> RecordMerge(Applied) MUST be rejected.
        let late = apply(&clean, unknown());
        assert_eq!(late.tasks["t1"].unknown_pending_reservations, 1);
        assert!(matches!(
            late.transition(merge("a", M::Applied), RUN, "ev", None, 10),
            Err(CoreError::InvalidTransition { .. })
        ));
        assert_eq!(late.tasks["t1"].four_state.merge_status, M::Pending);
        reject(&late, deliver("a"));

        let verified_post = apply(
            &apply(&clean, merge("a", M::Applied)),
            verify("a", V::Passed, true),
        );

        // 2. post-check passed -> MarkBudgetUnknown -> RecordDelivery MUST be rejected,
        // while RecordMerge(RolledBack) convergence remains permitted.
        let held_post = apply(&verified_post, unknown());
        assert_eq!(held_post.tasks["t1"].unknown_pending_reservations, 1);
        assert!(matches!(
            held_post.transition(deliver("a"), RUN, "ev", None, 10),
            Err(CoreError::InvalidTransition { .. })
        ));
        let rolled = apply(&held_post, merge("a", M::RolledBack));
        assert_eq!(rolled.tasks["t1"].four_state.merge_status, M::RolledBack);
        assert_eq!(rolled.tasks["t1"].four_state.delivery_status, D::RolledBack);

        // 3a. post-check passed -> RecordDelivery -> MarkBudgetUnknown MUST be rejected
        // even if settlement happens after delivery, preventing Delivered + pending=1.
        let delivered_active = apply(&verified_post, deliver("a"));
        assert_eq!(
            delivered_active.tasks["t1"].four_state.delivery_status,
            D::Delivered
        );
        assert!(matches!(
            delivered_active.transition(unknown(), RUN, "ev", None, 10),
            Err(CoreError::InvalidTransition { .. })
        ));
        assert_eq!(delivered_active.tasks["t1"].unknown_pending_reservations, 0);
        assert_eq!(delivered_active.budgets[UNIT].unknown_pending_count, 0);

        // 3b. Settled reservations cannot be marked unknown either.
        let settled_post = apply(&verified_post, settle("a", 4));
        assert!(matches!(
            settled_post.transition(unknown(), RUN, "ev", None, 10),
            Err(CoreError::ReservationNotActive { .. })
        ));
        let delivered_settled = apply(&settled_post, deliver("a"));
        assert!(matches!(
            delivered_settled.transition(unknown(), RUN, "ev", None, 10),
            Err(CoreError::ReservationNotActive { .. })
        ));

        // 4. After delivery (Completed / Delivered), re-applying merge or failing
        // post-merge verification MUST be rejected without mutating phase or delivery_status.
        assert_eq!(delivered_settled.tasks["t1"].phase, TaskPhase::Completed);
        assert_eq!(
            delivered_settled.tasks["t1"].four_state.delivery_status,
            D::Delivered
        );
        assert!(matches!(
            delivered_settled.transition(merge("a", M::Applied), RUN, "ev", None, 10),
            Err(CoreError::InvalidTransition { .. })
        ));
        assert_eq!(delivered_settled.tasks["t1"].phase, TaskPhase::Completed);
        assert_eq!(
            delivered_settled.tasks["t1"].four_state.delivery_status,
            D::Delivered
        );
        assert!(matches!(
            delivered_settled.transition(verify("a", V::Failed, true), RUN, "ev", None, 10),
            Err(CoreError::InvalidTransition { .. })
        ));
    }

    #[test]
    fn another_tasks_hold_does_not_block_this_task() {
        let s = apply(
            &init_state(10),
            Command::CreateTask {
                task_id: "t2".into(),
                title: "other".into(),
            },
        );
        let reserved = apply(
            &s,
            Command::ReserveBudget {
                task_id: "t2".into(),
                reservation_id: "r2".into(),
                amount: 1,
                unit: UNIT.into(),
            },
        );
        let held = apply(
            &reserved,
            Command::MarkBudgetUnknown {
                reservation_id: "r2".into(),
                reason: "unknown".into(),
            },
        );
        let passed = apply(&merged(&held, "a"), verify("a", V::Passed, true));
        let done = apply(&apply(&passed, settle("a", 4)), deliver("a"));
        assert_eq!(done.tasks["t1"].unknown_pending_reservations, 0);
        assert_eq!(done.tasks["t1"].four_state.delivery_status, D::Delivered);
        assert_eq!(done.budgets[UNIT].unknown_pending_count, 1);
    }

    #[test]
    fn kernel_amounts_straddle_sqlite_integer_ceiling() {
        let max = i64::MAX as u64;
        for amount in [max - 1, max, max + 1, u64::MAX] {
            let s = apply(&init_state(amount), reserve("a", amount));
            let settled = apply(&s, settle("a", amount));
            assert_eq!(settled.budgets[UNIT].settled, amount);
            assert_eq!(
                i64::try_from(settled.budgets[UNIT].settled).is_ok(),
                amount <= max
            );
        }
    }
}
