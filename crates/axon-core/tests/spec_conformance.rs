//! Conformance tests validating `axon_core::KernelState` budget accounting against every
//! precondition and conservation invariant in `verification/BudgetModel.lean` (`Stretch 3`).

use axon_core::{BudgetUnitSpec, Command, CoreError, ExecutionStatus, KernelState};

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

    // A refund, an exact charge and an overrun must all leave the hold intact.
    for actual in [0, 31, 32] {
        assert!(matches!(
            account.apply_settle(31, actual),
            Err(CoreError::ConservationViolated { .. })
        ));
        assert_eq!(account, before);
    }
    account.apply_settle(30, 31).unwrap();
    assert_eq!((account.reserved, account.unknown_held), (50, 50));
    account.apply_reconcile_unknown(50, 49).unwrap();
    assert_eq!(
        (account.available, account.reserved, account.settled),
        (20, 0, 80)
    );
    account.verify_conservation().unwrap();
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
