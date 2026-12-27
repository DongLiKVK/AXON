//! Minimal deterministic regression tests targeting S1 mutation-kill survivors in `axon-core`.

use axon_core::{BudgetUnitSpec, Command, CoreError, KernelState, TaskPhase};

fn unit_budgets() -> Vec<BudgetUnitSpec> {
    vec![BudgetUnitSpec {
        unit: "logical_units".into(),
        is_real_currency: false,
        initial: 100,
    }]
}

/// Kills `crates/axon-core/src/state_apply.rs:83` (`if self.initialized` -> `if !self.initialized`).
#[test]
fn run_initialized_guard_allows_first_and_rejects_second() {
    let empty = KernelState::new_empty();
    let first = empty
        .transition(
            Command::InitializeRun {
                budgets: unit_budgets(),
            },
            "run_s1",
            "ev",
            None,
            1,
        )
        .expect("first RunInitialized must succeed");
    assert!(first.state.initialized);

    let second = first.state.transition(
        Command::InitializeRun {
            budgets: unit_budgets(),
        },
        "run_s1",
        "ev",
        None,
        2,
    );
    assert!(matches!(
        second,
        Err(CoreError::RunAlreadyInitialized { .. })
    ));
}

/// Kills `crates/axon-core/src/state_apply.rs:295` (`.saturating_sub(1)` -> `.saturating_sub(0)`).
#[test]
fn budget_unknown_reconciled_decrements_pending_count_and_exits_reconciliation() {
    let s = KernelState::new_empty()
        .transition(
            Command::InitializeRun {
                budgets: unit_budgets(),
            },
            "run_s1",
            "ev",
            None,
            1,
        )
        .expect("init")
        .state;
    let s = s
        .transition(
            Command::CreateTask {
                task_id: "task-s1".into(),
                title: "reconcile test".into(),
            },
            "run_s1",
            "ev",
            None,
            2,
        )
        .expect("create task")
        .state;
    let s = s
        .transition(
            Command::ReserveBudget {
                reservation_id: "res-s1".into(),
                task_id: "task-s1".into(),
                unit: "logical_units".into(),
                amount: 25,
            },
            "run_s1",
            "ev",
            None,
            3,
        )
        .expect("reserve")
        .state;
    let s_unk = s
        .transition(
            Command::MarkBudgetUnknown {
                reservation_id: "res-s1".into(),
                reason: "network drop".into(),
            },
            "run_s1",
            "ev",
            None,
            4,
        )
        .expect("mark unknown")
        .state;
    assert_eq!(s_unk.tasks["task-s1"].unknown_pending_reservations, 1);
    assert_eq!(
        s_unk.tasks["task-s1"].phase,
        TaskPhase::ReconciliationPending
    );

    let s_rec = s_unk
        .transition(
            Command::ReconcileBudgetUnknown {
                reservation_id: "res-s1".into(),
                actual_amount: 10,
                note: Some("settled".into()),
            },
            "run_s1",
            "ev",
            None,
            5,
        )
        .expect("reconcile")
        .state;
    assert_eq!(s_rec.tasks["task-s1"].unknown_pending_reservations, 0);
    assert_eq!(s_rec.tasks["task-s1"].phase, TaskPhase::Failed);
}
